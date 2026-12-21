"""The bus: dispatch, error isolation, cascades and a recorded history.

The decisions that shape it:

**A handler that raises does not stop the others.** That is the main reason a
bus exists at all: the email service being down must not stop the warehouse
from being told. Failures are collected and returned, and the caller decides.

**Errors are returned, not swallowed.** A bus that logs and moves on is a bus
whose failures nobody sees until a customer asks. :class:`Delivery` carries
every failure, and :meth:`Bus.publish` can be told to raise.

**Delivery is ordered and the order is declared.** By priority, then by
registration. Leaving it to registration alone makes behaviour depend on
import order, which nobody controls and no test pins.

**A cascade is bounded.** A handler publishing from inside a handler is the
normal way to build something out of events, and also the easy way to write an
infinite loop. The depth is capped and the error names the chain.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from .events import BusError, Event, Subscription, matches, valid_name

__all__ = ["Bus", "Delivery", "Failure", "MAX_DEPTH"]

#: How deep a cascade may go before the bus refuses. Twelve is arbitrary but
#: far beyond any real chain, and a cap that is never reached is better than a
#: stack trace a thousand frames deep that names no event.
MAX_DEPTH = 12


@dataclass(frozen=True)
class Failure:
    """One handler that raised, with enough to find it."""

    event: Event
    subscription: Subscription
    error: BaseException

    def __str__(self) -> str:
        return (
            f"{self.subscription.name} raised on {self.event.name}: "
            f"{type(self.error).__name__}: {self.error}"
        )


@dataclass
class Delivery:
    """What happened when an event was published."""

    event: Event
    #: Handlers that ran without raising, in the order they ran.
    delivered: tuple[str, ...] = ()
    failures: tuple[Failure, ...] = ()
    #: Events published by handlers during this dispatch, in order.
    cascaded: tuple[Event, ...] = ()
    #: Returned values, keyed by subscription name, for the request/response
    #: shape people inevitably want from a bus.
    results: Mapping[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.failures

    def __bool__(self) -> bool:
        return self.ok

    @property
    def count(self) -> int:
        return len(self.delivered) + len(self.failures)

    def raise_if_failed(self) -> "Delivery":
        """For callers that do want an exception, asked for explicitly."""
        if self.failures:
            if len(self.failures) == 1:
                raise self.failures[0].error
            raise BusError(
                f"{len(self.failures)} handlers failed on {self.event.name}: "
                + "; ".join(str(failure) for failure in self.failures)
            )
        return self

    def describe(self) -> str:
        lines = [
            f"{self.event.name}: {len(self.delivered)} delivered, "
            f"{len(self.failures)} failed"
            + (f", {len(self.cascaded)} caused" if self.cascaded else "")
        ]
        for name in self.delivered:
            lines.append(f"  ok      {name}")
        for failure in self.failures:
            lines.append(f"  FAILED  {failure}")
        for event in self.cascaded:
            lines.append(f"  caused  {event.name}")
        return "\n".join(lines)


class Bus:
    """An in-process event bus."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] | None = None,
        max_depth: int = MAX_DEPTH,
        history: int = 0,
        strict: bool = False,
    ) -> None:
        if max_depth < 1:
            raise BusError("max_depth must be at least 1")
        if history < 0:
            raise BusError("history cannot be negative")
        #: Injected so a test can assert on timestamps without sleeping.
        self._clock = clock or time.monotonic
        self.max_depth = max_depth
        #: How many past events to keep. Zero by default: a bus that remembers
        #: everything is a memory leak with a nice name.
        self.history = history
        #: Whether publishing a name nobody subscribes to is an error. Off by
        #: default, since publishers should not know who listens - but on in a
        #: test suite it catches the renamed event nobody updated.
        self.strict = strict

        self._subscriptions: list[Subscription] = []
        self._lock = threading.RLock()
        self._past: list[Event] = []
        self._depth = 0
        self._cascade: list[Event] = []
        #: Failures raised by handlers deeper in a cascade. They have to reach
        #: the outermost Delivery: a caller that is told ok while a handler
        #: blew up three levels down has been told nothing useful, and the
        #: nested Delivery that held the failure is a return value the
        #: publishing handler almost always discards.
        self._nested: list[Failure] = []
        self.published = 0
        self.failed = 0

    # -- subscribing -------------------------------------------------------

    def subscribe(
        self,
        pattern: str,
        handler: Callable[..., Any] | None = None,
        *,
        priority: int = 0,
        critical: bool = False,
        once: bool = False,
        when: Callable[[Event], bool] | None = None,
        name: str = "",
    ) -> Any:
        """Register a handler. Usable directly or as a decorator."""

        def register(function: Callable[..., Any]) -> Callable[..., Any]:
            subscription = Subscription(
                pattern=pattern,
                handler=function,
                priority=priority,
                critical=critical,
                once=once,
                when=when,
                name=name,
            )
            with self._lock:
                self._subscriptions.append(subscription)
                # Sorted by priority, then by the order added. Python's sort is
                # stable, so this is exactly "priority, then registration".
                self._subscriptions.sort(key=lambda item: item.priority)
            try:
                function.subscription = subscription  # type: ignore[attr-defined]
            except AttributeError:
                # A builtin has no __dict__. The attribute is a convenience
                # for unsubscribing; refusing to subscribe print() over it
                # would be absurd.
                pass
            return function

        if handler is None:
            return register
        register(handler)
        return handler

    def on(self, pattern: str, **options: Any) -> Any:
        """Decorator spelling of :meth:`subscribe`."""
        return self.subscribe(pattern, None, **options)

    def unsubscribe(self, handler: Callable[..., Any] | Subscription) -> int:
        """Remove a handler. Returns how many subscriptions went."""
        with self._lock:
            before = len(self._subscriptions)
            if isinstance(handler, Subscription):
                self._subscriptions = [
                    item for item in self._subscriptions if item is not handler
                ]
            else:
                self._subscriptions = [
                    item for item in self._subscriptions if item.handler is not handler
                ]
            return before - len(self._subscriptions)

    def clear(self) -> None:
        with self._lock:
            self._subscriptions.clear()

    @property
    def subscriptions(self) -> tuple[Subscription, ...]:
        with self._lock:
            return tuple(self._subscriptions)

    def subscribers_for(self, name: str) -> list[Subscription]:
        """Which subscriptions a name would reach, in delivery order.

        Conditions are not evaluated: they depend on a payload, and this is a
        question about the wiring.
        """
        if not valid_name(name):
            raise BusError(f"{name!r} is not a valid event name")
        with self._lock:
            return [
                item
                for item in self._subscriptions
                if matches(item.pattern, name) and not item.spent
            ]

    # -- publishing -----------------------------------------------------------

    def publish(
        self,
        name: str | Event,
        payload: Mapping[str, Any] | None = None,
        *,
        raise_on_failure: bool = False,
        **extra: Any,
    ) -> Delivery:
        """Publish an event and run every matching handler.

        Returns what happened. A handler that raises does not stop the rest:
        the email service being down must not stop the warehouse from being
        told.
        """
        if isinstance(name, Event):
            event = name
            if payload or extra:
                raise BusError(
                    "pass a payload or an Event, not both; an Event already "
                    "has one"
                )
        else:
            event = Event(
                name=name,
                payload={**(payload or {}), **extra},
                at=self._clock(),
            )
        return self._dispatch(event, raise_on_failure)

    def _dispatch(self, event: Event, raise_on_failure: bool) -> Delivery:
        with self._lock:
            if self._depth >= self.max_depth:
                chain = " -> ".join(event.chain())
                raise BusError(
                    f"event cascade is {self._depth} deep, past the limit of "
                    f"{self.max_depth}: {chain}; a handler is publishing what "
                    "it handles, directly or around a loop"
                )
            targets = [item for item in self._subscriptions if item.wants(event)]
            for item in targets:
                if item.once:
                    # Marked before dispatch, so a cascade that reaches the
                    # same subscription again does not call it a second time.
                    item.spent = True
            self.published += 1
            if self.history:
                self._past.append(event)
                del self._past[: max(0, len(self._past) - self.history)]
            if self.strict and not targets:
                raise BusError(
                    f"nothing subscribes to {event.name!r}; in strict mode "
                    "that is usually an event someone renamed without "
                    "updating its subscribers"
                )

            outer_cascade = self._cascade
            outer_nested = self._nested
            self._cascade = []
            self._nested = []
            self._depth += 1

        delivered: list[str] = []
        failures: list[Failure] = []
        results: dict[str, Any] = {}
        try:
            for subscription in targets:
                try:
                    value = _call(subscription.handler, event)
                except Exception as error:  # noqa: BLE001 - isolation is the point
                    failures.append(
                        Failure(event=event, subscription=subscription, error=error)
                    )
                    with self._lock:
                        self.failed += 1
                    if subscription.critical:
                        break
                else:
                    delivered.append(subscription.name)
                    if value is not None:
                        results[subscription.name] = value
        finally:
            with self._lock:
                self._depth -= 1
                caused = tuple(self._cascade)
                deeper = tuple(self._nested)
                self._cascade = outer_cascade
                self._nested = outer_nested
                if self._depth > 0:
                    self._cascade.append(event)
                    self._nested.extend(failures)
                    self._nested.extend(deeper)

        delivery = Delivery(
            event=event,
            delivered=tuple(delivered),
            failures=tuple(failures) + deeper,
            cascaded=caused,
            results=results,
        )
        if raise_on_failure:
            delivery.raise_if_failed()
        return delivery

    def emit(self, source: Event, name: str, payload: Mapping[str, Any] | None = None,
             **extra: Any) -> Delivery:
        """Publish an event caused by another one, keeping the chain.

        What a handler calls instead of :meth:`publish`, so the cascade can be
        read afterwards and so the depth limit applies to it.
        """
        event = Event(
            name=name,
            payload={**(payload or {}), **extra},
            at=self._clock(),
            caused_by=source,
            depth=source.depth + 1,
        )
        return self._dispatch(event, raise_on_failure=False)

    # -- inspection ---------------------------------------------------------------

    @property
    def past(self) -> tuple[Event, ...]:
        with self._lock:
            return tuple(self._past)

    def describe(self) -> str:
        with self._lock:
            lines = [
                f"{len(self._subscriptions)} subscriptions, "
                f"{self.published} published, {self.failed} handler failures"
            ]
            for item in self._subscriptions:
                lines.append(f"  {item.describe()}")
            return "\n".join(lines)


def _call(handler: Callable[..., Any], event: Event) -> Any:
    """Call a handler with whatever shape it declares.

    A handler written as ``def on_created(order_id)`` should not have to
    unpack the event itself, and one written as ``def audit(event)`` should
    get the whole thing. Guessing once per call is cheaper than every handler
    in every project beginning with the same two lines of unpacking.
    """
    import inspect

    try:
        signature = inspect.signature(handler)
    except (TypeError, ValueError):  # pragma: no cover - builtins
        return handler(event)
    parameters = list(signature.parameters.values())
    if not parameters:
        return handler()
    if any(p.kind is p.VAR_KEYWORD for p in parameters):
        return handler(event=event, **dict(event.payload))
    names = [
        p.name
        for p in parameters
        if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
    ]
    if names == ["event"] or (len(names) == 1 and names[0] in {"event", "e", "_"}):
        return handler(event)
    arguments: dict[str, Any] = {}
    missing: list[str] = []
    for parameter in parameters:
        if parameter.kind not in (
            parameter.POSITIONAL_OR_KEYWORD,
            parameter.KEYWORD_ONLY,
        ):
            continue
        if parameter.name == "event":
            arguments["event"] = event
        elif parameter.name in event.payload:
            arguments[parameter.name] = event.payload[parameter.name]
        elif parameter.default is parameter.empty:
            missing.append(parameter.name)
    if missing:
        raise BusError(
            f"{getattr(handler, '__name__', handler)} needs "
            f"{', '.join(missing)}, which {event.name!r} does not carry "
            f"(it has: {', '.join(sorted(event.payload)) or 'nothing'})"
        )
    return handler(**arguments)
