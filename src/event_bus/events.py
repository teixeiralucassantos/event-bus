"""Events and subscriptions: what is published, and who wants it.

An event is a name plus a payload, not a class hierarchy. Classes look tidier
until the first time two services need to agree on one, at which point the
shared base class is a shared deployment. A name is a string both sides can
hold independently.

Names are hierarchical — ``order.created``, ``order.shipped`` — so a
subscriber can take ``order.*`` without the publisher knowing that anyone did.
The matching is deliberately not a regular expression: a pattern language
powerful enough to be clever is powerful enough to make "why did this handler
run" unanswerable.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

__all__ = ["BusError", "Event", "Subscription", "matches", "valid_name"]


class BusError(ValueError):
    """A bus used in a way it cannot support."""


#: A name segment: letters, digits, underscores and hyphens. Dots separate.
_SEGMENT = re.compile(r"^[A-Za-z0-9_-]+$")


def valid_name(name: str, *, pattern: bool = False) -> bool:
    """Whether ``name`` is a usable event name, or subscription pattern.

    A pattern may use ``*`` for one segment and ``**`` for the rest; an event
    name may not, because an event whose name contains a wildcard would match
    patterns its publisher never meant it to.
    """
    if not isinstance(name, str) or not name:
        return False
    segments = name.split(".")
    for index, segment in enumerate(segments):
        if pattern and segment == "*":
            continue
        if pattern and segment == "**":
            # Only as the last segment: 'a.**.b' would need backtracking, and
            # the point of this grammar is that a reader can see what matches.
            return index == len(segments) - 1
        if not _SEGMENT.match(segment):
            return False
    return True


def matches(pattern: str, name: str) -> bool:
    """Whether an event name matches a subscription pattern.

    ``*`` is exactly one segment, ``**`` is one or more and only at the end.
    ``order.*`` matches ``order.created`` but not ``order.item.added``; that
    distinction is the whole reason for having two wildcards.
    """
    if pattern == name:
        return True
    parts = pattern.split(".")
    segments = name.split(".")
    for index, part in enumerate(parts):
        if part == "**":
            return len(segments) > index
        if index >= len(segments):
            return False
        if part != "*" and part != segments[index]:
            return False
    return len(segments) == len(parts)


@dataclass(frozen=True)
class Event:
    """One published event: its name, its payload, and when it happened."""

    name: str
    payload: Mapping[str, Any] = field(default_factory=dict)
    at: float = 0.0
    #: Where it came from, for the trace a cascade produces. Set by the bus
    #: when one handler publishes from inside another.
    caused_by: "Event | None" = None
    #: How deep in a cascade this event is. The bound on it is what stops a
    #: handler that republishes its own trigger from running forever.
    depth: int = 0

    def __post_init__(self) -> None:
        if not valid_name(self.name):
            raise BusError(
                f"{self.name!r} is not a valid event name: segments of "
                "letters, digits, underscores or hyphens, separated by dots "
                "(a name may not contain a wildcard, or it would match "
                "patterns its publisher never meant)"
            )

    def __getitem__(self, key: str) -> Any:
        return self.payload[key]

    def __contains__(self, key: object) -> bool:
        return key in self.payload

    def get(self, key: str, default: Any = None) -> Any:
        return self.payload.get(key, default)

    @property
    def segments(self) -> list[str]:
        return self.name.split(".")

    def chain(self) -> list[str]:
        """The names that led here, oldest first.

        What a cascade looks like after the fact: without it, "why did this
        run" has to be reconstructed from logs.
        """
        names: list[str] = []
        current: Event | None = self
        while current is not None:
            names.append(current.name)
            current = current.caused_by
        return list(reversed(names))

    def describe(self) -> str:
        keys = ", ".join(sorted(self.payload)) or "no payload"
        trail = " <- ".join(reversed(self.chain()[:-1]))
        suffix = f"  (caused by {trail})" if trail else ""
        return f"{self.name} [{keys}]{suffix}"


@dataclass
class Subscription:
    """One handler's interest in a pattern of events."""

    pattern: str
    handler: Callable[..., Any]
    #: Lower runs first. Exposed because ordering between handlers is a real
    #: requirement - an audit log that must see an event before the handler
    #: that may reject it - and leaving it to registration order makes it
    #: depend on import order, which nobody controls.
    priority: int = 0
    #: A handler that raises stops the cascade rather than being skipped. Off
    #: by default: one broken subscriber should not stop the others, which is
    #: the main reason a bus exists.
    critical: bool = False
    #: Dropped after one delivery.
    once: bool = False
    #: Only events whose payload satisfies this run the handler.
    when: Callable[[Event], bool] | None = None
    name: str = ""
    #: Set when a once-subscription has fired, so a second delivery in the
    #: same dispatch does not call it twice.
    spent: bool = False

    def __post_init__(self) -> None:
        if not valid_name(self.pattern, pattern=True):
            raise BusError(
                f"{self.pattern!r} is not a valid pattern: segments separated "
                "by dots, with '*' for one segment and '**' for the rest, "
                "only at the end"
            )
        if not callable(self.handler):
            raise BusError(
                f"a subscriber must be callable, not {type(self.handler).__name__}"
            )
        if not self.name:
            self.name = getattr(self.handler, "__name__", repr(self.handler))

    def wants(self, event: Event) -> bool:
        if self.spent:
            return False
        if not matches(self.pattern, event.name):
            return False
        if self.when is not None and not self.when(event):
            return False
        return True

    def describe(self) -> str:
        flags = []
        if self.priority:
            flags.append(f"priority {self.priority}")
        if self.critical:
            flags.append("critical")
        if self.once:
            flags.append("once")
        if self.when is not None:
            flags.append("conditional")
        suffix = f" ({', '.join(flags)})" if flags else ""
        return f"{self.pattern} -> {self.name}{suffix}"
