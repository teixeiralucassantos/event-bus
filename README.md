# event-bus

An in-process event bus where a failing handler does not take the others down,
the delivery order is declared rather than accidental, and every failure —
including one three levels deep in a cascade — reaches whoever published.

## Problem

The usual in-process bus is a dict of lists and a `for` loop, which goes wrong
in the same ways:

- One handler raises and the rest never run. The email service being down stops
  the warehouse being told, which is the opposite of why the bus was added.
- Or the loop catches everything and logs it, and the failures are somewhere
  nobody looks until a customer asks.
- Handler order is registration order, which is import order, which nobody
  controls and no test pins — so the audit log sometimes runs after the handler
  that rejected the event.
- A handler publishes from inside a handler, and one day that is a loop; the
  result is a thousand-frame stack trace that names no event.
- A failure inside a cascade is invisible to the publisher, because the nested
  delivery that held it is a return value the publishing handler discarded.
- Every handler starts with the same two lines unpacking the payload.

## Install

```bash
pip install -e ".[dev]"
```

Requires Python 3.10+. No runtime dependencies.

## Usage

```python
from event_bus import Bus

bus = Bus()

@bus.on("**", priority=-100)                 # runs before everything
def audit(event):
    log.info("%s %s", event.name, event.payload)

@bus.on("order.created", priority=-10)
def reserve_stock(order_id, items, event):   # payload keys, by name
    warehouse.reserve(items)
    bus.emit(event, "stock.reserved", order_id=order_id)

@bus.on("order.created")
def send_confirmation(order_id):
    raise ConnectionError("smtp refused the connection")

@bus.on("order.**", when=lambda event: event.get("total", 0) >= 1000)
def flag_for_review(order_id, total):
    reviews.flag(order_id)

delivery = bus.publish("order.created", order_id=7, items=["hammer"], total=1500)
```

```
order.created: 4 delivered, 1 failed, 1 caused
  ok      audit
  ok      reserve_stock
  ok      schedule_delivery
  ok      flag_for_review
  FAILED  send_confirmation raised on order.created: ConnectionError: smtp refused the connection
  caused  stock.reserved
```

`delivery.ok` is `False`, `delivery.failures` holds the exception, and
`delivery.results` holds what the handlers returned. Nothing was swallowed and
nothing else was stopped.

### Patterns

| Pattern         | `order` | `order.created` | `order.item.added` | `user.created` |
| --------------- | ------- | --------------- | ------------------ | -------------- |
| `order.created` |         | ✓               |                    |                |
| `order.*`       |         | ✓               |                    |                |
| `order.**`      |         | ✓               | ✓                  |                |
| `*.created`     |         | ✓               |                    | ✓              |
| `**`            | ✓       | ✓               | ✓                  | ✓              |

### Handler shapes

A handler is called in whatever shape it declares:

```python
lambda: ...                      # takes nothing
lambda event: ...                # takes the event
lambda order_id: ...             # takes a payload key by name
lambda order_id, event: ...      # takes both
lambda **everything: ...         # takes the payload and the event
def handler(order_id, note="none"): ...   # a default covers a missing key
```

A handler naming a key the event does not carry fails with a message listing
what the event does have.

## Decisions worth knowing

**A handler that raises does not stop the others.** That isolation is the main
reason a bus exists. `critical=True` opts a subscription into stopping the
dispatch, for the handler whose veto genuinely matters.

**Failures are returned, not logged.** A bus that logs and moves on is a bus
whose failures nobody sees. `raise_on_failure=True` or
`delivery.raise_if_failed()` turns them into an exception, asked for
explicitly.

**A failure anywhere in a cascade reaches the outermost publisher.** The bug
this was written against: the caller was told `ok` while a handler blew up two
levels down, because the nested `Delivery` holding the failure is a return
value the publishing handler discards.

**Order is priority, then registration.** Python's stable sort makes that
exactly what it says. Priority exists because "the audit log must see this
before the handler that may reject it" is a real requirement, and leaving it to
import order pins nothing.

**Cascades are bounded, and the error names the chain.** A handler publishing
what it handles — directly or around a loop — is the easy mistake, and
`loop -> loop -> loop` in the message is the whole diagnosis.

**`emit` keeps the chain.** A handler publishing a consequence calls
`bus.emit(event, "stock.reserved")`, so `event.chain()` afterwards reads
`['order.created', 'stock.reserved']` and the depth limit applies.

**Event names are hierarchical strings, not classes.** Classes look tidier
until two services must agree on one, at which point the shared base class is a
shared deployment. A string is something both sides hold independently.

**`*` is one segment and `**` is the rest, only at the end.** `order.*` not
matching `order.item.added` is the whole reason for having two. `a.**.b` is
refused because it needs backtracking, and the point of this grammar is that a
reader can see what matches.

**A wildcard in an *event* name is refused.** It would match patterns its
publisher never meant it to.

**A `once` subscription is marked before dispatch**, so a cascade reaching the
same subscription again does not call it twice.

**Publishing to nobody is fine by default.** Publishers should not know who
listens. `strict=True` makes it an error, which in a test suite catches the
event someone renamed without updating its subscribers.

**Nothing is remembered by default.** A bus that keeps every event is a memory
leak with a nice name; `history=N` keeps the last N.

**A builtin can subscribe.** It has no `__dict__` for the convenience
attribute, and refusing to subscribe `print` over that would be absurd.

**The clock is injected**, so no test sleeps to assert on a timestamp.

## Architecture

| Module      | Responsibility                                              |
| ----------- | ----------------------------------------------------------- |
| `events.py` | Names, pattern matching, the event, the subscription.         |
| `bus.py`    | Dispatch, ordering, isolation, cascades, history.             |

```
src/event_bus/
    __init__.py  events.py  bus.py
tests/
    test_events.py  test_bus.py
```

## Tests

```bash
pytest
```

121 tests, including 16 threads racing on a `once` subscription and 8 threads
publishing 400 events. Bugs they caught:

- **A failure inside a cascade never reached the publisher.** `publish`
  returned `ok=True` while a handler two levels down had raised — including
  the cascade-depth error itself, so an infinite loop was stopped *silently*.
- **Subscribing a builtin raised `AttributeError`**, because the convenience
  attribute cannot be set on something with no `__dict__`.

## Known limitations

- **Synchronous and in-process.** No async handlers, no queue, no workers, no
  other processes. `publish` returns when every handler has run.
- **No persistence and no retries.** A failed handler is reported, not
  retried, and nothing survives a restart.
- **No transactional dispatch.** Handlers that already ran are not undone when
  a later one fails.
- **Handler shape is inferred from the signature**, which costs an
  `inspect.signature` per call; a hot path should take `event` and unpack it.
- **The lock is held while choosing handlers, not while they run** — so a
  handler may run after its own `unsubscribe` returns if another thread was
  mid-dispatch.
- **No dead-letter queue.** A failure lives in the returned `Delivery` and
  nowhere else.
- **Patterns are not indexed.** Every subscription is checked against every
  published name, which is linear in subscriptions.

## License

MIT — see [LICENSE](LICENSE).
