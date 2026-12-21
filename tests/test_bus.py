"""Dispatch: ordering, isolation, cascades, handler shapes, concurrency."""

import threading

import pytest

from event_bus import Bus, BusError, Delivery, Event


class Clock:
    def __init__(self, now=0.0):
        self.now = now

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


@pytest.fixture
def bus():
    return Bus(clock=Clock())


class TestSubscribing:
    def test_a_handler_receives_its_event(self, bus):
        seen = []
        bus.subscribe("a", lambda event: seen.append(event.name))
        bus.publish("a")
        assert seen == ["a"]

    def test_the_decorator_form(self, bus):
        seen = []

        @bus.on("a")
        def handler(event):
            seen.append(event.name)

        bus.publish("a")
        assert seen == ["a"]

    def test_the_decorator_returns_the_function(self, bus):
        @bus.on("a")
        def handler(event):
            return 1

        assert handler(Event("a")) == 1

    def test_subscribe_returns_the_handler(self, bus):
        def handler(event):
            pass

        assert bus.subscribe("a", handler) is handler

    def test_a_pattern_reaches_several_names(self, bus):
        seen = []
        bus.subscribe("order.**", lambda event: seen.append(event.name))
        bus.publish("order.created")
        bus.publish("order.item.added")
        bus.publish("user.created")
        assert seen == ["order.created", "order.item.added"]

    def test_unsubscribing_by_handler(self, bus):
        def handler(event):
            raise AssertionError("should not run")

        bus.subscribe("a", handler)
        assert bus.unsubscribe(handler) == 1
        assert bus.publish("a").count == 0

    def test_unsubscribing_by_subscription(self, bus):
        def handler(event):
            pass

        bus.subscribe("a", handler)
        assert bus.unsubscribe(handler.subscription) == 1

    def test_unsubscribing_something_absent(self, bus):
        assert bus.unsubscribe(print) == 0

    def test_a_builtin_can_subscribe(self, bus):
        """It has no __dict__ for the convenience attribute, and refusing to
        subscribe print() over that would be absurd."""
        bus.subscribe("a", print)
        assert bus.publish("a").delivered == ("print",)

    def test_clear(self, bus):
        bus.subscribe("a", print)
        bus.clear()
        assert bus.subscriptions == ()

    def test_subscribers_for_a_name(self, bus):
        bus.subscribe("order.*", print, name="one")
        bus.subscribe("user.*", print, name="two")
        assert [s.name for s in bus.subscribers_for("order.created")] == ["one"]

    def test_subscribers_for_ignores_conditions(self, bus):
        """They depend on a payload; this is a question about the wiring."""
        bus.subscribe("a", print, when=lambda event: False, name="one")
        assert [s.name for s in bus.subscribers_for("a")] == ["one"]

    def test_subscribers_for_refuses_a_pattern(self, bus):
        with pytest.raises(BusError, match="not a valid event name"):
            bus.subscribers_for("order.*")

    def test_describe_lists_the_wiring(self, bus):
        bus.subscribe("a", print, name="one", priority=3)
        text = bus.describe()
        assert "1 subscriptions" in text
        assert "a -> one (priority 3)" in text


class TestOrdering:
    def test_registration_order_is_kept(self, bus):
        order = []
        for name in "abc":
            bus.subscribe("e", lambda event, n=name: order.append(n))
        bus.publish("e")
        assert order == ["a", "b", "c"]

    def test_priority_comes_first(self, bus):
        """An audit log that must see an event before the handler that may
        reject it."""
        order = []
        bus.subscribe("e", lambda event: order.append("normal"))
        bus.subscribe("e", lambda event: order.append("early"), priority=-10)
        bus.subscribe("e", lambda event: order.append("late"), priority=10)
        bus.publish("e")
        assert order == ["early", "normal", "late"]

    def test_equal_priorities_keep_registration_order(self, bus):
        """Leaving it to registration alone makes behaviour depend on import
        order, which nobody controls."""
        order = []
        for name in "abc":
            bus.subscribe("e", lambda event, n=name: order.append(n), priority=5)
        bus.publish("e")
        assert order == ["a", "b", "c"]

    def test_the_delivery_reports_the_order(self, bus):
        bus.subscribe("e", lambda event: None, name="second")
        bus.subscribe("e", lambda event: None, name="first", priority=-1)
        assert bus.publish("e").delivered == ("first", "second")


class TestIsolation:
    def test_one_failing_handler_does_not_stop_the_others(self, bus):
        """The main reason a bus exists: the email service being down must not
        stop the warehouse from being told."""
        ran = []
        bus.subscribe("e", lambda event: ran.append("first"))
        bus.subscribe("e", lambda event: (_ for _ in ()).throw(RuntimeError("down")))
        bus.subscribe("e", lambda event: ran.append("third"))
        delivery = bus.publish("e")
        assert ran == ["first", "third"]
        assert len(delivery.failures) == 1

    def test_the_failure_names_the_handler_and_the_event(self, bus):
        def email(event):
            raise RuntimeError("smtp down")

        bus.subscribe("order.created", email)
        failure = bus.publish("order.created").failures[0]
        assert "email raised on order.created" in str(failure)
        assert "smtp down" in str(failure)
        assert failure.subscription.name == "email"

    def test_failures_are_returned_not_swallowed(self, bus):
        """A bus that logs and moves on is one whose failures nobody sees."""
        bus.subscribe("e", lambda event: 1 / 0)
        delivery = bus.publish("e")
        assert not delivery.ok and not delivery
        assert isinstance(delivery.failures[0].error, ZeroDivisionError)

    def test_raising_is_opt_in(self, bus):
        bus.subscribe("e", lambda event: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            bus.publish("e", raise_on_failure=True)

    def test_raise_if_failed_on_the_delivery(self, bus):
        bus.subscribe("e", lambda event: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            bus.publish("e").raise_if_failed()

    def test_several_failures_are_summarised(self, bus):
        bus.subscribe("e", lambda event: 1 / 0, name="one")
        bus.subscribe("e", lambda event: 1 / 0, name="two")
        with pytest.raises(BusError, match="2 handlers failed"):
            bus.publish("e").raise_if_failed()

    def test_a_clean_delivery_passes_raise_if_failed(self, bus):
        bus.subscribe("e", lambda event: None)
        assert bus.publish("e").raise_if_failed().ok

    def test_a_critical_handler_stops_the_rest(self, bus):
        ran = []
        bus.subscribe("e", lambda event: 1 / 0, critical=True)
        bus.subscribe("e", lambda event: ran.append("after"))
        delivery = bus.publish("e")
        assert ran == []
        assert len(delivery.failures) == 1

    def test_a_critical_handler_that_succeeds_stops_nothing(self, bus):
        ran = []
        bus.subscribe("e", lambda event: ran.append("critical"), critical=True)
        bus.subscribe("e", lambda event: ran.append("after"))
        bus.publish("e")
        assert ran == ["critical", "after"]

    def test_failures_are_counted_on_the_bus(self, bus):
        bus.subscribe("e", lambda event: 1 / 0)
        bus.publish("e")
        bus.publish("e")
        assert bus.failed == 2
        assert bus.published == 2


class TestHandlerShapes:
    def test_a_handler_taking_the_event(self, bus):
        seen = []
        bus.subscribe("e", lambda event: seen.append(event))
        bus.publish("e", x=1)
        assert isinstance(seen[0], Event)

    def test_a_handler_taking_payload_keys(self, bus):
        """It should not have to unpack the event itself."""
        seen = []

        def handler(order_id, total):
            seen.append((order_id, total))

        bus.subscribe("e", handler)
        bus.publish("e", order_id=7, total=100)
        assert seen == [(7, 100)]

    def test_a_handler_taking_both(self, bus):
        seen = []

        def handler(order_id, event):
            seen.append((order_id, event.name))

        bus.subscribe("e", handler)
        bus.publish("e", order_id=7)
        assert seen == [(7, "e")]

    def test_a_handler_taking_nothing(self, bus):
        ran = []
        bus.subscribe("e", lambda: ran.append(1))
        bus.publish("e", x=1)
        assert ran == [1]

    def test_a_handler_taking_kwargs_gets_everything(self, bus):
        seen = {}

        def handler(**everything):
            seen.update(everything)

        bus.subscribe("e", handler)
        bus.publish("e", x=1)
        assert seen["x"] == 1
        assert seen["event"].name == "e"

    def test_a_default_covers_a_missing_key(self, bus):
        seen = []

        def handler(order_id, note="none"):
            seen.append((order_id, note))

        bus.subscribe("e", handler)
        bus.publish("e", order_id=1)
        assert seen == [(1, "none")]

    def test_a_missing_required_key_says_what_is_there(self, bus):
        def handler(order_id):
            pass

        bus.subscribe("e", handler)
        failure = bus.publish("e", other=1).failures[0]
        assert "needs order_id" in str(failure)
        assert "it has: other" in str(failure)

    def test_a_handler_naming_nothing_available_says_so(self, bus):
        def handler(whatever):
            pass

        bus.subscribe("e", handler)
        assert "it has: nothing" in str(bus.publish("e").failures[0])

    def test_returned_values_are_collected(self, bus):
        """For the request/response shape people inevitably want."""
        bus.subscribe("e", lambda event: "yes", name="one")
        bus.subscribe("e", lambda event: None, name="two")
        results = bus.publish("e").results
        assert results == {"one": "yes"}


class TestConditions:
    def test_a_condition_filters(self, bus):
        seen = []
        bus.subscribe(
            "order.*",
            lambda event: seen.append(event["total"]),
            when=lambda event: event.get("total", 0) > 100,
        )
        bus.publish("order.created", total=500)
        bus.publish("order.created", total=5)
        assert seen == [500]

    def test_a_filtered_handler_is_not_counted_as_delivered(self, bus):
        bus.subscribe("e", print, when=lambda event: False)
        assert bus.publish("e").count == 0


class TestOnce:
    def test_a_once_handler_runs_once(self, bus):
        ran = []
        bus.subscribe("e", lambda event: ran.append(1), once=True)
        bus.publish("e")
        bus.publish("e")
        assert ran == [1]

    def test_a_once_handler_is_marked_before_dispatch(self, bus):
        """So a cascade reaching the same subscription does not call it
        twice."""
        ran = []

        @bus.on("e", once=True)
        def handler(event):
            ran.append(1)
            bus.emit(event, "e")

        bus.publish("e")
        assert ran == [1]

    def test_other_handlers_still_run_after(self, bus):
        ran = []
        bus.subscribe("e", lambda event: ran.append("once"), once=True)
        bus.subscribe("e", lambda event: ran.append("always"))
        bus.publish("e")
        bus.publish("e")
        assert ran == ["once", "always", "always"]


class TestCascades:
    def test_a_handler_can_publish(self, bus):
        seen = []

        @bus.on("first")
        def handler(event):
            bus.emit(event, "second", x=1)

        bus.subscribe("second", lambda x: seen.append(x))
        bus.publish("first")
        assert seen == [1]

    def test_the_cascade_is_reported(self, bus):
        @bus.on("first")
        def handler(event):
            bus.emit(event, "second")

        delivery = bus.publish("first")
        assert [event.name for event in delivery.cascaded] == ["second"]

    def test_the_chain_is_kept(self, bus):
        chains = []

        @bus.on("first")
        def one(event):
            bus.emit(event, "second")

        bus.subscribe("second", lambda event: chains.append(event.chain()))
        bus.publish("first")
        assert chains == [["first", "second"]]

    def test_depth_increases_down_the_chain(self, bus):
        depths = []

        @bus.on("first")
        def one(event):
            bus.emit(event, "second")

        @bus.on("second")
        def two(event):
            depths.append(event.depth)
            bus.emit(event, "third")

        bus.subscribe("third", lambda event: depths.append(event.depth))
        bus.publish("first")
        assert depths == [1, 2]

    def test_an_endless_cascade_is_stopped(self, bus):
        """A handler publishing what it handles is the easy way to write an
        infinite loop."""
        @bus.on("loop")
        def handler(event):
            bus.emit(event, "loop")

        delivery = bus.publish("loop")
        assert delivery.failures
        assert "cascade" in str(delivery.failures[0]).lower()

    def test_the_depth_error_names_the_chain(self):
        bus = Bus(max_depth=3)

        @bus.on("a")
        def one(event):
            bus.emit(event, "b")

        @bus.on("b")
        def two(event):
            bus.emit(event, "a")

        failure = bus.publish("a").failures[0]
        assert "a -> b" in str(failure.error)

    def test_a_failure_deep_in_a_cascade_reaches_the_publisher(self, bus):
        """The bug this found: the caller was told ok while a handler blew up
        two levels down, because the nested Delivery holding the failure is a
        return value the publishing handler discards."""
        @bus.on("a")
        def one(event):
            bus.emit(event, "b")

        @bus.on("b")
        def two(event):
            raise RuntimeError("deep failure")

        delivery = bus.publish("a")
        assert not delivery.ok
        assert "two raised on b" in str(delivery.failures[0])

    def test_a_failure_two_levels_down_still_reaches_it(self, bus):
        @bus.on("a")
        def one(event):
            bus.emit(event, "b")

        @bus.on("b")
        def two(event):
            bus.emit(event, "c")

        @bus.on("c")
        def three(event):
            raise RuntimeError("deepest")

        assert "three raised on c" in str(bus.publish("a").failures[0])

    def test_a_deep_failure_does_not_stop_the_shallow_handlers(self, bus):
        ran = []

        @bus.on("a", priority=-1)
        def one(event):
            bus.emit(event, "b")

        bus.subscribe("a", lambda event: ran.append("sibling"))
        bus.subscribe("b", lambda event: 1 / 0)

        delivery = bus.publish("a")
        assert ran == ["sibling"]
        assert len(delivery.failures) == 1

    def test_a_bounded_cascade_completes(self, bus):
        reached = []

        @bus.on("a")
        def one(event):
            bus.emit(event, "b")

        @bus.on("b")
        def two(event):
            bus.emit(event, "c")

        bus.subscribe("c", lambda event: reached.append(event.name))
        assert bus.publish("a").ok
        assert reached == ["c"]

    def test_a_zero_max_depth_is_refused(self):
        with pytest.raises(BusError, match="at least 1"):
            Bus(max_depth=0)


class TestStrict:
    def test_an_unheard_event_is_fine_by_default(self, bus):
        """Publishers should not know who listens."""
        assert bus.publish("nobody.listens").ok

    def test_strict_mode_refuses_it(self):
        """In a test suite it catches the renamed event nobody updated."""
        bus = Bus(strict=True)
        with pytest.raises(BusError, match="nothing subscribes to"):
            bus.publish("nobody.listens")

    def test_strict_mode_allows_a_heard_event(self):
        bus = Bus(strict=True)
        bus.subscribe("a", lambda event: None)
        assert bus.publish("a").ok


class TestHistory:
    def test_nothing_is_kept_by_default(self, bus):
        """A bus that remembers everything is a memory leak with a nice name."""
        bus.publish("a")
        assert bus.past == ()

    def test_history_is_bounded(self):
        bus = Bus(history=3)
        for index in range(10):
            bus.publish(f"e{index}")
        assert [event.name for event in bus.past] == ["e7", "e8", "e9"]

    def test_a_negative_history_is_refused(self):
        with pytest.raises(BusError, match="cannot be negative"):
            Bus(history=-1)

    def test_events_carry_the_clock(self):
        clock = Clock()
        bus = Bus(clock=clock, history=5)
        bus.publish("a")
        clock.advance(10)
        bus.publish("b")
        assert [event.at for event in bus.past] == [0.0, 10.0]


class TestPublishing:
    def test_a_prepared_event_can_be_published(self, bus):
        seen = []
        bus.subscribe("a", lambda event: seen.append(event.payload))
        bus.publish(Event("a", {"x": 1}))
        assert seen == [{"x": 1}]

    def test_a_payload_and_an_event_together_are_refused(self, bus):
        with pytest.raises(BusError, match="not both"):
            bus.publish(Event("a"), {"x": 1})

    def test_keywords_and_a_mapping_merge(self, bus):
        seen = []
        bus.subscribe("a", lambda event: seen.append(event.payload))
        bus.publish("a", {"x": 1}, y=2)
        assert seen == [{"x": 1, "y": 2}]

    def test_an_invalid_name_is_refused(self, bus):
        with pytest.raises(BusError, match="not a valid event name"):
            bus.publish("not a name")

    def test_the_delivery_describes_itself(self, bus):
        bus.subscribe("e", lambda event: None, name="good")
        bus.subscribe("e", lambda event: 1 / 0, name="bad")
        text = bus.publish("e").describe()
        assert "1 delivered, 1 failed" in text
        assert "ok      good" in text
        assert "FAILED  bad" in text


class TestConcurrency:
    def test_publishing_from_many_threads_delivers_everything(self):
        bus = Bus()
        seen = []
        lock = threading.Lock()

        def handler(event):
            with lock:
                seen.append(event["n"])

        bus.subscribe("e", handler)
        barrier = threading.Barrier(8)

        def worker(offset):
            barrier.wait()
            for index in range(50):
                bus.publish("e", n=offset * 100 + index)

        threads = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert len(seen) == 400
        assert len(set(seen)) == 400

    def test_subscribing_while_publishing_is_safe(self):
        bus = Bus()
        stop = threading.Event()

        def publisher():
            while not stop.is_set():
                bus.publish("e")

        def subscriber():
            for _ in range(200):
                bus.subscribe("e", lambda event: None)

        threads = [threading.Thread(target=publisher), threading.Thread(target=subscriber)]
        threads[0].start()
        threads[1].start()
        threads[1].join()
        stop.set()
        threads[0].join()
        assert len(bus.subscriptions) == 200

    def test_a_once_handler_fires_once_under_contention(self):
        """Two threads publishing must not both get past the once flag."""
        bus = Bus()
        ran = []
        lock = threading.Lock()

        def handler(event):
            with lock:
                ran.append(1)

        bus.subscribe("e", handler, once=True)
        barrier = threading.Barrier(16)

        def worker():
            barrier.wait()
            bus.publish("e")

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert ran == [1]
