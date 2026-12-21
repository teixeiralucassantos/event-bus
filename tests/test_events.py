"""Event names, pattern matching and subscriptions."""

import pytest

from event_bus import BusError, Event, Subscription, matches, valid_name


class TestNames:
    @pytest.mark.parametrize(
        "name", ["order", "order.created", "order.item.added", "a-b.c_d", "v2.x"]
    )
    def test_valid_names(self, name):
        assert valid_name(name)

    @pytest.mark.parametrize(
        "name", ["", ".", "order.", ".order", "order..created", "order created",
                 "order/created", "order.*", "order.**"]
    )
    def test_invalid_names(self, name):
        assert not valid_name(name)

    def test_a_wildcard_is_not_a_valid_event_name(self):
        """An event whose name contains a wildcard would match patterns its
        publisher never meant it to."""
        with pytest.raises(BusError, match="may not contain a wildcard"):
            Event("order.*")

    def test_a_non_string_is_not_a_name(self):
        assert not valid_name(None)
        assert not valid_name(7)


class TestPatterns:
    @pytest.mark.parametrize(
        "pattern", ["order", "order.*", "order.**", "*.created", "*.*", "**"]
    )
    def test_valid_patterns(self, pattern):
        assert valid_name(pattern, pattern=True)

    @pytest.mark.parametrize("pattern", ["a.**.b", "**.a", "", "a..b", "a.*b"])
    def test_invalid_patterns(self, pattern):
        """'a.**.b' would need backtracking, and the point of this grammar is
        that a reader can see what matches."""
        assert not valid_name(pattern, pattern=True)

    def test_an_exact_pattern(self):
        assert matches("order.created", "order.created")
        assert not matches("order.created", "order.shipped")

    def test_one_segment_wildcard(self):
        assert matches("order.*", "order.created")
        assert not matches("order.*", "order")
        assert not matches("order.*", "order.item.added")

    def test_the_distinction_between_the_wildcards(self):
        """The whole reason for having two."""
        assert not matches("order.*", "order.item.added")
        assert matches("order.**", "order.item.added")

    def test_multi_segment_wildcard_needs_at_least_one(self):
        assert matches("order.**", "order.created")
        assert not matches("order.**", "order")

    def test_a_wildcard_in_the_middle(self):
        assert matches("order.*.added", "order.item.added")
        assert not matches("order.*.added", "order.item.removed")

    def test_a_leading_wildcard(self):
        assert matches("*.created", "order.created")
        assert matches("*.created", "user.created")
        assert not matches("*.created", "order.item.created")

    def test_bare_double_wildcard_matches_everything(self):
        for name in ("a", "a.b", "a.b.c"):
            assert matches("**", name)

    def test_a_longer_name_does_not_match_a_shorter_pattern(self):
        assert not matches("order", "order.created")

    def test_a_shorter_name_does_not_match_a_longer_pattern(self):
        assert not matches("order.item.added", "order.item")


class TestEvent:
    def test_payload_access(self):
        event = Event("order.created", {"id": 7})
        assert event["id"] == 7
        assert event.get("nope", "d") == "d"
        assert "id" in event and "nope" not in event

    def test_a_missing_key_raises(self):
        with pytest.raises(KeyError):
            Event("a")["nope"]

    def test_an_empty_payload_is_allowed(self):
        assert Event("a").payload == {}

    def test_segments(self):
        assert Event("order.item.added").segments == ["order", "item", "added"]

    def test_the_chain_of_causes(self):
        """Without it, 'why did this run' has to be reconstructed from logs."""
        first = Event("a")
        second = Event("b", caused_by=first)
        third = Event("c", caused_by=second)
        assert third.chain() == ["a", "b", "c"]

    def test_an_uncaused_event_has_a_chain_of_one(self):
        assert Event("a").chain() == ["a"]

    def test_describe_names_the_payload_and_the_cause(self):
        event = Event("b", {"x": 1}, caused_by=Event("a"))
        text = event.describe()
        assert "b [x]" in text and "caused by a" in text

    def test_describe_says_when_there_is_no_payload(self):
        assert "no payload" in Event("a").describe()

    def test_events_are_frozen(self):
        with pytest.raises(Exception):
            Event("a").name = "b"


class TestSubscription:
    def test_it_takes_its_name_from_the_handler(self):
        def handler(event):
            pass

        assert Subscription("a", handler).name == "handler"

    def test_an_explicit_name_wins(self):
        assert Subscription("a", print, name="printer").name == "printer"

    def test_a_non_callable_is_refused(self):
        with pytest.raises(BusError, match="must be callable"):
            Subscription("a", "not a function")

    def test_an_invalid_pattern_is_refused(self):
        with pytest.raises(BusError, match="is not a valid pattern"):
            Subscription("a.**.b", print)

    def test_wants_checks_the_pattern(self):
        subscription = Subscription("order.*", print)
        assert subscription.wants(Event("order.created"))
        assert not subscription.wants(Event("user.created"))

    def test_wants_checks_the_condition(self):
        subscription = Subscription(
            "order.*", print, when=lambda event: event.get("total", 0) > 100
        )
        assert subscription.wants(Event("order.created", {"total": 500}))
        assert not subscription.wants(Event("order.created", {"total": 5}))

    def test_a_spent_subscription_wants_nothing(self):
        subscription = Subscription("a", print, once=True)
        subscription.spent = True
        assert not subscription.wants(Event("a"))

    def test_describe_lists_the_flags(self):
        subscription = Subscription(
            "a", print, priority=5, critical=True, once=True,
            when=lambda e: True, name="h",
        )
        text = subscription.describe()
        for flag in ("priority 5", "critical", "once", "conditional"):
            assert flag in text
