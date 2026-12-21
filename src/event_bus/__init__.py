"""In-process event bus: typed subscriptions, ordered delivery and isolated failures."""

from .bus import MAX_DEPTH, Bus, Delivery, Failure
from .events import BusError, Event, Subscription, matches, valid_name

__version__ = "0.1.0"

__all__ = [
    "Bus",
    "BusError",
    "Delivery",
    "Event",
    "Failure",
    "MAX_DEPTH",
    "Subscription",
    "matches",
    "valid_name",
]
