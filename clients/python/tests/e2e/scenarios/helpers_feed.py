"""Read the event feed of a scenario from a position that was registered before the events happen."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import perennial

FEED_WAIT: Final = timedelta(milliseconds=500)
"""How long one read waits for an event; the sequencer moves events every 100 ms."""
FEED_READER_LAG: Final = timedelta(minutes=10)
"""The `max_lag` of the reader: far above any scenario that reads it."""


async def watch_feed(app: perennial.AsyncPerennial, name: str) -> perennial.FeedPosition:
    """Register the reader `name` at the end of the feed; gives its position. The schema must be there: call it after the
    first worker of the scenario is live."""
    registered = await app.feed.register(name, start=perennial.FeedStart.NOW, max_lag=FEED_READER_LAG)
    assert isinstance(registered, perennial.ReaderRegistered), registered
    return registered.position


async def feed_since(app: perennial.AsyncPerennial, name: str, after: perennial.FeedPosition) -> list[perennial.FeedEvent]:
    """Every event after `after`, window by window, until one read answers empty."""
    events: list[perennial.FeedEvent] = []
    while True:
        window = await app.feed.acknowledge_and_read(name, acknowledge_to=after, max_wait=FEED_WAIT)
        if isinstance(window, perennial.FeedEmpty):
            return events
        assert isinstance(window, perennial.FeedWindow), window
        events.extend(event.event for event in window.events)
        after = window.last_position
