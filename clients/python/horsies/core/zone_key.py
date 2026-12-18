"""The IANA name of a schedule time zone, the only form that the core reads."""

from __future__ import annotations

from zoneinfo import ZoneInfo


def zone_key_of(zone: object) -> str | None:
    """The IANA name of `zone` (`'Europe/Berlin'`). `None` for a value that has none: a `datetime.timezone` such as
    `datetime.UTC`, a zone read from a file, or a value that is no time zone. Pure."""
    match zone:
        case ZoneInfo(key=str() as key):
            return key
        case _:
            return None
