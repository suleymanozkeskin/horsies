"""The IANA name of a schedule time zone, the only form that the core reads."""

from __future__ import annotations

from zoneinfo import ZoneInfo


# SAFETY: `zone` is the time zone that the caller gave, of any type for an untyped caller; a value that is no `ZoneInfo` has no IANA name.
def zone_key_of(zone: object) -> str | None:
    """The IANA name of `zone` (`'Europe/Berlin'`). `None` for a value that has none: a `datetime.timezone` such as
    `datetime.UTC`, a zone read from a file, or a value that is no time zone. Pure."""
    match zone:
        case ZoneInfo(key=str() as key):
            return key
        case _:
            return None
