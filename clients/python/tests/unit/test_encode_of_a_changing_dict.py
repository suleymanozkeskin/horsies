"""A dict whose size changes while the typed encode walks it: the encode runs Python code for some values (the
`utcoffset` of a `tzinfo`), and that code can add a key. The encode then writes the pairs that the dict had when it
began, and never raises the `PanicException` of the native module."""

from __future__ import annotations

import datetime

from perennial._outcomes import Ok
from perennial.core.codec_plan import encode_typed_bytes


class _ZoneThatAddsAKey(datetime.tzinfo):
    """A UTC zone whose `utcoffset` adds one key to `target`, the dict that holds the times of this zone."""

    def __init__(self, target: dict[str, datetime.datetime]) -> None:
        super().__init__()
        self._target = target

    def utcoffset(self, dt: datetime.datetime | None) -> datetime.timedelta:
        _ = dt
        self._target[f'added_{len(self._target)}'] = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
        return datetime.timedelta(0)

    def dst(self, dt: datetime.datetime | None) -> datetime.timedelta:
        _ = dt
        return datetime.timedelta(0)

    def tzname(self, dt: datetime.datetime | None) -> str:
        _ = dt
        return 'UTC'


def test_a_dict_that_grows_during_its_encode_is_written_as_it_was_when_the_encode_began() -> None:
    times: dict[str, datetime.datetime] = {}
    zone = _ZoneThatAddsAKey(times)
    times['a'] = datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=zone)
    times['b'] = datetime.datetime(2026, 2, 3, 4, 5, 6, tzinfo=zone)
    encoded = encode_typed_bytes(times, dict[str, datetime.datetime])
    assert isinstance(encoded, Ok), encoded
    assert encoded.value.startswith(b'{"a":"2026-01-02T03:04:05'), encoded.value
    assert b'"b":"2026-02-03T04:05:06' in encoded.value, encoded.value
    assert b'added_' not in encoded.value, encoded.value
