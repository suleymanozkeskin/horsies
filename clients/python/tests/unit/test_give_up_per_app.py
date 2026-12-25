"""`app.with_give_up_after`: the bound goes into the metadata of each app call, and a bound the core cannot hold is a
defect."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any, cast

import pytest

import horsies
from horsies import _core
from horsies._give_up import bounded_client, give_up_micros, unbounded_client


class _Recorder:
    def __init__(self) -> None:
        self.metas: list[bytes] = []

    def run_wire_blocking(self, meta: bytes, values: bytes, host_loop_running: bool) -> tuple[bool, bytes, bytes]:
        _ = values, host_loop_running
        self.metas.append(meta)
        return True, b'', b''

    def close_blocking(self) -> str:
        return 'closed'


def _as_client(recorder: _Recorder) -> _core.CoreClient:
    # SAFETY: the tests call only the methods that the recorder has.
    return cast('_core.CoreClient', recorder)


def test_the_bound_is_added_to_the_metadata_of_a_call() -> None:
    recorder = _Recorder()
    bounded = bounded_client(_as_client(recorder), timedelta(seconds=2))
    _ = bounded.run_wire_blocking(b'{"op":"x","args":{}}', b'', False)
    assert json.loads(recorder.metas[0]) == {'op': 'x', 'args': {}, 'give_up_after': 2_000_000}


def test_the_last_bound_replaces_the_first_and_other_methods_are_the_client() -> None:
    recorder = _Recorder()
    client = _as_client(recorder)
    twice = bounded_client(bounded_client(client, timedelta(seconds=2)), timedelta(0))
    _ = twice.run_wire_blocking(b'{"op":"x","args":{}}', b'', False)
    assert recorder.metas[0] == b'{"op":"x","args":{},"give_up_after":0}'
    assert unbounded_client(twice) is client
    assert cast('Any', twice).close_blocking() == 'closed'


@pytest.mark.parametrize('bound', [timedelta(microseconds=-1), timedelta.max])
def test_a_bound_the_core_cannot_hold_is_a_defect(bound: timedelta) -> None:
    with pytest.raises(horsies.HorsiesDefect):
        _ = give_up_micros(bound)
