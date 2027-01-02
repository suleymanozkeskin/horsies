"""The observers of a long run: each reads the end of a run that a call accepted, with no wait, and records what it saw.

An observer reads through the direct URL, not through a fault proxy: it watches the runs and is not under test. Its
sighting of an end is the same record that the end reads of the history give (`history.recorder.wait_raw`), so
`one_end_per_run` can compare the two.
"""

from __future__ import annotations

import asyncio
import random
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.history.form import RunSeenEnded, RunSeenMissing, RunSeenOpen, SightingFailed, Source
from tests.e2e.history.long_run import bounds
from tests.e2e.history.long_run.callers import Shared, reason_code
from tests.e2e.history.long_run.recorder import HistoryWriter, now_ns
from tests.e2e.history.recorder import wait_raw

NO_WAIT: Final = timedelta(0)

ABSENCES: Final[tuple[type[perennial.Reason], ...]] = (
    perennial.RunNotFound, perennial.RunNotFoundMayStillCommit, perennial.RunDroppedByRetention,
    perennial.RunDroppedOutsideRetention,
)
"""The reasons of a read that say the run is not in the database."""


async def sight(app: perennial.AsyncPerennial, writer: HistoryWriter, op_id: int, observer: int, run: perennial.AnyRunRef) -> None:
    """One sighting of `run`, written as the record of what the read answered, with the time the read began and the time
    it answered: two reads of two observers can overlap, and a read saw the run at some moment between its two times."""
    started = now_ns()
    outcome = await app.wait(run, max_wait=NO_WAIT)
    run_id = run.id.to_text()
    match outcome:
        case perennial.StillOpen():
            writer.answer(Source.LONG_RUN_SIGHTINGS, RunSeenOpen(op_id, observer, run_id, started, now_ns()))
        case perennial.NotRead(reason=reason) if isinstance(reason, ABSENCES):
            detail = RunSeenMissing(op_id, observer, run_id, reason_code(reason), started, now_ns())
            writer.answer(Source.LONG_RUN_SIGHTINGS, detail)
        case perennial.NotRead(reason=reason):
            writer.answer(Source.LONG_RUN_SIGHTINGS, SightingFailed(op_id, observer, run_id, reason_code(reason), started, now_ns()))
        case _:
            raw = wait_raw(outcome)
            end, outcome_class, code = raw['end'], raw['outcome_class'], raw['reason_code']
            assert isinstance(end, str) and isinstance(outcome_class, str) and (code is None or isinstance(code, str)), raw
            detail = RunSeenEnded(op_id, observer, run_id, end, outcome_class, code, started, now_ns())
            writer.answer(Source.LONG_RUN_SIGHTINGS, detail)


async def observe(
    app: perennial.AsyncPerennial, writer: HistoryWriter, shared: Shared, observer: int, seed: int, stop_at_ns: int,
) -> int:
    """Sights accepted runs until the faulted phase ends; gives the number of sightings."""
    rng = random.Random(f'{seed}-observer-{observer}')
    sightings = 0
    while now_ns() < stop_at_ns:
        if shared.accepted:
            await sight(app, writer, shared.op_id(), observer, rng.choice(shared.accepted))
            sightings += 1
        await asyncio.sleep(bounds.OBSERVER_PAUSE.total_seconds())
    return sightings
