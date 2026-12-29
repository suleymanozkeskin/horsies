# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-09: the attempt of a killed worker ends within the death span and a few beat intervals."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads, wait_for_end
from tests.e2e.scenarios.helpers_i import (
    DEATH_SPAN_OF_PROFILE,
    DEATH_WATCH_BOUND,
    SETTLE_SPAN_OF_PROFILE,
    is_lost_with_worker,
)
from tests.e2e.scenarios.mix import send_task, wait_body_starts
from tests.e2e.scenarios.programs.gated import Label
from tests.e2e.scenarios.programs.recovery_bound import BOUND_STAGE, program

LABEL: Final = 'T'
MACHINE_SLACK: Final = timedelta(seconds=3)
"""The catalog entry's slack above the death span and three beat intervals: the time that the end of the attempt needs
on a loaded machine after the death watch declared the worker dead."""
END_AFTER_KILL_BOUND: Final = DEATH_WATCH_BOUND + MACHINE_SLACK
"""The end of the attempt comes at most this long after the kill (the catalog entry: death span + 3 beat intervals +
3 s; the death span of the profile is 10 s)."""


async def beat_of(app: perennial.AsyncPerennial, worker: perennial.WorkerId) -> datetime:
    health = await app.ops.health()
    # guarantee: B23
    # guarantee: L17
    assert isinstance(health, perennial.Found), health
    for facts in health.value.workers:
        if isinstance(facts, perennial.WorkerFacts) and facts.id == worker:
            return facts.last_beat_at
    raise AssertionError(f'worker {worker} is not in the health read')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_09_the_attempt_of_a_killed_worker_ends_within_the_death_span_and_a_few_beats(
    scenario: Scenario,
) -> None:
    prog = program()
    locator = 'tests.e2e.scenarios.programs.recovery_bound:app'
    first = scenario.workers.start(locator, name='w1')
    second = scenario.workers.start(locator, name='w2')
    async with open_app(prog.definitions, scenario.url) as app:
        ids = {first.pid: await live_worker_id(app, first.pid), second.pid: await live_worker_id(app, second.pid)}
        run = await send_task(app, prog.hold, Label(label=LABEL))
        await wait_body_starts(scenario.url, BOUND_STAGE, LABEL, 1)
        attempts = await inv.attempts(app, run)
        # guarantee: L2
        assert len(attempts) == 1 and isinstance(attempts[0], perennial.AttemptOpen), attempts
        owner = next(w for w in (first, second) if ids[w.pid] == attempts[0].worker)
        survivor = second if owner is first else first
        owner_id = ids[owner.pid]

        # The kill: the last beat that the owner made before it is read just before; the time of the kill is taken
        # before the signal, so the measured time is not shorter than the real one.
        last_beat = await beat_of(app, owner_id)
        killed_at = datetime.now(UTC)
        owner.kill_tree()
        end = await wait_for_end(app, run, bound=END_AFTER_KILL_BOUND + STEP_BOUND)

        assert is_lost_with_worker(end), end
        facts = await inv.attempts(app, run)
        assert len(facts) == 1 and isinstance(facts[0], perennial.AttemptEnded), facts
        ended_at = facts[0].end.ended_at
        after_last_beat = ended_at - last_beat
        after_kill = ended_at - killed_at
        print(f'FLT-09: ended {after_last_beat} after the last beat, {after_kill} after the kill')
        # No earlier than the death span and the settle span after the last beat; within both, a few beat intervals and
        # the slack.
        both_spans = DEATH_SPAN_OF_PROFILE + SETTLE_SPAN_OF_PROFILE
        assert after_last_beat >= both_spans, (
            f'the attempt ended {after_last_beat} after the last beat, before the death and settle spans {both_spans}'
        )
        assert after_kill <= END_AFTER_KILL_BOUND, (
            f'the attempt ended {after_kill} after the kill, above the bound {END_AFTER_KILL_BOUND}'
        )

        # crash_traceable: the end names the killed worker and the recovery.
        assert isinstance(facts[0].end, perennial.AttemptEndedByEngine), facts[0]
        assert facts[0].end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER and facts[0].end.ended_by is perennial.EndedBy.RECOVERY
        assert facts[0].worker == owner_id, facts[0]
        assert survivor.alive()
        inv.check_effects_once(scenario.url, {})
        inv.check_body_starts(scenario.url, {(BOUND_STAGE, LABEL): 1})
        await inv.check_no_stuck_run(app)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])
