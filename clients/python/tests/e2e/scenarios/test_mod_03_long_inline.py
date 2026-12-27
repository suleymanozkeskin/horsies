# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-03: the wake-up time limit stops an inline step, and the run goes on."""

from __future__ import annotations

from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads, wait_for_end
from tests.e2e.scenarios.helpers_j import DEATH_BOUND
from tests.e2e.scenarios.mix import start_run
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.long_inline import LongIn, LongReport, Napped, nap_key, program

KEY: Final = 'run-1'
MODES: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
ENDINGS_THAT_ARE_NOT_LOSSES: Final = frozenset({
    perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.RE_ARMED, perennial.WakeUpEndCode.YIELDED,
    perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED,
})


def expected_wake_up_end(mode: Mode) -> perennial.WakeUpEndCode:
    """The specification (catalog MOD-03): alone in its own child the wake-up ends TIME_LIMIT_ALONE_IN_OWN_CODE; on a
    shared seat it ends TIME_LIMIT_ON_SHARED_SEAT."""
    match mode:
        case Mode.ISOLATED:
            return perennial.WakeUpEndCode.TIME_LIMIT_ALONE_IN_OWN_CODE
        case Mode.SHARED_ASYNC:
            return perennial.WakeUpEndCode.TIME_LIMIT_ON_SHARED_SEAT
        case Mode.SHARED_THREAD:
            raise ValueError('MOD-03 has no thread case')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_mod_03_the_wake_up_time_limit_stops_an_inline_step_and_the_body_handles_it(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.long_inline:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root = await start_run(app, prog.long_inline, LongIn(key=KEY))
        end = await wait_for_end(app, root, bound=DEATH_BOUND)
        expected = LongReport(
            key=KEY, warm=Napped(key=KEY, label='warm'),
            long_nap_code=perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT.value,
        )
        # guarantee: D68p
        assert end == perennial.Completed(expected), end

        # outcome_everywhere
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])
        inline_steps = [s for s in await inv.steps(app, root) if s.kind is perennial.StepKind.INLINE_TASK]
        # guarantee: D06p
        assert len(inline_steps) == 2, inline_steps
        long_step = await app.step(root, inline_steps[1].number, prog.nap)
        assert isinstance(long_step, perennial.Found), long_step
        long_outcome = long_step.value.outcome
        assert isinstance(long_outcome, perennial.NotCompleted) and isinstance(
            long_outcome.reason, perennial.BuiltInFailure
        ), long_outcome
        assert long_outcome.reason.code is perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT, long_outcome
        # effects_once, bodies_bounded: the long nap started once, never ended, applied nothing; no nap ran twice.
        inv.check_effects_once(scenario.url, {'nap': {nap_key(KEY, 'warm')}})
        inv.check_body_starts(scenario.url, {('nap', nap_key(KEY, 'warm')): 1, ('nap', nap_key(KEY, 'long')): 1})
        # crash_traceable: the wake-up that the limit ended names the code that the mode gives it, once.
        events = await inv.history(app, root)
        hurt = [e.ended_how for e in inv.events_of(events, perennial.WakeUpEndedEvent) if e.ended_how not in ENDINGS_THAT_ARE_NOT_LOSSES]
        assert hurt == [expected_wake_up_end(mode)], f'wake-up ends caused by the limit: {hurt}'
        await inv.check_no_stuck_run(app)
