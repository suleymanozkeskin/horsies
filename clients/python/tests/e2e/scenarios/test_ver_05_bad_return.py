"""Scenario VER-05: a build returns something that a workflow run cannot end with. The run is quarantined with the reason of
the fault and keeps its recorded step; a corrected build and an unblock complete it, and the step does not run again."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id
from tests.e2e.scenarios.helpers_h import wait_quarantined
from tests.e2e.scenarios.programs.bad_return import PRICE, RETURN_VARIABLE, BadReturn, Item, Quote, program
from tests.e2e.scenarios.programs.common import Mode

END_BOUND: Final = timedelta(seconds=60)
REASONS: Final = {
    BadReturn.NOT_FINITE: perennial.QuarantineReason.RETURN_VALUE_NOT_STORABLE,
    BadReturn.ANOTHER_TYPE: perennial.QuarantineReason.RETURN_TYPE_MISMATCH,
    BadReturn.NO_RESULT: perennial.QuarantineReason.RETURN_NOT_A_TASK_RESULT,
    BadReturn.CHANGED_WHEN_MADE: perennial.QuarantineReason.RESULT_DOES_NOT_READ_BACK,
}


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('returned', list(BadReturn))
@pytest.mark.parametrize('mode', [Mode.ISOLATED, Mode.SHARED_ASYNC])
async def test_ver_05_a_corrected_build_and_an_unblock_complete_a_run_whose_build_returned_a_bad_value(
    scenario: Scenario, mode: Mode, returned: BadReturn
) -> None:
    locator = f'tests.e2e.scenarios.programs.bad_return:app_{mode.value}'
    prog = program(mode)
    async with open_app(prog.definitions, scenario.url) as app:
        defect = scenario.workers.start(locator, name='defect', env={RETURN_VARIABLE: returned.value})
        await live_worker_id(app, defect.pid)
        started = await when_range_open(lambda: app.start(prog.quote, Item(sku=returned.value)))
        assert isinstance(started, perennial.Started), started
        run = started.run
        held = await wait_quarantined(app, run, what=f'the run that returned {returned.value}')
        assert held.reason is REASONS[returned], held
        assert len(await inv.steps(app, run)) == 1, held

        defect.terminate()
        corrected = scenario.workers.start(locator, name='corrected')
        await live_worker_id(app, corrected.pid)
        unblocked = await app.unblock(run, quarantine=held.id, reason='the build returns the price')
        assert isinstance(unblocked, perennial.Applied), unblocked
        assert await app.wait(run, max_wait=END_BOUND) == perennial.Completed(Quote(PRICE))
        assert len(ledger.body_starts(scenario.url, 'ver05_price')) == 1, 'the recorded step ran again'
        await inv.check_no_stuck_run(app)
