# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-07: the database gives no answer to the end write of an inline step up to the end of the wake-up. Nobody is blamed, and
the step runs again."""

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
from tests.e2e.scenarios.programs.silent_end_write import CONTROL_PORT_VARIABLE, Answered, SilenceIn, program
from tests.e2e.scenarios.silent_proxy import silent_proxy_for

KEY: Final = 'run-1'
MODES: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
BLAMING_ENDS: Final = frozenset({
    perennial.WakeUpEndCode.STUCK_CHILD_KILLED,
    perennial.WakeUpEndCode.TIME_LIMIT_ALONE_IN_OWN_CODE,
    perennial.WakeUpEndCode.CRASHED_ALONE_IN_FRESH_CHILD_PROCESS,
})


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_mod_07_an_end_write_on_a_dead_connection_blames_nobody_and_the_step_runs_again(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    with silent_proxy_for(scenario.url) as (proxy, proxied_url):
        worker = scenario.workers.start(
            f'tests.e2e.scenarios.programs.silent_end_write:app_{mode.value}', name='w1',
            env={'DATABASE_URL': proxied_url, CONTROL_PORT_VARIABLE: str(proxy.control_port)},
        )
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            root = await start_run(app, prog.write_in_silence, SilenceIn(key=KEY))
            end = await wait_for_end(app, root, bound=DEATH_BOUND)

            assert proxy.silenced >= 1, 'no connection of the child process went silent: the fault did not fire'
            assert end == perennial.Completed(Answered(key=KEY, attempt=2)), end
            await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
            await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])
            inv.check_body_starts(scenario.url, {('answer', KEY): 2})
            events = await inv.history(app, root)
            ends = [event.ended_how for event in inv.events_of(events, perennial.WakeUpEndedEvent)]
            assert ends.count(perennial.WakeUpEndCode.TIME_LIMIT_IN_DATABASE_CALL) == 1, ends
            assert not BLAMING_ENDS.intersection(ends), ends
            await inv.check_no_stuck_run(app)
        assert worker.terminate() == 0
