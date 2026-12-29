# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-05 (limits): the limit key of a whole-value graph node comes from the real upstream value.

A graph node whose whole input is `resolve.value()` has no key at the build. The core reads the key from the value that
`resolve` ended with: two graph runs whose accounts have the same tenant share the one place of that tenant (the second
node waits and takes the place when the first ends); a run whose account has another tenant holds a place of its own;
`limits.list_runs` finds the node runs under the tenant text, and no run under the account text.
"""

from __future__ import annotations

from typing import Final, Literal

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND, describe_run, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs.whole_key import TENANT_NAME, AccountIn, WorkIn, Worked, program, work_gate

TENANT: Final = 'acme'
OTHER_TENANT: Final = 'globex'
EAST: Final = AccountIn(account='acme-east', ref='east')
WEST: Final = AccountIn(account='acme-west', ref='west')
HEADQUARTERS: Final = AccountIn(account='globex-hq', ref='hq')


async def runs_at(
    app: perennial.AsyncPerennial,
    role: Literal[perennial.LimitPlace.HOLDS_PLACE, perennial.LimitPlace.WAITS_FOR_PLACE],
    key: str,
) -> list[str]:
    """The ids of the runs that hold or wait for a place of the key `key`, in list order, as text."""
    found = await app.limits.list_runs(TENANT_NAME, role=role, key=key, page_size=inv.PAGE_SIZE)
    # guarantee: R08p
    assert isinstance(found, perennial.Found), found
    return [str(item.run_id) for item in found.value.items]


async def wait_began(url: str, ref: str, what: str) -> None:
    async def read() -> bool | None:
        return True if any(start.key == ref for start in ledger.body_starts(url, 'work')) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


def begun(url: str) -> set[str]:
    return {start.key for start in ledger.body_starts(url, 'work')}


async def node_run(
    app: perennial.AsyncPerennial,
    graph: perennial.AnyGraphRunRef,
    definition: perennial.Task[WorkIn, Worked, object],
    what: str,
) -> str:
    """The id of the task run that the node `work` of `graph` made, as text, once it made it."""

    async def read() -> str | None:
        made = await inv.step_run_id(app, graph, 'work', definition)
        return None if made is None else str(made)

    return await wait_until(read, bound=STEP_BOUND, what=what)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_lim_05_a_whole_value_node_takes_its_limit_key_from_the_upstream_value(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.whole_key:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # limit_where per_key|graph_child_node: the first node of the tenant takes the one place of its key.
        east = await app.start(prog.account_flow, EAST)
        # guarantee: R09p
        assert isinstance(east, perennial.Started), east
        await wait_began(scenario.url, 'east', 'the node of the first acme account at its gate')
        east_run = await node_run(app, east.run, prog.work, 'the work node of the first acme account made its run')

        # A second account of the same tenant: its node waits for the place of the tenant text, not of its account text.
        west = await app.start(prog.account_flow, WEST)
        # guarantee: R10p
        assert isinstance(west, perennial.Started), west
        west_run = await node_run(app, west.run, prog.work, 'the work node of the second acme account made its run')

        async def west_waits() -> list[str] | None:
            waiting = await runs_at(app, perennial.LimitPlace.WAITS_FOR_PLACE, TENANT)
            return waiting if len(waiting) == 1 else None

        assert await wait_until(west_waits, bound=STEP_BOUND, what='the second acme node waits for the place') == [west_run]

        # An account of another tenant holds a place of its own.
        headquarters = await app.start(prog.account_flow, HEADQUARTERS)
        assert isinstance(headquarters, perennial.Started), headquarters
        await wait_began(scenario.url, 'hq', 'the node of the other tenant at its gate')
        headquarters_run = await node_run(app, headquarters.run, prog.work, 'the work node of the other tenant made its run')

        assert await runs_at(app, perennial.LimitPlace.HOLDS_PLACE, TENANT) == [east_run]
        assert await runs_at(app, perennial.LimitPlace.WAITS_FOR_PLACE, TENANT) == [west_run]
        assert await runs_at(app, perennial.LimitPlace.HOLDS_PLACE, OTHER_TENANT) == [headquarters_run]
        assert begun(scenario.url) == {'east', 'hq'}, 'no node of the tenant began beside its holder'
        for account in (EAST.account, WEST.account, HEADQUARTERS.account):
            for role in (perennial.LimitPlace.HOLDS_PLACE, perennial.LimitPlace.WAITS_FOR_PLACE):
                assert await runs_at(app, role, account) == [], f'a run is keyed by the account text {account}'

        # The gate of the holder opens: the waiting node takes the place of its tenant.
        ledger.open_gate(scenario.url, work_gate('east'))
        await wait_began(scenario.url, 'west', 'the second acme node begins when the first ends')
        assert await runs_at(app, perennial.LimitPlace.HOLDS_PLACE, TENANT) == [west_run]
        assert await runs_at(app, perennial.LimitPlace.WAITS_FOR_PLACE, TENANT) == []
        ledger.open_gate(scenario.url, work_gate('west'))
        ledger.open_gate(scenario.url, work_gate('hq'))

        for run, ref in ((east.run, 'east'), (west.run, 'west'), (headquarters.run, 'hq')):
            end = await wait_for_end(app, run, bound=STEP_BOUND)
            assert end == perennial.Completed(Worked(ref=ref)), f'{end}: {await describe_run(app, run)}'
            await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        starts = ledger.start_times(scenario.url, 'work')
        assert starts['east'][0] < starts['west'][0], starts
        east_applied = ledger.effect_times(scenario.url, 'work')['east']
        assert east_applied <= starts['west'][0], 'the second acme node began before the first applied its effect'

        async def tenants_free() -> bool | None:
            held = [await runs_at(app, perennial.LimitPlace.HOLDS_PLACE, key) for key in (TENANT, OTHER_TENANT)]
            return True if held == [[], []] else None

        await wait_until(tenants_free, bound=STEP_BOUND, what='both tenants are free after their last node ended')
        refs = {'east', 'west', 'hq'}
        inv.check_effects_once(scenario.url, {'resolve': refs, 'work': refs})
        inv.check_body_starts(scenario.url, {**{('resolve', ref): 1 for ref in refs}, **{('work', ref): 1 for ref in refs}})
        assert ledger.repeats(scenario.url) == [], ledger.repeats(scenario.url)
        await inv.check_no_stuck_run(app)
