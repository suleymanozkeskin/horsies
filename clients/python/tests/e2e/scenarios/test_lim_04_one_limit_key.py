# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-04 (limits): one key value is one limit key on every path that makes a run.

A sent run, a durable step, a graph node that starts after the build and a recorded send of one key value share the
one place of their key and take it in arrival order; a run of another key value holds its own place; `limits.list_runs`
by the key value finds every run of the key. Before, the durable step and the graph node hashed the text of the key
under another field (the graph node after the build had no key and quarantined its run), and the recorded send sent a
digest of its own: each made a key of its own, unseen by the list.
"""

from __future__ import annotations

from typing import Final, Literal

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, describe_run, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.one_key import TENANT_NAME, FlowOut, WorkIn, Worked, program, work_gate

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
KEY: Final = 'acme'
OTHER_KEY: Final = 'globex'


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


async def wait_waiting(app: perennial.AsyncPerennial, count: int, what: str) -> list[str]:
    """Wait until `count` runs wait for the place of `KEY`; answer them in arrival order."""

    async def read() -> list[str] | None:
        waiting = await runs_at(app, perennial.LimitPlace.WAITS_FOR_PLACE, KEY)
        return waiting if len(waiting) == count else None

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_began(url: str, ref: str, what: str) -> None:
    async def read() -> bool | None:
        return True if any(start.key == ref for start in ledger.body_starts(url, 'work')) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


def begun(url: str) -> set[str]:
    return {start.key for start in ledger.body_starts(url, 'work')}


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_lim_04_a_send_a_durable_step_a_graph_node_and_a_recorded_send_of_one_key_share_its_place(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.one_key:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # limit_where per_key|caller_send: the sent run takes the one place of its key.
        sent = await when_range_open(lambda: app.send(prog.work, WorkIn(tenant=KEY, ref='sent')))
        # guarantee: R09p
        assert isinstance(sent, perennial.Sent), sent
        await wait_began(scenario.url, 'sent', 'the sent run at its gate')

        # limit_where per_key|durable_step, |graph_node_after_build, |recorded_send: the same key value waits.
        step_flow = await app.start(prog.step_flow, WorkIn(tenant=KEY, ref='step'))
        # guarantee: R10p
        assert isinstance(step_flow, perennial.Started), step_flow
        await wait_waiting(app, 1, 'the durable step waits for the place of the key')
        graph = await app.start(prog.keyed_graph, WorkIn(tenant=KEY, ref='graph'))
        assert isinstance(graph, perennial.Started), graph
        await wait_waiting(app, 2, 'the graph node after the build waits for the place of the key')
        send_flow = await app.start(prog.send_flow, WorkIn(tenant=KEY, ref='recorded'))
        assert isinstance(send_flow, perennial.Started), send_flow
        waiting = await wait_waiting(app, 3, 'the recorded send waits for the place of the key')
        send_flow_end = await wait_for_end(app, send_flow.run, bound=STEP_BOUND)
        assert send_flow_end == perennial.Completed(FlowOut(ref='recorded')), send_flow_end

        # A run of another key value holds a place of its own.
        other = await app.start(prog.step_flow, WorkIn(tenant=OTHER_KEY, ref='other'))
        assert isinstance(other, perennial.Started), other
        await wait_began(scenario.url, 'other', 'the run of another key at its gate')
        assert len(await runs_at(app, perennial.LimitPlace.HOLDS_PLACE, OTHER_KEY)) == 1
        assert await runs_at(app, perennial.LimitPlace.HOLDS_PLACE, KEY) == [str(sent.run.id)]
        assert await runs_at(app, perennial.LimitPlace.WAITS_FOR_PLACE, KEY) == waiting
        assert begun(scenario.url) == {'sent', 'other'}, 'no run of the key began beside its holder'

        # The gate of each holder opens: the place goes to the next waiting run in arrival order.
        for holder, next_ref in (('sent', 'step'), ('step', 'graph'), ('graph', 'recorded')):
            ledger.open_gate(scenario.url, work_gate(holder))
            await wait_began(scenario.url, next_ref, f'{next_ref} begins when {holder} ends')
        assert begun(scenario.url) == {'sent', 'other', 'step', 'graph', 'recorded'}
        ledger.open_gate(scenario.url, work_gate('recorded'))
        ledger.open_gate(scenario.url, work_gate('other'))

        step_end = await wait_for_end(app, step_flow.run, bound=STEP_BOUND)
        graph_end = await wait_for_end(app, graph.run, bound=STEP_BOUND)
        other_end = await wait_for_end(app, other.run, bound=STEP_BOUND)
        assert step_end == perennial.Completed(FlowOut(ref='step')), f'{step_end}: {await describe_run(app, step_flow.run)}'
        assert graph_end == perennial.Completed(Worked(ref='graph')), f'{graph_end}: {await describe_run(app, graph.run)}'
        assert other_end == perennial.Completed(FlowOut(ref='other')), other_end
        assert await app.wait(sent.run, max_wait=STEP_BOUND) == perennial.Completed(Worked(ref='sent'))
        starts = ledger.start_times(scenario.url, 'work')
        assert starts['sent'][0] < starts['step'][0] < starts['graph'][0] < starts['recorded'][0], starts

        async def key_free() -> bool | None:
            held = await runs_at(app, perennial.LimitPlace.HOLDS_PLACE, KEY)
            return True if held == [] else None

        await wait_until(key_free, bound=STEP_BOUND, what='the key is free after its last run ended')
        inv.check_effects_once(scenario.url, {'work': {'sent', 'step', 'graph', 'recorded', 'other'}, 'prepare': {'graph'}})
        await inv.check_no_stuck_run(app)
