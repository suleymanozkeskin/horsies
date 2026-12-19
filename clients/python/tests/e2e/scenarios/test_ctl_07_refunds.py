# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-07: the refund desk. Reruns of a failed task, of a failed graph and of a cancelled durable function, a
rerun of a rerun, a keyed rerun, the refusals, and the lineage of every rerun."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, when_range_open
from tests.e2e.scenarios.helpers_f import start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.programs.gated import Done, Label
from tests.e2e.scenarios.programs.refunds import RefundDeclined, Refunded, program

TASK: Final = 'T1'
GRAPH: Final = 'G1'
FLOW: Final = 'D1'
KEY: Final = horsies.Once('refund-g1', keep=timedelta(hours=1))

BUG_CTL07_ORIGIN: Final = (
    'BUG: a rerun of the cancelled durable refund_flow is quarantined WORKFLOW_CODE_RAISED with HorsiesDefect '
    '"origin.decode: core fact missing: the dictionary of the core has no key source_kind": the body of the rerun '
    'raises while decoding its origin. Smallest reproduction: cancel a refund_flow, rerun it, and read app.wait: the '
    'rerun is QUARANTINED.'
)


async def rerun_ok(outcome: Any) -> Any:
    assert isinstance(outcome, horsies.Rerun), outcome
    return outcome.run


async def check_origin_of(app: horsies.AsyncHorsies, run: Any, source: Any) -> None:
    await inv.check_origin(app, run, horsies.RerunOf(source=source.id))


async def run_sources(app: horsies.AsyncHorsies, prog: Any, url: str, *, with_task: bool, with_workflows: bool) -> dict[str, Any]:
    """Run the sources to their ends: a task that declines, a graph that fails at its node, a flow that is cancelled."""
    runs: dict[str, Any] = {}
    if with_task:
        sent = await when_range_open(lambda: app.send(prog.refund_task, Label(label=TASK)))
        assert isinstance(sent, horsies.Sent), sent
        runs['task'] = sent.run
        assert isinstance(await wait_end(app, runs['task']), RefundDeclined)
    if with_workflows:
        runs['graph'] = await start_workflow(app, prog.refund_batch, Label(label=GRAPH))
        runs['flow'] = await start_workflow(app, prog.refund_flow, Label(label=FLOW))
        await wait_body_started(url, 'flow', {FLOW}, what='the flow step standing at its gate')
        # A rerun of an open run is refused.
        open_refused = await app.rerun(runs['flow'], reason='the flow is open')
        assert isinstance(open_refused, horsies.NotRerun), open_refused
        assert isinstance(open_refused.reason, horsies.RerunRefusedSourceNotEnded), open_refused
        cancelled = await app.cancel(runs['flow'], running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='stop')
        assert isinstance(cancelled, horsies.Applied), cancelled
        graph_end = await wait_end(app, runs['graph'])
        flow_end = await wait_end(app, runs['flow'])
        assert isinstance(graph_end, horsies.NotCompleted) and isinstance(graph_end.reason, horsies.EndJoinNotMet), graph_end
        assert isinstance(flow_end, horsies.NotCompleted) and isinstance(flow_end.reason, horsies.Cancelled), flow_end
        ledger.open_gate(url, f'flow:{FLOW}')
    return runs


async def check_ended(app: horsies.AsyncHorsies, run: Any, end: horsies.RunEndKind) -> None:
    state = await app.state(run)
    assert isinstance(state, horsies.Found) and state.value.state == horsies.RunEnded(end=end), (run, state)


async def check_listed(app: horsies.AsyncHorsies, source: Any, reruns: set[Any]) -> None:
    listed = await app.ops.list_runs(horsies.RunFilter.reruns_of(source), page_size=100)
    assert isinstance(listed, horsies.Found), listed
    assert {item.run for item in listed.value.items} == reruns, (source, listed.value.items)


@pytest.mark.xfail(strict=True, reason=BUG_CTL07_ORIGIN)
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_07_reruns_of_a_failed_graph_and_a_cancelled_durable_run(scenario: Scenario) -> None:
    prog = program()
    scenario.workers.start('tests.e2e.scenarios.programs.refunds:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        runs = await run_sources(app, prog, url, with_task=False, with_workflows=True)
        graph_source, flow_source = runs['graph'], runs['flow']

        # The graph declines twice: a keyed rerun (twice with one key: the second gives the first rerun) fails again,
        # and the rerun of that rerun completes. The flow's rerun completes.
        graph_rerun1 = await rerun_ok(await app.rerun_keyed(graph_source, reason='refund the batch', key=KEY))
        again = await app.rerun_keyed(graph_source, reason='refund the batch', key=KEY)
        assert isinstance(again, horsies.Rerun) and again.already_rerun and again.run.id == graph_rerun1.id, again
        graph_end1 = await wait_end(app, graph_rerun1)
        assert isinstance(graph_end1, horsies.NotCompleted) and isinstance(graph_end1.reason, horsies.EndJoinNotMet), graph_end1
        graph_rerun2 = await rerun_ok(await app.rerun(graph_rerun1, reason='refund once more'))
        assert await wait_end(app, graph_rerun2) == horsies.Completed(Refunded(label=GRAPH))
        flow_rerun = await rerun_ok(await app.rerun(flow_source, reason='refund the flow'))
        assert await wait_end(app, flow_rerun) == horsies.Completed(Done(stage='flow', label=FLOW))

        # A completed run cannot be rerun.
        for completed in (graph_rerun2, flow_rerun):
            refused = await app.rerun(completed, reason='already done')
            assert isinstance(refused, horsies.NotRerun), refused
            assert isinstance(refused.reason, horsies.RerunRefusedSourceCompleted), refused

        # Sources are unchanged; lineage reads RerunOf(source); the lists name the reruns.
        await check_ended(app, graph_source, horsies.RunEndKind.FAILED)
        await check_ended(app, graph_rerun1, horsies.RunEndKind.FAILED)
        await check_ended(app, flow_source, horsies.RunEndKind.CANCELLED)
        await inv.check_origin(app, graph_rerun1, horsies.RerunOf(source=graph_source.id))
        await inv.check_origin(app, graph_rerun2, horsies.RerunOf(source=graph_rerun1.id))
        await inv.check_origin(app, flow_rerun, horsies.RerunOf(source=flow_source.id))
        await check_listed(app, graph_source, {graph_rerun1.id})
        await check_listed(app, graph_rerun1, {graph_rerun2.id})
        await check_listed(app, flow_source, {flow_rerun.id})
        for rerun, source in (
            (graph_rerun1, graph_source), (graph_rerun2, graph_rerun1), (flow_rerun, flow_source),
        ):
            rerun_input = await app.input(rerun)
            source_input = await app.input(source)
            assert isinstance(rerun_input, horsies.Found) and isinstance(source_input, horsies.Found), (rerun, source)
            assert rerun_input.value == source_input.value, (rerun, rerun_input, source_input)

        # What the bodies saw: the origin of each start (the node's origin is the step of its graph run).
        origins = sorted(e.key for e in ledger.effects(url) if e.effect == 'origin' and e.key.startswith(GRAPH))
        assert len(origins) == 3, origins
        assert all(f"|{horsies.SentByCaller()!r}" in k or f"RerunOf(source=" in k for k in origins), origins

        inv.check_effects_once(url, {'refund': {GRAPH}, 'flow': {FLOW}, 'origin': {e.key for e in ledger.effects(url) if e.effect == 'origin'}})
        assert ledger.repeats(url) == [], ledger.repeats(url)
        counted: dict[tuple[str, str], int] = {}
        for s in ledger.body_starts(url):
            counted[(s.body, s.key)] = counted.get((s.body, s.key), 0) + 1
        assert counted == {('pay', GRAPH): 3, ('flow', FLOW): 2}, counted
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason=(
        'A rerun of a failed task run is never claimed: the worker logs "a claim turn of the worker failed (task-history '
        'read contract violation: the first task run of a rerun chain has origin 3, which no chain starts at)" and the '
        'rerun stays WAITING. Suspected: the rerun chain read of the claim in core/src/worker (task history read)'
    ),
)
async def test_ctl_07_bug_a_rerun_of_a_failed_task_is_claimed_and_runs(scenario: Scenario) -> None:
    prog = program()
    scenario.workers.start('tests.e2e.scenarios.programs.refunds:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        runs = await run_sources(app, prog, scenario.url, with_task=True, with_workflows=False)
        task_source = runs['task']
        rerun1 = await rerun_ok(await app.rerun(task_source, reason='refund again'))
        assert isinstance(await wait_end(app, rerun1), RefundDeclined)
        rerun2 = await rerun_ok(await app.rerun(rerun1, reason='refund once more'))
        assert await wait_end(app, rerun2) == horsies.Completed(Refunded(label=TASK))
        await inv.check_origin(app, rerun2, horsies.RerunOf(source=rerun1.id))
