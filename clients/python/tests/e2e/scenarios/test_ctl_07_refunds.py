# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-07: the refund desk. Reruns of a failed task, of a failed graph and of a cancelled durable function, a
rerun of a rerun, a keyed rerun, the refusals, and the lineage of every rerun."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final, cast

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.programs.gated import Done, Label
from tests.e2e.scenarios.programs.refunds import RefundDeclined, Refunded, program

TASK: Final = 'T1'
GRAPH: Final = 'G1'
FLOW: Final = 'D1'
KEY: Final = perennial.Once('refund-g1', keep=timedelta(hours=1))


async def rerun_ok(outcome: object) -> perennial.AnyRunRef:  # SAFETY: `outcome` is the result of a rerun call; the function checks its type and returns its run ref
    # guarantee: E11
    assert isinstance(outcome, perennial.Rerun), outcome
    # SAFETY: Rerun carries the ref of the run that the call made, which is a task or workflow run ref
    return cast('perennial.AnyRunRef', outcome.run)


async def workflow_rerun_ok(outcome: object) -> perennial.AnyWorkflowRunRef:  # SAFETY: `outcome` is the result of a rerun call; the function checks its type and returns its workflow run ref
    # guarantee: E12
    assert isinstance(outcome, perennial.Rerun), outcome
    run = outcome.run
    # guarantee: T08p
    assert isinstance(run, (perennial.DurableRunRef, perennial.GraphRunRef)), run
    return run


async def check_origin_of(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, source: perennial.AnyRunRef) -> None:
    await inv.check_origin(app, run, perennial.RerunOf(source=source.id))


async def run_sources(app: perennial.AsyncPerennial, prog: Any, url: str, *, with_task: bool, with_workflows: bool) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """Run the sources to their ends: a task that declines, a graph that fails at its node, a flow that is cancelled."""
    runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    if with_task:
        sent = await when_range_open(lambda: app.send(prog.refund_task, Label(label=TASK)))
        # guarantee: S4
        assert isinstance(sent, perennial.Sent), sent
        runs['task'] = sent.run
        assert isinstance(await wait_end(app, runs['task']), RefundDeclined)
    if with_workflows:
        runs['graph'] = await start_workflow(app, prog.refund_batch, Label(label=GRAPH))
        runs['flow'] = await start_workflow(app, prog.refund_flow, Label(label=FLOW))
        await wait_body_started(url, 'flow', {FLOW}, what='the flow step standing at its gate')
        # A rerun of an open run is refused.
        open_refused = await app.rerun(runs['flow'], reason='the flow is open')
        assert isinstance(open_refused, perennial.NotRerun), open_refused
        assert isinstance(open_refused.reason, perennial.RerunRefusedSourceNotEnded), open_refused
        cancelled = await app.cancel(runs['flow'], running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='stop')
        assert isinstance(cancelled, perennial.Applied), cancelled
        graph_end = await wait_end(app, runs['graph'])
        flow_end = await wait_end(app, runs['flow'])
        assert isinstance(graph_end, perennial.NotCompleted) and isinstance(graph_end.reason, perennial.EndJoinNotMet), graph_end
        assert isinstance(flow_end, perennial.NotCompleted) and isinstance(flow_end.reason, perennial.Cancelled), flow_end
        ledger.open_gate(url, f'flow:{FLOW}')
    return runs


async def check_ended(app: perennial.AsyncPerennial, run: perennial.AnyRunRef, end: perennial.RunEndKind) -> None:
    state = await app.state(run)
    assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(end=end), (run, state)


async def check_listed(
    app: perennial.AsyncPerennial, source: perennial.AnyRunRef, reruns: set[perennial.TaskRunId | perennial.WorkflowRunId]
) -> None:
    listed = await app.ops.list_runs(perennial.RunFilter.reruns_of(source), page_size=100)
    assert isinstance(listed, perennial.Found), listed
    assert {item.run_id for item in listed.value.items} == reruns, (source, listed.value.items)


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
        graph_rerun1 = await workflow_rerun_ok(await app.rerun_keyed(graph_source, reason='refund the batch', key=KEY))
        again = await app.rerun_keyed(graph_source, reason='refund the batch', key=KEY)
        assert isinstance(again, perennial.AlreadyRerun) and again.run.id == graph_rerun1.id, again
        graph_end1 = await wait_end(app, graph_rerun1)
        assert isinstance(graph_end1, perennial.NotCompleted) and isinstance(graph_end1.reason, perennial.EndJoinNotMet), graph_end1
        graph_rerun2 = await workflow_rerun_ok(await app.rerun(graph_rerun1, reason='refund once more'))
        assert await wait_end(app, graph_rerun2) == perennial.Completed(Refunded(label=GRAPH))
        flow_rerun = await workflow_rerun_ok(await app.rerun(flow_source, reason='refund the flow'))
        assert await wait_end(app, flow_rerun) == perennial.Completed(Done(stage='flow', label=FLOW))

        # A completed run cannot be rerun.
        for completed in (graph_rerun2, flow_rerun):
            refused = await app.rerun(completed, reason='already done')
            assert isinstance(refused, perennial.NotRerun), refused
            assert isinstance(refused.reason, perennial.RerunRefusedSourceCompleted), refused

        # Sources are unchanged; lineage reads RerunOf(source); the lists name the reruns.
        await check_ended(app, graph_source, perennial.RunEndKind.FAILED)
        await check_ended(app, graph_rerun1, perennial.RunEndKind.FAILED)
        await check_ended(app, flow_source, perennial.RunEndKind.CANCELLED)
        await inv.check_origin(app, graph_rerun1, perennial.RerunOf(source=graph_source.id))
        await inv.check_origin(app, graph_rerun2, perennial.RerunOf(source=graph_rerun1.id))
        await inv.check_origin(app, flow_rerun, perennial.RerunOf(source=flow_source.id))
        await check_listed(app, graph_source, {graph_rerun1.id})
        await check_listed(app, graph_rerun1, {graph_rerun2.id})
        await check_listed(app, flow_source, {flow_rerun.id})
        await inv.check_origin(app, graph_source, perennial.SentByCaller())
        await inv.check_origin(app, flow_source, perennial.SentByCaller())
        for rerun, source in (
            (graph_rerun1, graph_source), (graph_rerun2, graph_rerun1), (flow_rerun, flow_source),
        ):
            rerun_input = await app.input(rerun)
            source_input = await app.input(source)
            assert isinstance(rerun_input, perennial.Found) and isinstance(source_input, perennial.Found), (rerun, source)
            assert rerun_input.value == source_input.value, (rerun, rerun_input, source_input)

        # outcome_everywhere: every source and rerun on wait, state, end event and a fresh app.
        def is_end_join_not_met(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.EndJoinNotMet)
                and waited.reason.code is perennial.ReasonCode.END_JOIN_NOT_MET
            )

        def is_cancelled_by_operator(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled)
                and waited.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR
            )

        await inv.check_end_reads(app, graph_source, perennial.RunEndKind.FAILED, is_end_join_not_met, subject='graph source')
        await inv.check_end_reads(app, graph_rerun1, perennial.RunEndKind.FAILED, is_end_join_not_met, subject='graph rerun 1')
        await inv.check_workflow_end(
            app, graph_rerun2, perennial.RunEndKind.COMPLETED, perennial.Completed(Refunded(label=GRAPH))
        )
        await inv.check_end_reads(app, flow_source, perennial.RunEndKind.CANCELLED, is_cancelled_by_operator, subject='flow source')
        flow_rerun_end = await app.wait(flow_rerun, max_wait=timedelta(0))
        await inv.check_workflow_end(app, flow_rerun, perennial.RunEndKind.COMPLETED, flow_rerun_end)
        fresh_reads: list[tuple[Any, object]] = [
            (graph_rerun2, perennial.Completed(Refunded(label=GRAPH))), (flow_rerun, flow_rerun_end),
        ]
        for run in (graph_source, graph_rerun1, flow_source):
            fresh_reads.append((run, await app.wait(run, max_wait=timedelta(0))))

        # history_matches_effects: the task runs of every graph and flow, their attempts and their origins.
        attempt_origins: dict[str, perennial.SentByRun] = {}
        for label, run, node_id, task, expected in (
            ('graph_source', graph_source, 'pay', prog.refund_node, 'failed'),
            ('graph_rerun1', graph_rerun1, 'pay', prog.refund_node, 'failed'),
            ('graph_rerun2', graph_rerun2, 'pay', prog.refund_node, 'completed'),
            ('flow_source', flow_source, 1, prog.flow_step, 'not_completed'),
            ('flow_rerun', flow_rerun, 1, prog.flow_step, 'completed'),
        ):
            read = await app.step(run, node_id, task)  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the run is a graph or durable run and the definition is a task step; each overload of app.step returns the step state of that pair, and all step states carry facts and outcomes
            assert isinstance(read, perennial.Found), (label, read)
            task_run = task.ref(inv.task_run_id_of_step(read.value.facts))
            attempt_origins[label] = perennial.SentByRun(run_id=run.id, step=read.value.facts.number)
            await inv.check_origin(app, task_run, attempt_origins[label])
            attempts = await inv.attempts(app, task_run)
            assert len(attempts) == 1 and isinstance(attempts[0], perennial.AttemptEnded), (label, attempts)
            match expected:
                case 'completed':
                    assert isinstance(attempts[0].end, perennial.AttemptCompleted), (label, attempts[0])
                case 'failed':
                    assert isinstance(attempts[0].end, perennial.AttemptFailed), (label, attempts[0])
                    assert attempts[0].end.error.code == 'REFUND_DECLINED', (label, attempts[0])
                case 'not_completed':
                    assert isinstance(attempts[0].end, (perennial.AttemptCompleted, perennial.AttemptCancelled)), (
                        label, attempts[0],
                    )
                case _:
                    raise AssertionError(f'{label}: unexpected expected outcome {expected!r}')
            fresh_reads.append((task_run, await app.wait(task_run, max_wait=timedelta(0))))
        await check_fresh_app_reads(prog.definitions, url, fresh_reads)

        # What the bodies saw: the origin and the root origin of each start. A task attempt's origin is the step of
        # its graph run; each workflow rerun starts a new tree, so its root origin is RerunOf its direct source.
        origins = sorted(e.key for e in ledger.effects(url) if e.effect == 'origin' and e.key.startswith(GRAPH))
        assert len(origins) == 3, origins
        expected_origins = {
            f'{GRAPH}:0:': (attempt_origins['graph_source'], perennial.SentByCaller()),
            f'{GRAPH}:1:': (attempt_origins['graph_rerun1'], perennial.RerunOf(source=graph_source.id)),
            f'{GRAPH}:2:': (attempt_origins['graph_rerun2'], perennial.RerunOf(source=graph_rerun1.id)),
        }
        for prefix, (expected_origin, expected_root) in expected_origins.items():
            matched = [k for k in origins if k.startswith(prefix)]
            assert len(matched) == 1, (prefix, origins)
            inv.check_recorded_origin(
                matched[0], origin=expected_origin, root_origin=expected_root, subject=f'graph pay attempt {prefix}'
            )

        inv.check_effects_once(url, {'refund': {GRAPH}, 'flow': {FLOW}, 'origin': {e.key for e in ledger.effects(url) if e.effect == 'origin'}})
        assert ledger.repeats(url) == [], ledger.repeats(url)
        counted: dict[tuple[str, str], int] = {}
        for s in ledger.body_starts(url):
            counted[(s.body, s.key)] = counted.get((s.body, s.key), 0) + 1
        assert counted == {('pay', GRAPH): 3, ('flow', FLOW): 2}, counted
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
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
        assert await wait_end(app, rerun2) == perennial.Completed(Refunded(label=TASK))
        await inv.check_origin(app, rerun2, perennial.RerunOf(source=rerun1.id))
