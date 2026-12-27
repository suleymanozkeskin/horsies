# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-08: lost replies of write calls on the test runtime."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.programs.lost_replies import Done, Label, Nudge, Program, program

IDLE_STEPS: Final = 2_000
"""The most engine steps of one `run_until_idle`: far above the steps of this program (about 40); a run that needs more
is a defect that the call reports as `ItemLimitReached`."""
DRIVE_ROUNDS: Final = 6
"""The most rounds of the drive loop (run until idle, advance the clock). One crash needs one advance past the death
span of a worker; 6 is far above that, so a run that is not ended after 6 rounds is stuck."""
CLOCK_ADVANCE: Final = timedelta(seconds=60)
"""One advance of the test clock: above the death span of the worker that a crash replaces."""
LIST_PAGE: Final = 1_000
"""The largest page of a run listing (the API bound); the scenario makes about ten runs."""


async def drive_until_ended(rt: horsies.TestRuntime, runs: Sequence[horsies.AnyWorkflowRunRef]) -> None:
    """Run the engine until idle and advance the clock, until every run of `runs` has ended."""
    open_runs: list[horsies.AnyWorkflowRunRef] = list(runs)
    for _ in range(DRIVE_ROUNDS):
        idle = await rt.run_until_idle(max_items=IDLE_STEPS)
        # guarantee: P8-11
        assert isinstance(idle, horsies.Ok), idle
        open_runs = [r for r in runs if isinstance(await rt.app.wait(r, max_wait=timedelta(0)), horsies.StillOpen)]
        if not open_runs:
            return
        advanced = await rt.clock.advance(CLOCK_ADVANCE)
        # guarantee: S4
        assert isinstance(advanced, horsies.Ok), advanced
    raise AssertionError(f'runs not ended after {DRIVE_ROUNDS} rounds: {[r.id for r in open_runs]}')


async def listed_task_runs(app: horsies.AsyncHorsies) -> set[horsies.TaskRunId]:
    found = await app.ops.list_runs(horsies.RunFilter.open_task_runs(), page_size=LIST_PAGE)
    # guarantee: P8-8
    assert isinstance(found, horsies.Found), found
    return {row.run_id for row in found.value.items if isinstance(row.run_id, horsies.TaskRunId)}


async def listed_workflow_runs(app: horsies.AsyncHorsies) -> set[horsies.WorkflowRunId]:
    runs: set[horsies.WorkflowRunId] = set()
    for run_filter in (horsies.RunFilter.open_workflow_runs(), horsies.RunFilter.ended_workflow_runs(children=horsies.ChildRuns.INCLUDED)):
        found = await app.ops.list_runs(run_filter, page_size=LIST_PAGE)
        assert isinstance(found, horsies.Found), found
        runs.update(row.run_id for row in found.value.items if isinstance(row.run_id, horsies.WorkflowRunId))
    return runs


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_08_a_reply_lost_once_is_repaired_in_the_call_and_each_call_makes_one_run(
    scenario: Scenario, monkeypatch: pytest.MonkeyPatch
) -> None:
    prog: Program = program()
    monkeypatch.setenv('DATABASE_URL', scenario.url)
    created = await horsies.TestRuntime.create(prog.definitions, url=scenario.url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        app = rt.app
        call = horsies.CallName
        task_ids: list[Any] = []
        workflow_runs: list[Any] = []

        collector = await app.start(prog.collector, Label(label='collector'))
        assert isinstance(collector, horsies.Started), collector
        workflow_runs.append(collector.run)

        # Each write call loses the reply of its first commit once; the call repairs it and answers the success.
        rt.lose_next_reply(call.SEND)
        sent = await app.send(prog.echo, Label(label='send'))
        assert isinstance(sent, horsies.Sent), sent
        task_ids.append(sent.run.id)
        rt.lose_next_reply(call.SEND)
        keyed = await app.send_keyed(prog.echo, Label(label='keyed'), key=horsies.Once.forever('flt08-send-keyed'))
        assert isinstance(keyed, horsies.Sent), keyed
        task_ids.append(keyed.run.id)
        rt.lose_next_reply(call.SEND_BATCH)
        batch = await app.send_batch(prog.echo, [horsies.SendItem(Label(label='b1')), horsies.SendItem(Label(label='b2'))])
        assert isinstance(batch, horsies.BatchSent), batch
        assert len(batch.answers) == 2, batch
        task_ids.extend(answer.run.id for answer in batch.answers)

        # A repaired start answers that this call started the run, not that a run of an earlier start exists.
        rt.lose_next_reply(call.START)
        quick = await app.start(prog.quick, Label(label='quick'))
        # guarantee: D19p
        assert isinstance(quick, horsies.Started), f'a repaired start names an earlier start: {quick}'
        workflow_runs.append(quick.run)
        rt.lose_next_reply(call.START)
        graph = await app.start(prog.one_node, Label(label='graph'))
        # guarantee: D19p
        assert isinstance(graph, horsies.Started), f'a repaired start of a graph names an earlier start: {graph}'
        workflow_runs.append(graph.run)
        rt.lose_next_reply(call.START)
        start_key = horsies.Once.forever('flt08-start-keyed')
        started_keyed = await app.start_keyed(prog.quick, Label(label='quick-keyed'), key=start_key)
        # guarantee: D19p
        assert isinstance(started_keyed, horsies.Started), f'a repaired keyed start names an earlier start: {started_keyed}'
        # The same keyed start made later is another call: it names the run of the earlier one.
        later = await app.start_keyed(prog.quick, Label(label='quick-keyed'), key=start_key)
        assert isinstance(later, horsies.AlreadyStarted) and later.run.id == started_keyed.run.id, (later, started_keyed)
        workflow_runs.append(started_keyed.run)
        rt.lose_next_reply(call.START_BATCH)
        started_batch = await app.start_batch(
            prog.quick, [horsies.StartItem(Label(label='q1')), horsies.StartItem(Label(label='q2'))]
        )
        assert isinstance(started_batch, horsies.BatchStarted), started_batch
        assert len(started_batch.answers) == 2, started_batch
        # guarantee: D19p
        assert [type(answer) for answer in started_batch.answers] == [horsies.Started, horsies.Started], (
            f'a repaired batch names earlier starts: {started_batch}'
        )
        workflow_runs.extend(answer.run for answer in started_batch.answers)

        rt.lose_next_reply(call.SIGNAL)
        first_signal = await app.signal(collector.run, Nudge(note='first'))
        assert isinstance(first_signal, horsies.Signaled), first_signal
        rt.lose_next_reply(call.SIGNAL)
        second_signal = await app.signal(collector.run, Nudge(note='second'), dedup_key='flt08-second')
        assert isinstance(second_signal, horsies.Signaled), second_signal
        repeated = await app.signal(collector.run, Nudge(note='second'), dedup_key='flt08-second')
        assert isinstance(repeated, horsies.Signaled) and repeated.sent.delivery is horsies.SignalDelivery.DUPLICATE, repeated

        # One run per call: the runs that the answers name are exactly the runs that exist.
        assert len(set(task_ids)) == len(task_ids) == 4, task_ids
        assert await listed_task_runs(app) == set(task_ids), 'a call made a run that its answer does not name, or none'
        assert await listed_workflow_runs(app) == {r.id for r in workflow_runs}, 'a start made another run than its answer names'

        await drive_until_ended(rt, workflow_runs)

        # outcome_everywhere, effects_once, bodies_bounded, signals_once, no_stuck_run.
        for run in workflow_runs:
            waited = await app.wait(run, max_wait=timedelta(0))
            await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, waited)
            started_events = inv.events_of(await inv.history(app, run), horsies.WorkflowRunStartedEvent)
            assert len(started_events) == 1, f'{run.id}: {len(started_events)} start events'
        assert await app.wait(collector.run, max_wait=timedelta(0)) == horsies.Completed(Done(label='collector'))
        assert await app.wait(graph.run, max_wait=timedelta(0)) == horsies.Completed(Done(label='graph'))
        labels = {'send', 'keyed', 'b1', 'b2', 'graph'}
        inv.check_effects_once(scenario.url, {'echo': labels})
        inv.check_body_starts(scenario.url, {('echo', label): 1 for label in labels})
        events = await inv.history(app, collector.run)
        accepted = inv.events_of(events, horsies.SignalAcceptedEvent)
        assert len(accepted) == 2, f'the duplicate or a repaired signal was accepted twice: {accepted}'
        assert len(inv.events_of(events, horsies.SignalConsumedEvent)) == 2
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_08_a_lost_reply_after_the_commit_gives_the_maybe_outcome_and_the_repair_keeps_the_run(
    scenario: Scenario, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The commit of a send or a start is followed by the death of the engine before the reply is read: the caller sees
    the Maybe outcome with the run that the commit made. The repair (`repeat`, or the same keyed call) answers the same run
    id, also when it is made twice; no call makes a second run. (The stored text read back is the test below.)"""
    prog: Program = program()
    monkeypatch.setenv('DATABASE_URL', scenario.url)
    created = await horsies.TestRuntime.create(prog.definitions, url=scenario.url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        app = rt.app
        point = horsies.CrashPoint.AFTER_SEND_COMMIT

        # An unkeyed send: only `repeat` repairs it, and a second repair answers the same run.
        rt.crash_at(point)
        lost_send = await app.send(prog.echo, Label(label='m-send'))
        assert isinstance(lost_send, horsies.MaybeSent) and isinstance(lost_send.reason, horsies.LostReply), lost_send
        assert lost_send.reason.retry is horsies.RetryCondition.ONLY_AS_REPEAT, lost_send
        repaired = await app.repeat(lost_send)
        assert isinstance(repaired, horsies.Sent) and repaired.run.id == lost_send.run.id, repaired
        again = await app.repeat(lost_send)
        assert isinstance(again, horsies.Sent) and again.run.id == lost_send.run.id, again

        # A keyed send: the same call again repairs it, and so does `repeat`.
        rt.crash_at(point)
        key = horsies.Once.forever('flt08-m-keyed')
        lost_keyed = await app.send_keyed(prog.echo, Label(label='m-keyed'), key=key)
        assert isinstance(lost_keyed, horsies.MaybeKeyedSent) and isinstance(lost_keyed.reason, horsies.LostReply), lost_keyed
        assert lost_keyed.reason.retry is horsies.RetryCondition.SAME_CALL_AGAIN, lost_keyed
        keyed_again = await app.send_keyed(prog.echo, Label(label='m-keyed'), key=key)
        assert isinstance(keyed_again, (horsies.Sent, horsies.AlreadySent)) and keyed_again.run.id == lost_keyed.run.id, keyed_again
        keyed_repeated = await app.repeat(lost_keyed)
        assert isinstance(keyed_repeated, (horsies.Sent, horsies.AlreadySent)), keyed_repeated
        assert keyed_repeated.run.id == lost_keyed.run.id, keyed_repeated

        # An unkeyed start of a durable function and of a graph: `repeat`, twice.
        rt.crash_at(point)
        lost_start = await app.start(prog.quick, Label(label='m-quick'))
        assert isinstance(lost_start, horsies.MaybeStarted) and isinstance(lost_start.reason, horsies.LostReply), lost_start
        started = await app.repeat(lost_start)
        assert isinstance(started, horsies.Started) and started.run.id == lost_start.run.id, started
        started_again = await app.repeat(lost_start)
        assert isinstance(started_again, horsies.Started) and started_again.run.id == lost_start.run.id, started_again
        rt.crash_at(point)
        lost_graph = await app.start(prog.one_node, Label(label='m-graph'))
        assert isinstance(lost_graph, horsies.MaybeStarted), lost_graph
        graph_started = await app.repeat(lost_graph)
        assert isinstance(graph_started, horsies.Started) and graph_started.run.id == lost_graph.run.id, graph_started
        graph_again = await app.repeat(lost_graph)
        assert isinstance(graph_again, horsies.Started) and graph_again.run.id == lost_graph.run.id, graph_again

        # A keyed start: the same call again, and `repeat`.
        rt.crash_at(point)
        start_key = horsies.Once.forever('flt08-m-start-keyed')
        lost_keyed_start = await app.start_keyed(prog.quick, Label(label='m-quick-keyed'), key=start_key)
        assert isinstance(lost_keyed_start, horsies.MaybeKeyedStarted), lost_keyed_start
        keyed_start_again = await app.start_keyed(prog.quick, Label(label='m-quick-keyed'), key=start_key)
        assert isinstance(keyed_start_again, (horsies.Started, horsies.AlreadyStarted)) and keyed_start_again.run.id == lost_keyed_start.run.id
        keyed_start_repeated = await app.repeat(lost_keyed_start)
        assert isinstance(keyed_start_repeated, (horsies.Started, horsies.AlreadyStarted)), keyed_start_repeated
        assert keyed_start_repeated.run.id == lost_keyed_start.run.id, keyed_start_repeated

        # No call made a second run: the existing runs are exactly the runs of the Maybe outcomes.
        workflow_runs = [lost_start.run, lost_graph.run, lost_keyed_start.run]
        assert await listed_task_runs(app) == {lost_send.run.id, lost_keyed.run.id}
        assert await listed_workflow_runs(app) == {r.id for r in workflow_runs}

        await drive_until_ended(rt, workflow_runs)
        for run in workflow_runs:
            await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, await app.wait(run, max_wait=timedelta(0)))
            assert len(inv.events_of(await inv.history(app, run), horsies.WorkflowRunStartedEvent)) == 1
        labels = {'m-send', 'm-keyed', 'm-graph'}
        inv.check_effects_once(scenario.url, {'echo': labels})
        inv.check_body_starts(scenario.url, {('echo', label): 1 for label in labels})
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_08_repro_a_reply_lost_until_give_up_gives_the_maybe_outcome(
    scenario: Scenario, monkeypatch: pytest.MonkeyPatch
) -> None:
    prog: Program = program()
    monkeypatch.setenv('DATABASE_URL', scenario.url)
    created = await horsies.TestRuntime.create(prog.definitions, url=scenario.url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        rt.lose_reply_until_give_up(horsies.CallName.SEND)
        # The bound is the client's `give_up_after` (5 s by default); a call takes no bound of its own.
        lost = await rt.app.send(prog.echo, Label(label='until-give-up'))
        assert isinstance(lost, horsies.MaybeSent) and isinstance(lost.reason, horsies.LostReply), lost


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('call', ['send', 'start_durable', 'start_graph'])
async def test_flt_08_repro_the_stored_text_of_a_lost_call_reads_back_and_repeats_with_the_same_run(
    scenario: Scenario, monkeypatch: pytest.MonkeyPatch, call: str
) -> None:
    prog: Program = program()
    monkeypatch.setenv('DATABASE_URL', scenario.url)
    created = await horsies.TestRuntime.create(prog.definitions, url=scenario.url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        rt.crash_at(horsies.CrashPoint.AFTER_SEND_COMMIT)
        match call:
            case 'send':
                lost = await rt.app.send(prog.echo, Label(label='parse-send'))
                assert isinstance(lost, horsies.MaybeSent), lost
                parsed = prog.echo.parse_lost_send(lost.to_text())
            case 'start_durable':
                lost = await rt.app.start(prog.quick, Label(label='parse-durable'))
                assert isinstance(lost, horsies.MaybeStarted), lost
                parsed = prog.quick.parse_lost_start(lost.to_text())
            case 'start_graph':
                lost = await rt.app.start(prog.one_node, Label(label='parse-graph'))
                assert isinstance(lost, horsies.MaybeStarted), lost
                parsed = prog.one_node.parse_lost_start(lost.to_text())
            case other:
                raise AssertionError(other)
        assert isinstance(parsed, horsies.Ok), parsed
        repeated = await rt.app.repeat(parsed.value)
        assert isinstance(repeated, (horsies.Sent, horsies.Started)) and repeated.run.id == lost.run.id, repeated
