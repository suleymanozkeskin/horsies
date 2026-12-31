"""Live feature surface: batch calls, keyed reruns, caller change and published waits, durable-context calls and the
commands of a task body's no-wait app. Every call runs against a real worker and a real PostgreSQL server."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_h import wait_suspended_in
from tests.e2e.scenarios.programs import fault_on_signal
from tests.e2e.scenarios.programs.surface_ops import (
    PUB,
    AdminInput,
    AdminOut,
    CommandIn,
    CommandReport,
    Declined,
    Done,
    FlowInput,
    FlowOut,
    Go,
    Label,
    OriginOut,
    Versioned,
    program,
    pub_gate,
)

BOUND: Final = timedelta(seconds=90)
"""How long a live step, wait or run end may take on a loaded machine."""
APPEARS: Final = timedelta(milliseconds=250)
"""The short max_wait of a wait that must answer that no change came yet."""
LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_ops:app_shared_async'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_01_batches_keyed_reruns_feed_position_and_registered_workflow(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # app.send_batch_keyed: two items commit in input order; the same batch replays the same runs; one item of
        # another input under an existing key refuses the whole batch and writes nothing.
        keyed_items = [
            perennial.KeyedSendItem(Label(label='batch-a'), key=perennial.Once.forever('surface-batch-key-a')),
            perennial.KeyedSendItem(Label(label='batch-b'), key=perennial.Once.forever('surface-batch-key-b')),
        ]
        batch = await when_range_open(lambda: app.send_batch_keyed(prog.surface_echo, keyed_items))
        # guarantee: S1
        assert isinstance(batch, perennial.KeyedBatchSent), batch
        # guarantee: S4
        assert len(batch.answers) == 2 and all(isinstance(a, perennial.Sent) for a in batch.answers), batch
        batch_runs = [a.run for a in batch.answers]
        assert batch_runs[0].id != batch_runs[1].id, batch_runs
        replay = await app.send_batch_keyed(prog.surface_echo, keyed_items)
        # guarantee: S4
        assert isinstance(replay, perennial.KeyedBatchSent), replay
        assert all(isinstance(a, perennial.AlreadySent) for a in replay.answers), replay
        assert [a.run.id for a in replay.answers] == [r.id for r in batch_runs], replay
        listed = await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=100)
        assert isinstance(listed, perennial.Found), listed
        assert {row.run_id for row in listed.value.items} == {r.id for r in batch_runs}, listed.value.items
        for run, expected in zip(batch_runs, ('batch-a', 'batch-b'), strict=True):
            assert await wait_for_end(app, run, bound=BOUND) == perennial.Completed(Done(label=expected))

        # app.start_batch on a durable function and on a graph.
        starts = await when_range_open(
            lambda: app.start_batch(
                prog.surface_quick,
                [perennial.StartItem(Label(label='start-d1')), perennial.StartItem(Label(label='start-d2'))],
            )
        )
        assert isinstance(starts, perennial.BatchStarted), starts
        assert len(starts.answers) == 2 and all(isinstance(a, perennial.Started) for a in starts.answers), starts
        starts_graph = await when_range_open(
            lambda: app.start_batch(prog.surface_graph, [perennial.StartItem(Label(label='start-g1'))])
        )
        assert isinstance(starts_graph, perennial.BatchStarted), starts_graph
        assert len(starts_graph.answers) == 1, starts_graph
        assert await wait_for_end(app, starts.answers[0].run, bound=BOUND) == perennial.Completed(Done(label='start-d1'))
        assert await wait_for_end(app, starts.answers[1].run, bound=BOUND) == perennial.Completed(Done(label='start-d2'))
        graph_end = await wait_for_end(app, starts_graph.answers[0].run, bound=BOUND)
        assert isinstance(graph_end, perennial.Completed) and isinstance(graph_end.value, OriginOut), graph_end
        assert graph_end.value.label == 'start-g1', graph_end

        # app.start_batch_keyed: the same keyed start replays the same run; another input under that key refuses the
        # whole batch.
        keyed_starts = [
            perennial.KeyedStartItem(Label(label='start-k1'), key=perennial.Once.forever('surface-start-key-1')),
            perennial.KeyedStartItem(Label(label='start-k2'), key=perennial.Once.forever('surface-start-key-2')),
        ]
        start_keyed = await when_range_open(lambda: app.start_batch_keyed(prog.surface_quick, keyed_starts))
        assert isinstance(start_keyed, perennial.KeyedBatchStarted), start_keyed
        assert len(start_keyed.answers) == 2 and all(isinstance(a, perennial.Started) for a in start_keyed.answers), start_keyed
        keyed_runs = [a.run for a in start_keyed.answers]
        start_replay = await app.start_batch_keyed(prog.surface_quick, keyed_starts)
        assert isinstance(start_replay, perennial.KeyedBatchStarted), start_replay
        assert all(isinstance(a, perennial.AlreadyStarted) for a in start_replay.answers), start_replay
        assert [a.run.id for a in start_replay.answers] == [r.id for r in keyed_runs], start_replay
        assert await wait_for_end(app, keyed_runs[0], bound=BOUND) == perennial.Completed(Done(label='start-k1'))
        assert await wait_for_end(app, keyed_runs[1], bound=BOUND) == perennial.Completed(Done(label='start-k2'))

        # app.rerun_keyed of a failed task: a new run with RerunOf lineage; the same key replays the same rerun.
        sent = await when_range_open(lambda: app.send(prog.surface_decline, Label(label='decline')))
        assert isinstance(sent, perennial.Sent), sent
        decline_end = await wait_for_end(app, sent.run, bound=BOUND)
        assert isinstance(decline_end, Declined), decline_end
        rerun_key = perennial.Once.forever('surface-rerun-key')
        rerun = await app.rerun_keyed(sent.run, reason='surface: rerun', key=rerun_key)
        # guarantee: E11
        assert isinstance(rerun, perennial.Rerun), rerun
        assert rerun.run.id != sent.run.id, rerun
        again = await app.rerun_keyed(sent.run, reason='surface: rerun', key=rerun_key)
        assert isinstance(again, perennial.AlreadyRerun), again
        assert again.run.id == rerun.run.id, again
        other = await app.rerun_keyed(sent.run, reason='surface: rerun again', key=perennial.Once.forever('surface-rerun-key-2'))
        assert isinstance(other, perennial.Rerun) and other.run.id != rerun.run.id, other
        rerun_state = await app.state(rerun.run)
        assert isinstance(rerun_state, perennial.Found), rerun_state
        # guarantee: E11
        assert rerun_state.value.origin == perennial.RerunOf(source=sent.run.id), rerun_state.value.origin
        assert isinstance(await wait_for_end(app, rerun.run, bound=BOUND), Declined)
        assert isinstance(await wait_for_end(app, other.run, bound=BOUND), Declined)

        # feed.current_position reads a position that parses to itself, and the position advances after new events.
        before = await app.feed.current_position()
        assert isinstance(before, perennial.Found), before
        assert perennial.FeedPosition.parse(before.value.to_text()) == perennial.Ok(before.value)
        after_send = await when_range_open(lambda: app.send(prog.surface_echo, Label(label='feed-marker')))
        assert isinstance(after_send, perennial.Sent), after_send
        assert await wait_for_end(app, after_send.run, bound=BOUND) == perennial.Completed(Done(label='feed-marker'))
        async def moved() -> perennial.FeedPosition | None:
            position = await app.feed.current_position()
            if isinstance(position, perennial.Found) and position.value.to_text() != before.value.to_text():
                return position.value
            return None

        after = await wait_until(moved, bound=timedelta(seconds=15), what='the feed position moves after new events')
        assert after.to_text() != before.value.to_text(), (before.value.to_text(), after.to_text())

        # ops.registered_workflow lists the versions of a workflow that the worker registered.
        quick = await app.ops.registered_workflow('surface_quick')
        assert isinstance(quick, perennial.Found), quick
        assert quick.value.name == 'surface_quick'
        assert [v.version for v in quick.value.versions] == [1], quick.value
        versioned = await app.ops.registered_workflow('surface_versioned')
        assert isinstance(versioned, perennial.Found), versioned
        assert {v.version for v in versioned.value.versions} == {1, 2}, versioned.value
        versioned_two = await app.ops.registered_workflow('surface_versioned', version=2)
        assert isinstance(versioned_two, perennial.Found), versioned_two
        assert [v.version for v in versioned_two.value.versions] == [2], versioned_two.value


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_01_a_key_conflict_in_a_keyed_batch_answers_batch_item_key_conflict(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        key = perennial.Once.forever('surface-conflict-key')
        first = await when_range_open(
            lambda: app.send_batch_keyed(prog.surface_echo, [perennial.KeyedSendItem(Label(label='first'), key=key)])
        )
        assert isinstance(first, perennial.KeyedBatchSent), first
        conflict = await app.send_batch_keyed(
            prog.surface_echo, [perennial.KeyedSendItem(Label(label='second'), key=key)]
        )
        # guarantee: S1
        assert isinstance(conflict, perennial.NotSent), conflict
        assert isinstance(conflict.reason, perennial.BatchItemKeyConflict), conflict
        assert conflict.reason.item == 0, conflict.reason
        # guarantee: S5
        assert conflict.reason.existing == first.answers[0].run.id, conflict.reason

        start_key = perennial.Once.forever('surface-conflict-start-key')
        first_start = await when_range_open(
            lambda: app.start_batch_keyed(
                prog.surface_quick, [perennial.KeyedStartItem(Label(label='first'), key=start_key)]
            )
        )
        assert isinstance(first_start, perennial.KeyedBatchStarted), first_start
        start_conflict = await app.start_batch_keyed(
            prog.surface_quick, [perennial.KeyedStartItem(Label(label='second'), key=start_key)]
        )
        # guarantee: S1
        assert isinstance(start_conflict, perennial.NotStarted), start_conflict
        assert isinstance(start_conflict.reason, perennial.BatchItemKeyConflict), start_conflict
        assert start_conflict.reason.item == 0, start_conflict.reason
        # guarantee: S5
        assert start_conflict.reason.existing == first_start.answers[0].run.id, start_conflict.reason


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_01_caller_change_and_published_waits(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        publisher = await when_range_open(lambda: app.start(prog.surface_publisher, Label(label='watch')))
        assert isinstance(publisher, perennial.Started), publisher
        watched = publisher.run

        # wait_change without a token sees the current state and gives its token.
        first = await app.wait_change(watched, max_wait=BOUND)
        assert isinstance(first, perennial.Seen), first
        assert isinstance(first.value.state, perennial.WorkflowRunOpen), first.value
        token = first.token
        # With the token and no state change, max_wait ends the wait with NoChangeYet.
        quiet = await app.wait_change(watched, after=token, max_wait=APPEARS)
        assert isinstance(quiet, perennial.NoChangeYet), quiet
        paused = await app.pause(watched, reason='surface: pause the watch')
        assert isinstance(paused, perennial.Applied), paused
        seen_paused = await app.wait_change(watched, after=token, max_wait=BOUND)
        # guarantee: P8-5
        assert isinstance(seen_paused, perennial.Seen), seen_paused
        assert isinstance(seen_paused.value.state, perennial.WorkflowRunPaused), seen_paused.value
        token = seen_paused.token
        resumed = await app.resume(watched, reason='surface: resume the watch')
        assert isinstance(resumed, perennial.Applied), resumed
        seen_open = await app.wait_change(watched, after=token, max_wait=BOUND)
        assert isinstance(seen_open, perennial.Seen) and isinstance(seen_open.value.state, perennial.WorkflowRunOpen), seen_open
        token = seen_open.token

        # wait_change wakes on QUARANTINED while wait does not return through it.
        quarantined = await when_range_open(lambda: app.start(prog.surface_quarantine, Label(label='bad')))
        assert isinstance(quarantined, perennial.Started), quarantined
        bad = quarantined.run
        change = await app.wait_change(bad, max_wait=BOUND)
        for _ in range(3):
            assert isinstance(change, perennial.Seen), change
            if isinstance(change.value.state, perennial.WorkflowRunQuarantined):
                break
            change = await app.wait_change(bad, after=change.token, max_wait=BOUND)
        # guarantee: R47p
        assert isinstance(change, perennial.Seen) and isinstance(change.value.state, perennial.WorkflowRunQuarantined), change
        waiting = await app.wait(bad, max_wait=timedelta(milliseconds=300))
        # guarantee: R47p
        assert isinstance(waiting, perennial.StillOpen), waiting
        # A token of another run is refused.
        crossed = await app.wait_change(bad, after=token, max_wait=BOUND)
        assert isinstance(crossed, perennial.NotRead) and isinstance(crossed.reason, perennial.TokenOfAnotherRun), crossed

        # wait_published of a durable run: the two publishes under one name, with NoNewValueYet between them.
        published_one = await app.wait_published(watched, PUB, max_wait=BOUND)
        # guarantee: R17p
        assert isinstance(published_one, perennial.Seen) and published_one.value == 'one', published_one
        token_pub = published_one.token
        none_yet = await app.wait_published(watched, PUB, after=token_pub, max_wait=APPEARS)
        assert isinstance(none_yet, perennial.NoNewValueYet), none_yet
        signal = await app.signal(watched, Go(note='publish two'), match_key='watch')
        assert isinstance(signal, perennial.Signaled), signal
        published_two = await app.wait_published(watched, PUB, after=token_pub, max_wait=BOUND)
        # guarantee: R17p
        assert isinstance(published_two, perennial.Seen) and published_two.value == 'two', published_two
        assert await wait_for_end(app, watched, bound=BOUND) == perennial.Completed(Done(label='watch'))
        watched_ended = await app.wait_published(watched, PUB, after=published_two.token, max_wait=BOUND)
        assert watched_ended == perennial.NoMoreValues(perennial.RunEndKind.COMPLETED), watched_ended

        # wait_published of a task run waits while the body stands at its gate, then sees the published value.
        sent = await when_range_open(lambda: app.send(prog.surface_pub_task, Label(label='pub-task')))
        assert isinstance(sent, perennial.Sent), sent
        task_run = sent.run
        task_none = await app.wait_published(task_run, PUB, max_wait=APPEARS)
        assert isinstance(task_none, perennial.NoNewValueYet), task_none
        ledger.open_gate(scenario.url, pub_gate('pub-task'))
        task_seen = await app.wait_published(task_run, PUB, max_wait=BOUND)
        # guarantee: R17p
        assert isinstance(task_seen, perennial.Seen) and task_seen.value == 'pub-task', task_seen
        task_after = await app.wait_published(task_run, PUB, after=task_seen.token, max_wait=BOUND)
        # The body ends after its publish, and the end answers the wait.
        assert task_after == perennial.NoMoreValues(perennial.RunEndKind.COMPLETED), task_after
        # A token of the durable run is refused on the task run.
        cross_published = await app.wait_published(task_run, PUB, after=published_two.token, max_wait=BOUND)
        assert isinstance(cross_published, perennial.NotRead), cross_published
        assert isinstance(cross_published.reason, perennial.TokenOfAnotherRun), cross_published
        assert await wait_for_end(app, task_run, bound=BOUND) == perennial.Completed(Done(label='pub-task'))

        cancel_bad = await app.cancel(bad, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='surface: end')
        assert isinstance(cancel_bad, perennial.Applied), cancel_bad


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_01_durable_context_calls_and_task_body_commands(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # The graph builder reads its origin and root origin for a caller-started graph.
        graph_start = await when_range_open(lambda: app.start(prog.surface_graph, Label(label='graph-origin')))
        assert isinstance(graph_start, perennial.Started), graph_start
        graph_end = await wait_for_end(app, graph_start.run, bound=BOUND)
        assert isinstance(graph_end, perennial.Completed) and isinstance(graph_end.value, OriginOut), graph_end
        # guarantee: T08p
        assert graph_end.value.origin == repr(perennial.SentByCaller()), graph_end.value
        # guarantee: T08p
        assert graph_end.value.root_origin == repr(perennial.SentByCaller()), graph_end.value

        # The durable context: send_keyed, state of a task run, origins, ChangeOf.end of a task and of a graph, cancel
        # of a task and fail of a workflow run. The fail target waits for its signal before the run fails it; the graph
        # target has ended before the flow reads its end.
        flow_graph = await when_range_open(lambda: app.start(prog.surface_graph, Label(label='flow:graph')))
        assert isinstance(flow_graph, perennial.Started), flow_graph
        graph_target_end = await wait_for_end(app, flow_graph.run, bound=BOUND)
        assert isinstance(graph_target_end, perennial.Completed) and isinstance(graph_target_end.value, OriginOut), graph_target_end
        fail_target = await when_range_open(lambda: app.start(prog.surface_versioned_1, Label(label='flow:fail')))
        assert isinstance(fail_target, perennial.Started), fail_target
        fail_ref = fail_target.run
        await wait_suspended_in(app, fail_ref, perennial.StepKind.WAIT_FOR_FIRST, what='the fail target waiting for Go')
        flow_start = await when_range_open(
            lambda: app.start(
                prog.surface_flow,
                FlowInput(
                    label='flow', fail_run_id=fail_ref.id.to_text(), graph_run_id=flow_graph.run.id.to_text()
                ),
            )
        )
        assert isinstance(flow_start, perennial.Started), flow_start
        flow_end = await wait_for_end(app, flow_start.run, bound=BOUND)
        assert isinstance(flow_end, perennial.Completed) and isinstance(flow_end.value, FlowOut), flow_end
        flow = flow_end.value
        # guarantee: T08p
        assert flow.origin == repr(perennial.SentByCaller()), flow
        # guarantee: T08p
        assert flow.root_origin == repr(perennial.SentByCaller()), flow
        # guarantee: S4
        assert flow.first_send == f'Sent:{flow.first_run_id}' and flow.second_send == f'Sent:{flow.second_run_id}', flow
        # guarantee: S4
        assert flow.first_run_id == flow.second_run_id, flow
        # guarantee: S5
        assert flow.conflict_send == f'KeyConflict:{flow.conflict_run_id}', flow
        # guarantee: S5
        assert flow.conflict_run_id == flow.first_run_id, flow
        assert flow.task_state.startswith('surface_echo:'), flow
        assert flow.task_end == 'Completed:flow:a', flow
        assert flow.graph_end == 'Completed:flow:graph', flow
        # guarantee: C15
        assert flow.cancel_result == 'Applied', flow
        # guarantee: C15
        assert flow.cancelled_end == 'Cancelled:CANCELLED_BY_RUN', flow
        # guarantee: X01p
        assert flow.fail_result == 'Applied', flow
        assert flow.fail_run_id == fail_ref.id.to_text(), flow
        failed_end = await wait_for_end(app, fail_ref, bound=BOUND)
        # guarantee: R42p
        assert isinstance(failed_end, perennial.NotCompleted), failed_end
        # guarantee: R42p
        assert isinstance(failed_end.reason, perennial.BuiltInFailure), failed_end
        # guarantee: R42p
        assert failed_end.reason.code is perennial.WorkflowFailureCause.FAILED_BY_RUN, failed_end

        # ctx.unblock and ctx.move_to_version in a durable body. The quarantine target is already quarantined; the
        # move target waits for its signal before the move.
        admin_quarantine_start = await when_range_open(
            lambda: app.start(prog.surface_quarantine, Label(label='admin:q'))
        )
        assert isinstance(admin_quarantine_start, perennial.Started), admin_quarantine_start
        admin_quarantine_run = admin_quarantine_start.run

        async def admin_quarantined_now() -> perennial.Quarantine | None:
            state = await app.state(admin_quarantine_run)
            if isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunQuarantined):
                return state.value.state.quarantine
            return None

        admin_quarantine = await wait_until(
            admin_quarantined_now, bound=BOUND, what='the admin quarantine target quarantined'
        )
        admin_move_start = await when_range_open(
            lambda: app.start(prog.surface_versioned_1, Label(label='admin:move'))
        )
        assert isinstance(admin_move_start, perennial.Started), admin_move_start
        admin_move_ref = admin_move_start.run
        await wait_suspended_in(
            app, admin_move_ref, perennial.StepKind.WAIT_FOR_FIRST, what='the move target waiting for Go'
        )
        admin_start = await when_range_open(
            lambda: app.start(
                prog.surface_admin_flow,
                AdminInput(
                    label='admin',
                    quarantine_run_id=admin_quarantine_run.id.to_text(),
                    quarantine_id=admin_quarantine.id.to_text(),
                    move_run_id=admin_move_ref.id.to_text(),
                ),
            )
        )
        assert isinstance(admin_start, perennial.Started), admin_start
        admin_end = await wait_for_end(app, admin_start.run, bound=BOUND)
        assert isinstance(admin_end, perennial.Completed) and isinstance(admin_end.value, AdminOut), admin_end
        admin = admin_end.value
        # guarantee: R41p
        assert admin.unblock_result == 'Applied', admin
        assert admin.cancel_after_unblock in ('Applied', 'AlreadyInTargetState'), admin
        admin_child_ref = prog.surface_quarantine.ref(admin_quarantine_run.id)
        admin_child_end = await wait_for_end(app, admin_child_ref, bound=BOUND)
        assert isinstance(admin_child_end, perennial.NotCompleted), admin_child_end
        assert isinstance(admin_child_end.reason, perennial.Cancelled), admin_child_end
        # guarantee: P8-10
        assert admin.move_result == 'VersionMoveRecorded', admin
        assert admin.move_run_id == admin_move_ref.id.to_text(), admin
        admin_signal = await app.signal(admin_move_ref, Go(note='moved'), match_key='admin:move')
        assert isinstance(admin_signal, perennial.Signaled), admin_signal
        admin_moved_end = await wait_for_end(app, admin_move_ref, bound=BOUND)
        # guarantee: P8-10
        assert (
            isinstance(admin_moved_end, perennial.Completed)
            and admin_moved_end.value == Versioned(label='admin:move', version=2)
        ), admin_moved_end

        # A task body's no-wait app issues commands on runs that the caller and the body made.
        quarantine_start = await when_range_open(
            lambda: app.start(prog.surface_quarantine, Label(label='command-quarantine'))
        )
        assert isinstance(quarantine_start, perennial.Started), quarantine_start
        quarantine_run = quarantine_start.run

        async def quarantined_now() -> perennial.Quarantine | None:
            state = await app.state(quarantine_run)
            if isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunQuarantined):
                return state.value.state.quarantine
            return None

        quarantine = await wait_until(quarantined_now, bound=BOUND, what='the command target quarantined')
        command_in = CommandIn(
            quarantine_run_id=quarantine_run.id.to_text(), quarantine_id=quarantine.id.to_text()
        )
        command_sent = await when_range_open(lambda: app.send(prog.surface_commands, command_in))
        assert isinstance(command_sent, perennial.Sent), command_sent
        command_end = await wait_for_end(app, command_sent.run, bound=BOUND)
        assert isinstance(command_end, perennial.Completed) and isinstance(command_end.value, CommandReport), command_end
        report = command_end.value
        # guarantee: C16
        assert report.cancel_task == 'Applied' and report.cancel_workflow == 'Applied', report
        # guarantee: G7
        assert report.pause == 'Applied' and report.resume == 'Applied', report
        # guarantee: R41p
        assert report.unblock == 'Applied', report
        # guarantee: X01p
        assert report.fail == 'Applied', report
        assert report.request_end == 'EndRequestRecorded', report
        # guarantee: P8-10
        assert report.move_to_version == 'VersionMoveRecorded', report
        moved_parsed = perennial.WorkflowRunId.parse(report.moved_run_id)
        assert isinstance(moved_parsed, perennial.Ok), moved_parsed
        moved_ref = prog.surface_versioned_1.ref(moved_parsed.value)
        moved_label = f'{command_in.quarantine_run_id}:move'
        await wait_suspended_in(app, moved_ref, perennial.StepKind.WAIT_FOR_FIRST, what='the moved run waiting for Go')
        moved_signal = await app.signal(moved_ref, Go(note='moved'), match_key=moved_label)
        assert isinstance(moved_signal, perennial.Signaled), moved_signal
        moved_end = await wait_for_end(app, moved_ref, bound=BOUND)
        # guarantee: P8-10
        assert isinstance(moved_end, perennial.Completed) and moved_end.value == Versioned(label=moved_label, version=2), moved_end

        # The task body unblocked this run and its body faults again: the fail goes in only when the run reads a
        # second quarantine.
        async def quarantined_again() -> perennial.Quarantine | None:
            current = await quarantined_now()
            return current if current is not None and current.id != quarantine.id else None

        await wait_until(quarantined_again, bound=BOUND, what='the unblocked command target quarantined again')
        failed_quarantined = await app.fail(
            quarantine_run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='surface: fail quarantined'
        )
        # guarantee: R42p
        assert isinstance(failed_quarantined, perennial.Applied), failed_quarantined
        await wait_for_end(app, quarantine_run, bound=BOUND)
        await inv.check_workflow_not_completed(
            app,
            quarantine_run,
            perennial.RunEndKind.FAILED,
            perennial.BuiltInFailure,
            perennial.WorkflowFailureCause.FAILED_BY_OPERATOR,
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_ending_run_refuses_fail_and_resume_and_cancel_widens_policy(scenario: Scenario) -> None:
    from tests.e2e.scenarios.helpers_e import wait_body_keys
    from tests.e2e.scenarios.programs.common import Mode
    from tests.e2e.scenarios.programs.reviews import ARCHIVE_QUEUE_NAME, Label as ReviewLabel, program as review_program

    prog = review_program(Mode.SHARED_ASYNC)
    url = scenario.url
    worker = scenario.workers.start('tests.e2e.scenarios.programs.reviews:app_shared_async', name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        paused = await app.queues.pause(ARCHIVE_QUEUE_NAME, reason='keep hook waiting')
        assert isinstance(paused, perennial.Applied), paused
        started = await when_range_open(lambda: app.start(prog.review_case, ReviewLabel(label='ENDING-CMD')))
        assert isinstance(started, perennial.Started), started
        run = started.run
        await wait_body_keys(url, 'score', {'ENDING-CMD'})

        entering = await app.cancel(
            run, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='enter ending'
        )
        assert isinstance(entering, perennial.Applied), entering
        state = await app.state(run)
        assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunOpen), state
        assert state.value.state.code is perennial.WorkflowRunStateCode.ENDING, state

        failed = await app.fail(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='fail while ending')
        # guarantee: R42p
        assert isinstance(failed, perennial.NotApplied), failed
        assert isinstance(failed.reason, perennial.CommandNotAllowedInState), failed
        assert failed.reason.state is perennial.WorkflowRunStateCode.ENDING, failed

        resumed = await app.resume(run, reason='resume while ending')
        # guarantee: G7
        assert isinstance(resumed, perennial.NotApplied), resumed
        assert isinstance(resumed.reason, perennial.CommandNotAllowedInState), resumed
        assert resumed.reason.state is perennial.WorkflowRunStateCode.ENDING, resumed

        widened = await app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='widen ending policy'
        )
        # guarantee: R42p
        assert isinstance(widened, perennial.Applied), widened

        ledger.open_gate(url, 'score:ENDING-CMD')
        ledger.open_gate(url, 'notify:ENDING-CMD')
        ended = await app.wait(run, max_wait=BOUND)
        assert isinstance(ended, perennial.NotCompleted), ended
        assert isinstance(ended.reason, perennial.Cancelled), ended


REPOLL_SLICE: Final = timedelta(seconds=1)
"""The time between two reads of a `wait_change` that hears no notice (`DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE` of
core/store/src/broker/workflow_waits.rs). It reads the run when it begins, and then at each notice or slice."""
WAIT_BEGINS: Final = timedelta(milliseconds=100)
"""Engine tuning: the pause between the call of `wait_change` and the signal, so that the wait has read the run at its
begin. A shorter pause makes more rounds in which that read finds the quarantine: such a round shows nothing and passes. It
never makes a round of a product with the notice fail."""
NOTICE_ROOM: Final = REPOLL_SLICE / 2
"""The least time that the notice of a quarantine has before the next read of a wait that hears nothing. A round whose
quarantine came later (a loaded machine) does not show which of the two ended the wait. Measured with three test processes
at once on 16 cores at a load of 40, five rounds: the quarantine came 0.136 to 0.149 s after the call (0.1 s of it is
`WAIT_BEGINS`), and the wait returned 0.008 to 0.014 s after the quarantine."""
QUARANTINE_ROUNDS: Final = 5
"""Engine tuning: one round that shows the return is enough; more rounds make a run with none of them less likely."""


@dataclass(frozen=True)
class QuarantineRound:
    """The database times of one round: before the call of `wait_change`, of the quarantine, and after its return."""

    called_at: datetime
    quarantined_at: datetime
    returned_at: datetime


async def _database_time(app: perennial.AsyncPerennial) -> datetime:
    found = await app.ops.database_time()
    assert isinstance(found, perennial.Found), found
    return found.value


async def _quarantine_round(
    app: perennial.AsyncPerennial, prog: fault_on_signal.Program, label: fault_on_signal.Label
) -> QuarantineRound:
    """Wait for the next change of an open run, then let its code fail: the wait returns the quarantined state."""
    started = await when_range_open(lambda: app.start(prog.fault_on_signal, label))
    assert isinstance(started, perennial.Started), started
    run = started.run
    await wait_suspended_in(app, run, perennial.StepKind.WAIT_FOR_FIRST, what=f'{label} waits for its signal')
    seen = await app.wait_change(run, max_wait=BOUND)
    assert isinstance(seen, perennial.Seen) and isinstance(seen.value.state, perennial.WorkflowRunOpen), seen

    called_at = await _database_time(app)
    waiting = asyncio.create_task(app.wait_change(run, after=seen.token, max_wait=BOUND))
    await asyncio.sleep(WAIT_BEGINS.total_seconds())
    assert not waiting.done(), f'wait_change returned before any change: {waiting.result()}'
    failed = await app.signal(run, fault_on_signal.Fail(note='fail'))
    assert isinstance(failed, perennial.Signaled), failed
    change = await waiting
    returned_at = await _database_time(app)
    # guarantee: R47p
    assert isinstance(change, perennial.Seen) and isinstance(change.value.state, perennial.WorkflowRunQuarantined), change
    [quarantined_at] = [
        at for at, event in await inv.history(app, run) if isinstance(event, perennial.WorkflowRunQuarantinedEvent)
    ]
    assert isinstance(await app.wait(run, max_wait=APPEARS), perennial.StillOpen)
    ended = await app.cancel(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='surface: end')
    assert isinstance(ended, perennial.Applied), ended
    return QuarantineRound(called_at=called_at, quarantined_at=quarantined_at, returned_at=returned_at)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_01_wait_change_returns_at_once_when_the_run_is_quarantined(scenario: Scenario) -> None:
    """A caller waits for the next change of a run that has not failed yet; the run is then quarantined by a fault in its
    code. The wait returns the quarantined state at the notice of the change, before a wait that heard nothing would
    read the run again, and `wait` on the same run goes on."""
    prog = fault_on_signal.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.fault_on_signal:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        rounds = [
            await _quarantine_round(app, prog, fault_on_signal.Label(label=f'round-{number}'))
            for number in range(QUARANTINE_ROUNDS)
        ]
        shown = [done for done in rounds if done.quarantined_at - done.called_at < NOTICE_ROOM]
        assert shown, f'no round quarantined its run within {NOTICE_ROOM} of the call of wait_change: {rounds}'
        # guarantee: R47p
        assert all(done.returned_at - done.called_at < REPOLL_SLICE for done in shown), (
            f'wait_change returned at the next read of a wait that hears no notice: {shown}'
        )
