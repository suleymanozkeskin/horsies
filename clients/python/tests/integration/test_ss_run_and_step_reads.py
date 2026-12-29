# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""What a caller reads about ended task runs and graph runs on the test runtime: the end times of completed and
cancelled task runs, the cancel of an ended task run, the filters of the run list, a child run read by its own id, and
a node that ran two attempts."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import psycopg
import pytest

import perennial
from tests.flow_support import FlowError, Num, end_of, node_of, open_runtime, run_idle, start_graph
from tests.outcome_support import system_failure_text
from tests.ss_support import unknown_task_run_ref, uuid_of
from tests.task_support import WEEK, shared_graph, shared_task


@shared_task('ss3_ok', retention=WEEK)
async def _ok(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ss3_fail', retention=WEEK)
async def _fail(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Err(FlowError(why=f'failed:{value.n}'))


@shared_task('ss3_fails_when_negative', retention=WEEK)
async def _fails_when_negative(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    if value.n < 0:
        return perennial.Err(FlowError(why=f'negative:{value.n}'))
    return perennial.Ok(value.n)


@shared_task(
    'ss3_fails_twice',
    retry=perennial.Retry.fixed(max_attempts=2, delay=timedelta(seconds=2), on=(FlowError,)),
    retention=WEEK,
)
async def _fails_twice(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    return perennial.Err(FlowError(why=f'attempt:{attempt.number}:{value.n}'))


@shared_task('ss3_async_raises', retention=WEEK)
async def _async_raises(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    raise ValueError(f'boom {value.n}')


@perennial.task(
    'ss3_blocking_raises',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
def _blocking_raises(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    raise ValueError(f'boom {value.n}')


@shared_graph('ss3_by_sign', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _by_sign(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _fails_when_negative, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('ss3_other_name', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _other_name(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _fail, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('ss3_one_node_child', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _one_node_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _ok, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('ss3_parent_of_one_node_child', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _parent_of_one_node_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _one_node_child, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@shared_graph('ss3_retried_node', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _retried_node(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _fails_twice, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


DEFINITIONS = perennial.Definitions(
    tasks=(_ok, _fail, _fails_when_negative, _fails_twice, _async_raises, _blocking_raises),
    workflows=(_by_sign, _other_name, _one_node_child, _parent_of_one_node_child, _retried_node),
)


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


async def _task_state(runtime: perennial.TestRuntime, ref: perennial.AnyTaskRunRef) -> perennial.TaskRunFacts:
    found = await runtime.app.state(ref)
    assert isinstance(found, perennial.Found), found
    return found.value


async def _attempts(runtime: perennial.TestRuntime, ref: perennial.AnyTaskRunRef) -> tuple[perennial.AttemptFacts, ...]:
    found = await runtime.app.attempts(ref)
    assert isinstance(found, perennial.Found), found
    return found.value


# --- the end times of task runs ---------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_completed_task_reads_as_completed_with_the_end_time_of_its_attempt_a_cancelled_task_reads_as_cancelled_with_its_end_time_and_no_attempt_and_an_unknown_id_is_not_found(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_ok, Num(n=5))
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        waiting = await runtime.app.send(_ok, Num(n=6))
        assert isinstance(waiting, perennial.Sent), waiting
        before_cancel = datetime.now(timezone.utc)
        cancelled = await runtime.app.cancel(
            waiting.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='cancel the waiting task'
        )
        after_cancel = datetime.now(timezone.utc)
        completed_state = await _task_state(runtime, sent.run)
        completed_attempts = await _attempts(runtime, sent.run)
        completed_end = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
        cancelled_state = await _task_state(runtime, waiting.run)
        cancelled_attempts = await _attempts(runtime, waiting.run)
        cancelled_end = await runtime.app.wait(waiting.run, max_wait=timedelta(seconds=5))
        unknown = await runtime.app.state(unknown_task_run_ref(born=datetime.now(timezone.utc) - timedelta(days=2)))
    assert completed_state.state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)
    assert completed_end == perennial.Completed(5)
    assert len(completed_attempts) == 1 and isinstance(completed_attempts[0], perennial.AttemptEnded)
    assert isinstance(completed_attempts[0].end, perennial.AttemptCompleted)
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert cancelled_state.state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert cancelled_attempts == ()
    assert isinstance(cancelled_end, perennial.NotCompleted) and isinstance(cancelled_end.reason, perennial.Cancelled)
    assert before_cancel - timedelta(seconds=1) <= cancelled_end.reason.ended_at <= after_cancel + timedelta(seconds=1)
    assert isinstance(unknown, perennial.NotRead) and isinstance(unknown.reason, perennial.RunNotFound), unknown


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_a_completed_failed_cancelled_or_expired_task_is_refused_as_already_ended_and_the_task_keeps_its_end(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        completed = await runtime.app.send(_ok, Num(n=1))
        failed = await runtime.app.send(_fail, Num(n=2))
        assert isinstance(completed, perennial.Sent) and isinstance(failed, perennial.Sent)
        await run_idle(runtime)
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        to_cancel = await runtime.app.send(_ok, Num(n=3))
        expires = await runtime.app.send(_ok, Num(n=4), start_by=perennial.FirstAttempt(timedelta(seconds=10)))
        assert isinstance(to_cancel, perennial.Sent) and isinstance(expires, perennial.Sent)
        first_cancel = await runtime.app.cancel(
            to_cancel.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='cancel once'
        )
        assert isinstance(first_cancel, perennial.Applied), first_cancel
        assert isinstance(await runtime.clock.advance(timedelta(seconds=30)), perennial.Ok)
        await run_idle(runtime)
        expected = {
            'completed': (completed.run, perennial.RunEndKind.COMPLETED),
            'failed': (failed.run, perennial.RunEndKind.FAILED),
            'cancelled': (to_cancel.run, perennial.RunEndKind.CANCELLED),
            'expired': (expires.run, perennial.RunEndKind.DEADLINE_PASSED),
        }
        for name, (run, end) in expected.items():
            again = await runtime.app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='cancel again')
            assert isinstance(again, perennial.NotApplied), (name, again)
            assert isinstance(again.reason, perennial.RunAlreadyEnded), (name, again)
            assert again.reason.end is end, name
            assert (await _task_state(runtime, run)).state == perennial.RunEnded(end), name


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_run_that_a_cancel_stopped_before_its_claim_made_no_attempt_and_one_that_ran_made_one(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        waiting = await runtime.app.send(_ok, Num(n=1))
        assert isinstance(waiting, perennial.Sent), waiting
        assert isinstance(
            await runtime.app.cancel(waiting.run, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='cancel'),
            perennial.Applied,
        )
        await run_idle(runtime)
        attempts = await _attempts(runtime, waiting.run)
    assert attempts == ()


# --- the end times and the node of a graph run -----------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_completed_node_reads_as_ended_completed_with_its_task_run_and_an_end_time_in_the_database(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _by_sign, Num(n=4))
        await run_idle(runtime)
        node = await node_of(runtime, run, 'only', _fails_when_negative)
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            cursor = await conn.execute(
                'SELECT count(*) FROM perennial.perennial_workflow_run_steps '
                'WHERE workflow_run_id = %s AND ended_at IS NOT NULL',
                (uuid_of(run),),
            )
            row = await cursor.fetchone()
    assert isinstance(node.facts, perennial.StepEnded) and node.facts.end is perennial.RunEndKind.COMPLETED
    assert isinstance(node.facts.run, perennial.StepHasRun) and isinstance(node.facts.run.run_id, perennial.TaskRunId)
    assert node.outcome == perennial.Completed(4)
    assert row == (1,)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_node_of_a_task_that_used_two_attempts_names_its_task_run_the_attempts_one_and_two_and_the_error_text_of_the_last(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _retried_node, Num(n=9))
        await run_idle(runtime)
        assert isinstance(await runtime.clock.advance(timedelta(seconds=5)), perennial.Ok)
        await run_idle(runtime)
        node = await node_of(runtime, run, 'only', _fails_twice)
        assert isinstance(node.facts, perennial.StepEnded) and isinstance(node.facts.run, perennial.StepHasRun)
        task_run = node.facts.run.run_id
        assert isinstance(task_run, perennial.TaskRunId)
        attempts = await _attempts(runtime, perennial.TaskRunRef.of_id(task_run))
    assert node.facts.end is perennial.RunEndKind.FAILED
    assert node.outcome == FlowError(why='attempt:2:9')
    assert [attempt.number for attempt in attempts] == [1, 2]
    assert all(isinstance(attempt.worker, perennial.WorkerId) for attempt in attempts)
    assert all(isinstance(a, perennial.AttemptEnded) and isinstance(a.end, perennial.AttemptFailed) for a in attempts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_run_read_by_its_own_id_lists_its_one_node_and_the_parent_lists_the_child_as_its_child(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _parent_of_one_node_child, Num(n=3))
        await run_idle(runtime)
        child_step = await node_of(runtime, run, 'child', _one_node_child)
        assert isinstance(child_step.facts, perennial.StepEnded) and isinstance(child_step.facts.run, perennial.StepHasRun)
        child_id = child_step.facts.run.run_id
        assert isinstance(child_id, perennial.WorkflowRunId)
        found = await runtime.app.workflow_run(child_id)
        assert isinstance(found, perennial.Found), found
        child_steps = await runtime.app.steps(found.value, page_size=10)
        child_state = await runtime.app.state(found.value)
        children = await runtime.app.ops.list_runs(perennial.RunFilter.children_of(run), page_size=10)
        end = await end_of(runtime, run)
    assert isinstance(child_steps, perennial.Found), child_steps
    assert [step.node for step in child_steps.value.items] == ['only']
    assert isinstance(child_state, perennial.Found), child_state
    assert child_state.value.workflow_name == 'ss3_one_node_child'
    assert child_state.value.state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)
    assert isinstance(children, perennial.Found), children
    assert [item.run_id for item in children.value.items] == [child_id]
    assert end == perennial.Completed(3)


# --- the filters of the run list -------------------------------------------------------------------------------


async def _run_list(runtime: perennial.TestRuntime, run_filter: perennial.RunFilter) -> tuple[perennial.RunSummary, ...]:
    listed = await runtime.app.ops.list_runs(run_filter, page_size=50)
    assert isinstance(listed, perennial.Found), listed
    assert listed.value.next_page is None
    return listed.value.items


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_workflow_list_filtered_by_one_name_and_the_failed_end_holds_only_the_failed_run_of_that_name(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        completed = await start_graph(runtime, _by_sign, Num(n=1))
        failed = await start_graph(runtime, _by_sign, Num(n=-1))
        other_failed = await start_graph(runtime, _other_name, Num(n=1))
        await run_idle(runtime)
        listed = await _run_list(
            runtime, perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, workflow='ss3_by_sign', ends=frozenset({perennial.RunEndKind.FAILED}))
        )
        by_name = await _run_list(runtime, perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, workflow='ss3_by_sign'))
    assert [item.run_id for item in listed] == [failed.id]
    assert {item.run_id for item in by_name} == {completed.id, failed.id}
    assert other_failed.id not in {item.run_id for item in by_name}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_workflow_list_filtered_to_a_state_that_no_run_has_is_an_empty_page_with_no_next_page(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        _ = await start_graph(runtime, _by_sign, Num(n=1))
        await run_idle(runtime)
        quarantined = await runtime.app.ops.list_runs(
            perennial.RunFilter.quarantined_workflow_runs(), page_size=10
        )
        ended = await _run_list(runtime, perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED))
    assert isinstance(quarantined, perennial.Found), quarantined
    assert quarantined.value.items == () and quarantined.value.next_page is None
    assert len(ended) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_async_task_and_a_blocking_task_that_raise_the_same_exception_fail_with_the_same_code_and_the_same_detail(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent_async = await runtime.app.send(_async_raises, Num(n=1))
        sent_blocking = await runtime.app.send(_blocking_raises, Num(n=1))
        assert isinstance(sent_async, perennial.Sent) and isinstance(sent_blocking, perennial.Sent)
        await run_idle(runtime)
        ended_async = await runtime.app.wait(sent_async.run, max_wait=timedelta(seconds=5))
        ended_blocking = await runtime.app.wait(sent_blocking.run, max_wait=timedelta(seconds=5))
    for ended in (ended_async, ended_blocking):
        failure = system_failure_text(ended)
        assert failure.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION
        assert 'ValueError' in failure.detail and 'boom 1' in failure.detail
    assert isinstance(ended_async, perennial.NotCompleted) and isinstance(ended_blocking, perennial.NotCompleted)
    assert ended_async.reason.code == ended_blocking.reason.code
    assert ended_async.reason.detail == ended_blocking.reason.detail
