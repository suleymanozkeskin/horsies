"""The run of a step read: an open step answers one of three run cases, an ended step one of two.

The pure part decodes step rows of the core's wire form. The database part reads the steps of real runs on the test runtime.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

import pytest

import perennial
from perennial._catalog import wire_ops as wo
from perennial.core.wire_reads import StepRunRule, step_run_rule_of
# SAFETY: the test pins the private wire decoder `_step_facts_from_wire`; no public name exposes it
from perennial.core.wire_reads import _step_facts_from_wire  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

_Q = perennial.Queue('sr_main', priority=1)
_Q_WF = perennial.Queue('sr_wf', priority=2)
_NOW = datetime(2026, 12, 17, tzinfo=timezone.utc)
_RUN_UUID = uuid.UUID('00000000-0000-0000-0000-0000000000aa')


def _row(
    kind: str,
    state: str,
    *,
    task_run_id: uuid.UUID | None = None,
    child_workflow_run_id: uuid.UUID | None = None,
    target_workflow_run_id: uuid.UUID | None = None,
    end: str | None = None,
    ended_at: datetime | Literal['BY_THE_STATE'] | None = 'BY_THE_STATE',
) -> wo.ReadStepsAnsItemsItem:
    ended = state in ('SUCCEEDED', 'FAILED', 'CANCELLED')
    return wo.ReadStepsAnsItemsItem(
        workflow_run_id=uuid.uuid4(),
        step_seq=3,
        kind=kind,  # pyright: ignore[reportArgumentType]  # SAFETY: every caller passes a member of the wire kind set
        state=state,  # pyright: ignore[reportArgumentType]  # SAFETY: every caller passes a member of the wire state set
        task_run_id=task_run_id,
        child_workflow_run_id=child_workflow_run_id,
        target_workflow_run_id=target_workflow_run_id,
        ended_at=(_NOW if ended else None) if ended_at == 'BY_THE_STATE' else ended_at,
        recorded_at=_NOW,
        end=end,  # pyright: ignore[reportArgumentType]  # SAFETY: every caller passes None or a member of the wire end set
    )


# --- the kind rule -----------------------------------------------------------------------------------------------


def test_every_step_kind_has_one_run_rule() -> None:
    rules = {kind: step_run_rule_of(kind) for kind in perennial.StepKind}
    assert len(rules) == len(perennial.StepKind)
    may = {kind for kind, rule in rules.items() if rule is StepRunRule.MAY_MAKE_A_RUN}
    assert may == {
        perennial.StepKind.TASK, perennial.StepKind.INLINE_TASK, perennial.StepKind.DATABASE_STEP, perennial.StepKind.CHILD,
        perennial.StepKind.SEND, perennial.StepKind.START, perennial.StepKind.SIGNAL, perennial.StepKind.SIGNAL_OR_START,
        perennial.StepKind.RECORDED_COMMAND,
    }
    never = {kind for kind, rule in rules.items() if rule is StepRunRule.NEVER_MAKES_A_RUN}
    assert never == set(perennial.StepKind) - may


def test_an_open_task_step_without_a_run_id_has_not_made_its_run_yet() -> None:
    facts = _step_facts_from_wire(_row('TASK', 'PENDING'))
    assert isinstance(facts, perennial.StepOpen)
    assert facts.run == perennial.StepRunNotMadeYet()


def test_an_open_task_step_with_a_run_id_has_a_run() -> None:
    facts = _step_facts_from_wire(_row('TASK', 'STARTED', task_run_id=_RUN_UUID))
    assert isinstance(facts, perennial.StepOpen)
    assert isinstance(facts.run, perennial.StepHasRun)
    assert isinstance(facts.run.run_id, perennial.TaskRunId)


def test_an_open_sleep_step_has_no_run() -> None:
    facts = _step_facts_from_wire(_row('SLEEP', 'STARTED'))
    assert isinstance(facts, perennial.StepOpen)
    assert facts.run == perennial.StepHasNoRun()


def test_an_ended_sleep_step_has_no_run() -> None:
    facts = _step_facts_from_wire(_row('SLEEP', 'SUCCEEDED', end='COMPLETED'))
    assert isinstance(facts, perennial.StepEnded)
    assert facts.run == perennial.StepHasNoRun()
    assert str(facts) == 'ENDED SUCCEEDED COMPLETED'


def test_an_ended_task_step_has_its_run() -> None:
    facts = _step_facts_from_wire(_row('TASK', 'FAILED', task_run_id=_RUN_UUID, end='FAILED'))
    assert isinstance(facts, perennial.StepEnded)
    assert isinstance(facts.run, perennial.StepHasRun)
    assert str(facts) == 'ENDED FAILED FAILED'


def test_an_ended_step_fact_carries_its_end_time_apart_from_recorded_at() -> None:
    end_time = _NOW + timedelta(seconds=7)
    facts = _step_facts_from_wire(_row('TASK', 'SUCCEEDED', task_run_id=_RUN_UUID, end='COMPLETED', ended_at=end_time))
    assert isinstance(facts, perennial.StepEnded)
    assert facts.recorded_at == _NOW
    assert facts.ended_at == end_time


def test_an_ended_step_without_an_end_time_is_a_defect_that_names_the_step() -> None:
    row = _row('TASK', 'SUCCEEDED', task_run_id=_RUN_UUID, end='COMPLETED', ended_at=None)
    with pytest.raises(perennial.PerennialDefect, match='step 3 in state SUCCEEDED has no end time'):
        _step_facts_from_wire(row)


@pytest.mark.parametrize('kind', ['TASK', 'INLINE_TASK', 'DATABASE_STEP', 'CHILD'])
def test_an_ended_step_of_a_kind_that_may_make_a_run_has_no_run_when_the_core_named_none(kind: str) -> None:
    facts = _step_facts_from_wire(_row(kind, 'FAILED', end='FAILED'))
    assert isinstance(facts, perennial.StepEnded)
    assert facts.run == perennial.StepHasNoRun()
    assert str(facts) == 'ENDED FAILED FAILED'


def test_a_sleep_step_that_names_a_run_is_a_defect_that_names_the_step() -> None:
    with pytest.raises(perennial.PerennialDefect, match='step 3 of kind SLEEP has no run'):
        _step_facts_from_wire(_row('SLEEP', 'SUCCEEDED', task_run_id=_RUN_UUID, end='COMPLETED'))


def test_a_refused_call_step_has_no_run_and_an_accepted_one_has_its_target() -> None:
    refused = _step_facts_from_wire(_row('START', 'FAILED', end='FAILED'))
    assert isinstance(refused, perennial.StepEnded) and refused.run == perennial.StepHasNoRun()
    accepted = _step_facts_from_wire(_row('START', 'SUCCEEDED', target_workflow_run_id=_RUN_UUID, end='COMPLETED'))
    assert isinstance(accepted, perennial.StepEnded) and isinstance(accepted.run, perennial.StepHasRun)
    assert isinstance(accepted.run.run_id, perennial.WorkflowRunId)


@pytest.mark.parametrize(
    ('end', 'text'),
    [
        ('COMPLETED', 'ENDED SUCCEEDED COMPLETED'),
        ('FAILED', 'ENDED FAILED FAILED'),
        ('DEADLINE_PASSED', 'ENDED FAILED DEADLINE_PASSED'),
        ('CANCELLED', 'ENDED CANCELLED CANCELLED'),
    ],
)
def test_the_state_word_of_an_ended_step_is_derived_from_its_end(end: str, text: str) -> None:
    facts = _step_facts_from_wire(_row('CHILD', 'FAILED', child_workflow_run_id=_RUN_UUID, end=end))
    assert isinstance(facts, perennial.StepEnded)
    assert str(facts) == text
    assert not hasattr(facts, 'state')


# --- real runs on the test runtime -------------------------------------------------------------------------------


@perennial.task(
    'sr_double',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _sr_double(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x * 2)


@perennial.durable_function(
    'sr_child',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _sr_child(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    await ctx.sleep(timedelta(minutes=30))
    return perennial.Ok(x)


@dataclass(frozen=True)
class _SrIn:
    mode: str


@perennial.durable_function(
    'sr_parent',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    other_targets=(_sr_double, _sr_child),
)
async def _sr_parent(ctx: perennial.AsyncWorkflowContext, data: _SrIn) -> perennial.WorkflowResult[int]:
    if data.mode == 'SLEEP_THEN_TASK':
        await ctx.sleep(timedelta(minutes=5))
        done = await ctx.run_step(_sr_double, 4)
        assert isinstance(done, perennial.Completed), done
        return perennial.Ok(done.value)
    if data.mode == 'RUN_CHILD':
        waited = await ctx.run_child(_sr_child, 1)
        assert isinstance(waited, perennial.Completed), waited
        return perennial.Ok(waited.value)
    pending = await ctx.start_child(_sr_child, 2, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
    _ = pending
    return perennial.Ok(0)


@perennial.graph(
    'sr_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    check_inputs=(_SrIn(mode='GRAPH'),),
)
def _sr_graph(b: perennial.GraphBuilder, data: _SrIn) -> perennial.GraphEnd[int]:
    _ = data
    first = b.task('first', _sr_double, 1)
    second = b.task('second', _sr_double, 2, waits_for=perennial.AllOf(first))
    return b.end(output=second, completes_when=perennial.AllOf(second))


_CAP_TASK = perennial.RunLimit('sr_cap_task', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
_CAP_CHILD = perennial.RunLimit('sr_cap_child', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)


@perennial.task(
    'sr_limited',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    run_limit=_CAP_TASK,
)
async def _sr_limited(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


@perennial.durable_function(
    'sr_limited_child',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    run_limit=_CAP_CHILD,
)
async def _sr_limited_child(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    await ctx.sleep(timedelta(minutes=30))
    return perennial.Ok(x)


@perennial.durable_function(
    'sr_refused_parent',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    other_targets=(_sr_limited, _sr_limited_child),
)
async def _sr_refused_parent(ctx: perennial.AsyncWorkflowContext, data: _SrIn) -> perennial.WorkflowResult[int]:
    if data.mode == 'TASK':
        refused_task = await ctx.run_step(_sr_limited, 1)
        assert not isinstance(refused_task, perennial.Completed), refused_task
        return perennial.Ok(0)
    if data.mode in ('CHILD_NO_WAIT', 'CHILD_WAIT', 'CHILD_STOP'):
        child = await ctx.start_child(_sr_limited_child, 1, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
        await ctx.sleep(timedelta(seconds=1))
        if data.mode == 'CHILD_WAIT':
            answers = await ctx.wait_all(child)
            match answers[0]:
                case perennial.NotCompleted(reason=reason):
                    assert isinstance(reason, perennial.BuiltInFailure), reason
                case other:
                    raise AssertionError(f'the refused child ended {other!r}')
        if data.mode == 'CHILD_STOP':
            await ctx.stop_steps(child)
        return perennial.Ok(0)
    refused_child = await ctx.run_child(_sr_limited_child, 1)
    assert not isinstance(refused_child, perennial.Completed), refused_child
    return perennial.Ok(0)


@dataclass(frozen=True)
class _SrLateIn:
    late_at: datetime


@perennial.graph(
    'sr_late_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    check_inputs=(_SrLateIn(late_at=datetime(2100, 1, 1, tzinfo=timezone.utc)),),
)
def _sr_late_graph(b: perennial.GraphBuilder, data: _SrLateIn) -> perennial.GraphEnd[int]:
    nap = b.sleep('nap', timedelta(minutes=1))
    late = b.task(
        'late', _sr_double, 1, waits_for=perennial.AllOf(nap), start_by=perennial.FirstAttempt(data.late_at)
    )
    return b.end(output=late, completes_when=perennial.AllOf(late))


_DEFS = perennial.Definitions(
    tasks=(_sr_double, _sr_limited),
    workflows=(_sr_parent, _sr_child, _sr_graph, _sr_refused_parent, _sr_limited_child, _sr_late_graph),
)


async def _steps_of(rt: perennial.TestRuntime, run: perennial.AnyDurableRunRef | perennial.GraphRunRef[object, object]) -> list[perennial.StepFacts]:
    page = await rt.app.steps(run, page_size=50)
    assert isinstance(page, perennial.Found), page
    return list(page.value.items)


def _step_of_kind(steps: list[perennial.StepFacts], kind: perennial.StepKind) -> perennial.StepFacts:
    found = [s for s in steps if s.kind is kind]
    assert len(found) == 1, (kind, steps)
    return found[0]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_open_sleep_ended_sleep_and_ended_task_steps(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_sr_parent, _SrIn(mode='SLEEP_THEN_TASK'))
        assert isinstance(started, perennial.Started), started
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)

        open_sleep = _step_of_kind(await _steps_of(rt, started.run), perennial.StepKind.SLEEP)
        assert isinstance(open_sleep, perennial.StepOpen)
        assert open_sleep.run == perennial.StepHasNoRun()

        assert isinstance(await rt.clock.advance(timedelta(minutes=6)), perennial.Ok)
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)

        steps = await _steps_of(rt, started.run)
        ended_sleep = _step_of_kind(steps, perennial.StepKind.SLEEP)
        assert isinstance(ended_sleep, perennial.StepEnded)
        assert ended_sleep.run == perennial.StepHasNoRun()
        assert str(ended_sleep) == 'ENDED SUCCEEDED COMPLETED'
        ended_task = _step_of_kind(steps, perennial.StepKind.TASK)
        assert isinstance(ended_task, perennial.StepEnded)
        assert isinstance(ended_task.run, perennial.StepHasRun)
        assert isinstance(ended_task.run.run_id, perennial.TaskRunId)
        assert str(ended_task) == 'ENDED SUCCEEDED COMPLETED'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_paused_run_starts_no_new_task_step_after_its_sleep_and_resumes_at_that_call(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_sr_parent, _SrIn(mode='SLEEP_THEN_TASK'))
        assert isinstance(started, perennial.Started), started
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        paused = await rt.app.pause(started.run, reason='hold the task step')
        assert isinstance(paused, perennial.Applied), paused
        assert isinstance(await rt.clock.advance(timedelta(minutes=6)), perennial.Ok)
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        while_paused = await _steps_of(rt, started.run)
        assert [step.kind for step in while_paused] == [perennial.StepKind.SLEEP], while_paused
        state = await rt.app.state(started.run)
        assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunPaused), state
        listed = await rt.app.ops.list_runs(perennial.RunFilter.open_workflow_runs(workflow=_sr_parent), page_size=20)
        assert isinstance(listed, perennial.Found), listed
        summaries = [row for row in listed.value.items if isinstance(row, perennial.WorkflowRunSummary)]
        assert len(summaries) == 1 and summaries[0].run_id == started.run.id, summaries
        assert summaries[0].state == perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), summaries
        resumed = await rt.app.resume(started.run, reason='go on')
        assert isinstance(resumed, perennial.Applied), resumed
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        after_resume = await _steps_of(rt, started.run)
        task_step = _step_of_kind(after_resume, perennial.StepKind.TASK)
        assert isinstance(task_step, perennial.StepEnded)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert end == perennial.Completed(8), end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_open_child_step_with_a_run_and_a_child_step_that_its_parent_cancelled(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        waiting = await rt.app.start(_sr_parent, _SrIn(mode='RUN_CHILD'))
        assert isinstance(waiting, perennial.Started), waiting
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        open_child = _step_of_kind(await _steps_of(rt, waiting.run), perennial.StepKind.CHILD)
        assert isinstance(open_child, perennial.StepOpen)
        assert isinstance(open_child.run, perennial.StepHasRun)
        assert isinstance(open_child.run.run_id, perennial.WorkflowRunId)

        cancelling = await rt.app.start(_sr_parent, _SrIn(mode='CANCEL_CHILD'))
        assert isinstance(cancelling, perennial.Started), cancelling
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        cancelled_child = _step_of_kind(await _steps_of(rt, cancelling.run), perennial.StepKind.CHILD)
        assert isinstance(cancelled_child, perennial.StepEnded)
        assert cancelled_child.end is perennial.RunEndKind.CANCELLED
        assert str(cancelled_child) == 'ENDED CANCELLED CANCELLED'
        assert isinstance(cancelled_child.run, perennial.StepHasRun)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_task_node_is_open_before_its_run_exists_then_has_a_run(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_sr_graph, _SrIn(mode='GRAPH'))
        assert isinstance(started, perennial.Started), started
        before: list[perennial.StepFacts] = []
        for _ in range(20):
            read = await rt.app.steps(started.run, page_size=50)
            if isinstance(read, perennial.Found):
                before = list(read.value.items)
                break
            assert isinstance(await rt.run_next(), perennial.Ok)
        assert before, 'the graph run never built its shape'
        second = [s for s in before if s.node == 'second']
        assert len(second) == 1 and isinstance(second[0], perennial.StepOpen), before
        assert second[0].run == perennial.StepRunNotMadeYet()

        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        after = await _steps_of(rt, started.run)
        for step in after:
            assert isinstance(step, perennial.StepEnded), step
            assert isinstance(step.run, perennial.StepHasRun), step


def _assert_ended_without_run(step: perennial.StepFacts, kind: perennial.StepKind) -> None:
    assert step.kind is kind, step
    assert isinstance(step, perennial.StepEnded), step
    assert step.run == perennial.StepHasNoRun(), step
    assert step.end is perennial.RunEndKind.FAILED, step
    assert str(step) == 'ENDED FAILED FAILED'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_step_refused_by_a_full_run_limit_is_ended_without_a_run(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        assert isinstance(await rt.app.queues.pause('sr_main', reason='keep the limit full'), perennial.Applied)
        holder = await rt.app.send(_sr_limited, 0)
        assert isinstance(holder, perennial.Sent), holder
        started = await rt.app.start(_sr_refused_parent, _SrIn(mode='TASK'))
        assert isinstance(started, perennial.Started), started
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)

        steps = await _steps_of(rt, started.run)
        refused = _step_of_kind(steps, perennial.StepKind.TASK)
        _assert_ended_without_run(refused, perennial.StepKind.TASK)
        one = await rt.app.step(started.run, refused.number, _sr_limited)
        assert isinstance(one, perennial.Found), one
        _assert_ended_without_run(one.value.facts, perennial.StepKind.TASK)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['CHILD_NO_WAIT', 'CHILD_WAIT', 'CHILD_STOP'])
async def test_a_refused_child_that_the_parent_never_waits_for_ends_the_parent_as_an_unlooked_failure(
    db_url: str, mode: str
) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        holder = await rt.app.start(_sr_limited_child, 0)
        assert isinstance(holder, perennial.Started), holder
        started = await rt.app.start(_sr_refused_parent, _SrIn(mode=mode))
        assert isinstance(started, perennial.Started), started
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        assert isinstance(await rt.clock.advance(timedelta(seconds=2)), perennial.Ok)
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
    if mode != 'CHILD_NO_WAIT':
        assert end == perennial.Completed(0), end
        return
    assert isinstance(end, perennial.NotCompleted), end
    assert isinstance(end.reason, perennial.BuiltInFailure), end
    assert end.reason.code is perennial.BuiltInCode.UNHANDLED_FAILED_OUTCOME, end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_step_refused_by_a_full_run_limit_is_ended_without_a_run(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        holder = await rt.app.start(_sr_limited_child, 0)
        assert isinstance(holder, perennial.Started), holder
        started = await rt.app.start(_sr_refused_parent, _SrIn(mode='CHILD'))
        assert isinstance(started, perennial.Started), started
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)

        steps = await _steps_of(rt, started.run)
        refused = _step_of_kind(steps, perennial.StepKind.CHILD)
        _assert_ended_without_run(refused, perennial.StepKind.CHILD)
        one = await rt.app.step(started.run, refused.number, _sr_limited_child)
        assert isinstance(one, perennial.Found), one
        _assert_ended_without_run(one.value.facts, perennial.StepKind.CHILD)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_node_whose_deadline_passed_before_its_dispatch_is_ended_without_a_run(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        clock = await rt.clock.now()
        assert isinstance(clock, perennial.Ok), clock
        started = await rt.app.start(_sr_late_graph, _SrLateIn(late_at=clock.value + timedelta(seconds=30)))
        assert isinstance(started, perennial.Started), started
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)
        assert isinstance(await rt.clock.advance(timedelta(minutes=2)), perennial.Ok)
        assert isinstance(await rt.run_until_idle(max_items=400), perennial.Ok)

        steps = await _steps_of(rt, started.run)
        late = [s for s in steps if s.node == 'late']
        assert len(late) == 1, steps
        assert late[0].kind is perennial.StepKind.TASK
        assert isinstance(late[0], perennial.StepEnded), late[0]
        assert late[0].run == perennial.StepHasNoRun(), late[0]
        assert late[0].end is perennial.RunEndKind.DEADLINE_PASSED, late[0]
        one = await rt.app.step(started.run, 'late', _sr_double)
        assert isinstance(one, perennial.Found), one
        assert isinstance(one.value.facts, perennial.StepEnded) and one.value.facts.run == perennial.StepHasNoRun()
