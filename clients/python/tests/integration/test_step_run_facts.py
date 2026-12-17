"""The run of a step read: an open step answers one of three run cases, an ended step one of two.

The pure part decodes step rows of the core's wire form. The database part reads the steps of real runs on the test runtime.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pytest

import horsies
from horsies._catalog import wire_ops as wo
from horsies.core.wire_reads import StepRunRule, _step_facts_from_wire, step_run_rule_of

_Q = horsies.Queue('sr_main', priority=1)
_Q_WF = horsies.Queue('sr_wf', priority=2)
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
) -> wo.ReadStepsAnsItemsItem:
    return wo.ReadStepsAnsItemsItem(
        workflow_run_id=uuid.uuid4(),
        step_seq=3,
        kind=kind,  # pyright: ignore[reportArgumentType]
        state=state,  # pyright: ignore[reportArgumentType]
        task_run_id=task_run_id,
        child_workflow_run_id=child_workflow_run_id,
        target_workflow_run_id=target_workflow_run_id,
        recorded_at=_NOW,
        end=end,  # pyright: ignore[reportArgumentType]
    )


# --- the kind rule -----------------------------------------------------------------------------------------------


def test_every_step_kind_has_one_run_rule() -> None:
    rules = {kind: step_run_rule_of(kind) for kind in horsies.StepKind}
    assert len(rules) == len(horsies.StepKind)
    always = {kind for kind, rule in rules.items() if rule is StepRunRule.ALWAYS_MAKES_A_RUN}
    assert always == {
        horsies.StepKind.TASK, horsies.StepKind.INLINE_TASK, horsies.StepKind.DATABASE_STEP, horsies.StepKind.CHILD,
    }
    never = {kind for kind, rule in rules.items() if rule is StepRunRule.NEVER_MAKES_A_RUN}
    assert horsies.StepKind.SLEEP in never and horsies.StepKind.SIGNAL_WAIT in never and horsies.StepKind.JOIN in never


def test_an_open_task_step_without_a_run_id_has_not_made_its_run_yet() -> None:
    facts = _step_facts_from_wire(_row('TASK', 'PENDING'))
    assert isinstance(facts, horsies.StepOpen)
    assert facts.run == horsies.StepRunNotMadeYet()


def test_an_open_task_step_with_a_run_id_has_a_run() -> None:
    facts = _step_facts_from_wire(_row('TASK', 'STARTED', task_run_id=_RUN_UUID))
    assert isinstance(facts, horsies.StepOpen)
    assert isinstance(facts.run, horsies.StepHasRun)
    assert isinstance(facts.run.run, horsies.TaskRunId)


def test_an_open_sleep_step_has_no_run() -> None:
    facts = _step_facts_from_wire(_row('SLEEP', 'STARTED'))
    assert isinstance(facts, horsies.StepOpen)
    assert facts.run == horsies.StepHasNoRun()


def test_an_ended_sleep_step_has_no_run() -> None:
    facts = _step_facts_from_wire(_row('SLEEP', 'SUCCEEDED', end='COMPLETED'))
    assert isinstance(facts, horsies.StepEnded)
    assert facts.run == horsies.StepHasNoRun()
    assert str(facts) == 'ENDED SUCCEEDED COMPLETED'


def test_an_ended_task_step_has_its_run() -> None:
    facts = _step_facts_from_wire(_row('TASK', 'FAILED', task_run_id=_RUN_UUID, end='FAILED'))
    assert isinstance(facts, horsies.StepEnded)
    assert isinstance(facts.run, horsies.StepHasRun)
    assert str(facts) == 'ENDED FAILED FAILED'


def test_an_ended_task_step_without_a_run_id_is_a_defect_that_names_the_step() -> None:
    with pytest.raises(horsies.HorsiesDefect, match='ended step 3 of kind TASK always makes a run'):
        _step_facts_from_wire(_row('TASK', 'SUCCEEDED', end='COMPLETED'))


def test_a_sleep_step_that_names_a_run_is_a_defect_that_names_the_step() -> None:
    with pytest.raises(horsies.HorsiesDefect, match='step 3 of kind SLEEP has no run'):
        _step_facts_from_wire(_row('SLEEP', 'SUCCEEDED', task_run_id=_RUN_UUID, end='COMPLETED'))


def test_a_refused_call_step_has_no_run_and_an_accepted_one_has_its_target() -> None:
    refused = _step_facts_from_wire(_row('START', 'FAILED', end='FAILED'))
    assert isinstance(refused, horsies.StepEnded) and refused.run == horsies.StepHasNoRun()
    accepted = _step_facts_from_wire(_row('START', 'SUCCEEDED', target_workflow_run_id=_RUN_UUID, end='COMPLETED'))
    assert isinstance(accepted, horsies.StepEnded) and isinstance(accepted.run, horsies.StepHasRun)
    assert isinstance(accepted.run.run, horsies.WorkflowRunId)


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
    assert isinstance(facts, horsies.StepEnded)
    assert str(facts) == text
    assert not hasattr(facts, 'state')


# --- real runs on the test runtime -------------------------------------------------------------------------------


@horsies.task(
    'sr_double',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _sr_double(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(x * 2)


@horsies.durable_function(
    'sr_child',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _sr_child(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    await ctx.sleep(timedelta(minutes=30))
    return horsies.Ok(x)


@dataclass(frozen=True)
class _SrIn:
    mode: str


@horsies.durable_function(
    'sr_parent',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    waits_on=(_sr_double, _sr_child),
)
async def _sr_parent(ctx: horsies.AsyncWorkflowContext, data: _SrIn) -> horsies.WorkflowResult[int]:
    if data.mode == 'SLEEP_THEN_TASK':
        await ctx.sleep(timedelta(minutes=5))
        done = await ctx.run_step(_sr_double, 4)
        assert isinstance(done, horsies.Completed), done
        return horsies.Ok(done.value)
    if data.mode == 'RUN_CHILD':
        waited = await ctx.run_child(_sr_child, 1)
        assert isinstance(waited, horsies.Completed), waited
        return horsies.Ok(waited.value)
    pending = await ctx.start_child(_sr_child, 2, when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
    _ = pending
    return horsies.Ok(0)


@horsies.graph(
    'sr_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    check_inputs=(_SrIn(mode='GRAPH'),),
)
def _sr_graph(b: horsies.GraphBuilder, data: _SrIn) -> horsies.GraphEnd[int]:
    _ = data
    first = b.task('first', _sr_double, 1)
    second = b.task('second', _sr_double, 2, waits_for=horsies.AllOf(first))
    return b.end(output=second, completes_when=horsies.AllOf(second))


_DEFS = horsies.Definitions(tasks=(_sr_double,), workflows=(_sr_parent, _sr_child, _sr_graph))


async def _steps_of(rt: horsies.TestRuntime, run: horsies.AnyDurableRunRef | horsies.GraphRunRef[object, object]) -> list[horsies.StepFacts]:
    page = await rt.app.steps(run, page_size=50)
    assert isinstance(page, horsies.Found), page
    return list(page.value.items)


def _step_of_kind(steps: list[horsies.StepFacts], kind: horsies.StepKind) -> horsies.StepFacts:
    found = [s for s in steps if s.kind is kind]
    assert len(found) == 1, (kind, steps)
    return found[0]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_open_sleep_ended_sleep_and_ended_task_steps(db_url: str) -> None:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_sr_parent, _SrIn(mode='SLEEP_THEN_TASK'))
        assert isinstance(started, horsies.Started), started
        assert isinstance(await rt.run_until_idle(max_steps=400), horsies.Ok)

        open_sleep = _step_of_kind(await _steps_of(rt, started.run), horsies.StepKind.SLEEP)
        assert isinstance(open_sleep, horsies.StepOpen)
        assert open_sleep.run == horsies.StepHasNoRun()

        assert isinstance(await rt.clock.advance(timedelta(minutes=6)), horsies.Ok)
        assert isinstance(await rt.run_until_idle(max_steps=400), horsies.Ok)

        steps = await _steps_of(rt, started.run)
        ended_sleep = _step_of_kind(steps, horsies.StepKind.SLEEP)
        assert isinstance(ended_sleep, horsies.StepEnded)
        assert ended_sleep.run == horsies.StepHasNoRun()
        assert str(ended_sleep) == 'ENDED SUCCEEDED COMPLETED'
        ended_task = _step_of_kind(steps, horsies.StepKind.TASK)
        assert isinstance(ended_task, horsies.StepEnded)
        assert isinstance(ended_task.run, horsies.StepHasRun)
        assert isinstance(ended_task.run.run, horsies.TaskRunId)
        assert str(ended_task) == 'ENDED SUCCEEDED COMPLETED'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_open_child_step_with_a_run_and_a_child_step_that_its_parent_cancelled(db_url: str) -> None:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        waiting = await rt.app.start(_sr_parent, _SrIn(mode='RUN_CHILD'))
        assert isinstance(waiting, horsies.Started), waiting
        assert isinstance(await rt.run_until_idle(max_steps=400), horsies.Ok)
        open_child = _step_of_kind(await _steps_of(rt, waiting.run), horsies.StepKind.CHILD)
        assert isinstance(open_child, horsies.StepOpen)
        assert isinstance(open_child.run, horsies.StepHasRun)
        assert isinstance(open_child.run.run, horsies.WorkflowRunId)

        cancelling = await rt.app.start(_sr_parent, _SrIn(mode='CANCEL_CHILD'))
        assert isinstance(cancelling, horsies.Started), cancelling
        assert isinstance(await rt.run_until_idle(max_steps=400), horsies.Ok)
        cancelled_child = _step_of_kind(await _steps_of(rt, cancelling.run), horsies.StepKind.CHILD)
        assert isinstance(cancelled_child, horsies.StepEnded)
        assert cancelled_child.end is horsies.RunEndKind.CANCELLED
        assert str(cancelled_child) == 'ENDED CANCELLED CANCELLED'
        assert isinstance(cancelled_child.run, horsies.StepHasRun)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_task_node_is_open_before_its_run_exists_then_has_a_run(db_url: str) -> None:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_sr_graph, _SrIn(mode='GRAPH'))
        assert isinstance(started, horsies.Started), started
        before: list[horsies.StepFacts] = []
        for _ in range(20):
            read = await rt.app.steps(started.run, page_size=50)
            if isinstance(read, horsies.Found):
                before = list(read.value.items)
                break
            assert isinstance(await rt.step(), horsies.Ok)
        assert before, 'the graph run never built its shape'
        second = [s for s in before if s.node == 'second']
        assert len(second) == 1 and isinstance(second[0], horsies.StepOpen), before
        assert second[0].run == horsies.StepRunNotMadeYet()

        assert isinstance(await rt.run_until_idle(max_steps=400), horsies.Ok)
        after = await _steps_of(rt, started.run)
        for step in after:
            assert isinstance(step, horsies.StepEnded), step
            assert isinstance(step.run, horsies.StepHasRun), step
