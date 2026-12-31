"""A graph that an end hook starts: `perennial.check` builds it on a sample of the hook input and follows its child graphs."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AllOf,
    AsyncAttempt,
    AsyncWorkflowContext,
    CheckPassed,
    CheckProblemCode,
    Completed,
    Definitions,
    EndHook,
    Execution,
    GraphBuilder,
    GraphEnd,
    InvalidConfig,
    Retention,
    Retry,
    RunEndHookInput,
    StepEndHookInput,
    TaskResult,
    WorkflowResult,
)

_DEADLINE = timedelta(minutes=5)
_RETENTION = Retention.days(7)


@dataclass(frozen=True)
class _Order:
    id: str


@perennial.task('charge', execution=Execution.SHARED, timeout=timedelta(seconds=30), retry=Retry.none(), retention=_RETENTION)
async def _charge(attempt: AsyncAttempt, order: _Order) -> TaskResult[int]:
    _ = attempt
    return perennial.Ok(len(order.id))


# How a run of `hooked_flow` ended, as the check input of the graph that its end hook starts.
_ENDED_RUN: RunEndHookInput[_Order, int, object] = RunEndHookInput[_Order, int, object].for_check(input=_Order(id='o1'), end=Completed(2))

# How a step with the task `charge` ended, as the check input of the graph that its end hook starts.
_ENDED_STEP: StepEndHookInput[_Order, int, object] = StepEndHookInput[_Order, int, object].for_check(input=_Order(id='o1'), end=Completed(2))


def test_a_graph_that_an_end_hook_starts_is_built_on_its_check_input() -> None:
    """One graph starts at the end of a run, the other one at the end of a step."""

    @perennial.graph(
        'after_run',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.after(_DEADLINE),
        retention=_RETENTION,
        check_inputs=(_ENDED_RUN,),
    )
    def after_run(g: GraphBuilder, ended: RunEndHookInput[_Order, int, object]) -> GraphEnd[int]:
        charge = g.task('charge', _charge, ended.input)
        return g.end(output=charge, completes_when=AllOf(charge))

    @perennial.graph(
        'after_step',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.after(_DEADLINE),
        retention=_RETENTION,
        check_inputs=(_ENDED_STEP,),
    )
    def after_step(g: GraphBuilder, ended: StepEndHookInput[_Order, int, object]) -> GraphEnd[int]:
        charge = g.task('charge', _charge, ended.input)
        return g.end(output=charge, completes_when=AllOf(charge))

    @perennial.durable_function(
        'hooked_flow',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.after(_DEADLINE),
        retention=_RETENTION,
        end_hooks=(EndHook.workflow(after_run),),
    )
    async def hooked_flow(ctx: AsyncWorkflowContext, order: _Order) -> WorkflowResult[int]:
        _ = ctx
        return perennial.Ok(len(order.id))

    @perennial.graph(
        'hooked_steps',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.after(_DEADLINE),
        retention=_RETENTION,
        check_inputs=(_Order(id='o1'),),
    )
    def hooked_steps(g: GraphBuilder, order: _Order) -> GraphEnd[int]:
        charge = g.task('charge', _charge, order, end_hooks=(EndHook.workflow(after_step),))
        return g.end(output=charge, completes_when=AllOf(charge))

    result = perennial.check(Definitions(tasks=(_charge,), workflows=(hooked_flow, hooked_steps, after_run, after_step)))
    assert isinstance(result, perennial.Ok) and isinstance(result.value, CheckPassed), result
    assert result.value.builders_run == 3


def test_the_check_follows_a_graph_that_an_end_hook_starts_to_its_child_graphs() -> None:
    """`left` and `right` end on their own check inputs. On the input that the hook graph gives, they start each other."""

    @perennial.graph(
        'left',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.after(_DEADLINE),
        retention=_RETENTION,
        check_inputs=(_Order(id='ends'),),
    )
    def left(g: GraphBuilder, order: _Order) -> GraphEnd[int]:
        node = g.task('charge', _charge, order) if order.id == 'ends' else g.child('right', right, order)
        return g.end(output=node, completes_when=AllOf(node))

    @perennial.graph(
        'right',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.after(_DEADLINE),
        retention=_RETENTION,
        check_inputs=(_Order(id='ends'),),
    )
    def right(g: GraphBuilder, order: _Order) -> GraphEnd[int]:
        node = g.task('charge', _charge, order) if order.id == 'ends' else g.child('left', left, order)
        return g.end(output=node, completes_when=AllOf(node))

    @perennial.graph(
        'after_run',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.after(_DEADLINE),
        retention=_RETENTION,
        check_inputs=(_ENDED_RUN,),
    )
    def after_run(g: GraphBuilder, ended: RunEndHookInput[_Order, int, object]) -> GraphEnd[int]:
        child = g.child('left', left, ended.input)
        return g.end(output=child, completes_when=AllOf(child))

    result = perennial.check(Definitions(tasks=(_charge,), workflows=(left, right, after_run)))
    assert isinstance(result, perennial.Err) and isinstance(result.error, InvalidConfig), result
    assert [(problem.code, problem.subject.text) for problem in result.error.problems] == [
        (CheckProblemCode.CHILD_NESTING_CANNOT_END, 'workflow after_run version 1 check input 0'),
    ]
