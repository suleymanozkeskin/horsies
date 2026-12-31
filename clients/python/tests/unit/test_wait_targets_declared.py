"""`WAIT_TARGETS_NOT_DECLARED`: a step or child call in a durable body whose target the check cannot name is refused, also
beside an `other_targets`. The call names its candidates in `among`, and they are the wait edges of the version."""

from __future__ import annotations

from datetime import timedelta
from typing import Never, cast

import perennial
from perennial.core.compile import compile_check_inputs

_QUEUE = perennial.Queue('wt_py_q', priority=1)


@perennial.task(
    'wt_py_target_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _target_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


@perennial.task(
    'wt_py_unrelated_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _unrelated_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


def _pick_task() -> perennial.Task[int, int, Never]:
    return _target_task


@perennial.durable_function(
    'wt_py_child_target',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
)
async def _child_target(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    res = await ctx.run_step(_target_task, x)
    return perennial.Ok(res.value if isinstance(res, perennial.Completed) else -1)


def _pick_child() -> perennial.DurableFunction[int, int, Never]:
    return _child_target


@perennial.durable_function(
    'wt_py_undeclared_step',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
)
async def _undeclared_step(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    picked = _pick_task()
    res = await ctx.run_step(picked, x)
    return perennial.Ok(res.value if isinstance(res, perennial.Completed) else -1)


@perennial.durable_function(
    'wt_py_undeclared_child',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
)
async def _undeclared_child(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    picked = _pick_child()
    res = await ctx.run_child(picked, x)
    return perennial.Ok(res.value if isinstance(res, perennial.Completed) else -1)


@perennial.durable_function(
    'wt_py_declared_step',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
    other_targets=(_target_task,),
)
async def _declared_step(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    picked = _pick_task()
    res = await ctx.run_step(picked, x)
    return perennial.Ok(res.value if isinstance(res, perennial.Completed) else -1)


@perennial.durable_function(
    'wt_py_among',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
)
async def _among(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    picked, child = _pick_task(), _pick_child()
    perennial.ignore(await ctx.run_step(picked, x, among=(_target_task, _unrelated_task)))
    perennial.ignore(await ctx.run_child(child, x, among=[_child_target]))
    return perennial.Ok(x)


_NOT_WRITTEN_AT_THE_CALL = (_target_task,)


@perennial.durable_function(
    'wt_py_among_elsewhere',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
)
async def _among_elsewhere(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    perennial.ignore(await ctx.run_step(_pick_task(), x, among=_NOT_WRITTEN_AT_THE_CALL))
    return perennial.Ok(x)


def _step_edges(definitions: perennial.Definitions, name: str) -> list[dict[str, str]]:
    compiled = compile_check_inputs(definitions)
    # SAFETY: `compile_check_inputs` gives a bridge dict whose `definitions` entry is the compiled definitions mapping
    defs = cast('dict[str, object]', compiled['definitions'])
    # SAFETY: `workflow_versions` is the list of compiled workflow version mappings
    versions = cast('list[dict[str, object]]', defs['workflow_versions'])
    for ver in versions:
        if ver['workflow_name'] == name:
            # SAFETY: `step_definitions` is the list of compiled step definitions with text fields
            return cast('list[dict[str, str]]', ver['step_definitions'])
    raise AssertionError(f'missing workflow version {name}')


def test_unnameable_step_call_without_other_targets_is_refused() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_target_task,), workflows=(_undeclared_step,)))
    assert isinstance(checked, perennial.Err)
    codes = [p.code for p in checked.error.problems]
    assert perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED in codes


@perennial.durable_function(
    'wt_py_list_of_steps', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5))
)
async def _list_of_steps(ctx: perennial.AsyncWorkflowContext, count: int) -> perennial.WorkflowResult[int]:
    return perennial.Ok(len(await ctx.start_steps(_target_task, [perennial.StepItem(n) for n in range(count)])))


@perennial.durable_function(
    'wt_py_unnamed_list', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5))
)
async def _unnamed_list_of_steps(ctx: perennial.AsyncWorkflowContext, count: int) -> perennial.WorkflowResult[int]:
    picked = _pick_task()
    return perennial.Ok(len(await ctx.start_steps(picked, [perennial.StepItem(n) for n in range(count)])))


def test_a_list_of_steps_names_its_task_as_a_single_step_does() -> None:
    named = perennial.Definitions(tasks=(_target_task,), workflows=(_list_of_steps,))
    assert isinstance(perennial.check(named), perennial.Ok)
    assert _step_edges(named, 'wt_py_list_of_steps') == [{'kind': 'TASK', 'name': 'wt_py_target_task'}]
    unnamed = perennial.check(perennial.Definitions(tasks=(_target_task,), workflows=(_unnamed_list_of_steps,)))
    assert isinstance(unnamed, perennial.Err)
    assert [p.code for p in unnamed.error.problems] == [perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED]


def test_unnameable_child_call_without_other_targets_is_refused() -> None:
    checked = perennial.check(
        perennial.Definitions(tasks=(_target_task,), workflows=(_child_target, _undeclared_child))
    )
    assert isinstance(checked, perennial.Err)
    codes = [p.code for p in checked.error.problems]
    assert perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED in codes


def test_other_targets_does_not_replace_the_list_of_a_call_whose_target_the_check_cannot_name() -> None:
    base = perennial.Definitions(tasks=(_target_task,), workflows=(_declared_step,))
    with_extra = perennial.Definitions(tasks=(_target_task, _unrelated_task), workflows=(_declared_step,))
    for definitions in (base, with_extra):
        checked = perennial.check(definitions)
        assert isinstance(checked, perennial.Err), checked
        (problem,) = checked.error.problems
        assert (problem.code, problem.severity) == (perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, 'PROBLEM')
        assert 'ctx.run_step(picked)' in problem.detail and 'among=' in problem.detail, problem.detail
    assert _step_edges(base, 'wt_py_declared_step') == [{'kind': 'TASK', 'name': 'wt_py_target_task'}]
    assert _step_edges(with_extra, 'wt_py_declared_step') == [{'kind': 'TASK', 'name': 'wt_py_target_task'}]


def test_the_definitions_in_among_are_the_wait_edges_and_the_check_has_nothing_to_say() -> None:
    definitions = perennial.Definitions(tasks=(_target_task, _unrelated_task), workflows=(_child_target, _among))
    checked = perennial.check(definitions)
    assert isinstance(checked, perennial.Ok), checked
    assert checked.value.findings == ()
    assert sorted((edge['kind'], edge['name']) for edge in _step_edges(definitions, 'wt_py_among')) == [
        ('TASK', 'wt_py_target_task'),
        ('TASK', 'wt_py_unrelated_task'),
        ('WORKFLOW', 'wt_py_child_target'),
    ]


def test_an_among_that_the_call_does_not_write_as_a_list_of_names_is_refused() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_target_task,), workflows=(_among_elsewhere,)))
    assert isinstance(checked, perennial.Err), checked
    assert [p.code for p in checked.error.problems] == [perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED]


@perennial.durable_function(
    'wt_py_named_step',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
    other_targets=(_unrelated_task,),
)
async def _named_step(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    res = await ctx.run_step(_target_task, x)
    return perennial.Ok(res.value if isinstance(res, perennial.Completed) else -1)


def test_a_body_that_names_each_target_has_no_finding_beside_other_targets() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_target_task, _unrelated_task), workflows=(_named_step,)))
    assert isinstance(checked, perennial.Ok), checked
    assert checked.value.findings == ()


# --- A body that observes a run: a read of it, or a wait for its change


@perennial.durable_function('wt_py_reads', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)))
async def _reads_a_run(
    ctx: perennial.AsyncWorkflowContext, run: perennial.DurableRunRef[int, int, Never]
) -> perennial.WorkflowResult[int]:
    perennial.ignore(await ctx.state(run))
    return perennial.Ok(1)


@perennial.durable_function('wt_py_waits', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)))
async def _waits_for_an_end(
    ctx: perennial.AsyncWorkflowContext, run: perennial.DurableRunRef[int, int, Never]
) -> perennial.WorkflowResult[int]:
    await ctx.wait(perennial.ChangeOf.end(run), until=timedelta(minutes=1))
    return perennial.Ok(1)


@perennial.durable_function(
    'wt_py_waits_declared', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), other_targets=(_child_target,)
)
async def _waits_for_a_declared_end(
    ctx: perennial.AsyncWorkflowContext, run: perennial.DurableRunRef[int, int, Never]
) -> perennial.WorkflowResult[int]:
    await ctx.wait(perennial.ChangeOf.end(run), until=timedelta(minutes=1))
    return perennial.Ok(1)


@perennial.durable_function(
    'wt_py_waits_for_another', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), other_targets=(_child_target,)
)
async def _waits_for_a_run_that_is_not_listed(
    ctx: perennial.AsyncWorkflowContext, run: perennial.TaskRunId
) -> perennial.WorkflowResult[int]:
    await ctx.wait(perennial.ChangeOf.end(_target_task.ref(run)), until=timedelta(minutes=1))
    return perennial.Ok(1)


def _undeclared(workflow: perennial.AnyWorkflow) -> list[str]:
    """The details of the problems of `workflow`; each one is `WAIT_TARGETS_NOT_DECLARED`."""
    match perennial.check(perennial.Definitions(tasks=(_target_task,), workflows=(_child_target, workflow))):
        case perennial.Ok():
            return []
        case perennial.Err(error=invalid):
            assert {problem.code for problem in invalid.problems} == {perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED}
            return [problem.detail for problem in invalid.problems]


def test_a_body_that_observes_a_run_and_lists_no_definition_is_refused() -> None:
    [read] = _undeclared(_reads_a_run)
    [wait] = _undeclared(_waits_for_an_end)
    assert '(ctx.state)' in read
    assert '(ChangeOf.end)' in wait


def test_a_body_that_observes_a_run_of_a_listed_definition_passes() -> None:
    assert _undeclared(_waits_for_a_declared_end) == []


def test_a_body_that_writes_a_definition_which_it_does_not_list_is_refused() -> None:
    [detail] = _undeclared(_waits_for_a_run_that_is_not_listed)
    assert "other_targets does not list 'wt_py_target_task'" in detail
