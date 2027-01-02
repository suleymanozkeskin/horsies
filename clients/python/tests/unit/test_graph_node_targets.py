"""The scan of a graph builder: the targets of its node calls are step definitions of the version, on each branch of the
builder. A target that the scan cannot name is refused with no `other_targets`, and is a finding with one."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Any, Never, cast

import perennial
from perennial import AllOf, CheckProblemCode, GraphBuilder, GraphEnd
from perennial.core.compile import compile_check_inputs


def _task_named(name: str) -> perennial.Task[int, int, Never]:
    @perennial.task(name, execution=perennial.Execution.SHARED, timeout=timedelta(seconds=10))
    async def _body(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(number)

    return _body


SMALL = _task_named('gnt_small')
LARGE = _task_named('gnt_large')
UNLISTED = _task_named('gnt_unlisted')
SIZES = (SMALL, LARGE)


@perennial.durable_function('gnt_review', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE)
async def review(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(number)


@perennial.graph('gnt_two_branches', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,))
def two_branches(g: GraphBuilder, number: int) -> GraphEnd[int]:
    if number > 100:
        large = g.task('large', LARGE, number)
        reviewed = g.child('reviewed', review, number, waits_for=AllOf(large))
        return g.end(output=reviewed, completes_when=AllOf(reviewed))
    small = g.task('small', SMALL, number)
    return g.end(output=small, completes_when=AllOf(small))


def _add_large(builder: GraphBuilder, number: int) -> GraphEnd[int]:
    large = builder.task(node_id='large', task=LARGE, input=number)
    return builder.end(output=large, completes_when=AllOf(large))


@perennial.graph('gnt_helper', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,))
def through_a_helper(g: GraphBuilder, number: int) -> GraphEnd[int]:
    if number > 100:
        return _add_large(g, number)
    small = g.task('small', SMALL, number)
    return g.end(output=small, completes_when=AllOf(small))


@perennial.graph('gnt_picked', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,))
def picks_its_task(g: GraphBuilder, number: int) -> GraphEnd[int]:
    work = g.task('work', SIZES[number % 2], number)  # picks a task
    return g.end(output=work, completes_when=AllOf(work))


@perennial.graph(
    'gnt_picked_and_declared', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,), other_targets=SIZES
)
def picks_a_declared_task(g: GraphBuilder, number: int) -> GraphEnd[int]:
    before = g.task('before', SMALL, number)
    work = g.task('work', SIZES[number % 2], number, waits_for=AllOf(before))  # picks a declared task
    after = g.task('after', SIZES[0], number, waits_for=AllOf(work))  # picks the first task
    return g.end(output=after, completes_when=AllOf(after))


@perennial.graph(
    'gnt_named_and_declared', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,), other_targets=(LARGE,)
)
def names_each_task(g: GraphBuilder, number: int) -> GraphEnd[int]:
    work = g.task('work', SMALL, number)
    return g.end(output=work, completes_when=AllOf(work))


@perennial.graph('gnt_passed_on', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,))
def gives_its_builder_away(g: GraphBuilder, number: int) -> GraphEnd[int]:
    held = {'builder': g}
    work = held['builder'].task('work', SMALL, number)
    return g.end(output=work, completes_when=AllOf(work))


@perennial.graph('gnt_unlisted_branch', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,))
def names_an_unlisted_task(g: GraphBuilder, number: int) -> GraphEnd[int]:
    task = g.task('work', UNLISTED, number) if number > 100 else g.task('work', SMALL, number)
    return g.end(output=task, completes_when=AllOf(task))


def _definitions(graph: perennial.AnyWorkflow) -> perennial.Definitions:
    return perennial.Definitions(tasks=(SMALL, LARGE), workflows=(graph, review))


def _step_definitions(graph: perennial.AnyWorkflow) -> list[tuple[str, str]]:
    # SAFETY: `compile_check_inputs` returns a bridge dict whose `definitions` entry is the dict of the app definitions
    app_definitions = cast('dict[str, Any]', compile_check_inputs(_definitions(graph))['definitions'])
    # SAFETY: the `workflow_versions` entry of the app definitions is the list of workflow version dicts
    versions = cast('list[dict[str, Any]]', app_definitions['workflow_versions'])
    own = next(version for version in versions if version['workflow_name'] == graph.name)
    return sorted((str(target['kind']), str(target['name'])) for target in own['step_definitions'])


def _listed(graph: perennial.AnyWorkflow) -> Sequence[perennial.ConfigProblem]:
    """The problems of a refused check, or the findings of a passed one."""
    checked = perennial.check(_definitions(graph))
    return checked.value.findings if isinstance(checked, perennial.Ok) else checked.error.problems


def _line_of(mark: str) -> int:
    with open(__file__, encoding='utf-8') as source:
        return next(number for number, line in enumerate(source, start=1) if line.rstrip().endswith(f'# {mark}'))


def test_the_targets_of_a_branch_that_no_check_input_takes_are_step_definitions() -> None:
    assert _step_definitions(two_branches) == [('TASK', 'gnt_large'), ('TASK', 'gnt_small'), ('WORKFLOW', 'gnt_review')]
    assert _listed(two_branches) == ()


def test_the_targets_of_a_function_that_gets_the_builder_are_step_definitions() -> None:
    assert _step_definitions(through_a_helper) == [('TASK', 'gnt_large'), ('TASK', 'gnt_small')]
    assert _listed(through_a_helper) == ()


def test_a_node_whose_task_the_scan_cannot_name_is_refused_with_no_other_targets() -> None:
    (problem,) = _listed(picks_its_task)
    assert (problem.code, problem.severity) == (CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, 'PROBLEM')
    assert isinstance(problem.location, perennial.SourceLocation) and problem.location.line == _line_of('picks a task')


def test_a_builder_that_goes_to_code_that_the_scan_cannot_follow_is_refused_with_no_other_targets() -> None:
    assert [problem.code for problem in _listed(gives_its_builder_away)] == [CheckProblemCode.WAIT_TARGETS_NOT_DECLARED]


def test_each_node_whose_task_the_scan_cannot_name_is_a_problem_also_beside_other_targets() -> None:
    problems = _listed(picks_a_declared_task)
    assert [(problem.code, problem.severity) for problem in problems] == [(CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, 'PROBLEM')] * 2
    lines = [problem.location.line for problem in problems if isinstance(problem.location, perennial.SourceLocation)]
    assert sorted(lines) == [_line_of('picks a declared task'), _line_of('picks the first task')]
    assert any('g.task(SIZES[number % 2])' in problem.detail for problem in problems), problems


@perennial.graph('gnt_among', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,))
def lists_its_candidates(g: GraphBuilder, number: int) -> GraphEnd[int]:
    work = g.task('work', SIZES[number % 2], number, among=(SMALL, LARGE))
    return g.end(output=work, completes_when=AllOf(work))


def test_the_definitions_in_among_of_a_node_are_step_definitions() -> None:
    assert _step_definitions(lists_its_candidates) == [('TASK', 'gnt_large'), ('TASK', 'gnt_small')]
    assert _listed(lists_its_candidates) == ()


def test_a_graph_that_names_each_task_has_no_finding_beside_other_targets() -> None:
    assert _step_definitions(names_each_task) == [('TASK', 'gnt_large'), ('TASK', 'gnt_small')]
    assert _listed(names_each_task) == ()


def test_a_task_that_the_definitions_do_not_list_is_refused_on_a_branch_that_no_check_input_takes() -> None:
    (problem,) = _listed(names_an_unlisted_task)
    assert problem.code is CheckProblemCode.DEFINITION_REFERENCED_NOT_LISTED
    assert 'gnt_unlisted' in problem.detail
