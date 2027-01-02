"""The two Python body checks as host problems, the host problems of the body scan, and their wiring into `create` and `check`.
A cancel grace on a `def` body is a rule of the core (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`), not a host problem."""

from __future__ import annotations

import sys
import types
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, final

import pytest

import perennial
from perennial.core import cli as cli_mod
from perennial.core.client_checks import body_read
from perennial.core.client_checks import (
    BodyParsed,
    BodyScanBoundReached,
    BodySourceNotAvailable,
    HostProblem,
    HostSubject,
    body_unreadable_problems,
    python_language_problems,
    read_body,
)

_Q = perennial.Queue('cof_main', priority=1)


@final
class _FinalError(perennial.Error, code='COF_FINAL'):
    reason: str


class _OpenError(perennial.Error, code='COF_OPEN'):
    reason: str


@dataclass(frozen=True)
class _In:
    value: int


@perennial.task(
    'cof_final_error_task',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _final_error_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int, _FinalError]:
    _ = attempt
    return perennial.Ok(x)


@perennial.task(
    'cof_open_error_task',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _open_error_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int, _OpenError]:
    _ = attempt
    return perennial.Ok(x)


@perennial.task(
    'cof_blocking_with_grace',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
def _blocking_with_grace(attempt: perennial.Attempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


@perennial.task(
    'cof_blocking_plain',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
def _blocking_plain(attempt: perennial.Attempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


@perennial.task(
    'cof_discarding_task',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _discarding_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = await attempt.app.send(_open_error_task, x)
    return perennial.Ok(x)


def _codes(findings: list[HostProblem]) -> set[str]:
    return {item['code'] for item in findings}


_WORKFLOW = HostSubject('WORKFLOW_VERSION', name='w', version=1)


def test_a_final_declared_error_is_found_and_an_open_one_is_not() -> None:
    found = python_language_problems(perennial.Definitions(tasks=(_final_error_task,)))
    assert _codes(found) == {'DECLARED_ERROR_IS_FINAL'}
    assert found[0]['subject'] == {'kind': 'TASK', 'name': 'cof_final_error_task'}
    assert python_language_problems(perennial.Definitions(tasks=(_open_error_task,))) == []


class _NumberedError(perennial.Error, code='COF_NUMBERED'):
    code: int  # type: ignore[misc]  # SAFETY: the test declares the field that the check refuses


@perennial.task('cof_numbered_error_task', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=10))
async def _numbered_error_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int, _NumberedError]:
    _ = attempt
    return perennial.Ok(x)


def test_check_refuses_a_declared_error_with_a_data_field_named_code() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_numbered_error_task,)))
    assert isinstance(checked, perennial.Err)
    [problem] = checked.error.problems
    assert (problem.code, problem.severity) == (perennial.CheckProblemCode.ERROR_DATA_MEMBER_RESERVED, 'PROBLEM')
    assert '_NumberedError (code COF_NUMBERED)' in problem.detail


class _PassedUpError(perennial.Error, code='COF_PASSED_UP'):
    passed_up: int  # type: ignore[assignment]  # SAFETY: the test declares the field that the check refuses
    sku: str  # a required field after the reserved one: the class is made, so the check can report the name


@perennial.task('cof_passed_up_error_task', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=10))
async def _passed_up_error_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int, _PassedUpError]:
    _ = attempt
    return perennial.Ok(x)


def test_check_refuses_a_declared_error_with_a_data_field_named_passed_up() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_passed_up_error_task,)))
    assert isinstance(checked, perennial.Err)
    [problem] = checked.error.problems
    assert problem.code == perennial.CheckProblemCode.ERROR_DATA_MEMBER_RESERVED
    assert 'the data field `passed_up`' in problem.detail


def test_cancel_grace_on_a_def_body_is_no_host_problem_the_core_reports_it() -> None:
    assert python_language_problems(perennial.Definitions(tasks=(_blocking_with_grace,))) == []
    assert python_language_problems(perennial.Definitions(tasks=(_blocking_plain,))) == []


def test_a_discarded_outcome_in_a_task_body_is_found_with_its_line() -> None:
    found = python_language_problems(perennial.Definitions(tasks=(_discarding_task, _open_error_task)))
    assert _codes(found) == {'OUTCOME_DISCARDED_WITHOUT_IGNORE'}
    site = found[0]['site']
    assert site is not None
    this_file = Path(__file__).resolve()
    rows = this_file.read_text(encoding='utf-8').splitlines()
    from_the_working_folder = this_file.relative_to(Path.cwd().resolve()).as_posix()
    assert (site['file'], site['line']) == (from_the_working_folder, rows.index('    _ = await attempt.app.send(_open_error_task, x)') + 1)


def test_check_refuses_a_final_declared_error() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_final_error_task,)))
    assert isinstance(checked, perennial.Err)
    assert {p.code for p in checked.error.problems} == {perennial.CheckProblemCode.DECLARED_ERROR_IS_FINAL}
    assert checked.error.problems[0].severity == 'PROBLEM'


def test_check_lists_a_discarded_outcome_as_a_finding() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_discarding_task, _open_error_task)))
    assert isinstance(checked, perennial.Ok), checked
    assert [(f.code, f.severity, f.subject.text) for f in checked.value.findings] == [
        (perennial.CheckProblemCode.OUTCOME_DISCARDED_WITHOUT_IGNORE, 'FINDING', 'task cof_discarding_task')
    ]


def test_a_body_with_no_source_is_a_finding_and_not_a_scan_of_nothing() -> None:
    # SAFETY: the globals mapping of `exec` holds names of any type; Python types it as a mapping from str to any value
    namespace: dict[str, Any] = {}
    exec('async def made_at_run_time(ctx, x):\n    return None\n', namespace)  # noqa: S102
    function = namespace['made_at_run_time']
    assert isinstance(read_body(function), BodySourceNotAvailable)
    found = body_unreadable_problems(function, _WORKFLOW)
    assert _codes(found) == {'BODY_SOURCE_NOT_AVAILABLE'} and found[0]['subject'] == {'kind': 'WORKFLOW_VERSION', 'name': 'w', 'version': 1}


async def _readable_body(ctx: perennial.AsyncWorkflowContext, x: int) -> int:
    return x


def test_a_readable_body_gives_no_finding() -> None:
    assert isinstance(read_body(_readable_body), BodyParsed)
    assert body_unreadable_problems(_readable_body, _WORKFLOW) == []


def test_a_body_above_the_source_bound_is_a_bound_finding(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(body_read, 'BODY_SCAN_SOURCE_MAXIMUM_BYTES', 10)
    assert isinstance(read_body(_readable_body), BodyScanBoundReached)
    found = body_unreadable_problems(_readable_body, _WORKFLOW)
    assert _codes(found) == {'BODY_SCAN_BOUND_REACHED'} and 'BODY_SCAN_SOURCE_MAXIMUM_BYTES' in str(found[0]['detail'])


def test_a_body_deeper_than_the_depth_bound_is_a_bound_finding(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(body_read, 'BODY_SCAN_DEPTH_MAXIMUM', 2)
    result = read_body(_readable_body)
    assert isinstance(result, BodyScanBoundReached) and result.bound == 'BODY_SCAN_DEPTH_MAXIMUM'


# SAFETY: the test passes a check input that is not an `_In` to pin how the check refuses it
def _graph_with_check_input(check_input: object) -> perennial.Graph[_In, int]:
    @perennial.graph(
        'cof_graph',
        version=1,
        execution=perennial.Execution.SHARED,
        queue=_Q,
        deadline=perennial.RunDeadline.after(timedelta(hours=1)),
        retention=perennial.Retention.days(1),
        # SAFETY: the check input is deliberately not an `_In`, which the decorator's type refuses
        check_inputs=(check_input,),  # type: ignore[arg-type]
    )
    def _builder(g: perennial.GraphBuilder, data: _In) -> perennial.GraphEnd[int]:
        node = g.task('a', _open_error_task, data.value)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    # SAFETY: the decorator returns a graph typed by the check input (`object` here); the test reads it as the graph of `_In` to reach the check
    return _builder  # type: ignore[return-value]


def test_a_check_input_that_does_not_encode_has_its_own_code_as_a_host_problem() -> None:
    graph = _graph_with_check_input(object())
    checked = perennial.check(perennial.Definitions(tasks=(_open_error_task,), workflows=(graph,)))
    assert isinstance(checked, perennial.Err)
    codes = {p.code for p in checked.error.problems}
    assert perennial.CheckProblemCode.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE in codes
    assert perennial.CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT not in codes
    assert python_language_problems(perennial.Definitions(tasks=(_open_error_task,), workflows=(graph,))) == []


_DATABASE = perennial.Database(url='postgresql://postgres@127.0.0.1:55433/cof_never_connected')


def test_create_refuses_a_final_declared_error() -> None:
    created = perennial.AsyncPerennial.create(perennial.Definitions(tasks=(_final_error_task,)), database=_DATABASE)
    assert isinstance(created, perennial.Err)
    assert {p.code for p in created.error.problems} == {perennial.CheckProblemCode.DECLARED_ERROR_IS_FINAL}
    blocking = perennial.Perennial.create(perennial.Definitions(tasks=(_final_error_task,)), database=_DATABASE)
    assert isinstance(blocking, perennial.Err)


def test_create_refuses_a_problem_of_the_host_codes_that_the_core_has() -> None:
    graph = _graph_with_check_input(object())
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(_open_error_task,), workflows=(graph,)), database=_DATABASE
    )
    assert isinstance(created, perennial.Err)
    assert perennial.CheckProblemCode.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE in {p.code for p in created.error.problems}


def test_create_does_not_refuse_a_discarded_outcome() -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(_discarding_task, _open_error_task)), database=_DATABASE
    )
    assert isinstance(created, perennial.Ok)


def _graph_with_a_builder_that_has_no_source(other_targets: tuple[perennial.AnyTask, ...]) -> perennial.Graph[_In, int]:
    # SAFETY: the globals mapping of `exec` holds names of any type; Python types it as a mapping from str to any value
    namespace: dict[str, Any] = {'task': _open_error_task, 'AllOf': perennial.AllOf}
    exec(  # noqa: S102
        'def made_at_run_time(g, data):\n    node = g.task("a", task, data.value)\n    return g.end(output=node, completes_when=AllOf(node))\n',
        namespace,
    )
    made = namespace['made_at_run_time']
    made.__annotations__ = {'g': perennial.GraphBuilder, 'data': _In, 'return': perennial.GraphEnd[int]}
    return perennial.graph(
        'cof_no_source_graph',
        version=1,
        execution=perennial.Execution.SHARED,
        queue=_Q,
        deadline=perennial.RunDeadline.after(timedelta(hours=1)),
        retention=perennial.Retention.days(1),
        check_inputs=(_In(value=1),),
        other_targets=other_targets,
    )(made)


def test_a_graph_builder_with_no_source_is_a_finding_that_check_lists_and_create_does_not_refuse() -> None:
    definitions = perennial.Definitions(tasks=(_open_error_task,), workflows=(_graph_with_a_builder_that_has_no_source((_open_error_task,)),))
    checked = perennial.check(definitions)
    assert isinstance(checked, perennial.Ok), checked
    assert [(f.code, f.severity, f.subject.text) for f in checked.value.findings] == [
        (perennial.CheckProblemCode.BODY_SOURCE_NOT_AVAILABLE, 'FINDING', 'workflow cof_no_source_graph version 1')
    ]
    assert isinstance(perennial.AsyncPerennial.create(definitions, database=_DATABASE), perennial.Ok)


def test_a_graph_builder_with_no_source_and_no_other_targets_is_refused() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_open_error_task,), workflows=(_graph_with_a_builder_that_has_no_source(()),)))
    assert isinstance(checked, perennial.Err), checked
    assert [p.code for p in checked.error.problems if p.severity == 'PROBLEM'] == [perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED]


def test_check_refuses_cancel_grace_on_a_def_body() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_blocking_with_grace,)))
    assert isinstance(checked, perennial.Err)
    assert [(p.code, p.subject.text) for p in checked.error.problems] == [
        (perennial.CheckProblemCode.CANCEL_GRACE_ON_BLOCKING_SHARED_TASK, 'task cof_blocking_with_grace')
    ]
    assert checked.error.problems[0].severity == 'PROBLEM'
    assert isinstance(perennial.check(perennial.Definitions(tasks=(_blocking_plain,))), perennial.Ok)


def test_perennial_check_prints_the_findings_of_a_passed_check(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    definitions = perennial.Definitions(tasks=(_open_error_task,), workflows=(_graph_with_a_builder_that_has_no_source((_open_error_task,)),))
    module = types.ModuleType('_perennial_findings_print')
    # kein-slop: ignore[no-literal-getattr] -- a `types.ModuleType` does not declare `APP`; `setattr` is how the test gives the fake module its attribute
    setattr(module, 'APP', definitions)
    monkeypatch.setitem(sys.modules, '_perennial_findings_print', module)
    assert cli_mod.main(['check', '_perennial_findings_print:APP']) == cli_mod.EXIT_FINDINGS
    captured = capsys.readouterr()
    assert '[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow cof_no_source_graph version 1):' in captured.err
    assert 'check passed:' in captured.out
