"""The scans of the codes that only the client knows until the core catalog has them, and their wiring into `check`."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, final

import pytest

import horsies
from horsies.core import checks
from horsies.core.checks import (
    BodyParsed,
    BodyScanBoundReached,
    BodySourceNotAvailable,
    client_only_findings,
    read_body,
    scan_body_readable,
)

_Q = horsies.Queue('cof_main', priority=1)


@final
class _FinalError(horsies.Error, code='COF_FINAL'):
    reason: str


class _OpenError(horsies.Error, code='COF_OPEN'):
    reason: str


@dataclass(frozen=True)
class _In:
    value: int


@horsies.task(
    'cof_final_error_task',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def _final_error_task(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int, _FinalError]:
    _ = attempt
    return horsies.Ok(x)


@horsies.task(
    'cof_open_error_task',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def _open_error_task(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int, _OpenError]:
    _ = attempt
    return horsies.Ok(x)


@horsies.task(
    'cof_blocking_with_grace',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
def _blocking_with_grace(attempt: horsies.Attempt, x: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(x)


@horsies.task(
    'cof_blocking_plain',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
def _blocking_plain(attempt: horsies.Attempt, x: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(x)


@horsies.task(
    'cof_discarding_task',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def _discarding_task(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int]:
    _ = await attempt.app.send(_open_error_task, x)
    return horsies.Ok(x)


def _codes(findings: list[dict[str, str]]) -> set[str]:
    return {item['code'] for item in findings}


def test_a_final_declared_error_is_found_and_an_open_one_is_not() -> None:
    found = client_only_findings(horsies.Definitions(tasks=(_final_error_task,)))
    assert _codes(found) == {'DECLARED_ERROR_IS_FINAL'}
    assert found[0]['severity'] == 'PROBLEM' and found[0]['subject'] == 'task:cof_final_error_task'
    assert client_only_findings(horsies.Definitions(tasks=(_open_error_task,))) == []


def test_cancel_grace_on_a_def_body_is_found_and_a_def_body_without_it_is_not() -> None:
    found = client_only_findings(horsies.Definitions(tasks=(_blocking_with_grace,)))
    assert _codes(found) == {'CANCEL_GRACE_ON_BLOCKING_SHARED_TASK'}
    assert client_only_findings(horsies.Definitions(tasks=(_blocking_plain,))) == []


def test_a_discarded_outcome_in_a_task_body_is_found_with_its_line() -> None:
    found = client_only_findings(horsies.Definitions(tasks=(_discarding_task, _open_error_task)))
    assert _codes(found) == {'OUTCOME_DISCARDED_WITHOUT_IGNORE'}
    assert found[0]['severity'] == 'FINDING' and 'line' in found[0]['detail']


def test_check_gives_a_problem_of_the_client_codes_as_an_invalid_config() -> None:
    checked = horsies.check(horsies.Definitions(tasks=(_final_error_task,)))
    assert isinstance(checked, horsies.Err)
    assert {p.code for p in checked.error.problems} == {horsies.CheckProblemCode.DECLARED_ERROR_IS_FINAL}


def test_check_gives_a_finding_of_the_client_codes_with_the_passed_check() -> None:
    checked = horsies.check(horsies.Definitions(tasks=(_discarding_task, _open_error_task)))
    assert isinstance(checked, horsies.Ok)
    assert [f.code for f in checked.value.findings] == [horsies.CheckProblemCode.OUTCOME_DISCARDED_WITHOUT_IGNORE]


def test_a_body_with_no_source_is_a_finding_and_not_a_scan_of_nothing() -> None:
    namespace: dict[str, Any] = {}
    exec('async def made_at_run_time(ctx, x):\n    return None\n', namespace)  # noqa: S102
    function = namespace['made_at_run_time']
    assert isinstance(read_body(function), BodySourceNotAvailable)
    found = scan_body_readable(function, 'workflow:w:v1')
    assert _codes(found) == {'BODY_SOURCE_NOT_AVAILABLE'} and found[0]['severity'] == 'FINDING'


async def _readable_body(ctx: object, x: int) -> int:
    return x


def test_a_readable_body_gives_no_finding() -> None:
    assert isinstance(read_body(_readable_body), BodyParsed)
    assert scan_body_readable(_readable_body, 'workflow:w:v1') == []


def test_a_body_above_the_source_bound_is_a_bound_finding(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(checks, 'BODY_SCAN_SOURCE_MAXIMUM_BYTES', 10)
    assert isinstance(read_body(_readable_body), BodyScanBoundReached)
    found = scan_body_readable(_readable_body, 'workflow:w:v1')
    assert _codes(found) == {'BODY_SCAN_BOUND_REACHED'} and 'BODY_SCAN_SOURCE_MAXIMUM_BYTES' in found[0]['detail']


def test_a_body_deeper_than_the_depth_bound_is_a_bound_finding(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(checks, 'BODY_SCAN_DEPTH_MAXIMUM', 2)
    result = read_body(_readable_body)
    assert isinstance(result, BodyScanBoundReached) and result.bound == 'BODY_SCAN_DEPTH_MAXIMUM'


def _graph_with_check_input(check_input: object) -> horsies.Graph[Any, Any]:
    @horsies.graph(
        'cof_graph',
        version=1,
        execution=horsies.Execution.SHARED,
        queue=_Q,
        deadline=timedelta(hours=1),
        retention=horsies.Retention.days(1),
        check_inputs=(check_input,),  # type: ignore[arg-type]
    )
    def _builder(g: horsies.GraphBuilder, data: _In) -> horsies.GraphEnd[int]:
        node = g.task('a', _open_error_task, data.value)
        return g.end(output=node, completes_when=horsies.AllOf(node))

    return _builder  # type: ignore[return-value]


def test_a_check_input_that_does_not_encode_has_its_own_code() -> None:
    graph = _graph_with_check_input(object())
    found = client_only_findings(horsies.Definitions(tasks=(_open_error_task,), workflows=(graph,)))
    assert _codes(found) == {'GRAPH_CHECK_INPUT_DOES_NOT_ENCODE'}
    assert found[0]['subject'] == 'workflow:cof_graph:v1:check_input[0]'
    checked = horsies.check(horsies.Definitions(tasks=(_open_error_task,), workflows=(graph,)))
    assert isinstance(checked, horsies.Err)
    codes = {p.code for p in checked.error.problems}
    assert horsies.CheckProblemCode.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE in codes
    assert horsies.CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT not in codes
