"""`STOP_REQUEST_NOT_READ`: a task that leaves a stop request to its body, and whose body never asks for it."""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any, Never

import pytest

import perennial
from perennial import Attempt, CheckProblemCode, OnStopRequest, StopRequested, TaskResult


def _left_to_the_body(name: str, body: Callable[[Attempt, int], TaskResult[int]]) -> perennial.Task[int, int, Never]:
    return perennial.task(
        name, execution=perennial.Execution.ISOLATED, timeout=timedelta(minutes=5), on_stop_request=OnStopRequest.LEAVE_TO_BODY
    )(body)


def never_asks(attempt: Attempt, rounds: int) -> TaskResult[int]:
    _ = attempt
    for _ in range(rounds):
        time.sleep(1)
    return perennial.Ok(rounds)


def asks_in_its_loop(attempt: Attempt, rounds: int) -> TaskResult[int]:
    for _ in range(rounds):
        request = attempt.stop_request()
        if isinstance(request, StopRequested):
            return request
        time.sleep(1)
    return perennial.Ok(rounds)


def _is_asked_to_stop(current: Attempt) -> bool:
    return isinstance(current.stop_request(), StopRequested)


def asks_in_a_function_of_the_module(attempt: Attempt, rounds: int) -> TaskResult[int]:
    done = 0
    while done < rounds and not _is_asked_to_stop(attempt):
        done += 1
    return perennial.Ok(done)


def gives_the_method_to_its_loop(attempt: Attempt, rounds: int) -> TaskResult[int]:
    ask = attempt.stop_request
    while rounds > 0 and not isinstance(ask(), StopRequested):
        rounds -= 1
    return perennial.Ok(rounds)


async def waits_for_the_stop_request(attempt: perennial.AsyncAttempt, rounds: int) -> TaskResult[int]:
    _ = rounds
    return await attempt.wait_stop_request()


_LOOPS: dict[str, Callable[[Attempt, int], int]] = {'plain': lambda attempt, rounds: rounds}


def gives_its_attempt_to_code_that_the_check_does_not_read(attempt: Attempt, rounds: int) -> TaskResult[int]:
    return perennial.Ok(_LOOPS['plain'](attempt, rounds))


def _findings(task: perennial.Task[Any, Any, Any]) -> list[tuple[CheckProblemCode, str, str]]:
    checked = perennial.check(perennial.Definitions(tasks=(task,)))
    assert isinstance(checked, perennial.Ok), checked
    return [(finding.code, finding.severity, finding.detail) for finding in checked.value.findings]


def test_a_body_that_never_asks_for_the_stop_request_is_a_finding() -> None:
    ((code, severity, detail),) = _findings(_left_to_the_body('srl_never', never_asks))
    assert (code, severity) == (CheckProblemCode.STOP_REQUEST_NOT_READ, 'FINDING')
    assert 'never calls attempt.stop_request()' in detail


def test_a_body_that_gives_its_attempt_away_is_a_finding_that_says_so() -> None:
    ((code, severity, detail),) = _findings(_left_to_the_body('srl_away', gives_its_attempt_to_code_that_the_check_does_not_read))
    assert (code, severity) == (CheckProblemCode.STOP_REQUEST_NOT_READ, 'FINDING')
    assert 'gives its attempt to code that the check does not read' in detail


@pytest.mark.parametrize('body', [asks_in_its_loop, asks_in_a_function_of_the_module, gives_the_method_to_its_loop])
def test_a_body_that_asks_for_the_stop_request_has_no_finding(body: Callable[[Attempt, int], TaskResult[int]]) -> None:
    assert _findings(_left_to_the_body(f'srl_{body.__name__}', body)) == []


def test_an_async_body_that_waits_for_the_stop_request_has_no_finding() -> None:
    task = perennial.task(
        'srl_waits',
        execution=perennial.Execution.ISOLATED,
        timeout=timedelta(minutes=5),
        on_stop_request=OnStopRequest.LEAVE_TO_BODY,
    )(waits_for_the_stop_request)
    assert _findings(task) == []


def test_a_task_that_perennial_stops_itself_has_no_finding() -> None:
    task = perennial.task('srl_killed', execution=perennial.Execution.ISOLATED, timeout=timedelta(minutes=5))(never_asks)
    assert _findings(task) == []
