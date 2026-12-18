"""A Maybe outcome that a body never looked at ends the run with `UNHANDLED_MAYBE_OUTCOME`; a certain failure that a
body never looked at keeps `UNHANDLED_FAILED_OUTCOME`; a retry policy that names `UNHANDLED_MAYBE_OUTCOME` is refused."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest

import horsies
from horsies import BuiltInCode, CallName, CheckProblemCode, ReasonSubject, RetryCondition
from horsies._outcome_support import (
    BodyEndClean,
    FailedOutcomeReturned,
    UnhandledFailedOutcome,
    UnhandledMaybeOutcome,
    begin_ledger,
    end_ledger,
    judge_body_end,
    track_failed_outcome,
)
from horsies.core.client_checks import python_language_problems
from horsies.core.compile import wrap_task_body
from horsies.core.durable import encode_durable_end, wrap_async_durable_body

_SUBJECT = ReasonSubject(call=CallName.SEND, target=None)


def _maybe_sent(retry: RetryCondition = RetryCondition.ONLY_AS_REPEAT) -> horsies.MaybeSent[Any, Any]:
    reason = horsies.LostReply(retry=retry, subject=_SUBJECT, detail='the reply was lost')
    return horsies.MaybeSent(reason, None)


def _not_read() -> horsies.NotRead[Any]:
    return horsies.NotRead(horsies.RunNotFound(subject=ReasonSubject(call=CallName.WAIT, target=None), detail='no run'))


def test_a_maybe_that_nobody_looked_at_is_an_unhandled_maybe_outcome() -> None:
    ledger, token = begin_ledger()
    try:
        _ = track_failed_outcome(_maybe_sent(), 'SEND')
        assert judge_body_end(None, ledger) == UnhandledMaybeOutcome(call='SEND', outcome_type='MaybeSent')
    finally:
        end_ledger(token)


def test_a_keyed_maybe_that_nobody_looked_at_is_also_an_unhandled_maybe_outcome() -> None:
    ledger, token = begin_ledger()
    try:
        _ = track_failed_outcome(_maybe_sent(RetryCondition.SAME_CALL_AGAIN), 'SEND_KEYED')
        assert judge_body_end(None, ledger) == UnhandledMaybeOutcome(call='SEND_KEYED', outcome_type='MaybeSent')
    finally:
        end_ledger(token)


def test_a_maybe_that_the_body_looked_at_is_clean() -> None:
    ledger, token = begin_ledger()
    try:
        maybe = track_failed_outcome(_maybe_sent(), 'SEND')
        match maybe:
            case horsies.MaybeSent():
                pass
            case _:
                pytest.fail('the class pattern did not match')
        assert judge_body_end(None, ledger) == BodyEndClean()
    finally:
        end_ledger(token)


def test_a_certain_failure_that_nobody_looked_at_keeps_unhandled_failed_outcome() -> None:
    ledger, token = begin_ledger()
    try:
        _ = track_failed_outcome(_not_read(), 'WAIT')
        assert judge_body_end(None, ledger) == UnhandledFailedOutcome(call='WAIT', outcome_type='NotRead')
    finally:
        end_ledger(token)


def test_a_forgotten_maybe_comes_before_a_forgotten_certain_failure() -> None:
    ledger, token = begin_ledger()
    try:
        _ = track_failed_outcome(_not_read(), 'WAIT')
        _ = track_failed_outcome(_maybe_sent(), 'SEND')
        assert judge_body_end(None, ledger) == UnhandledMaybeOutcome(call='SEND', outcome_type='MaybeSent')
    finally:
        end_ledger(token)


def test_a_returned_keyed_maybe_is_a_returned_failed_outcome_and_not_unhandled() -> None:
    ledger, token = begin_ledger()
    try:
        returned = track_failed_outcome(_maybe_sent(RetryCondition.SAME_CALL_AGAIN), 'SEND_KEYED')
        assert judge_body_end(returned, ledger) == FailedOutcomeReturned(
            call='SEND_KEYED', outcome_type='MaybeSent', reason_code='LOST_REPLY'
        )
    finally:
        end_ledger(token)


# --- the end of a real task body and of a real durable body


def _core_attempt() -> SimpleNamespace:
    """The few facts of a core attempt that `AsyncAttempt` reads when it is made."""
    return SimpleNamespace(
        task_run_id=str(uuid.uuid4()), worker_id=None, origin=None, root_origin=None, retention_class_id=1
    )


def _task_that_forgets(outcome_of_body: Callable[[], object]) -> Callable[..., Awaitable[object]]:
    async def body(attempt: horsies.AsyncAttempt, value: None) -> None:
        _ = track_failed_outcome(outcome_of_body(), 'SEND')

    task = SimpleNamespace(_body=body, _input_type=type(None), _ok_type=type(None))
    # SAFETY: the namespace has the three members that `wrap_task_body` reads: `_body`, `_input_type` and `_ok_type`
    runner, _is_sync = wrap_task_body(cast('Any', task))
    return runner


def test_a_task_body_that_forgets_a_maybe_ends_with_the_code_unhandled_maybe_outcome() -> None:
    runner = _task_that_forgets(_maybe_sent)
    end = asyncio.run(runner(_core_attempt(), b'null'))
    assert end == {'kind': 'UNHANDLED_MAYBE_OUTCOME', 'call': 'SEND', 'outcome': 'MaybeSent'}


def test_a_task_body_that_forgets_a_certain_failure_ends_with_the_code_unhandled_failed_outcome() -> None:
    runner = _task_that_forgets(_not_read)
    end = asyncio.run(runner(_core_attempt(), b'null'))
    assert end == {'kind': 'UNHANDLED_FAILED_OUTCOME', 'call': 'SEND', 'outcome': 'NotRead'}


def test_a_durable_body_that_forgets_a_maybe_ends_with_the_code_unhandled_maybe_outcome() -> None:
    ledger, token = begin_ledger()
    try:
        _ = track_failed_outcome(_maybe_sent(), 'SEND')
        assert encode_durable_end(None, ledger) == {
            'kind': 'UNHANDLED_MAYBE_OUTCOME',
            'call': 'SEND',
            'outcome': 'MaybeSent',
        }
    finally:
        end_ledger(token)


def test_a_durable_body_that_forgets_a_certain_failure_ends_with_the_code_unhandled_failed_outcome() -> None:
    ledger, token = begin_ledger()
    try:
        _ = track_failed_outcome(_not_read(), 'WAIT')
        assert encode_durable_end(None, ledger) == {
            'kind': 'UNHANDLED_FAILED_OUTCOME',
            'call': 'WAIT',
            'outcome': 'NotRead',
        }
    finally:
        end_ledger(token)


def test_the_durable_runner_reports_a_forgotten_maybe_as_the_bridge_kind() -> None:
    async def body(ctx: horsies.AsyncWorkflowContext, value: None) -> None:
        _ = track_failed_outcome(_maybe_sent(), 'SEND')

    workflow = SimpleNamespace(name='w', _body=body, _input_type=type(None))
    core_context = SimpleNamespace(origin={'kind': 'SENT_BY_CALLER'}, root_origin={'kind': 'SENT_BY_CALLER'}, input_bytes=b'null')
    # SAFETY: the namespace has the three members that `wrap_async_durable_body` reads: `name`, `_body` and `_input_type`
    runner = wrap_async_durable_body(cast('Any', workflow))
    # SAFETY: the namespace has the three members that the runner reads from a core context: the origins and the input bytes
    end = asyncio.run(runner(cast('Any', core_context)))
    assert end == {'kind': 'UNHANDLED_MAYBE_OUTCOME', 'call': 'SEND', 'outcome': 'MaybeSent'}


# --- a retry policy that names UNHANDLED_MAYBE_OUTCOME


_DATABASE = horsies.Database(url='postgresql://postgres@127.0.0.1:55433/uhm_never_connected')
_QUEUE = horsies.Queue('uhm_main', priority=1)


def _task_with_retry(name: str, retry: horsies.Retry) -> horsies.AnyTask:
    @horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        queue=_QUEUE,
        timeout=timedelta(seconds=10),
        retry=retry,
        retention=horsies.Retention.days(1),
    )
    async def body(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(value)

    return body


def _fixed_retry(*codes: BuiltInCode) -> horsies.Retry:
    return horsies.Retry.fixed(max_attempts=3, delay=timedelta(seconds=1), on=tuple(codes))


def test_a_retry_policy_that_names_unhandled_maybe_outcome_is_not_a_host_problem() -> None:
    task = _task_with_retry('uhm_names_it', _fixed_retry(BuiltInCode.UNHANDLED_EXCEPTION, BuiltInCode.UNHANDLED_MAYBE_OUTCOME))
    assert python_language_problems(horsies.Definitions(tasks=(task,))) == []


def test_a_retry_policy_without_it_is_no_host_problem_also_when_it_names_unhandled_failed_outcome() -> None:
    task = _task_with_retry('uhm_other_codes', _fixed_retry(BuiltInCode.UNHANDLED_EXCEPTION, BuiltInCode.UNHANDLED_FAILED_OUTCOME))
    assert python_language_problems(horsies.Definitions(tasks=(task,))) == []
    assert python_language_problems(horsies.Definitions(tasks=(_task_with_retry('uhm_none', horsies.Retry.none()),))) == []


def test_create_refuses_a_retry_policy_that_names_unhandled_maybe_outcome() -> None:
    task = _task_with_retry('uhm_create', _fixed_retry(BuiltInCode.UNHANDLED_MAYBE_OUTCOME))
    for created in (
        horsies.AsyncHorsies.create(horsies.Definitions(tasks=(task,)), database=_DATABASE),
        horsies.Horsies.create(horsies.Definitions(tasks=(task,)), database=_DATABASE),
    ):
        assert isinstance(created, horsies.Err)
        assert {p.code for p in created.error.problems} == {CheckProblemCode.RETRY_ON_UNHANDLED_MAYBE_OUTCOME}


def test_check_refuses_a_retry_policy_that_names_unhandled_maybe_outcome() -> None:
    task = _task_with_retry('uhm_check', _fixed_retry(BuiltInCode.UNHANDLED_MAYBE_OUTCOME))
    checked = horsies.check(horsies.Definitions(tasks=(task,)))
    assert isinstance(checked, horsies.Err)
    assert CheckProblemCode.RETRY_ON_UNHANDLED_MAYBE_OUTCOME in {p.code for p in checked.error.problems}
