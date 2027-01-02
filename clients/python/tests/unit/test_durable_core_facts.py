"""Unit tests for the facts that the core gives a durable body: a kept step, a failed run's ended fact,
and the workflow that `new_segment` continues."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Literal, Never, cast

import pytest

import perennial
from perennial import ChildStepKeptRunning, PerennialDefect, NameKind, NotCompleted, RunOfAnotherDefinition, WorkflowRunId
from perennial._catalog import wire_context as wc
from perennial.core.durable import DurableContextEngine, decode_step_outcome_fields
# SAFETY: the test pins the private result helper `_ended_failure_of`; no public name exposes it
from perennial.core.durable import _ended_failure_of  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

PARENT_ENDED_AT = datetime(2026, 12, 15, 12, 0, 0, 1, tzinfo=timezone.utc)


def test_a_released_step_answer_decodes_to_its_child_run_and_its_release_time() -> None:
    child = uuid.uuid4()
    answer = wc.CtxRunChildAnsKeptRunning(child_run=child, parent_ended_at=PARENT_ENDED_AT)
    decoded = decode_step_outcome_fields(answer, ok_type=object, error_map={})
    assert isinstance(decoded, NotCompleted)
    # SAFETY: the decoded released outcome is `NotCompleted` with a `ChildStepKeptRunning` reason; the test checks its fields
    decoded_not = cast('NotCompleted[ChildStepKeptRunning]', decoded)
    assert isinstance(decoded_not.reason, ChildStepKeptRunning)
    reason = decoded_not.reason
    assert reason.child == WorkflowRunId(child)
    assert reason.parent_ended_at == PARENT_ENDED_AT


def test_a_failed_run_with_a_given_message_gives_its_code_and_its_text() -> None:
    failure = wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailure(
        error_code='MY_ERROR',
        message=wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailureMessageGiven(text='it broke'),
    )
    assert _ended_failure_of(failure) == ('MY_ERROR', 'it broke')


def test_a_failed_run_with_a_message_not_given_gives_no_text() -> None:
    failure = wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailure(
        error_code='FAILED_BY_OPERATOR',
        message=wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailureMessageNotGiven(),
    )
    assert _ended_failure_of(failure) == ('FAILED_BY_OPERATOR', None)


def test_a_failed_run_whose_fact_holds_no_failure_is_a_defect() -> None:
    with pytest.raises(PerennialDefect):
        _ended_failure_of(None)


def test_new_segment_naming_another_workflow_is_a_defect_before_any_core_call() -> None:
    engine = object.__new__(DurableContextEngine)
    # SAFETY: the test pins the private `_wf_name` of the engine: `object.__new__` skips the constructor, so the test sets the name that the check reads
    engine._wf_name = 'orders.process'  # pyright: ignore[reportPrivateUsage]
    # SAFETY: as above, for the end that a refused call gives the wake-up
    engine._ended_by = None  # pyright: ignore[reportPrivateUsage]
    # SAFETY: `new_segment` reads only `name` and `version` of its first argument before any core call; the namespace has both
    other = cast('Any', SimpleNamespace(name='orders.refund', version=1))
    with pytest.raises(PerennialDefect) as raised:
        engine.new_segment(other, {})
    assert 'orders.refund' in str(raised.value)
    assert 'orders.process' in str(raised.value)


def test_a_refused_read_of_a_run_of_another_definition_names_the_definition_that_the_run_has() -> None:
    from perennial import CallName
    # SAFETY: the test pins the private refusal decoder `_decode_read_refusal`; no public name exposes it
    from perennial.core.durable import _decode_read_refusal  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

    refusal = wc.CtxReadOtherRunAnsRefusedRefusalRunOfAnotherDefinition(found='wf.other')
    decoded = _decode_read_refusal(refusal, NameKind.WORKFLOW, CallName.STATE)
    assert isinstance(decoded, RunOfAnotherDefinition)
    assert decoded.found.name == 'wf.other'
    assert decoded.found.kind == NameKind.WORKFLOW


def test_a_run_ref_that_names_no_retention_is_sent_with_the_default_retention_of_definitions() -> None:
    from dataclasses import dataclass

    from perennial import Retention
    from perennial.core.durable import encode_ctx_retention

    @dataclass(frozen=True)
    class Days:
        days: int

    @dataclass(frozen=True)
    class Forever:
        pass

    # `Definitions.default_retention` of the spec: spec/model/definitions.toml (7 days).
    spec_default_retention_days = 7
    assert encode_ctx_retention(None, Days, Forever) == Days(days=spec_default_retention_days)
    assert encode_ctx_retention(Retention.days(30), Days, Forever) == Days(days=30)
    assert encode_ctx_retention(Retention.forever(), Days, Forever) == Forever()


def test_signal_or_start_takes_receiver_retention_from_core_answer() -> None:
    import uuid
    from dataclasses import dataclass
    from datetime import timedelta

    import perennial
    from perennial import Retention
    from perennial.core.durable import DurableContextEngine

    @perennial.signal('sos_ret_ping', buffer_limit=8)
    @dataclass(frozen=True)
    class _Ping(perennial.Signal[str]):
        value: str

    @perennial.durable_function(
        'sos_ret_receiver',
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        signals=(_Ping,),
    )
    async def _receiver(ctx: perennial.AsyncWorkflowContext, inp: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        return perennial.Ok(inp)

    # The definition has no explicit retention (falls back to 7d default); the core answer names 30d and Forever.
    engine = object.__new__(DurableContextEngine)
    uid = uuid.UUID('01930000-0000-7000-8000-0000000000aa')
    dedup = uuid.UUID('01930000-0000-7000-8000-0000000000bb')
    started_ans = wc.CtxSignalOrStartAnsStartedWithSignal(
        workflow_run_id=uid,
        signal_seq=1,
        delivery='BUFFERED',
        buffered=1,
        limit=wc.CtxSignalOrStartAnsStartedWithSignalLimitUnlimited(),
        sent=wc.CtxSignalOrStartAnsStartedWithSignalSent(
            receiver=wc.CtxSignalOrStartAnsStartedWithSignalSentReceiver(
                workflow_run_id=uid,
                retention=wc.CtxSignalOrStartAnsStartedWithSignalSentReceiverRetentionDays(days=30),
                retention_class_id=62,
            ),
            dedup_digest=dedup,
        ),
    )
    started = engine.decode_signal_or_start_answer(started_ans, _receiver, _Ping(value='a'))
    assert isinstance(started, perennial.StartedWithSignal), started
    # SAFETY: the test reads the stored retention of the signal receipt; no public reader exists
    assert started.sent._retention == Retention.days(30)  # pyright: ignore[reportPrivateUsage]
    assert started.sent._retention_class_id == 62  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test reads the stored class id that `app.wait_reply` sends; no public reader exists

    open_ans = wc.CtxSignalOrStartAnsSignaledOpenRun(
        workflow_run_id=uid,
        answer=wc.CtxSignalOrStartAnsSignaledOpenRunAnswerAccepted(
            signal_seq=2,
            delivery='BUFFERED',
            buffered=2,
        ),
        sent=wc.CtxSignalOrStartAnsSignaledOpenRunSent(
            receiver=wc.CtxSignalOrStartAnsSignaledOpenRunSentReceiver(
                workflow_run_id=uid,
                retention=wc.CtxSignalOrStartAnsSignaledOpenRunSentReceiverRetentionForever(),
                retention_class_id=2,
            ),
            dedup_digest=dedup,
        ),
    )
    signaled_open = engine.decode_signal_or_start_answer(open_ans, _receiver, _Ping(value='b'))
    assert isinstance(signaled_open, perennial.SignaledOpenRun), signaled_open
    # SAFETY: the test reads the stored retention of the signal receipt; no public reader exists
    assert signaled_open.sent._retention == Retention.forever()  # pyright: ignore[reportPrivateUsage]
    assert signaled_open.sent._retention_class_id == 2  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test reads the stored class id that `app.wait_reply` sends; no public reader exists


@perennial.signal('buffered_count_ping', buffer_limit=8)
@dataclass(frozen=True)
class _CountedPing(perennial.Signal[Never]):
    value: str


@pytest.mark.parametrize(('delivery', 'expected'), [('BUFFERED', 3), ('DELIVERED', None)])
def test_a_signal_of_a_body_names_the_buffered_count_only_when_it_is_buffered(
    delivery: Literal['DELIVERED', 'BUFFERED'], expected: int | None
) -> None:
    """The core counts the signals that wait in the buffer for each accepted signal, also for a delivered one."""
    run = uuid.UUID('01930000-0000-7000-8000-0000000000aa')
    answer = wc.CtxSignalAnsAccepted(
        answer=wc.CtxSignalAnsAcceptedAnswerAccepted(signal_seq=1, delivery=delivery, buffered=3),
        sent=wc.CtxSignalAnsAcceptedSent(
            receiver=wc.CtxSignalAnsAcceptedSentReceiver(
                workflow_run_id=run,
                retention=wc.CtxSignalAnsAcceptedSentReceiverRetentionForever(),
                retention_class_id=2,
            ),
            dedup_digest=uuid.UUID('01930000-0000-7000-8000-0000000000bb'),
        ),
    )
    engine = object.__new__(DurableContextEngine)
    target = perennial.DurableRunRef.of_id(WorkflowRunId(run))
    signaled = engine.decode_signal_answer(answer, target, _CountedPing(value='a'))
    assert isinstance(signaled, perennial.Signaled), signaled
    assert signaled.sent.buffered == expected
