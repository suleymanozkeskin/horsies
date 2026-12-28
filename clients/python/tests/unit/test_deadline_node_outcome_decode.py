"""GRF-02: a failed step with a deadline cause reads DeadlinePassed and the DEADLINE_PASSED end, not BuiltInFailure."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, cast

import perennial
from perennial._catalog import wire_ops as wo
from perennial.core.wire_reads import (
    # SAFETY: the test pins the private decoders `_decode_step_outcome_wire` and `_step_facts_from_wire`; no public name reaches them.
    _decode_step_outcome_wire,  # pyright: ignore[reportPrivateUsage]
    _step_facts_from_wire,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
)

_NOW = datetime(2026, 12, 19, tzinfo=timezone.utc)
_RUN = uuid.UUID('00000000-0000-0000-0000-0000000000aa')




def _deadline_system_failure() -> wo.ReadStepAnsOutcomeSystemFailure:
    return wo.ReadStepAnsOutcomeSystemFailure(
        # SAFETY: the generated system-failure code choice lists built-in codes only; the decoder also reads a deadline cause code that a failure names as a system failure
        code=wo.ReadStepAnsOutcomeSystemFailureCodeBuiltIn(code=cast('Any', 'DEADLINE_PASSED_BEFORE_ATTEMPT'))
    )


def _failed_step_ans(outcome: wo.ReadStepAnsOutcome) -> wo.ReadStepAns:
    return wo.ReadStepAns(
        workflow_run_id=_RUN, step_seq=3, kind='TASK', state='FAILED', recorded_at=_NOW, end='FAILED',
        ended_at=_NOW, outcome=outcome, task_run_id=_RUN,
    )


def _failed_list_item(outcome: wo.ReadStepsAnsItemsItemOutcome) -> wo.ReadStepsAnsItemsItem:
    return wo.ReadStepsAnsItemsItem(
        workflow_run_id=_RUN, step_seq=3, kind='TASK', state='FAILED', recorded_at=_NOW, end='FAILED',
        ended_at=_NOW, outcome=outcome, task_run_id=_RUN,
    )


def test_a_system_failure_with_a_deadline_code_reads_as_deadline_passed() -> None:
    decoded = _decode_step_outcome_wire(_deadline_system_failure(), _NOW, 3, object, {})
    assert isinstance(decoded, perennial.NotCompleted)
    # SAFETY: `_decode_step_outcome_wire` returns `NotCompleted` with the reason of the failed step.
    outcome = cast('perennial.NotCompleted[perennial.DeadlinePassed[perennial.DeadlineCause]]', decoded)
    assert isinstance(outcome.reason, perennial.DeadlinePassed)
    assert outcome.reason.code is perennial.DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT


def test_a_system_failure_with_another_built_in_code_stays_a_system_failure() -> None:
    outcome = wo.ReadStepAnsOutcomeSystemFailure(
        code=wo.ReadStepAnsOutcomeSystemFailureCodeBuiltIn(code='TASK_TIMEOUT')
    )
    decoded = _decode_step_outcome_wire(outcome, _NOW, 3, object, {})
    assert isinstance(decoded, perennial.NotCompleted)
    # SAFETY: the wire outcome is `BuiltInFailure` with a built-in code, so the decoded reason is that failure.
    failed = cast('perennial.NotCompleted[perennial.BuiltInFailure[perennial.BuiltInCode]]', decoded)
    assert isinstance(failed.reason, perennial.BuiltInFailure)
    assert failed.reason.code is perennial.BuiltInCode.TASK_TIMEOUT


def test_a_failed_step_ans_with_a_deadline_outcome_reads_end_deadline_passed() -> None:
    facts = _step_facts_from_wire(_failed_step_ans(_deadline_system_failure()))
    assert isinstance(facts, perennial.StepEnded)
    assert facts.end is perennial.RunEndKind.DEADLINE_PASSED


def test_a_failed_list_step_with_a_deadline_outcome_reads_end_deadline_passed() -> None:
    outcome: wo.ReadStepsAnsItemsItemOutcomeSystemFailure = wo.ReadStepsAnsItemsItemOutcomeSystemFailure(
        # SAFETY: the generated system-failure code choice lists built-in codes only; the decoder also reads a deadline cause code that a failure names as a system failure
        code=wo.ReadStepsAnsItemsItemOutcomeSystemFailureCodeBuiltIn(code=cast('Any', 'DEADLINE_PASSED_BEFORE_ATTEMPT'))
    )
    facts = _step_facts_from_wire(_failed_list_item(outcome))
    assert isinstance(facts, perennial.StepEnded)
    assert facts.end is perennial.RunEndKind.DEADLINE_PASSED
