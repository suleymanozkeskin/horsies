"""A fact that the core always gives, read as absent from the wire, is a `PerennialDefect` that names the fact.

The decoders put no made-up value (an epoch time, an empty text, a zero id, a default cause) in its place.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Literal

import pytest

import perennial
from perennial._catalog import wire_common as wc
from perennial._catalog import wire_ops as wo
# SAFETY: the test pins the private decoder `_dedup_digest_of_received`; no public name reaches it
from perennial._context_calls import _dedup_digest_of_received  # pyright: ignore[reportPrivateUsage]
from perennial.core.refusals import decode_refusal_from_record
from perennial.core.wire_reads import (
    # SAFETY: the test pins the private decoder `_decode_step_outcome_wire`; no public name reaches it
    _decode_step_outcome_wire,  # pyright: ignore[reportPrivateUsage]
    # SAFETY: the test pins the private decoder `_decode_task_wait_end`; no public name reaches it
    _decode_task_wait_end,  # pyright: ignore[reportPrivateUsage]
    # SAFETY: the test pins the private decoder `_decode_workflow_wait_end`; no public name reaches it
    _decode_workflow_wait_end,  # pyright: ignore[reportPrivateUsage]
    # SAFETY: the test pins the private decoder `_origin_from_wire`; no public name reaches it
    _origin_from_wire,  # pyright: ignore[reportPrivateUsage]
)

_NOW = datetime(2026, 12, 17, tzinfo=timezone.utc)
_RUN = uuid.UUID('00000000-0000-0000-0000-0000000000aa')


def _task_end(
    outcome: Literal['COMPLETED', 'FAILED', 'CANCELLED', 'DEADLINE_PASSED'], cause: wo.WaitTaskRunAnsEndedEndCause
) -> wo.WaitTaskRunAnsEndedEnd:
    return wo.WaitTaskRunAnsEndedEnd(
        task_run_id=_RUN,
        origin='SEND',
        outcome=outcome,
        ended_by='WORKER',
        ended_at=_NOW,
        cause=cause,
    )


def test_a_cancelled_task_run_without_a_cancel_cause_is_a_defect() -> None:
    end = _task_end('CANCELLED', wo.WaitTaskRunAnsEndedEndCauseNoCause())
    with pytest.raises(perennial.PerennialDefect, match='cancelled task run .* has no cancel cause'):
        _decode_task_wait_end(end, object, {}, False)


def test_a_task_run_that_passed_its_deadline_without_a_deadline_cause_is_a_defect() -> None:
    end = _task_end('DEADLINE_PASSED', wo.WaitTaskRunAnsEndedEndCauseNoCause())
    with pytest.raises(perennial.PerennialDefect, match='passed its deadline has no deadline cause'):
        _decode_task_wait_end(end, object, {}, False)


def test_a_failed_task_run_with_neither_a_declared_error_nor_a_built_in_code_is_a_defect() -> None:
    end = _task_end('FAILED', wo.WaitTaskRunAnsEndedEndCauseNoCause())
    with pytest.raises(perennial.PerennialDefect, match='failed task run .* neither a declared error nor a built-in code'):
        _decode_task_wait_end(end, object, {}, False)


def test_an_ended_workflow_run_without_an_end_time_is_a_defect() -> None:
    detail: Any = SimpleNamespace(run=SimpleNamespace(workflow_run_id=_RUN, ended_at=None), end=None)
    with pytest.raises(perennial.PerennialDefect, match='has no end time'):
        _decode_workflow_wait_end(detail, object, {}, False)


def test_an_ended_workflow_run_without_an_end_is_a_defect() -> None:
    detail: Any = SimpleNamespace(run=SimpleNamespace(workflow_run_id=_RUN, ended_at=_NOW), end=None)
    with pytest.raises(perennial.PerennialDefect, match='has no end$'):
        _decode_workflow_wait_end(detail, object, {}, False)


def test_a_step_outcome_that_needs_an_end_time_and_has_none_is_a_defect() -> None:
    outcome = wo.ReadStepAnsOutcomeCancelled(cause='CANCELLED_BY_OPERATOR')
    with pytest.raises(perennial.PerennialDefect, match='step 3 has an outcome that needs an end time'):
        _decode_step_outcome_wire(outcome, None, 3, object, {})


def test_a_consumed_signal_without_a_payload_is_a_defect_and_not_a_null_value() -> None:
    with pytest.raises(perennial.PerennialDefect, match='a consumed signal has no payload'):
        _decode_step_outcome_wire(wo.ReadStepAnsOutcomeSignalConsumed(signal_seq=1, payload=None), _NOW, 3, object, {})


def test_a_skipped_node_outcome_needs_no_end_time() -> None:
    outcome = wo.ReadStepAnsOutcomeNodeSkipped(node='n')
    assert isinstance(_decode_step_outcome_wire(outcome, None, 3, object, {}), perennial.NotCompleted)


def test_an_origin_that_is_none_of_the_five_is_a_defect() -> None:
    with pytest.raises(perennial.PerennialDefect, match='none of the five origins'):
        _origin_from_wire(SimpleNamespace())


def test_an_invalid_call_refusal_without_a_field_is_a_defect() -> None:
    record = wc.RefusalRecord(
        refusal_class='InvalidCall', code='VALUE_OUT_OF_BOUND', retry='AFTER_CALL_CHANGE', call='SEND', target=None,
        detail='d', field=None, payload={},
    )
    with pytest.raises(perennial.PerennialDefect, match='InvalidCall refusal .* names no field'):
        decode_refusal_from_record(record)


def test_a_received_signal_without_a_dedup_digest_is_a_defect() -> None:
    received: Any = SimpleNamespace(_dedup_digest=None)
    with pytest.raises(perennial.PerennialDefect, match='carries no dedup digest'):
        _dedup_digest_of_received(received)
