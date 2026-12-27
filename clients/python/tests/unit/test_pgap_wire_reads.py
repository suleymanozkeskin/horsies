"""A state text that the client does not know is refused with an error that names the value, and a state that lacks the
data of its kind is a defect that names the state. Nothing is read as a known state."""

from __future__ import annotations

import typing
import uuid

import pytest

import perennial
from perennial._catalog import wire_ops
from perennial._catalog.wire_common import WireDecoder, WireDecodeError
from perennial.core.wire_reads import task_status_of, workflow_status_of


def test_a_choice_text_outside_the_allowed_list_is_a_wire_decode_error_that_names_the_path_and_the_text() -> None:
    with pytest.raises(WireDecodeError, match=r"state\.code: unexpected choice 'EXPLODED'"):
        WireDecoder(b'').expect_choice('EXPLODED', ('ACTIVE', 'ENDED'), 'state.code')


def test_a_known_choice_text_is_returned_as_it_is() -> None:
    assert WireDecoder(b'').expect_choice('ENDED', ('ACTIVE', 'ENDED'), 'state.code') == 'ENDED'


def test_an_unknown_end_kind_of_a_task_run_is_a_defect_with_a_subject() -> None:
    with pytest.raises(perennial.PerennialDefect, match='EXPLODED'):
        task_status_of(perennial.TaskRunStateCode.ENDED, 'EXPLODED', 'ctx.state')


def test_an_unknown_end_kind_of_a_workflow_run_is_a_defect_with_a_subject() -> None:
    with pytest.raises(perennial.PerennialDefect, match='EXPLODED'):
        workflow_status_of(
            perennial.WorkflowRunStateCode.ENDED,
            run=uuid.UUID(int=1),
            quarantine=None,
            pause_reason=None,
            end_kind='EXPLODED',
            subject='ctx.state',
        )


def test_a_workflow_run_in_the_ended_state_with_no_end_kind_is_a_defect_that_names_the_missing_end() -> None:
    with pytest.raises(perennial.PerennialDefect, match='core fact missing: the end of a run in the state ENDED'):
        workflow_status_of(
            perennial.WorkflowRunStateCode.ENDED,
            run=uuid.UUID(int=1),
            quarantine=None,
            pause_reason=None,
            end_kind=None,
            subject='ctx.state',
        )


def test_each_reason_that_a_replay_group_could_not_be_tested_for_is_one_public_member_and_one_wire_text() -> None:
    wire_texts = typing.get_args(typing.get_type_hints(wire_ops.ReplayTestAnsCouldNotTestItem)['reason'])
    assert sorted(member.value for member in perennial.ReplayCouldNotTestReason) == sorted(wire_texts)
    assert {
        'BODY_NEW_SEGMENT_REFUSED',
        'BODY_WORKFLOW_FAILED',
        'BODY_CALL_INVALID',
        'BODY_CALL_DEFERRED',
    } <= set(wire_texts)
    assert 'BODY_CALL_REFUSED' not in wire_texts
