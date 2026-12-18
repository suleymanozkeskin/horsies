"""A state text that the client does not know is refused with an error that names the value, and a state that lacks the
data of its kind is a defect that names the state. Nothing is read as a known state."""

from __future__ import annotations

import uuid

import pytest

import horsies
from horsies._catalog.wire_common import WireDecoder, WireDecodeError
from horsies.core.wire_reads import task_status_of, workflow_status_of


def test_a_choice_text_outside_the_allowed_list_is_a_wire_decode_error_that_names_the_path_and_the_text() -> None:
    with pytest.raises(WireDecodeError, match=r"state\.code: unexpected choice 'EXPLODED'"):
        WireDecoder(b'').expect_choice('EXPLODED', ('ACTIVE', 'ENDED'), 'state.code')


def test_a_known_choice_text_is_returned_as_it_is() -> None:
    assert WireDecoder(b'').expect_choice('ENDED', ('ACTIVE', 'ENDED'), 'state.code') == 'ENDED'


def test_a_task_run_that_ended_with_an_end_kind_that_the_client_does_not_know_is_not_read_as_a_known_end() -> None:
    with pytest.raises(ValueError, match='EXPLODED'):
        task_status_of(horsies.TaskRunStateCode.ENDED, 'EXPLODED', 'ctx.state')


@pytest.mark.xfail(
    strict=True,
    raises=ValueError,
    reason='possible bug: an end kind that the core gave and the client does not know raises a bare ValueError; '
    'a core fact that cannot be read is a HorsiesDefect with the subject and the cause',
)
def test_an_unknown_end_kind_of_a_task_run_is_a_defect_with_a_subject() -> None:
    with pytest.raises(horsies.HorsiesDefect, match='EXPLODED'):
        task_status_of(horsies.TaskRunStateCode.ENDED, 'EXPLODED', 'ctx.state')


@pytest.mark.xfail(
    strict=True,
    raises=ValueError,
    reason='possible bug: an end kind that the core gave and the client does not know raises a bare ValueError',
)
def test_an_unknown_end_kind_of_a_workflow_run_is_a_defect_with_a_subject() -> None:
    with pytest.raises(horsies.HorsiesDefect, match='EXPLODED'):
        workflow_status_of(
            horsies.WorkflowRunStateCode.ENDED,
            run=uuid.UUID(int=1),
            quarantine=None,
            pause_reason=None,
            end_kind='EXPLODED',
            subject='ctx.state',
        )


def test_a_workflow_run_in_the_ended_state_with_no_end_kind_is_a_defect_that_names_the_missing_end() -> None:
    with pytest.raises(horsies.HorsiesDefect, match='core fact missing: the end of a run in the state ENDED'):
        workflow_status_of(
            horsies.WorkflowRunStateCode.ENDED,
            run=uuid.UUID(int=1),
            quarantine=None,
            pause_reason=None,
            end_kind=None,
            subject='ctx.state',
        )
