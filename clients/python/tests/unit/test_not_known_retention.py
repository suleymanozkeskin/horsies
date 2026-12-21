"""Item 97 unit tests: named NotKnown state on id-only run refs and not_known wire location retention."""

from __future__ import annotations

import uuid
from typing import cast

from horsies import DurableRunRef, GraphRunRef, NOT_KNOWN, NotKnown, Retention, TaskRunId, TaskRunRef, WorkflowRunId
from horsies._catalog import wire_context as wc
from horsies.core.codec import decode_parsed, to_json_native
from horsies.core.durable import encode_ctx_location_retention, retention_of_ref
from horsies.core.wire_sends import build_rerun_in_caller_call
from horsies._outcomes import Ok


_TID = TaskRunId(uuid.UUID('01900000-0000-7000-8000-000000000011'))
_WID = WorkflowRunId(uuid.UUID('01900000-0000-7000-8000-000000000012'))


def test_of_id_refs_return_not_known_instead_of_empty_string_or_zero() -> None:
    task_ref = TaskRunRef.of_id(_TID)
    durable_ref = DurableRunRef.of_id(_WID)
    graph_ref = GraphRunRef.of_id(_WID)

    assert task_ref.task_name is NOT_KNOWN
    assert isinstance(task_ref.task_name, NotKnown)
    assert durable_ref.workflow_name is NOT_KNOWN
    assert durable_ref.workflow_version is NOT_KNOWN
    assert graph_ref.workflow_name is NOT_KNOWN
    assert graph_ref.workflow_version is NOT_KNOWN

    assert retention_of_ref(task_ref) is None
    assert retention_of_ref(durable_ref) is None
    assert retention_of_ref(graph_ref) is None


def test_encode_ctx_location_retention_sends_not_known_for_none() -> None:
    encoded = encode_ctx_location_retention(
        None,
        wc.CtxSignalReqTargetRetentionDays,
        wc.CtxSignalReqTargetRetentionForever,
        wc.CtxSignalReqTargetRetentionNotKnown,
    )
    assert isinstance(encoded, wc.CtxSignalReqTargetRetentionNotKnown)

    forever = encode_ctx_location_retention(
        Retention.forever(),
        wc.CtxSignalReqTargetRetentionDays,
        wc.CtxSignalReqTargetRetentionForever,
        wc.CtxSignalReqTargetRetentionNotKnown,
    )
    assert isinstance(forever, wc.CtxSignalReqTargetRetentionForever)

    days = encode_ctx_location_retention(
        Retention.days(30),
        wc.CtxSignalReqTargetRetentionDays,
        wc.CtxSignalReqTargetRetentionForever,
        wc.CtxSignalReqTargetRetentionNotKnown,
    )
    assert isinstance(days, wc.CtxSignalReqTargetRetentionDays)
    assert days.days == 30


def test_of_id_refs_round_trip_through_codec_without_empty_string_or_zero() -> None:
    task_ref = TaskRunRef.of_id(_TID)
    native_task = to_json_native(task_ref)
    assert isinstance(native_task, Ok)
    assert native_task.value == {'id': _TID.to_text(), 'task_name': None}
    # SAFETY: the decoder gives a task run ref of the decoded task id
    decoded_task = cast('Ok[TaskRunRef[object, object, object]]', decode_parsed(native_task.value, TaskRunRef[object, object, object]))
    assert isinstance(decoded_task.value, TaskRunRef)
    assert decoded_task.value.task_name is NOT_KNOWN

    durable_ref = DurableRunRef.of_id(_WID)
    native_wf = to_json_native(durable_ref)
    assert isinstance(native_wf, Ok)
    assert native_wf.value == {'id': _WID.to_text(), 'workflow_name': None, 'workflow_version': None}
    # SAFETY: the decoder gives a durable run ref of the decoded workflow id
    decoded_wf = cast('Ok[DurableRunRef[object, object, object]]', decode_parsed(native_wf.value, DurableRunRef[object, object, object]))
    assert isinstance(decoded_wf.value, DurableRunRef)
    assert decoded_wf.value.workflow_name is NOT_KNOWN
    assert decoded_wf.value.workflow_version is NOT_KNOWN


def test_build_rerun_in_caller_call_accepts_of_id_refs_without_defect() -> None:
    import json

    task_ref = TaskRunRef.of_id(_TID)
    wf_ref = DurableRunRef.of_id(_WID)

    task_encoded = build_rerun_in_caller_call(None, task_ref, reason='retry', key=None)
    wf_encoded = build_rerun_in_caller_call(None, wf_ref, reason='retry', key=None)
    assert isinstance(task_encoded, tuple)
    assert isinstance(wf_encoded, tuple)

    task_meta = json.loads(task_encoded[0].decode('utf-8'))
    wf_meta = json.loads(wf_encoded[0].decode('utf-8'))
    assert 'task' not in task_meta['args']['call']
    assert 'workflow' not in wf_meta['args']['call']
