"""The answers of held calls: the verb of a held call, the definition of its runs, and the answer of each verb.

These tests build the wire answers of the core by hand and read them with the decoders of `perennial.core.held_calls`.
The live caller-transaction tests (`tests/e2e/test_caller_transactions_live.py`) prove the same answers against a core.
"""

from __future__ import annotations

import json
import typing
import uuid
from typing import Any, Literal

import pytest

import perennial
from perennial._catalog import wire_ops as wo
from perennial._reasons import CallName, ReasonSubject
from perennial.core.held_calls import (
    HeldApply,
    HeldVerb,
    SignalTargetRunsOf,
    TaskRunsOf,
    WorkflowRunsOf,
    decode_rerun_in_caller_reply,
    held_call_of,
    held_facts,
)
from perennial.core.refusals import KeyConflictWire
from perennial._runs import TaskRunId, TaskRunRef, WorkflowRunId

_RUN_A = uuid.UUID('01900000-0000-7000-8000-00000000000a')
_RUN_B = uuid.UUID('01900000-0000-7000-8000-00000000000b')
_COMMAND = uuid.UUID('01900000-0000-7000-8000-0000000000c0')
_SUBJECT = ReasonSubject(call=CallName.HELD_ANSWER, target=None)


def _task_ref(run: uuid.UUID) -> TaskRunRef[Any, Any, Any]:
    return TaskRunRef(TaskRunId(run), 'pay', None)


def _apply(verb: HeldVerb, pre_assigned: tuple[uuid.UUID, ...] = (_RUN_A,)) -> HeldApply:
    return HeldApply(verb, _task_ref, pre_assigned, typing.Never)


def _wire_call(verb_class: type, definition: object) -> wo.SendTaskInCallerAnsEngineOutcomeDeferredCall:  # SAFETY: `definition` is a generated wire class of the definition of the held call; the tests build each variant
    return wo.SendTaskInCallerAnsEngineOutcomeDeferredCall(
        text='dc_text',
        app_database='perennial',
        storage=wo.SendTaskInCallerAnsEngineOutcomeDeferredCallStorageSameDatabaseHeld(),
        verb=verb_class(),
        command_id=_COMMAND,
        runs=(),
        definition=definition,  # type: ignore[arg-type]  # SAFETY: the field is typed as the union of the generated definition classes; the test builds a held call with each variant
    )


# --- The facts of the call member of a held answer


def test_the_call_of_a_held_answer_names_its_verb_and_the_task_of_its_runs() -> None:
    call = _wire_call(
        wo.SendTaskInCallerAnsEngineOutcomeDeferredCallVerbTaskSendBatchKeyed,
        wo.SendTaskInCallerAnsEngineOutcomeDeferredCallDefinitionTask(task_name='pay'),
    )
    facts = held_facts(call, 'send_batch')
    assert (facts.text, facts.verb, facts.runs_of) == ('dc_text', HeldVerb.TASK_SEND_BATCH_KEYED, TaskRunsOf('pay'))


def test_the_call_of_a_held_answer_names_the_name_version_and_form_of_its_workflow() -> None:
    graph = wo.SendTaskInCallerAnsEngineOutcomeDeferredCallDefinitionWorkflow(
        workflow_name='flow',
        version=3,
        form=wo.SendTaskInCallerAnsEngineOutcomeDeferredCallDefinitionWorkflowFormGraph(),
    )
    durable = wo.SendTaskInCallerAnsEngineOutcomeDeferredCallDefinitionWorkflow(
        workflow_name='flow',
        version=3,
        form=wo.SendTaskInCallerAnsEngineOutcomeDeferredCallDefinitionWorkflowFormDurableFunction(),
    )
    verb = wo.SendTaskInCallerAnsEngineOutcomeDeferredCallVerbWorkflowStart
    assert held_facts(_wire_call(verb, graph), 'start').runs_of == WorkflowRunsOf('flow', 3, 'GRAPH')
    assert held_facts(_wire_call(verb, durable), 'start').runs_of == WorkflowRunsOf('flow', 3, 'DURABLE_FUNCTION')


def test_the_call_of_a_held_signal_records_no_definition_of_its_target() -> None:
    call = _wire_call(
        wo.SendTaskInCallerAnsEngineOutcomeDeferredCallVerbSignal,
        wo.SendTaskInCallerAnsEngineOutcomeDeferredCallDefinitionSignalTarget(),
    )
    assert held_facts(call, 'signal').runs_of == SignalTargetRunsOf()


def test_a_verb_of_the_core_that_the_client_does_not_know_is_a_defect_that_names_it() -> None:
    class VerbTaskTeleport: ...

    call = _wire_call(VerbTaskTeleport, wo.SendTaskInCallerAnsEngineOutcomeDeferredCallDefinitionTask(task_name='pay'))
    with pytest.raises(perennial.PerennialDefect, match='TASK_TELEPORT'):
        held_facts(call, 'send')


# --- The answer of each verb for the applied outcome


def test_an_applied_send_gives_sent_of_the_run_with_the_definition_of_the_call() -> None:
    answer = _apply(HeldVerb.TASK_SEND).applied(wo.CallAnswerAnsAppliedOutcomeTaskSent(run=_RUN_A))
    assert isinstance(answer, perennial.Sent)
    assert isinstance(answer.run, perennial.TaskRunRef)
    assert answer.run.id == TaskRunId(_RUN_A) and answer.run.task_name == 'pay'


def test_a_key_replay_is_an_already_sent_of_a_keyed_send_and_a_defect_of_an_unkeyed_one() -> None:
    replay = wo.CallAnswerAnsAppliedOutcomeTaskKeyReplayed(run=_RUN_A, end=None, kept_until=None)
    answer = _apply(HeldVerb.TASK_SEND_KEYED).applied(replay)
    assert isinstance(answer, perennial.AlreadySent)
    with pytest.raises(perennial.PerennialDefect, match='no apply of TASK_SEND makes'):
        _apply(HeldVerb.TASK_SEND).applied(replay)


def test_an_applied_send_batch_says_of_each_run_whether_this_call_or_an_earlier_one_made_it() -> None:
    items = (
        wo.CallAnswerAnsAppliedOutcomeTaskBatchAppliedItemsItem(run=_RUN_A, replayed=False),
        wo.CallAnswerAnsAppliedOutcomeTaskBatchAppliedItemsItem(run=_RUN_B, replayed=True),
    )
    applied = wo.CallAnswerAnsAppliedOutcomeTaskBatchApplied(item_count=2, sent_count=1, replayed_count=1, items=items)
    answer = _apply(HeldVerb.TASK_SEND_BATCH_KEYED, (_RUN_A, _RUN_B)).applied(applied)
    assert isinstance(answer, perennial.KeyedBatchSent)
    assert [(type(sent), sent.run.id) for sent in answer.answers] == [
        (perennial.Sent, TaskRunId(_RUN_A)),
        (perennial.AlreadySent, TaskRunId(_RUN_B)),
    ]
    with pytest.raises(perennial.PerennialDefect, match='a call with no key answered the run of an earlier call'):
        _apply(HeldVerb.TASK_SEND_BATCH, (_RUN_A, _RUN_B)).applied(applied)


def test_an_applied_task_rerun_gives_rerun_and_a_keyed_replay_gives_an_already_rerun() -> None:
    applied = wo.CallAnswerAnsAppliedOutcomeTaskRerunApplied(run=_RUN_A, source=_RUN_B, rerun_root=_RUN_B)
    answer = _apply(HeldVerb.TASK_RERUN).applied(applied)
    assert isinstance(answer, perennial.Rerun)
    replay = wo.CallAnswerAnsAppliedOutcomeTaskKeyReplayed(run=_RUN_A, end=None, kept_until=None)
    keyed = _apply(HeldVerb.TASK_RERUN_KEYED).applied(replay)
    assert isinstance(keyed, perennial.AlreadyRerun)
    with pytest.raises(perennial.PerennialDefect):
        _apply(HeldVerb.TASK_RERUN).applied(replay)


def test_an_applied_start_gives_started_and_a_keyed_replay_gives_an_already_started() -> None:
    started = _apply(HeldVerb.WORKFLOW_START).applied(wo.CallAnswerAnsAppliedOutcomeWorkflowStarted(run=_RUN_A))
    assert isinstance(started, perennial.Started)
    replay = wo.CallAnswerAnsAppliedOutcomeWorkflowKeyReplayed(run=_RUN_A, end=None, kept_until=None)
    keyed = _apply(HeldVerb.WORKFLOW_START_KEYED).applied(replay)
    assert isinstance(keyed, perennial.AlreadyStarted)
    with pytest.raises(perennial.PerennialDefect):
        _apply(HeldVerb.WORKFLOW_START).applied(replay)


def test_an_applied_start_batch_gives_the_started_runs() -> None:
    items = (wo.CallAnswerAnsAppliedOutcomeWorkflowBatchAppliedItemsItem(run=_RUN_A, replayed=False),)
    applied = wo.CallAnswerAnsAppliedOutcomeWorkflowBatchApplied(
        item_count=1, started_count=1, replayed_count=0, items=items
    )
    answer = _apply(HeldVerb.WORKFLOW_START_BATCH).applied(applied)
    assert isinstance(answer, perennial.BatchStarted) and len(answer.answers) == 1


def test_an_applied_workflow_rerun_gives_rerun() -> None:
    applied = wo.CallAnswerAnsAppliedOutcomeWorkflowRerunApplied(
        run=_RUN_A,
        source=_RUN_B,
        rerun_root=_RUN_B,
        form=wo.CallAnswerAnsAppliedOutcomeWorkflowRerunAppliedFormDurableFunction(),
    )
    answer = _apply(HeldVerb.WORKFLOW_RERUN).applied(applied)
    assert isinstance(answer, perennial.Rerun)

    replay = wo.CallAnswerAnsAppliedOutcomeWorkflowRerunKeyReplayed(
        run=_RUN_A,
        end=None,
        kept_until=None,
        form=wo.CallAnswerAnsAppliedOutcomeWorkflowRerunKeyReplayedFormGraph(),
    )
    keyed = _apply(HeldVerb.WORKFLOW_RERUN_KEYED).applied(replay)
    assert isinstance(keyed, perennial.AlreadyRerun)
    with pytest.raises(perennial.PerennialDefect):
        _apply(HeldVerb.WORKFLOW_RERUN).applied(replay)


def test_an_applied_workflow_rerun_reads_the_located_form_of_the_answer() -> None:
    forms: list[str] = []

    def _ref_of(run: uuid.UUID) -> TaskRunRef[Any, Any, Any]:
        return TaskRunRef(TaskRunId(run), 'pay', None)

    def _ref_of_form(run: uuid.UUID, form: Literal['GRAPH', 'DURABLE_FUNCTION']) -> TaskRunRef[Any, Any, Any]:
        forms.append(form)
        return TaskRunRef(TaskRunId(run), 'pay', None)

    apply = HeldApply(HeldVerb.WORKFLOW_RERUN, _ref_of, (_RUN_A,), typing.Never, form_ref=_ref_of_form)
    applied = wo.CallAnswerAnsAppliedOutcomeWorkflowRerunApplied(
        run=_RUN_A,
        source=_RUN_B,
        rerun_root=_RUN_B,
        form=wo.CallAnswerAnsAppliedOutcomeWorkflowRerunAppliedFormGraph(),
    )
    answer = apply.applied(applied)
    assert isinstance(answer, perennial.Rerun)
    assert forms == ['GRAPH']


def test_an_outcome_of_another_verb_is_a_defect_that_names_both() -> None:
    with pytest.raises(perennial.PerennialDefect, match=r'TaskSent.*WORKFLOW_START'):
        _apply(HeldVerb.WORKFLOW_START).applied(wo.CallAnswerAnsAppliedOutcomeTaskSent(run=_RUN_A))


def _accepted_signal() -> wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAccepted:
    receiver = wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAcceptedSentReceiver(
        workflow_run_id=_RUN_A, retention_class_id=3
    )
    return wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAccepted(
        signal_seq=1,
        delivery=wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAcceptedDeliveryDelivered(),
        buffered=0,
        sent=wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAcceptedSent(receiver=receiver, dedup_digest=_COMMAND),
    )


def test_an_applied_signal_gives_signaled_with_the_delivery_of_the_core() -> None:
    applied = wo.CallAnswerAnsAppliedOutcomeSignalSent(
        receiver=wo.CallAnswerAnsAppliedOutcomeSignalSentReceiver(run=_RUN_A, retention_class_id=3),
        answer=_accepted_signal(),
    )
    answer = _apply(HeldVerb.SIGNAL).applied(applied)
    assert isinstance(answer, perennial.Signaled)
    assert isinstance(answer.sent, perennial.SignalSent) and answer.sent.delivery is perennial.SignalDelivery.DELIVERED
    assert answer.sent.buffered is None


def test_an_applied_signal_or_start_gives_started_with_signal_or_signaled_open_run() -> None:
    receiver = wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignalSentReceiver(
        workflow_run_id=_RUN_A, retention_class_id=3
    )
    started = wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignal(
        run=wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignalRun(run=_RUN_A, retention_class_id=3),
        signal_seq=1,
        delivery=wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignalDeliveryBuffered(),
        buffered=1,
        sent=wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignalSent(receiver=receiver, dedup_digest=_COMMAND),
    )
    first = _apply(HeldVerb.SIGNAL_OR_START).applied(started)
    assert isinstance(first, perennial.StartedWithSignal)
    assert first.sent.delivery is perennial.SignalDelivery.BUFFERED
    assert first.sent.buffered == 1
    open_run = wo.CallAnswerAnsAppliedOutcomeSignaledOpenRun(
        run=wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunRun(run=_RUN_A, retention_class_id=3),
        answer=wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunAnswerAccepted(
            signal_seq=2,
            delivery=wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunAnswerAcceptedDeliveryDelivered(),
            buffered=0,
            sent=wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunAnswerAcceptedSent(
                receiver=wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunAnswerAcceptedSentReceiver(
                    workflow_run_id=_RUN_A, retention_class_id=3
                ),
                dedup_digest=_COMMAND,
            ),
        ),
    )
    second = _apply(HeldVerb.SIGNAL_OR_START).applied(open_run)
    assert isinstance(second, perennial.SignaledOpenRun)
    assert second.sent.buffered is None


# --- The answer of each verb for the refusal that the apply stored


def _limit_full() -> perennial.RunLimitFull:
    return perennial.RunLimitFull(limit='cap', max_open=1, subject=_SUBJECT, detail='no place')


def test_a_stored_refusal_gives_the_not_outcome_of_the_verb() -> None:
    sent = _apply(HeldVerb.TASK_SEND).refused(_limit_full())
    assert isinstance(sent, perennial.NotSent) and isinstance(sent.reason, perennial.RunLimitFull)
    started = _apply(HeldVerb.WORKFLOW_START).refused(_limit_full())
    assert isinstance(started, perennial.NotStarted)
    rerun = _apply(HeldVerb.WORKFLOW_RERUN).refused(_limit_full())
    assert isinstance(rerun, perennial.NotRerun)
    signal = _apply(HeldVerb.SIGNAL).refused(_limit_full())
    assert isinstance(signal, perennial.NotSignaled)
    both = _apply(HeldVerb.SIGNAL_OR_START).refused(_limit_full())
    assert isinstance(both, perennial.NotSignaledOrStarted)


def test_a_key_conflict_of_a_keyed_verb_gives_key_conflict_with_the_run_of_the_key() -> None:
    conflict = KeyConflictWire(existing=TaskRunId(_RUN_B), subject=_SUBJECT, detail='key')
    answer = _apply(HeldVerb.TASK_SEND_KEYED).refused(conflict)
    assert isinstance(answer, perennial.KeyConflict) and answer.run.id == TaskRunId(_RUN_B)
    with pytest.raises(perennial.PerennialDefect, match='key conflict'):
        _apply(HeldVerb.TASK_SEND).refused(conflict)
    with pytest.raises(perennial.PerennialDefect, match='key conflict'):
        _apply(HeldVerb.TASK_SEND_BATCH_KEYED).refused(conflict)


def test_a_record_that_retention_swept_gives_the_maybe_outcome_with_the_pre_assigned_runs() -> None:
    unknowable = perennial.OutcomeUnknowable(run_ids=(), subject=_SUBJECT, detail='swept')
    sent = _apply(HeldVerb.TASK_SEND).refused(unknowable)
    assert isinstance(sent, perennial.MaybeSent) and sent.run.id == TaskRunId(_RUN_A)
    batch = _apply(HeldVerb.TASK_SEND_BATCH, (_RUN_A, _RUN_B)).refused(unknowable)
    assert isinstance(batch, perennial.MaybeBatchSent) and len(batch.runs) == 2
    signal = _apply(HeldVerb.SIGNAL, ()).refused(unknowable)
    assert isinstance(signal, perennial.MaybeSignaled)


@pytest.mark.parametrize(
    ('verb', 'maybe'),
    [
        (HeldVerb.TASK_SEND_KEYED, perennial.MaybeKeyedSent),
        (HeldVerb.TASK_SEND_BATCH_KEYED, perennial.MaybeKeyedBatchSent),
    ],
)
def test_a_keyed_record_that_retention_swept_gives_the_keyed_maybe_outcome(verb: HeldVerb, maybe: type) -> None:
    unknowable = perennial.OutcomeUnknowable(run_ids=(), subject=_SUBJECT, detail='swept')
    assert isinstance(_apply(verb).refused(unknowable), maybe)


def test_a_record_that_retention_swept_names_the_runs_of_the_refusal_before_the_pre_assigned_ones() -> None:
    unknowable = perennial.OutcomeUnknowable(
        run_ids=(TaskRunId(_RUN_B),), subject=_SUBJECT, detail='swept'
    )
    sent = _apply(HeldVerb.TASK_SEND).refused(unknowable)
    assert isinstance(sent, perennial.MaybeSent) and sent.run.id == TaskRunId(_RUN_B)


def test_a_maybe_outcome_with_no_run_to_name_is_a_defect() -> None:
    unknowable = perennial.OutcomeUnknowable(run_ids=(), subject=_SUBJECT, detail='swept')
    with pytest.raises(perennial.PerennialDefect, match='names no run'):
        _apply(HeldVerb.TASK_SEND, ()).refused(unknowable)


# --- A rerun of a workflow run in a caller transaction


def _workflow_rerun_answer(*, keyed: bool, workflow_name: str, version: int, form: str) -> bytes:
    """The answer of the core for a workflow rerun on the Perennial database: a run of the workflow, the version and the
    form of the source. The core holds a keyed rerun and writes an unkeyed one."""
    call = {
        'text': 'dc_text',
        'app_database': 'perennial',
        'storage': {'kind': 'same_database_held' if keyed else 'same_database_inline'},
        'verb': {'kind': 'workflow_rerun_keyed' if keyed else 'workflow_rerun'},
        'command_id': str(_RUN_A),
        'runs': [{'kind': 'in_class', 'run': str(_RUN_A), 'retention_class_id': 1}],
        'definition': {'kind': 'workflow', 'workflow_name': workflow_name, 'version': version, 'form': {'kind': form}},
    }
    written = {
        'kind': 'written',
        'run': str(_RUN_A),
        'rerun_root': str(_RUN_B),
        'due_at': 1_700_000_000_000_000,
        'limit': {'kind': 'unlimited'},
        'call': call,
        'notice_routes': [1],
    }
    held = {'kind': 'held', 'call': call, 'runs': [str(_RUN_A)], 'caller_transaction_xid': '1'}
    return json.dumps({'answer': held if keyed else written}).encode()


def _flow_ref(version: int) -> perennial.DurableRunRef[Any, Any, Any]:
    return perennial.DurableRunRef(WorkflowRunId(_RUN_B), 'flow', version, None)


@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
@pytest.mark.parametrize('version_of_the_ref', [1, 2, 3])
def test_a_workflow_rerun_takes_the_version_of_its_source_whatever_version_the_ref_names(
    keyed: bool, version_of_the_ref: int
) -> None:
    meta = _workflow_rerun_answer(keyed=keyed, workflow_name='flow', version=2, form='durable_function')
    answer = decode_rerun_in_caller_reply(True, meta, b'', _flow_ref(version_of_the_ref), keyed=keyed)
    assert isinstance(answer, perennial.RerunHeld if keyed else perennial.RerunOnCommit), answer
    assert answer.run == perennial.DurableRunRef(WorkflowRunId(_RUN_A), 'flow', 2, None)


@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
@pytest.mark.parametrize(
    ('workflow_name', 'form'),
    [pytest.param('another', 'durable_function', id='another-workflow'), pytest.param('flow', 'graph', id='another-form')],
)
def test_a_workflow_rerun_that_the_core_made_of_another_workflow_or_form_is_a_defect(
    keyed: bool, workflow_name: str, form: str
) -> None:
    meta = _workflow_rerun_answer(keyed=keyed, workflow_name=workflow_name, version=1, form=form)
    with pytest.raises(perennial.PerennialDefect, match='rerun'):
        _ = decode_rerun_in_caller_reply(True, meta, b'', _flow_ref(1), keyed=keyed)


# --- The held call of each verb


def test_each_verb_has_its_own_held_call_type() -> None:
    kinds = {verb: type(held_call_of(verb, 'dc_text', _apply(verb))) for verb in HeldVerb}
    assert kinds[HeldVerb.TASK_SEND] is perennial.HeldSend
    assert kinds[HeldVerb.TASK_SEND_KEYED] is perennial.HeldKeyedSend
    assert kinds[HeldVerb.TASK_SEND_BATCH] is perennial.HeldBatchSend
    assert kinds[HeldVerb.TASK_SEND_BATCH_KEYED] is perennial.HeldKeyedBatchSend
    assert kinds[HeldVerb.WORKFLOW_START] is perennial.HeldStart
    assert kinds[HeldVerb.WORKFLOW_START_KEYED] is perennial.HeldKeyedStart
    assert kinds[HeldVerb.WORKFLOW_START_BATCH] is perennial.HeldBatchStart
    assert kinds[HeldVerb.WORKFLOW_START_BATCH_KEYED] is perennial.HeldKeyedBatchStart
    assert kinds[HeldVerb.SIGNAL] is perennial.HeldSignal
    assert kinds[HeldVerb.SIGNAL_OR_START] is perennial.HeldSignalOrStart
    assert kinds[HeldVerb.TASK_RERUN] is perennial.HeldRerun and kinds[HeldVerb.WORKFLOW_RERUN] is perennial.HeldRerun
    assert kinds[HeldVerb.TASK_RERUN_KEYED] is perennial.HeldKeyedRerun
    assert kinds[HeldVerb.WORKFLOW_RERUN_KEYED] is perennial.HeldKeyedRerun
    assert len(set(kinds.values())) == 12


def test_a_text_that_is_no_held_call_is_an_invalid_call_not_a_defect() -> None:
    parsed = perennial.HeldCall.parse('dc_not-a-held-call')
    assert isinstance(parsed, perennial.Err) and isinstance(parsed.error, perennial.InvalidCall)


def test_the_apply_of_a_workflow_call_makes_workflow_refs_of_the_definition() -> None:
    def ref_of(run: uuid.UUID) -> perennial.DurableRunRef[object, object, object]:
        return perennial.DurableRunRef(WorkflowRunId(run), 'flow', 3, None)

    apply = HeldApply(HeldVerb.WORKFLOW_START, ref_of, (_RUN_A,), typing.Never)
    answer = apply.applied(wo.CallAnswerAnsAppliedOutcomeWorkflowStarted(run=_RUN_A))
    assert isinstance(answer, perennial.Started)
    assert isinstance(answer.run, perennial.DurableRunRef)
    assert (answer.run.workflow_name, answer.run.workflow_version) == ('flow', 3)
