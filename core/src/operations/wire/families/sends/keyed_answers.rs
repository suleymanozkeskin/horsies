//! The answers of `run_for_key` and `call_answer` on the wire, and the
//! deferred call record that the calls in a caller's transaction answer.
//!
//! v9 reads them as `KeyedRun` and `NoKeyRow`; `CallNotCommittedYet`,
//! `CallNotYetApplied`, `CallNotCommitted` and the applied answer of the
//! call; and `DeferredCall` (its text form and the facts it holds).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::history_reads::KeyedTaskRunRead;
use crate::broker::outbox::{
    AppliedCommandOutcome, BatchAppliedItem, DeferredCallRecord, DeferredCallStorage,
    DeferredRunEntry, DeferredVerb, RunDefinition, WorkflowBatchAppliedItem,
};
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::{KeyedWorkflowRunRead, WorkflowRunLocation};
use crate::catalog::RunEndKind;
use crate::core::config::app_databases::APP_DATABASE_NAME_MAX_BYTES;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, DEFINITION_NAME_MAX_BYTES, TEXT_FORM_MAX_DEFERRED_CALL,
};
use crate::operations::sends::keyed::CallAnswerState;
use crate::operations::wire::families::sends::answers::{
    int2_of, raise_unwritable, replayed_end_of, u32_of, unit_union, wire_end_of, BatchCount,
    ClassId, Int8, U32_HIGHEST,
};
use crate::operations::wire::families::sends::requests::WorkflowVersion;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{Decimal, Int, Items, Text};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{TaskRunId, WorkflowRunId};
use crate::workflow_engine::signals::{SentSignalRef, SignalDelivery, SignalSendAnswer};
use crate::{wire_answer, wire_answer_rw, wire_union_rw};

wire_union_rw!(KeyedTaskRunRead, "kind", {
    KeyedTaskRunRead::Found { task_run_id, end_kind, kept_until } => "found" {
        run: TaskRunId = TaskRunId::new(*task_run_id),
        end: Option<RunEndKind> = *end_kind,
        kept_until: Option<DateTime<Utc>> = *kept_until,
    } => KeyedTaskRunRead::Found { task_run_id: run.uuid(), end_kind: end, kept_until },
    KeyedTaskRunRead::NoKeyRow => "no_key_row" {} => KeyedTaskRunRead::NoKeyRow,
});

wire_union_rw!(KeyedWorkflowRunRead, "kind", {
    KeyedWorkflowRunRead::Found { workflow_run_id, version, end_kind, kept_until, is_forever } => "found" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        version: Option<WorkflowVersion> = (*version).map(|version| Int(i64::from(version))),
        end: Option<RunEndKind> = *end_kind,
        kept_until: Option<DateTime<Utc>> = *kept_until,
        is_forever: bool = *is_forever,
    } => KeyedWorkflowRunRead::Found { workflow_run_id: run.uuid(), version: version.map(int2_of), end_kind: end, kept_until, is_forever },
    KeyedWorkflowRunRead::NoKeyRow => "no_key_row" {} => KeyedWorkflowRunRead::NoKeyRow,
});

unit_union!(DeferredCallStorage, {
    DeferredCallStorage::SameDbInline => "same_database_inline",
    DeferredCallStorage::SameDbHeld => "same_database_held",
    DeferredCallStorage::SeparateAppOutbox => "separate_app_outbox",
});

unit_union!(DeferredVerb, {
    DeferredVerb::TaskSend => "task_send",
    DeferredVerb::TaskSendKeyed => "task_send_keyed",
    DeferredVerb::TaskSendBatch => "task_send_batch",
    DeferredVerb::TaskSendBatchKeyed => "task_send_batch_keyed",
    DeferredVerb::TaskRerun => "task_rerun",
    DeferredVerb::TaskRerunKeyed => "task_rerun_keyed",
    DeferredVerb::WorkflowStart => "workflow_start",
    DeferredVerb::WorkflowStartKeyed => "workflow_start_keyed",
    DeferredVerb::WorkflowStartBatch => "workflow_start_batch",
    DeferredVerb::WorkflowStartBatchKeyed => "workflow_start_batch_keyed",
    DeferredVerb::WorkflowRerun => "workflow_rerun",
    DeferredVerb::WorkflowRerunKeyed => "workflow_rerun_keyed",
    DeferredVerb::Signal => "signal",
    DeferredVerb::SignalOrStart => "signal_or_start",
});

wire_union_rw!(DeferredRunEntry, "kind", {
    DeferredRunEntry::InClass { run_id, retention_class_id } => "in_class" {
        run: Uuid = *run_id,
        retention_class_id: ClassId = Int(i64::from(*retention_class_id)),
    } => DeferredRunEntry::InClass { run_id: run, retention_class_id: int2_of(retention_class_id) },
    DeferredRunEntry::NotYetFound { call_id } => "not_yet_found" {
        call: Uuid = *call_id,
    } => DeferredRunEntry::NotYetFound { call_id: call },
});

wire_union_rw!(RunDefinition, "kind", {
    RunDefinition::Task { task_name } => "task" {
        task_name: Text<DEFINITION_NAME_MAX_BYTES> = Text(task_name.clone()),
    } => RunDefinition::Task { task_name: task_name.0 },
    RunDefinition::Workflow { workflow_name, version, form } => "workflow" {
        workflow_name: Text<DEFINITION_NAME_MAX_BYTES> = Text(workflow_name.clone()),
        version: WorkflowVersion = Int(i64::from(*version)),
        form: WorkflowForm = *form,
    } => RunDefinition::Workflow { workflow_name: workflow_name.0, version: int2_of(version), form },
    RunDefinition::SignalTarget => "signal_target" {} => RunDefinition::SignalTarget,
    RunDefinition::TaskById => "task_by_id" {} => RunDefinition::TaskById,
    RunDefinition::WorkflowById { form } => "workflow_by_id" {
        form: WorkflowForm = *form,
    } => RunDefinition::WorkflowById { form },
});

/// The text form of a deferred call record. A record that an operation
/// answers always holds 1 to `BATCH_ITEM_MAXIMUM` runs, so its text form
/// writes.
fn deferred_text(call: &DeferredCallRecord) -> Text<TEXT_FORM_MAX_DEFERRED_CALL> {
    match call.to_text() {
        Ok(text) => Text(text),
        Err(_) => raise_unwritable(),
    }
}

wire_answer!(DeferredCallRecord {
    text: Text<TEXT_FORM_MAX_DEFERRED_CALL> = |call| deferred_text(call),
    app_database: Text<APP_DATABASE_NAME_MAX_BYTES> =
        |call| Text(call.app_database.as_str().to_owned()),
    storage: DeferredCallStorage = |call| call.storage,
    verb: DeferredVerb = |call| call.verb,
    command_id: Uuid = |call| call.command_id,
    runs: Items<DeferredRunEntry, BATCH_ITEM_MAXIMUM> = |call| Items(call.run_entries.clone()),
    definition: RunDefinition = |call| call.definition.clone(),
});

impl ReadWire for DeferredCallRecord {
    /// The record of the member `text`, which holds every fact of the call. The
    /// other members copy its facts for a client that does not read the text: a
    /// record with another copy is refused.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.member("text")?;
        let call = DeferredCallRecord::parse(text.text()?)
            .map_err(|_malformed| text.shape(ShapeCause::TextNotOfItsType))?;
        match call.write(&mut WireOut::new()) == *from.json() {
            true => Ok(call),
            false => Err(from.shape(ShapeCause::TextNotOfItsType)),
        }
    }
}

wire_answer_rw!(WorkflowRunLocation {
    run: WorkflowRunId = |location| WorkflowRunId::new(location.workflow_run_id),
    retention_class_id: ClassId = |location| Int(i64::from(location.retention_class_id)),
} reads WorkflowRunLocation { workflow_run_id: run.uuid(), retention_class_id: int2_of(retention_class_id) });

wire_answer_rw!(BatchAppliedItem {
    run: TaskRunId = |item| TaskRunId::new(item.task_run_id),
    replayed: bool = |item| item.replayed,
} reads BatchAppliedItem { task_run_id: run.uuid(), replayed });

wire_answer_rw!(WorkflowBatchAppliedItem {
    run: WorkflowRunId = |item| WorkflowRunId::new(item.workflow_run_id),
    replayed: bool = |item| item.replayed,
} reads WorkflowBatchAppliedItem { workflow_run_id: run.uuid(), replayed });

wire_union_rw!(AppliedCommandOutcome, "kind", {
    AppliedCommandOutcome::TaskSent { task_run_id } => "task_sent" {
        run: TaskRunId = TaskRunId::new(*task_run_id),
    } => AppliedCommandOutcome::TaskSent { task_run_id: run.uuid() },
    AppliedCommandOutcome::TaskRerunApplied {
        new_task_run_id, source_task_run_id, rerun_root_task_run_id,
    } => "task_rerun_applied" {
        run: TaskRunId = TaskRunId::new(*new_task_run_id),
        source: TaskRunId = TaskRunId::new(*source_task_run_id),
        rerun_root: TaskRunId = TaskRunId::new(*rerun_root_task_run_id),
    } => AppliedCommandOutcome::TaskRerunApplied { new_task_run_id: run.uuid(), source_task_run_id: source.uuid(), rerun_root_task_run_id: rerun_root.uuid() },
    AppliedCommandOutcome::TaskKeyReplayed { task_run_id, end_kind, kept_until } =>
        "task_key_replayed" {
        run: TaskRunId = TaskRunId::new(*task_run_id),
        end: Option<RunEndKind> = wire_end_of(*end_kind),
        kept_until: Option<DateTime<Utc>> = *kept_until,
    } => AppliedCommandOutcome::TaskKeyReplayed { task_run_id: run.uuid(), end_kind: replayed_end_of(end), kept_until },
    AppliedCommandOutcome::TaskBatchApplied { item_count, sent_count, replayed_count, items } =>
        "task_batch_applied" {
        item_count: BatchCount = Int(i64::from(*item_count)),
        sent_count: BatchCount = Int(i64::from(*sent_count)),
        replayed_count: BatchCount = Int(i64::from(*replayed_count)),
        items: Items<BatchAppliedItem, BATCH_ITEM_MAXIMUM> = Items(items.clone()),
    } => AppliedCommandOutcome::TaskBatchApplied { item_count: u32_of(item_count), sent_count: u32_of(sent_count), replayed_count: u32_of(replayed_count), items: items.0 },
    AppliedCommandOutcome::WorkflowStarted { workflow_run_id } => "workflow_started" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
    } => AppliedCommandOutcome::WorkflowStarted { workflow_run_id: run.uuid() },
    AppliedCommandOutcome::WorkflowKeyReplayed { workflow_run_id, end_kind, kept_until } =>
        "workflow_key_replayed" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        end: Option<RunEndKind> = wire_end_of(*end_kind),
        kept_until: Option<DateTime<Utc>> = *kept_until,
    } => AppliedCommandOutcome::WorkflowKeyReplayed { workflow_run_id: run.uuid(), end_kind: replayed_end_of(end), kept_until },
    AppliedCommandOutcome::WorkflowRerunApplied {
        workflow_run_id, rerun_of_workflow_run_id, rerun_root_workflow_run_id, form,
    } => "workflow_rerun_applied" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        source: WorkflowRunId = WorkflowRunId::new(*rerun_of_workflow_run_id),
        rerun_root: WorkflowRunId = WorkflowRunId::new(*rerun_root_workflow_run_id),
        form: WorkflowForm = *form,
    } => AppliedCommandOutcome::WorkflowRerunApplied { workflow_run_id: run.uuid(), rerun_of_workflow_run_id: source.uuid(), rerun_root_workflow_run_id: rerun_root.uuid(), form },
    AppliedCommandOutcome::WorkflowRerunKeyReplayed {
        workflow_run_id, end_kind, kept_until, form,
    } => "workflow_rerun_key_replayed" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        end: Option<RunEndKind> = wire_end_of(*end_kind),
        kept_until: Option<DateTime<Utc>> = *kept_until,
        form: WorkflowForm = *form,
    } => AppliedCommandOutcome::WorkflowRerunKeyReplayed { workflow_run_id: run.uuid(), end_kind: replayed_end_of(end), kept_until, form },
    AppliedCommandOutcome::WorkflowBatchApplied {
        item_count, started_count, replayed_count, items,
    } => "workflow_batch_applied" {
        item_count: BatchCount = Int(i64::from(*item_count)),
        started_count: BatchCount = Int(i64::from(*started_count)),
        replayed_count: BatchCount = Int(i64::from(*replayed_count)),
        items: Items<WorkflowBatchAppliedItem, BATCH_ITEM_MAXIMUM> = Items(items.clone()),
    } => AppliedCommandOutcome::WorkflowBatchApplied { item_count: u32_of(item_count), started_count: u32_of(started_count), replayed_count: u32_of(replayed_count), items: items.0 },
    AppliedCommandOutcome::SignalSent { receiver, answer } => "signal_sent" {
        receiver: WorkflowRunLocation = *receiver,
        answer: SignalSendAnswer = *answer,
    } => AppliedCommandOutcome::SignalSent { receiver, answer },
    AppliedCommandOutcome::RunStartedWithSignal {
        run, signal_seq, delivery, buffered, dedup_digest,
    } => "run_started_with_signal" {
        run: WorkflowRunLocation = *run,
        signal_seq: Int8 = Decimal(*signal_seq),
        delivery: SignalDelivery = *delivery,
        buffered: Int<0, U32_HIGHEST> = Int(i64::from(*buffered)),
        sent: SentSignalRef = SentSignalRef { receiver: *run, dedup_digest: *dedup_digest },
    } => { let _receiver_is_the_run = sent.receiver; AppliedCommandOutcome::RunStartedWithSignal { run, signal_seq: signal_seq.0, delivery, buffered: u32_of(buffered), dedup_digest: sent.dedup_digest } },
    AppliedCommandOutcome::SignaledOpenRun { run, answer } => "signaled_open_run" {
        run: WorkflowRunLocation = *run,
        answer: SignalSendAnswer = *answer,
    } => AppliedCommandOutcome::SignaledOpenRun { run, answer },
});

wire_union_rw!(CallAnswerState, "kind", {
    CallAnswerState::Applied(outcome) => "applied" {
        outcome: AppliedCommandOutcome = outcome.clone(),
    } => CallAnswerState::Applied(outcome),
    CallAnswerState::NotYetApplied => "not_yet_applied" {} => CallAnswerState::NotYetApplied,
    CallAnswerState::NotCommittedYet => "not_committed_yet" {} => CallAnswerState::NotCommittedYet,
    CallAnswerState::NotCommitted => "not_committed" {} => CallAnswerState::NotCommitted,
});
