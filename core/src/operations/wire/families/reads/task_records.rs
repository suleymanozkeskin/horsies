//! The records of a task run on the wire: its creation facts, its live attempt,
//! its end, its attempts, its output rows, and a stored value after the codec.
//!
//! Each record writes the fields of its core record one for one, except the
//! facts that exist only inside the database: the registry row ids
//! (`task_name_id`, `route_id`, `queue_id`, `options_id`, `run_limit_id`,
//! `error_code_id`, `schedule_name_id`), the retention class id, the digests
//! (`limit_key_digest`, `request_digest`, `key_digest`), the transaction id
//! (`xact_id`), the claim generation, the place in the wait line of a run
//! limit (`limit_wait_seq`) and the trace carrier.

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

use crate::broker::output_chunks::{OutputChunkData, OutputChunkKind, OutputChunkRow};
use crate::catalog::{AttemptEndedBy, LimitPlace, RunEndKind, TaskRunStateCode};
use crate::core::defaults::{
    DECLARED_ERROR_CODE_MAX_BYTES, DEFINITION_NAME_MAX_BYTES, ERROR_MESSAGE_MAXIMUM,
    OUTPUT_CHUNK_BYTES_MAXIMUM, QUEUE_NAME_MAX_BYTES,
};
use crate::core::history::reads::detail::{
    DecodedValue, LiveAttemptFacts, TaskAttemptEntryStatus, TaskRunAttemptEntry, TaskRunDetail,
    TaskRunEndRecord, TaskRunLifecycleState, TaskRunRecord,
};
use crate::core::history::reads::result::TaskAttemptsRead;
use crate::core::lifecycle::attempt::{AttemptQueueState, MAX_TASK_ATTEMPTS};
use crate::core::task::info::{InvocationKind, TaskRunOrigin};
use crate::core::task::send_types::DeadlineScope;
use crate::core::value_codec::{CodecRole, ValueErased};
use crate::operations::wire::scalars::{Items, RawBytes, Text, UserJson};
use crate::{wire_answer, wire_union};

use super::codes::{bigint, integer, smallint, Code, StoredBigint, StoredInteger, StoredSmallint};

/// The name of a task or a workflow.
pub type DefinitionNameText = Text<DEFINITION_NAME_MAX_BYTES>;
/// The name of a queue.
type QueueNameText = Text<QUEUE_NAME_MAX_BYTES>;
/// The code of an error: a declared code or a built-in code.
pub type ErrorCodeText = Text<DECLARED_ERROR_CODE_MAX_BYTES>;
/// The message of an error.
pub type ErrorMessageText = Text<ERROR_MESSAGE_MAXIMUM>;

/// The most attempts of a task run.
const ATTEMPTS_MAXIMUM: usize = MAX_TASK_ATTEMPTS as usize;

/// The wire text of `value`.
pub fn text<const MAX: usize>(value: &str) -> Text<MAX> {
    Text(value.to_owned())
}

wire_answer!(ValueErased {
    role: Code<CodecRole> = |erased| Code(erased.role),
    root: Uuid = |erased| erased.root,
});

wire_union!(DecodedValue, "kind", {
    DecodedValue::Decoded(bytes) => "decoded" {
        value: UserJson = UserJson(bytes.clone()),
    },
    DecodedValue::Erased(erased) => "erased" {
        erased: ValueErased = *erased,
    },
});

wire_answer!(TaskRunRecord {
    task_run_id: Uuid = |run| run.task_run_id,
    task_name: DefinitionNameText = |run| text(&run.task_name),
    queue_name: Option<QueueNameText> = |run| run.queue_name.as_deref().map(text),
    priority: StoredSmallint = |run| smallint(run.priority),
    max_attempts: StoredSmallint = |run| smallint(run.max_attempts),
    origin: Code<TaskRunOrigin> = |run| Code(run.origin),
    invocation: Code<InvocationKind> = |run| Code(run.invocation),
    workflow_run_id: Option<Uuid> = |run| run.workflow_run_id,
    step_seq: Option<StoredInteger> = |run| run.step_seq.map(integer),
    hook_index: Option<StoredSmallint> = |run| run.hook_index.map(smallint),
    sent_by_workflow_run_id: Option<Uuid> = |run| run.sent_by_workflow_run_id,
    sent_by_step_seq: Option<StoredInteger> = |run| run.sent_by_step_seq.map(integer),
    fired_by: Option<StoredSmallint> = |run| run.fired_by.map(smallint),
    fire_command_id: Option<Uuid> = |run| run.fire_command_id,
    skipped_before: Option<StoredInteger> = |run| run.skipped_before.map(integer),
    rerun_of_task_run_id: Option<Uuid> = |run| run.rerun_of_task_run_id,
    rerun_root_task_run_id: Option<Uuid> = |run| run.rerun_root_task_run_id,
    trace_id: Option<Uuid> = |run| run.trace_id,
    sent_at: DateTime<Utc> = |run| run.sent_at,
    due_at: DateTime<Utc> = |run| run.due_at,
    deadline: Option<DateTime<Utc>> = |run| run.deadline,
    deadline_scope: Option<Code<DeadlineScope>> = |run| run.deadline_scope.map(Code),
});

wire_answer!(LiveAttemptFacts {
    state: Code<AttemptQueueState> = |live| Code(live.state),
    state_code: Code<TaskRunStateCode> = |live| Code(live.state_code),
    limit_place: Code<LimitPlace> = |live| Code(live.limit_place),
    attempt: StoredSmallint = |live| smallint(live.attempt),
    claims: StoredSmallint = |live| smallint(live.claims),
    suspect_count: StoredSmallint = |live| smallint(live.suspect_count),
    due_at: DateTime<Utc> = |live| live.due_at,
    arrives_at: Option<DateTime<Utc>> = |live| live.arrives_at,
    parked_at: Option<DateTime<Utc>> = |live| live.parked_at,
    claimed_at: Option<DateTime<Utc>> = |live| live.claimed_at,
    begun_at: Option<DateTime<Utc>> = |live| live.begun_at,
    lease_until: Option<DateTime<Utc>> = |live| live.lease_until,
    stop_requested_at: Option<DateTime<Utc>> = |live| live.stop_requested_at,
    stop_cause: Option<StoredSmallint> = |live| live.stop_cause.map(smallint),
    worker_id: Option<StoredInteger> = |live| live.worker_id.map(integer),
    deadline: Option<DateTime<Utc>> = |live| live.deadline,
});

wire_answer!(TaskRunEndRecord {
    task_run_id: Uuid = |end| end.task_run_id,
    origin: Code<TaskRunOrigin> = |end| Code(end.origin),
    outcome: Code<RunEndKind> = |end| Code(end.outcome),
    ended_by: Code<AttemptEndedBy> = |end| Code(end.ended_by),
    ended_at: DateTime<Utc> = |end| end.ended_at,
    final_attempt: Option<StoredSmallint> = |end| end.final_attempt.map(smallint),
    claims: Option<StoredSmallint> = |end| end.claims.map(smallint),
    worker_id: Option<StoredInteger> = |end| end.worker_id.map(integer),
    claimed_at: Option<DateTime<Utc>> = |end| end.claimed_at,
    began_at: Option<DateTime<Utc>> = |end| end.began_at,
    ended_how: Option<StoredSmallint> = |end| end.ended_how.map(smallint),
    exit_kind: Option<StoredSmallint> = |end| end.exit_kind.map(smallint),
    exit_value: Option<StoredInteger> = |end| end.exit_value.map(integer),
    error_code: Option<ErrorCodeText> = |end| end.error_code.as_deref().map(text),
    error_message: Option<ErrorMessageText> = |end| end.error_message.as_deref().map(text),
    result: Option<DecodedValue> = |end| end.result.clone(),
    error_data: Option<DecodedValue> = |end| end.error_data.clone(),
});

wire_union!(TaskRunLifecycleState, "kind", {
    TaskRunLifecycleState::Live(live) => "live" {
        facts: LiveAttemptFacts = live.clone(),
    },
    TaskRunLifecycleState::Ended(end) => "ended" {
        end: TaskRunEndRecord = TaskRunEndRecord::clone(end),
    },
});

wire_answer!(TaskRunDetail {
    run: TaskRunRecord = |detail| detail.run.clone(),
    state: TaskRunLifecycleState = |detail| detail.state.clone(),
});

wire_union!(TaskAttemptEntryStatus, "kind", {
    TaskAttemptEntryStatus::Live(state) => "live" {
        state: Code<AttemptQueueState> = Code(*state),
    },
    TaskAttemptEntryStatus::Superseded => "superseded" {},
    TaskAttemptEntryStatus::Final(end) => "final" {
        end: Code<RunEndKind> = Code(*end),
    },
});

wire_answer!(TaskRunAttemptEntry {
    attempt: StoredSmallint = |entry| smallint(entry.attempt),
    status: TaskAttemptEntryStatus = |entry| entry.status,
    claims: StoredSmallint = |entry| smallint(entry.claims),
    worker_id: Option<StoredInteger> = |entry| entry.worker_id.map(integer),
    claimed_at: Option<DateTime<Utc>> = |entry| entry.claimed_at,
    began_at: Option<DateTime<Utc>> = |entry| entry.began_at,
    ended_at: Option<DateTime<Utc>> = |entry| entry.ended_at,
    retry_due_at: Option<DateTime<Utc>> = |entry| entry.retry_due_at,
    ended_by: Option<Code<AttemptEndedBy>> = |entry| entry.ended_by.map(Code),
    ended_how: Option<StoredSmallint> = |entry| entry.ended_how.map(smallint),
    exit_kind: Option<StoredSmallint> = |entry| entry.exit_kind.map(smallint),
    exit_value: Option<StoredInteger> = |entry| entry.exit_value.map(integer),
    error_code: Option<ErrorCodeText> = |entry| entry.error_code.as_deref().map(text),
    error_message: Option<ErrorMessageText> = |entry| entry.error_message.as_deref().map(text),
    error_data: Option<DecodedValue> = |entry| entry.error_data.clone(),
});

wire_answer!(TaskAttemptsRead {
    task_run_id: Uuid = |read| read.task_run_id,
    attempts: Items<TaskRunAttemptEntry, ATTEMPTS_MAXIMUM> = |read| Items(read.attempts.clone()),
});

wire_union!(OutputChunkData, "kind", {
    OutputChunkData::Decoded(bytes) => "decoded" {
        bytes: RawBytes<OUTPUT_CHUNK_BYTES_MAXIMUM> = RawBytes(bytes.clone()),
    },
    OutputChunkData::Erased(erased) => "erased" {
        erased: ValueErased = *erased,
    },
    OutputChunkData::EndMarker => "end_marker" {},
});

wire_answer!(OutputChunkRow {
    seq: StoredInteger = |row| integer(row.seq),
    written_at: DateTime<Utc> = |row| row.written_at,
    bytes_through: StoredBigint = |row| bigint(row.bytes_through),
    kind: Code<OutputChunkKind> = |row| Code(row.kind),
    data: OutputChunkData = |row| row.data.clone(),
});
