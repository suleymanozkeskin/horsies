//! The records of a task run on the wire: its creation facts, its live attempt,
//! its end, its attempts, its output rows, and a stored value after the codec.
//!
//! The state of a task run crosses as its public state
//! ([`PublicTaskRunState`]): each record writes the fields of its public record
//! one for one, and reads them back. The stored records hold more: the
//! registry row ids (`task_name_id`, `route_id`, `queue_id`, `options_id`,
//! `run_limit_id`, `error_code_id`, `schedule_name_id`), the retention class
//! id, the digests (`limit_key_digest`, `request_digest`, `key_digest`), the
//! transaction id (`xact_id`), the claim generation, the place in the wait line
//! of a run limit (`limit_wait_seq`) and the trace carrier. The public records
//! do not have them. The attempts and the output rows write and read the
//! same way.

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
use crate::broker::schedules::ScheduleFiredBy;
use crate::catalog::{
    AttemptEndedBy, BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, LimitPlace,
    RunEndKind, TaskRunStateCode,
};
use crate::core::defaults::{
    DECLARED_ERROR_CODE_MAX_BYTES, DEFINITION_NAME_MAX_BYTES, ERROR_MESSAGE_MAXIMUM,
    KEY_TEXT_PLAIN_MAXIMUM, OUTPUT_CHUNK_BYTES_MAXIMUM, QUEUE_NAME_MAX_BYTES,
};
use crate::core::history::reads::detail::{
    DecodedValue, RunKeyText, RunQueue, TaskAttemptEntryStatus,
};
use crate::core::lifecycle::attempt::{AttemptQueueState, MAX_TASK_ATTEMPTS};
use crate::core::task::error::ErrorCodeText as CoreErrorCodeText;
use crate::core::task::info::{AttemptStopCause, InvocationKind, TaskRunOrigin};
use crate::core::task::send_types::DeadlineScope;
use crate::core::value_codec::{CodecRole, CodecRoot, ValueErased};
use crate::feed::event::{DeclaredErrorCode, TaskRunEndCause};
use crate::operations::reads::public_state::{
    OperationKey, PublicLiveAttempt, PublicTaskAttempt, PublicTaskAttempts, PublicTaskRunEnd,
    PublicTaskRunFacts, PublicTaskRunLifecycle, PublicTaskRunState,
};
use crate::operations::reads::PlainValue;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{Items, RawBytes, Text};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{TaskRunId, WorkflowRunId};
use crate::telemetry::trace_carrier::TraceIdHex;
use crate::{wire_answer, wire_answer_rw, wire_union_rw};

use super::codes::{
    bigint, int_of, integer, small_of, smallint, Code, StoredBigint, StoredInteger, StoredSmallint,
};

/// The name of a task or a workflow.
pub type DefinitionNameText = Text<DEFINITION_NAME_MAX_BYTES>;
/// The name of a queue.
type QueueNameText = Text<QUEUE_NAME_MAX_BYTES>;
/// The code of an error: a declared code or a built-in code.
pub type ErrorCodeText = Text<DECLARED_ERROR_CODE_MAX_BYTES>;
/// The message of an error.
pub type ErrorMessageText = Text<ERROR_MESSAGE_MAXIMUM>;

/// The bytes of an operation key: a hyphenated uuid.
const OPERATION_KEY_BYTES: usize = 36;

/// The bytes of a trace id: 32 hex digits.
const TRACE_ID_TEXT_BYTES: usize = 32;

/// The most attempts of a task run.
const ATTEMPTS_MAXIMUM: usize = MAX_TASK_ATTEMPTS as usize;

/// The text of an operation key on the wire: the hyphenated id of the chain
/// root, at most [`OPERATION_KEY_BYTES`] bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationKeyText(pub OperationKey);

impl WireShape for OperationKeyText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: OPERATION_KEY_BYTES,
    };
}

impl WriteWire for OperationKeyText {
    fn write(&self, _out: &mut WireOut) -> serde_json::Value {
        serde_json::Value::String(self.0.to_text())
    }
}

impl ReadWire for OperationKeyText {
    /// The chain root of the key. A text that is no hyphenated id is a shape
    /// failure.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Uuid::read(from).map(|root| Self(OperationKey::of_chain_root(root)))
    }
}

/// The text of a trace id on the wire: 32 lowercase hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceIdText(pub TraceIdHex);

impl WireShape for TraceIdText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TRACE_ID_TEXT_BYTES,
    };
}

impl WriteWire for TraceIdText {
    fn write(&self, _out: &mut WireOut) -> serde_json::Value {
        serde_json::Value::String(self.0.to_string())
    }
}

impl ReadWire for TraceIdText {
    /// The trace id of the text. A text that is no 32-digit lowercase hex
    /// id is a shape failure: the writer of an answer writes that form only.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        TraceIdHex::parse(from.text()?)
            .map(Self)
            .ok_or_else(|| from.shape(ShapeCause::TextNotOfItsType))
    }
}

/// The wire text of `value`.
pub fn text<const MAX: usize>(value: &str) -> Text<MAX> {
    Text(value.to_owned())
}

wire_union_rw!(CodecRoot, "kind", {
    CodecRoot::TaskRun(id) => "task_run" {
        id: TaskRunId = *id,
    } => CodecRoot::TaskRun(id),
    CodecRoot::WorkflowRun(id) => "workflow_run" {
        id: WorkflowRunId = *id,
    } => CodecRoot::WorkflowRun(id),
    CodecRoot::Schedule(id) => "schedule" {
        id: Uuid = *id,
    } => CodecRoot::Schedule(id),
    CodecRoot::HeldCall(id) => "held_call" {
        id: Uuid = *id,
    } => CodecRoot::HeldCall(id),
});

wire_answer_rw!(ValueErased {
    role: Code<CodecRole> = |erased| Code(erased.role),
    root: CodecRoot = |erased| erased.root,
} reads ValueErased { role: role.0, root });

wire_union_rw!(DecodedValue, "kind", {
    DecodedValue::Decoded(bytes) => "decoded" {
        value: PlainValue = PlainValue::new(bytes.clone()),
    } => DecodedValue::Decoded(value.as_bytes().to_vec()),
    DecodedValue::Erased(erased) => "erased" {
        erased: ValueErased = *erased,
    } => DecodedValue::Erased(erased),
});

wire_union_rw!(RunKeyText, "kind", {
    RunKeyText::Decoded(text) => "decoded" {
        text: Text<KEY_TEXT_PLAIN_MAXIMUM> = Text(text.clone()),
    } => RunKeyText::Decoded(text.0),
    RunKeyText::Erased(erased) => "erased" {
        erased: ValueErased = *erased,
    } => RunKeyText::Erased(erased),
});

wire_union_rw!(RunQueue, "kind", {
    RunQueue::Named(name) => "named" {
        name: QueueNameText = text(name),
    } => RunQueue::Named(name.0),
    RunQueue::NotQueued => "not_queued" {} => RunQueue::NotQueued,
});

wire_answer!(DeclaredErrorCode {
    code: ErrorCodeText = |declared| text(declared.code.as_str()),
});

impl ReadWire for DeclaredErrorCode {
    /// The code of the text. A text that is no error code is a shape failure:
    /// the writer of an answer writes the codes of the core only.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["code"])?;
        let member = from.member("code")?;
        let code = ErrorCodeText::read(&member)?;
        CoreErrorCodeText::parse(&code.0)
            .map(|code| Self { code })
            .map_err(|_| member.shape(ShapeCause::TextNotOfItsType))
    }
}

wire_union_rw!(TaskRunEndCause, "kind", {
    TaskRunEndCause::NoCause => "no_cause" {} => TaskRunEndCause::NoCause,
    TaskRunEndCause::BuiltIn(code) => "built_in" {
        code: Code<BuiltInCode> = Code(*code),
    } => TaskRunEndCause::BuiltIn(code.0),
    TaskRunEndCause::Cancel(cause) => "cancel" {
        cause: Code<CancelCause> = Code(*cause),
    } => TaskRunEndCause::Cancel(cause.0),
    TaskRunEndCause::StoppedAtStopRequest => "stopped_at_stop_request" {}
        => TaskRunEndCause::StoppedAtStopRequest,
    TaskRunEndCause::Deadline(cause) => "deadline" {
        cause: Code<DeadlineCause> = Code(*cause),
    } => TaskRunEndCause::Deadline(cause.0),
    TaskRunEndCause::DeclaredError(declared) => "declared_error" {
        error: DeclaredErrorCode = declared.clone(),
    } => TaskRunEndCause::DeclaredError(error),
});

wire_answer_rw!(PublicTaskRunFacts {
    task_run_id: Uuid = |run| run.task_run_id,
    task_name: DefinitionNameText = |run| text(&run.task_name),
    queue: RunQueue = |run| run.queue.clone(),
    operation_key: OperationKeyText = |run| OperationKeyText(run.operation_key),
    idempotency_key: Option<RunKeyText> = |run| run.idempotency_key.clone(),
    priority: StoredSmallint = |run| smallint(run.priority),
    max_attempts: StoredSmallint = |run| smallint(run.max_attempts),
    origin: Code<TaskRunOrigin> = |run| Code(run.origin),
    invocation: Code<InvocationKind> = |run| Code(run.invocation),
    workflow_run_id: Option<Uuid> = |run| run.workflow_run_id,
    step_seq: Option<StoredInteger> = |run| run.step_seq.map(integer),
    hook_index: Option<StoredSmallint> = |run| run.hook_index.map(smallint),
    sent_by_workflow_run_id: Option<Uuid> = |run| run.sent_by_workflow_run_id,
    sent_by_step_seq: Option<StoredInteger> = |run| run.sent_by_step_seq.map(integer),
    schedule_name: Option<DefinitionNameText> = |run| run.schedule_name.as_deref().map(text),
    fire_time: Option<DateTime<Utc>> = |run| run.fire_time,
    fired_by: Option<Code<ScheduleFiredBy>> = |run| run.fired_by.map(Code),
    fire_command_id: Option<Uuid> = |run| run.fire_command_id,
    skipped_before: Option<StoredInteger> = |run| run.skipped_before.map(integer),
    rerun_of_task_run_id: Option<Uuid> = |run| run.rerun_of_task_run_id,
    rerun_root_task_run_id: Option<Uuid> = |run| run.rerun_root_task_run_id,
    trace_id: Option<TraceIdText> = |run| run.trace_id.map(TraceIdText),
    sent_at: DateTime<Utc> = |run| run.sent_at,
    due_at: DateTime<Utc> = |run| run.due_at,
    deadline: Option<DateTime<Utc>> = |run| run.deadline,
    deadline_scope: Option<Code<DeadlineScope>> = |run| run.deadline_scope.map(Code),
} reads PublicTaskRunFacts {
    task_run_id,
    task_name: task_name.0,
    queue,
    operation_key: operation_key.0,
    idempotency_key,
    priority: small_of(priority),
    max_attempts: small_of(max_attempts),
    origin: origin.0,
    invocation: invocation.0,
    workflow_run_id,
    step_seq: step_seq.map(int_of),
    hook_index: hook_index.map(small_of),
    sent_by_workflow_run_id,
    sent_by_step_seq: sent_by_step_seq.map(int_of),
    schedule_name: schedule_name.map(|name| name.0),
    fire_time,
    fired_by: fired_by.map(|code| code.0),
    fire_command_id,
    skipped_before: skipped_before.map(int_of),
    rerun_of_task_run_id,
    rerun_root_task_run_id,
    trace_id: trace_id.map(|id| id.0),
    sent_at,
    due_at,
    deadline,
    deadline_scope: deadline_scope.map(|code| code.0),
});

wire_answer_rw!(PublicLiveAttempt {
    state: Code<AttemptQueueState> = |live| Code(live.state),
    state_code: Code<TaskRunStateCode> = |live| Code(live.state_code),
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
    stop_cause: Option<Code<AttemptStopCause>> = |live| live.stop_cause.map(Code),
    worker_id: Option<StoredInteger> = |live| live.worker_id.map(integer),
    deadline: Option<DateTime<Utc>> = |live| live.deadline,
} reads PublicLiveAttempt {
    state: state.0,
    state_code: state_code.0,
    attempt: small_of(attempt),
    claims: small_of(claims),
    suspect_count: small_of(suspect_count),
    due_at,
    arrives_at,
    parked_at,
    claimed_at,
    begun_at,
    lease_until,
    stop_requested_at,
    stop_cause: stop_cause.map(|cause| cause.0),
    worker_id: worker_id.map(int_of),
    deadline,
});

wire_answer_rw!(PublicTaskRunEnd {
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
    ended_how: Option<Code<BuiltInCode>> = |end| end.ended_how.map(Code),
    exit_kind: Option<Code<ChildProcessExitKind>> = |end| end.exit_kind.map(Code),
    exit_value: Option<StoredInteger> = |end| end.exit_value.map(integer),
    cause: TaskRunEndCause = |end| end.cause.clone(),
    error_code: Option<ErrorCodeText> = |end| end.error_code.as_deref().map(text),
    error_message: Option<ErrorMessageText> = |end| end.error_message.as_deref().map(text),
    result: Option<DecodedValue> = |end| end.result.clone(),
    error_data: Option<DecodedValue> = |end| end.error_data.clone(),
} reads PublicTaskRunEnd {
    task_run_id,
    origin: origin.0,
    outcome: outcome.0,
    ended_by: ended_by.0,
    ended_at,
    final_attempt: final_attempt.map(small_of),
    claims: claims.map(small_of),
    worker_id: worker_id.map(int_of),
    claimed_at,
    began_at,
    ended_how: ended_how.map(|code| code.0),
    exit_kind: exit_kind.map(|kind| kind.0),
    exit_value: exit_value.map(int_of),
    cause,
    error_code: error_code.map(|code| code.0),
    error_message: error_message.map(|message| message.0),
    result,
    error_data,
});

wire_union_rw!(PublicTaskRunLifecycle, "kind", {
    PublicTaskRunLifecycle::Live(live) => "live" {
        facts: PublicLiveAttempt = live.clone(),
    } => PublicTaskRunLifecycle::Live(facts),
    PublicTaskRunLifecycle::Ended(end) => "ended" {
        end: PublicTaskRunEnd = PublicTaskRunEnd::clone(end),
    } => PublicTaskRunLifecycle::Ended(Box::new(end)),
});

wire_answer_rw!(PublicTaskRunState {
    run: PublicTaskRunFacts = |detail| detail.run.clone(),
    state: PublicTaskRunLifecycle = |detail| detail.state.clone(),
    limit_place: Code<LimitPlace> = |detail| Code(detail.limit_place),
} reads PublicTaskRunState { run, state, limit_place: limit_place.0 });

wire_union_rw!(TaskAttemptEntryStatus, "kind", {
    TaskAttemptEntryStatus::Live(state) => "live" {
        state: Code<AttemptQueueState> = Code(*state),
    } => TaskAttemptEntryStatus::Live(state.0),
    TaskAttemptEntryStatus::Superseded => "superseded" {} => TaskAttemptEntryStatus::Superseded,
    TaskAttemptEntryStatus::Final(end) => "final" {
        end: Code<RunEndKind> = Code(*end),
    } => TaskAttemptEntryStatus::Final(end.0),
});

wire_answer_rw!(PublicTaskAttempt {
    attempt: StoredSmallint = |entry| smallint(entry.attempt),
    status: TaskAttemptEntryStatus = |entry| entry.status,
    claims: StoredSmallint = |entry| smallint(entry.claims),
    worker_id: Option<StoredInteger> = |entry| entry.worker_id.map(integer),
    claimed_at: Option<DateTime<Utc>> = |entry| entry.claimed_at,
    began_at: Option<DateTime<Utc>> = |entry| entry.began_at,
    ended_at: Option<DateTime<Utc>> = |entry| entry.ended_at,
    retry_due_at: Option<DateTime<Utc>> = |entry| entry.retry_due_at,
    ended_by: Option<Code<AttemptEndedBy>> = |entry| entry.ended_by.map(Code),
    ended_how: Option<Code<BuiltInCode>> = |entry| entry.ended_how.map(Code),
    exit_kind: Option<Code<ChildProcessExitKind>> = |entry| entry.exit_kind.map(Code),
    exit_value: Option<StoredInteger> = |entry| entry.exit_value.map(integer),
    cause: TaskRunEndCause = |entry| entry.cause.clone(),
    error_code: Option<ErrorCodeText> = |entry| entry.error_code.as_deref().map(text),
    error_message: Option<ErrorMessageText> = |entry| entry.error_message.as_deref().map(text),
    error_data: Option<DecodedValue> = |entry| entry.error_data.clone(),
} reads PublicTaskAttempt {
    attempt: small_of(attempt),
    status,
    claims: small_of(claims),
    worker_id: worker_id.map(int_of),
    claimed_at,
    began_at,
    ended_at,
    retry_due_at,
    ended_by: ended_by.map(|code| code.0),
    ended_how: ended_how.map(|code| code.0),
    exit_kind: exit_kind.map(|kind| kind.0),
    exit_value: exit_value.map(int_of),
    cause,
    error_code: error_code.map(|code| code.0),
    error_message: error_message.map(|message| message.0),
    error_data,
});

wire_answer_rw!(PublicTaskAttempts {
    task_run_id: Uuid = |read| read.task_run_id,
    attempts: Items<PublicTaskAttempt, ATTEMPTS_MAXIMUM> = |read| Items(read.attempts.clone()),
} reads PublicTaskAttempts { task_run_id, attempts: attempts.0 });

wire_union_rw!(OutputChunkData, "kind", {
    OutputChunkData::Decoded(bytes) => "decoded" {
        bytes: RawBytes<OUTPUT_CHUNK_BYTES_MAXIMUM> = RawBytes(bytes.clone()),
    } => OutputChunkData::Decoded(bytes.0),
    OutputChunkData::Erased(erased) => "erased" {
        erased: ValueErased = *erased,
    } => OutputChunkData::Erased(erased),
    OutputChunkData::EndMarker => "end_marker" {} => OutputChunkData::EndMarker,
});

wire_answer_rw!(OutputChunkRow {
    seq: StoredInteger = |row| integer(row.seq),
    written_at: DateTime<Utc> = |row| row.written_at,
    bytes_through: StoredBigint = |row| bigint(row.bytes_through),
    kind: Code<OutputChunkKind> = |row| Code(row.kind),
    data: OutputChunkData = |row| row.data.clone(),
} reads OutputChunkRow {
    seq: int_of(seq),
    written_at,
    bytes_through: bytes_through.0,
    kind: kind.0,
    data,
});
