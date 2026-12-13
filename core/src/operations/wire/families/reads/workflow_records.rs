//! The records of a workflow run on the wire: the run, its live wake-up, its
//! failure, its steps and the events of its history.
//!
//! Each record writes the fields of its core record one for one, except the
//! facts that exist only inside the database: the registry row ids
//! (`workflow_version_id`, `shape_id`, `pending_version_id`, `run_limit_id`,
//! `route_id`, `error_code_id`), the retention class id, the digests
//! (`limit_key_digest`, `request_digest`, `key_digest`), the transaction id of
//! the end (`ended_xact_id`), the fences of a wake-up (`wake_up_state`,
//! `wake_up_generation`, `wake_up_placement`, `claim_generation`), the place in
//! the wait line of a run limit (`limit_wait_seq`), the next rank of an ended
//! step (`next_ended_rank`) and the trace carrier.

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

use crate::broker::registries::WorkflowForm;
use crate::broker::schedules::ScheduleFiredBy;
use crate::broker::workflow_reads::{
    LiveWakeUpFacts, StepFailureCode, WorkflowRunDetail, WorkflowRunEventRecord,
    WorkflowRunFailureCause, WorkflowRunFailureRead, WorkflowRunRecord, WorkflowStepKind,
    WorkflowStepOutcomeRead, WorkflowStepRecord, WorkflowStepState,
};
use crate::catalog::{
    BuiltInCode, CancelCause, DeadlineCause, EndingTaskPolicy, GraphBuildStage, LimitPlace,
    PauseReason, RunEndKind, WakeUpQueueState, WorkflowCommand, WorkflowEventKind,
    WorkflowFailureCause, WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode,
};
use crate::core::defaults::{END_JOIN_NOT_MET_CAP, KEY_TEXT_PLAIN_MAXIMUM};
use crate::feed::event::DeclaredErrorCode;
use crate::workflow_engine::hooks::end_cause::{FailCommandIssuer, ResolvedEndCause};
use crate::operations::wire::scalars::Int;
use crate::core::defaults::OPERATOR_REASON_MAXIMUM;
use crate::core::history::reads::detail::{DecodedValue, RunKeyText};
use crate::workflow_engine::quarantine::list::ListedQuarantine;
use crate::operations::wire::scalars::{Items, RawBytes, Text};
use crate::workflow_engine::graph_runtime::GRAPH_NODE_ID_MAX_BYTES;
use crate::{wire_answer, wire_union};

use super::codes::{
    bigint, integer, smallint, unsigned, Code, StoredBigint, StoredInteger, StoredSmallint,
    UnsignedCount,
};
use super::task_records::{text, DefinitionNameText, ErrorCodeText, ErrorMessageText};

/// The most commands that a workflow run can allow.
const ALLOWED_COMMANDS_MAXIMUM: usize = WorkflowCommand::ALL.len();

/// The most bytes of the data of a stored event: the bound of the check
/// `horsies_workflow_run_events_data_length`.
pub const WORKFLOW_EVENT_DATA_MAXIMUM: usize = 1_018;

/// A graph node id.
type NodeIdText = Text<GRAPH_NODE_ID_MAX_BYTES>;
/// The reason that an operator gave for a command.
type OperatorReasonText = Text<OPERATOR_REASON_MAXIMUM>;

/// The most node ids of an unmet end join that a read lists.
const END_JOIN_NODES_MAXIMUM: usize = END_JOIN_NOT_MET_CAP;

wire_union!(ResolvedEndCause, "kind", {
    ResolvedEndCause::NoCause => "no_cause" {},
    ResolvedEndCause::StoredError => "stored_error" {},
    ResolvedEndCause::FailedByCommand { issuer, reason } => "failed_by_command" {
        issuer: Code<FailCommandIssuer> = Code(*issuer),
        reason: OperatorReasonText = text(reason),
    },
    ResolvedEndCause::Cancel(cause) => "cancel" {
        cause: Code<CancelCause> = Code(*cause),
    },
    ResolvedEndCause::Deadline(cause) => "deadline" {
        cause: Code<DeadlineCause> = Code(*cause),
    },
});

wire_union!(WorkflowRunFailureCause, "kind", {
    WorkflowRunFailureCause::Declared(declared) => "declared_error" {
        error: DeclaredErrorCode = declared.clone(),
    },
    WorkflowRunFailureCause::BuiltIn(code) => "built_in" {
        code: Code<BuiltInCode> = Code(*code),
    },
    WorkflowRunFailureCause::FailedByOperator => "failed_by_operator" {},
    WorkflowRunFailureCause::FailedByRun => "failed_by_run" {},
    WorkflowRunFailureCause::EndJoinNotMet { not_completed, total } => "end_join_not_met" {
        not_completed: Items<NodeIdText, END_JOIN_NODES_MAXIMUM> = Items(
            not_completed.iter().map(|node| text(node)).collect(),
        ),
        total: UnsignedCount = unsigned(*total),
    },
});

wire_union!(StepFailureCode, "kind", {
    StepFailureCode::BuiltIn(code) => "built_in" {
        code: Code<BuiltInCode> = Code(*code),
    },
    StepFailureCode::Workflow(cause) => "workflow_failure_cause" {
        cause: Code<WorkflowFailureCause> = Code(*cause),
    },
});

wire_answer!(WorkflowRunRecord {
    workflow_run_id: Uuid = |run| run.workflow_run_id,
    root_workflow_run_id: Uuid = |run| run.root_workflow_run_id,
    parent_workflow_run_id: Option<Uuid> = |run| run.parent_workflow_run_id,
    parent_step_seq: Option<StoredInteger> = |run| run.parent_step_seq.map(integer),
    workflow_name: DefinitionNameText = |run| text(&run.workflow_name),
    version: StoredSmallint = |run| smallint(run.version),
    form: Code<WorkflowForm> = |run| Code(run.form),
    origin: Code<WorkflowOrigin> = |run| Code(run.origin),
    schedule_name: Option<DefinitionNameText> = |run| run.schedule_name.as_deref().map(text),
    fire_time: Option<DateTime<Utc>> = |run| run.fire_time,
    fired_by: Option<Code<ScheduleFiredBy>> = |run| run.fired_by.map(Code),
    skipped_before: Option<StoredInteger> = |run| run.skipped_before.map(integer),
    rerun_of_workflow_run_id: Option<Uuid> = |run| run.rerun_of_workflow_run_id,
    started_by_workflow_run_id: Option<Uuid> = |run| run.started_by_workflow_run_id,
    started_by_step_seq: Option<StoredInteger> = |run| run.started_by_step_seq.map(integer),
    hook_of_workflow_run_id: Option<Uuid> = |run| run.hook_of_workflow_run_id,
    hook_of_step_seq: Option<StoredInteger> = |run| run.hook_of_step_seq.map(integer),
    idempotency_key: Option<RunKeyText> = |run| run.idempotency_key.clone(),
    depth: StoredSmallint = |run| smallint(run.depth),
    state: Code<WorkflowRunState> = |run| Code(run.state),
    state_code: Code<WorkflowRunStateCode> = |run| Code(run.state_code),
    allowed_commands: Items<Code<WorkflowCommand>, ALLOWED_COMMANDS_MAXIMUM> = |run| Items(
        run.allowed_commands.iter().copied().map(Code).collect(),
    ),
    end_kind: Option<Code<RunEndKind>> = |run| run.end_kind.map(Code),
    limit_place: Code<LimitPlace> = |run| Code(run.limit_place),
    build_stage: Option<Code<GraphBuildStage>> = |run| run.build_stage.map(Code),
    segment: Option<StoredInteger> = |run| run.segment.map(integer),
    segment_first_seq: Option<StoredInteger> = |run| run.segment_first_seq.map(integer),
    open_steps: StoredInteger = |run| integer(run.open_steps),
    failed_steps: StoredInteger = |run| integer(run.failed_steps),
    pause_reason: Option<Code<PauseReason>> = |run| run.pause_reason.map(Code),
    pause_event_seq: Option<StoredBigint> = |run| run.pause_event_seq.map(bigint),
    quarantine: Option<ListedQuarantine> = |run| run.quarantine.clone(),
    pending_version: Option<StoredSmallint> = |run| run.pending_version.map(smallint),
    end_requested_at: Option<DateTime<Utc>> = |run| run.end_requested_at,
    intended_end: Option<Code<WorkflowRunState>> = |run| run.intended_end.map(Code),
    ending_task_policy: Option<Code<EndingTaskPolicy>> = |run| run.ending_task_policy.map(Code),
    trace_id: Option<Uuid> = |run| run.trace_id,
    started_at: DateTime<Utc> = |run| run.started_at,
    due_at: DateTime<Utc> = |run| run.due_at,
    ended_at: Option<DateTime<Utc>> = |run| run.ended_at,
    ending_started_at: Option<DateTime<Utc>> = |run| run.ending_started_at,
    deadline: Option<DateTime<Utc>> = |run| run.deadline,
    end_window_ends_at: Option<DateTime<Utc>> = |run| run.end_window_ends_at,
    wake_up_began_at: Option<DateTime<Utc>> = |run| run.wake_up_began_at,
    wake_up_worker_id: Option<StoredInteger> = |run| run.wake_up_worker_id.map(integer),
    wake_up_crash_count: StoredSmallint = |run| smallint(run.wake_up_crash_count),
    wake_up_suspect_count: StoredSmallint = |run| smallint(run.wake_up_suspect_count),
});

wire_answer!(LiveWakeUpFacts {
    state: Code<WakeUpQueueState> = |live| Code(live.state),
    due_at: DateTime<Utc> = |live| live.due_at,
    arrives_at: Option<DateTime<Utc>> = |live| live.arrives_at,
    claimed_at: Option<DateTime<Utc>> = |live| live.claimed_at,
    parked_at: Option<DateTime<Utc>> = |live| live.parked_at,
    deadline: Option<DateTime<Utc>> = |live| live.deadline,
    worker_id: Option<StoredInteger> = |live| live.worker_id.map(integer),
    priority: StoredSmallint = |live| smallint(live.priority),
});

wire_answer!(WorkflowRunFailureRead {
    code: ErrorCodeText = |failure| text(&failure.code),
    cause: WorkflowRunFailureCause = |failure| failure.cause.clone(),
    message: Option<ErrorMessageText> = |failure| failure.message.as_deref().map(text),
    data: Option<DecodedValue> = |failure| failure.data.clone(),
});

wire_answer!(WorkflowRunDetail {
    run: WorkflowRunRecord = |detail| detail.run.clone(),
    live_wake_up: Option<LiveWakeUpFacts> = |detail| detail.live_wake_up.clone(),
    result_or_error: Option<DecodedValue> = |detail| detail.result_or_error.clone(),
    failure: Option<WorkflowRunFailureRead> = |detail| detail.failure.clone(),
    end_cause: Option<ResolvedEndCause> = |detail| detail.end_cause.clone(),
});

wire_union!(WorkflowStepOutcomeRead, "kind", {
    WorkflowStepOutcomeRead::Succeeded { value } => "succeeded" {
        value: DecodedValue = value.clone(),
    },
    WorkflowStepOutcomeRead::Failed { code, message, data, error_code_id: _ } => "failed" {
        code: ErrorCodeText = text(code),
        message: Option<ErrorMessageText> = message.as_deref().map(text),
        data: Option<DecodedValue> = data.clone(),
    },
    WorkflowStepOutcomeRead::SignalConsumed { signal_seq, payload } => "signal_consumed" {
        signal_seq: StoredBigint = bigint(*signal_seq),
        payload: Option<DecodedValue> = payload.clone(),
    },
    WorkflowStepOutcomeRead::SystemFailure { code, message } => "system_failure" {
        code: StepFailureCode = *code,
        message: Option<ErrorMessageText> = message.as_deref().map(text),
    },
    WorkflowStepOutcomeRead::Cancelled { cause } => "cancelled" {
        cause: Code<CancelCause> = Code(*cause),
    },
    WorkflowStepOutcomeRead::DeadlinePassed { cause } => "deadline_passed" {
        cause: Code<DeadlineCause> = Code(*cause),
    },
    WorkflowStepOutcomeRead::EndJoinNotMet { not_completed, total } => "end_join_not_met" {
        not_completed: Items<NodeIdText, END_JOIN_NODES_MAXIMUM> = Items(
            not_completed.iter().map(|node| text(node)).collect(),
        ),
        total: UnsignedCount = unsigned(*total),
    },
    WorkflowStepOutcomeRead::NodeSkipped { node } => "node_skipped" {
        node: NodeIdText = text(node),
    },
    WorkflowStepOutcomeRead::ChildStepReleased { child, released_at } => "child_step_released" {
        child: Uuid = *child,
        released_at: DateTime<Utc> = *released_at,
    },
});

wire_answer!(WorkflowStepRecord {
    workflow_run_id: Uuid = |step| step.workflow_run_id,
    step_seq: StoredInteger = |step| integer(step.step_seq),
    node_id: Option<NodeIdText> = |step| step.node_id.as_deref().map(text),
    kind: Code<WorkflowStepKind> = |step| Code(step.kind),
    state: Code<WorkflowStepState> = |step| Code(step.state),
    task_run_id: Option<Uuid> = |step| step.task_run_id,
    child_workflow_run_id: Option<Uuid> = |step| step.child_workflow_run_id,
    due_at: Option<DateTime<Utc>> = |step| step.due_at,
    started_at: Option<DateTime<Utc>> = |step| step.started_at,
    ended_at: Option<DateTime<Utc>> = |step| step.ended_at,
    recorded_at: DateTime<Utc> = |step| step.recorded_at,
    end: Option<Code<RunEndKind>> = |step| step.end.map(Code),
    ended_rank: Option<StoredInteger> = |step| step.ended_rank.map(integer),
    remaining_dependencies: Option<StoredSmallint> = |step| step.remaining_dependencies.map(smallint),
    succeeded_dependencies: Option<StoredSmallint> = |step| step.succeeded_dependencies.map(smallint),
    failed_dependencies: Option<StoredSmallint> = |step| step.failed_dependencies.map(smallint),
    outcome: Option<WorkflowStepOutcomeRead> = |step| step.outcome.clone(),
});

wire_answer!(WorkflowRunEventRecord {
    workflow_run_id: Uuid = |event| event.workflow_run_id,
    seq: StoredBigint = |event| bigint(event.seq),
    at: DateTime<Utc> = |event| event.at,
    step_seq: Option<StoredInteger> = |event| event.step_seq.map(integer),
    kind: Code<WorkflowEventKind> = |event| Code(event.kind),
    code: Option<StoredSmallint> = |event| event.code.map(smallint),
    data: Option<RawBytes<WORKFLOW_EVENT_DATA_MAXIMUM>> = |event| event.data.clone().map(RawBytes),
    operator_reason: Option<OperatorReasonText> = |event| event.operator_reason.as_deref().map(text),
});
