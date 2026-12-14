//! The records of a workflow run on the wire: the run, its live wake-up, its
//! failure, its steps and the events of its history.
//!
//! The state of a workflow run crosses as its public state
//! ([`PublicWorkflowRunState`]): each record writes the fields of its public
//! record one for one, and reads them back. The stored records hold more: the
//! registry row ids (`workflow_version_id`, `shape_id`, `pending_version_id`,
//! `run_limit_id`, `route_id`, `error_code_id`), the retention class id, the
//! digests (`limit_key_digest`, `request_digest`, `key_digest`), the
//! transaction id of the end (`ended_xact_id`), the fences of a wake-up
//! (`wake_up_state`, `wake_up_generation`, `wake_up_placement`,
//! `claim_generation`), the place in the wait line of a run limit
//! (`limit_wait_seq`), the next rank of an ended step (`next_ended_rank`) and
//! the trace carrier. The public records do not have them. The steps and
//! their outcomes write and read the same way.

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
    StepFailureCode, WorkflowRunFailureCause, WorkflowRunFailureRead, WorkflowStepKind,
    WorkflowStepState,
};
use crate::catalog::{
    BuiltInCode, CancelCause, DeadlineCause, EndingTaskPolicy, GraphBuildStage, LimitPlace,
    PauseReason, QuarantineReason, RunEndKind, WakeUpQueueState, WorkflowCommand,
    WorkflowFailureCause, WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode,
};
use crate::core::defaults::{END_JOIN_NOT_MET_CAP, KEY_TEXT_PLAIN_MAXIMUM};
use crate::core::defaults::{OPERATOR_REASON_MAXIMUM, QUARANTINE_DETAIL_MAXIMUM};
use crate::core::history::reads::detail::{DecodedValue, RunKeyText};
use crate::feed::event::DeclaredErrorCode;
use crate::operations::reads::public_state::{
    PublicLiveWakeUp, PublicQuarantine, PublicStepOutcome, PublicWorkflowRunFacts,
    PublicWorkflowRunState, PublicWorkflowStep,
};
use crate::operations::wire::scalars::Int;
use crate::operations::wire::scalars::{Items, Text};
use crate::workflow_engine::graph_runtime::GRAPH_NODE_ID_MAX_BYTES;
use crate::workflow_engine::hooks::end_cause::{FailCommandIssuer, ResolvedEndCause};
use crate::workflow_engine::quarantine::QuarantineId;
use crate::{wire_answer_rw, wire_union_rw};

use super::codes::{
    bigint, count_of, int_of, integer, small_of, smallint, unsigned, Code, StoredBigint,
    StoredInteger, StoredSmallint, UnsignedCount,
};
use super::task_records::{text, DefinitionNameText, ErrorCodeText, ErrorMessageText, TraceIdText};

/// The most commands that a workflow run can allow.
const ALLOWED_COMMANDS_MAXIMUM: usize = WorkflowCommand::ALL.len();

/// A graph node id.
type NodeIdText = Text<GRAPH_NODE_ID_MAX_BYTES>;
/// The reason that an operator gave for a command.
type OperatorReasonText = Text<OPERATOR_REASON_MAXIMUM>;

/// The most node ids of an unmet end join that a read lists.
const END_JOIN_NODES_MAXIMUM: usize = END_JOIN_NOT_MET_CAP;

wire_union_rw!(ResolvedEndCause, "kind", {
    ResolvedEndCause::NoCause => "no_cause" {} => ResolvedEndCause::NoCause,
    ResolvedEndCause::StoredError => "stored_error" {} => ResolvedEndCause::StoredError,
    ResolvedEndCause::FailedByCommand { issuer, reason } => "failed_by_command" {
        issuer: Code<FailCommandIssuer> = Code(*issuer),
        reason: OperatorReasonText = text(reason),
    } => ResolvedEndCause::FailedByCommand { issuer: issuer.0, reason: reason.0 },
    ResolvedEndCause::Cancel(cause) => "cancel" {
        cause: Code<CancelCause> = Code(*cause),
    } => ResolvedEndCause::Cancel(cause.0),
    ResolvedEndCause::Deadline(cause) => "deadline" {
        cause: Code<DeadlineCause> = Code(*cause),
    } => ResolvedEndCause::Deadline(cause.0),
});

wire_union_rw!(WorkflowRunFailureCause, "kind", {
    WorkflowRunFailureCause::Declared(declared) => "declared_error" {
        error: DeclaredErrorCode = declared.clone(),
    } => WorkflowRunFailureCause::Declared(error),
    WorkflowRunFailureCause::BuiltIn(code) => "built_in" {
        code: Code<BuiltInCode> = Code(*code),
    } => WorkflowRunFailureCause::BuiltIn(code.0),
    WorkflowRunFailureCause::FailedByOperator => "failed_by_operator" {}
        => WorkflowRunFailureCause::FailedByOperator,
    WorkflowRunFailureCause::FailedByRun => "failed_by_run" {}
        => WorkflowRunFailureCause::FailedByRun,
    WorkflowRunFailureCause::EndJoinNotMet { not_completed, total } => "end_join_not_met" {
        not_completed: Items<NodeIdText, END_JOIN_NODES_MAXIMUM> = Items(
            not_completed.iter().map(|node| text(node)).collect(),
        ),
        total: UnsignedCount = unsigned(*total),
    } => WorkflowRunFailureCause::EndJoinNotMet {
        not_completed: not_completed.0.into_iter().map(|node| node.0).collect(),
        total: count_of(total),
    },
});

wire_union_rw!(StepFailureCode, "kind", {
    StepFailureCode::BuiltIn(code) => "built_in" {
        code: Code<BuiltInCode> = Code(*code),
    } => StepFailureCode::BuiltIn(code.0),
    StepFailureCode::Workflow(cause) => "workflow_failure_cause" {
        cause: Code<WorkflowFailureCause> = Code(*cause),
    } => StepFailureCode::Workflow(cause.0),
});

wire_answer_rw!(PublicWorkflowRunFacts {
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
    quarantine: Option<PublicQuarantine> = |run| run.quarantine.clone(),
    pending_version: Option<StoredSmallint> = |run| run.pending_version.map(smallint),
    end_requested_at: Option<DateTime<Utc>> = |run| run.end_requested_at,
    intended_end: Option<Code<WorkflowRunState>> = |run| run.intended_end.map(Code),
    ending_task_policy: Option<Code<EndingTaskPolicy>> = |run| run.ending_task_policy.map(Code),
    trace_id: Option<TraceIdText> = |run| run.trace_id.map(TraceIdText),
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
} reads PublicWorkflowRunFacts {
    workflow_run_id,
    root_workflow_run_id,
    parent_workflow_run_id,
    parent_step_seq: parent_step_seq.map(int_of),
    workflow_name: workflow_name.0,
    version: small_of(version),
    form: form.0,
    origin: origin.0,
    schedule_name: schedule_name.map(|text| text.0),
    fire_time,
    fired_by: fired_by.map(|code| code.0),
    skipped_before: skipped_before.map(int_of),
    rerun_of_workflow_run_id,
    started_by_workflow_run_id,
    started_by_step_seq: started_by_step_seq.map(int_of),
    hook_of_workflow_run_id,
    hook_of_step_seq: hook_of_step_seq.map(int_of),
    idempotency_key,
    depth: small_of(depth),
    state: state.0,
    state_code: state_code.0,
    allowed_commands: allowed_commands.0.into_iter().map(|code| code.0).collect(),
    end_kind: end_kind.map(|code| code.0),
    limit_place: limit_place.0,
    build_stage: build_stage.map(|code| code.0),
    segment: segment.map(int_of),
    segment_first_seq: segment_first_seq.map(int_of),
    open_steps: int_of(open_steps),
    failed_steps: int_of(failed_steps),
    pause_reason: pause_reason.map(|code| code.0),
    pause_event_seq: pause_event_seq.map(|value| value.0),
    quarantine,
    pending_version: pending_version.map(small_of),
    end_requested_at,
    intended_end: intended_end.map(|code| code.0),
    ending_task_policy: ending_task_policy.map(|code| code.0),
    trace_id: trace_id.map(|id| id.0),
    started_at,
    due_at,
    ended_at,
    ending_started_at,
    deadline,
    end_window_ends_at,
    wake_up_began_at,
    wake_up_worker_id: wake_up_worker_id.map(int_of),
    wake_up_crash_count: small_of(wake_up_crash_count),
    wake_up_suspect_count: small_of(wake_up_suspect_count),
});

wire_answer_rw!(PublicQuarantine {
    id: QuarantineId = |quarantine| quarantine.id,
    reason: QuarantineReason = |quarantine| quarantine.reason,
    detail: Text<QUARANTINE_DETAIL_MAXIMUM> = |quarantine| text(&quarantine.detail),
    since: DateTime<Utc> = |quarantine| quarantine.since,
} reads PublicQuarantine { id, reason, detail: detail.0, since });

wire_answer_rw!(PublicLiveWakeUp {
    state: Code<WakeUpQueueState> = |live| Code(live.state),
    due_at: DateTime<Utc> = |live| live.due_at,
    arrives_at: Option<DateTime<Utc>> = |live| live.arrives_at,
    claimed_at: Option<DateTime<Utc>> = |live| live.claimed_at,
    parked_at: Option<DateTime<Utc>> = |live| live.parked_at,
    deadline: Option<DateTime<Utc>> = |live| live.deadline,
    worker_id: Option<StoredInteger> = |live| live.worker_id.map(integer),
    priority: StoredSmallint = |live| smallint(live.priority),
} reads PublicLiveWakeUp {
    state: state.0,
    due_at,
    arrives_at,
    claimed_at,
    parked_at,
    deadline,
    worker_id: worker_id.map(int_of),
    priority: small_of(priority),
});

wire_answer_rw!(WorkflowRunFailureRead {
    code: ErrorCodeText = |failure| text(&failure.code),
    cause: WorkflowRunFailureCause = |failure| failure.cause.clone(),
    message: Option<ErrorMessageText> = |failure| failure.message.as_deref().map(text),
    data: Option<DecodedValue> = |failure| failure.data.clone(),
} reads WorkflowRunFailureRead {
    code: code.0,
    cause,
    message: message.map(|message| message.0),
    data,
});

wire_answer_rw!(PublicWorkflowRunState {
    run: PublicWorkflowRunFacts = |detail| detail.run.clone(),
    live_wake_up: Option<PublicLiveWakeUp> = |detail| detail.live_wake_up.clone(),
    result_or_error: Option<DecodedValue> = |detail| detail.result_or_error.clone(),
    failure: Option<WorkflowRunFailureRead> = |detail| detail.failure.clone(),
    end_cause: Option<ResolvedEndCause> = |detail| detail.end_cause.clone(),
} reads PublicWorkflowRunState { run, live_wake_up, result_or_error, failure, end_cause });

wire_union_rw!(PublicStepOutcome, "kind", {
    PublicStepOutcome::Succeeded { value } => "succeeded" {
        value: DecodedValue = value.clone(),
    } => PublicStepOutcome::Succeeded { value },
    PublicStepOutcome::Failed { code, message, data } => "failed" {
        code: ErrorCodeText = text(code),
        message: Option<ErrorMessageText> = message.as_deref().map(text),
        data: Option<DecodedValue> = data.clone(),
    } => PublicStepOutcome::Failed {
        code: code.0,
        message: message.map(|message| message.0),
        data,
    },
    PublicStepOutcome::SignalConsumed { signal_seq, payload } => "signal_consumed" {
        signal_seq: StoredBigint = bigint(*signal_seq),
        payload: Option<DecodedValue> = payload.clone(),
    } => PublicStepOutcome::SignalConsumed { signal_seq: signal_seq.0, payload },
    PublicStepOutcome::SystemFailure { code, message } => "system_failure" {
        code: StepFailureCode = *code,
        message: Option<ErrorMessageText> = message.as_deref().map(text),
    } => PublicStepOutcome::SystemFailure { code, message: message.map(|message| message.0) },
    PublicStepOutcome::Cancelled { cause } => "cancelled" {
        cause: Code<CancelCause> = Code(*cause),
    } => PublicStepOutcome::Cancelled { cause: cause.0 },
    PublicStepOutcome::DeadlinePassed { cause } => "deadline_passed" {
        cause: Code<DeadlineCause> = Code(*cause),
    } => PublicStepOutcome::DeadlinePassed { cause: cause.0 },
    PublicStepOutcome::EndJoinNotMet { not_completed, total } => "end_join_not_met" {
        not_completed: Items<NodeIdText, END_JOIN_NODES_MAXIMUM> = Items(
            not_completed.iter().map(|node| text(node)).collect(),
        ),
        total: UnsignedCount = unsigned(*total),
    } => PublicStepOutcome::EndJoinNotMet {
        not_completed: not_completed.0.into_iter().map(|node| node.0).collect(),
        total: count_of(total),
    },
    PublicStepOutcome::NodeSkipped { node } => "node_skipped" {
        node: NodeIdText = text(node),
    } => PublicStepOutcome::NodeSkipped { node: node.0 },
    PublicStepOutcome::ChildStepReleased { child, released_at } => "child_step_released" {
        child: Uuid = *child,
        released_at: DateTime<Utc> = *released_at,
    } => PublicStepOutcome::ChildStepReleased { child, released_at },
});

wire_answer_rw!(PublicWorkflowStep {
    workflow_run_id: Uuid = |step| step.workflow_run_id,
    step_seq: StoredInteger = |step| integer(step.step_seq),
    node_id: Option<NodeIdText> = |step| step.node_id.as_deref().map(text),
    kind: Code<WorkflowStepKind> = |step| Code(step.kind),
    state: Code<WorkflowStepState> = |step| Code(step.state),
    task_run_id: Option<Uuid> = |step| step.task_run_id,
    child_workflow_run_id: Option<Uuid> = |step| step.child_workflow_run_id,
    target_workflow_run_id: Option<Uuid> = |step| step.target_workflow_run_id,
    due_at: Option<DateTime<Utc>> = |step| step.due_at,
    started_at: Option<DateTime<Utc>> = |step| step.started_at,
    ended_at: Option<DateTime<Utc>> = |step| step.ended_at,
    recorded_at: DateTime<Utc> = |step| step.recorded_at,
    end: Option<Code<RunEndKind>> = |step| step.end.map(Code),
    ended_rank: Option<StoredInteger> = |step| step.ended_rank.map(integer),
    remaining_dependencies: Option<StoredSmallint> = |step| step.remaining_dependencies.map(smallint),
    succeeded_dependencies: Option<StoredSmallint> = |step| step.succeeded_dependencies.map(smallint),
    failed_dependencies: Option<StoredSmallint> = |step| step.failed_dependencies.map(smallint),
    outcome: Option<PublicStepOutcome> = |step| step.outcome.clone(),
} reads PublicWorkflowStep {
    workflow_run_id,
    step_seq: int_of(step_seq),
    node_id: node_id.map(|node| node.0),
    kind: kind.0,
    state: state.0,
    task_run_id,
    child_workflow_run_id,
    target_workflow_run_id,
    due_at,
    started_at,
    ended_at,
    recorded_at,
    end: end.map(|code| code.0),
    ended_rank: ended_rank.map(int_of),
    remaining_dependencies: remaining_dependencies.map(small_of),
    succeeded_dependencies: succeeded_dependencies.map(small_of),
    failed_dependencies: failed_dependencies.map(small_of),
    outcome,
});
