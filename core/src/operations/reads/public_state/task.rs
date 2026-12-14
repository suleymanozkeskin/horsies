//! The public state of a task run.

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

use crate::broker::schedules::ScheduleFiredBy;
use crate::catalog::{
    AttemptEndedBy, BuiltInCode, ChildProcessExitKind, LimitPlace, RunEndKind, TaskRunStateCode,
};
use crate::core::history::reads::detail::{
    DecodedValue, LiveAttemptFacts, RunKeyText, RunQueue, TaskRunEndRecord, TaskRunLifecycleState,
    TaskRunRecord,
};
use crate::core::history::reads::TaskRunDetail;
use crate::core::lifecycle::attempt::AttemptQueueState;
use crate::core::task::info::{AttemptStopCause, InvocationKind, TaskRunOrigin};
use crate::core::task::send_types::DeadlineScope;
use crate::feed::event::TaskRunEndCause;
use crate::telemetry::trace_carrier::TraceIdHex;

/// The operation key of a task run: the id of the first task run of its
/// operation chain. It is equal across the retries of the run and across the
/// reruns of its chain. Its text is the hyphenated id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OperationKey {
    chain_root: Uuid,
}

impl OperationKey {
    /// The key of the chain that starts at the task run `chain_root`.
    pub const fn of_chain_root(chain_root: Uuid) -> Self {
        Self { chain_root }
    }

    /// The task run that starts the chain.
    pub const fn chain_root(self) -> Uuid {
        self.chain_root
    }

    /// The text of the key: the hyphenated id of the chain root.
    pub fn to_text(self) -> String {
        self.chain_root.to_string()
    }
}

/// The creation facts of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicTaskRunFacts {
    pub task_run_id: Uuid,
    pub task_name: String,
    pub queue: RunQueue,
    pub operation_key: OperationKey,
    pub idempotency_key: Option<RunKeyText>,
    pub priority: i16,
    pub max_attempts: i16,
    pub origin: TaskRunOrigin,
    pub invocation: InvocationKind,
    pub workflow_run_id: Option<Uuid>,
    pub step_seq: Option<i32>,
    pub hook_index: Option<i16>,
    pub sent_by_workflow_run_id: Option<Uuid>,
    pub sent_by_step_seq: Option<i32>,
    pub schedule_name: Option<String>,
    pub fire_time: Option<DateTime<Utc>>,
    pub fired_by: Option<ScheduleFiredBy>,
    pub fire_command_id: Option<Uuid>,
    pub skipped_before: Option<i32>,
    pub rerun_of_task_run_id: Option<Uuid>,
    pub rerun_root_task_run_id: Option<Uuid>,
    /// The trace id as the log records write it: 32 lowercase hex digits.
    pub trace_id: Option<TraceIdHex>,
    pub sent_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub deadline_scope: Option<DeadlineScope>,
}

/// The facts of the live attempt of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicLiveAttempt {
    pub state: AttemptQueueState,
    pub state_code: TaskRunStateCode,
    pub attempt: i16,
    pub claims: i16,
    pub suspect_count: i16,
    pub due_at: DateTime<Utc>,
    pub arrives_at: Option<DateTime<Utc>>,
    pub parked_at: Option<DateTime<Utc>>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub begun_at: Option<DateTime<Utc>>,
    pub lease_until: Option<DateTime<Utc>>,
    pub stop_requested_at: Option<DateTime<Utc>>,
    pub stop_cause: Option<AttemptStopCause>,
    pub worker_id: Option<i32>,
    pub deadline: Option<DateTime<Utc>>,
}

/// The end of a task run: its outcome, its last attempt and its result or
/// its error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicTaskRunEnd {
    pub task_run_id: Uuid,
    pub origin: TaskRunOrigin,
    pub outcome: RunEndKind,
    pub ended_by: AttemptEndedBy,
    pub ended_at: DateTime<Utc>,
    pub final_attempt: Option<i16>,
    pub claims: Option<i16>,
    pub worker_id: Option<i32>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub began_at: Option<DateTime<Utc>>,
    /// The built-in code of the seat end of the last attempt. A body that
    /// ended, and a stop that the body saw, have none.
    pub ended_how: Option<BuiltInCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
    pub cause: TaskRunEndCause,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub result: Option<DecodedValue>,
    pub error_data: Option<DecodedValue>,
}

/// A task run that is live or has ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicTaskRunLifecycle {
    Live(PublicLiveAttempt),
    Ended(Box<PublicTaskRunEnd>),
}

/// The public state of a task run: the answer of `state`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicTaskRunState {
    pub run: PublicTaskRunFacts,
    pub state: PublicTaskRunLifecycle,
    /// Where the run stands with its run limit: a live run holds a place,
    /// waits for one or arrives later; an ended run that had a run limit has
    /// released its place; a run with no run limit has none.
    pub limit_place: LimitPlace,
}

/// Where a run stands with its run limit. `run_limit_id` is the limit that
/// the run was sent with, `live` its live attempt. Pure.
fn limit_place_of(run: &TaskRunRecord, state: &TaskRunLifecycleState) -> LimitPlace {
    match state {
        TaskRunLifecycleState::Live(live) => live.limit_place,
        TaskRunLifecycleState::Ended(_) => ended_limit_place(run.run_limit_id),
    }
}

/// The place of an ended run that was sent with the run limit `run_limit_id`
/// (none: no run limit). Pure.
pub(crate) const fn ended_limit_place(run_limit_id: Option<i32>) -> LimitPlace {
    match run_limit_id {
        Some(_) => LimitPlace::PlaceReleased,
        None => LimitPlace::NoRunLimit,
    }
}

impl PublicTaskRunLifecycle {
    /// The state code of the run.
    pub const fn state_code(&self) -> TaskRunStateCode {
        match self {
            Self::Live(live) => live.state_code,
            Self::Ended(_) => TaskRunStateCode::Ended,
        }
    }
}

impl From<&TaskRunRecord> for PublicTaskRunFacts {
    fn from(run: &TaskRunRecord) -> Self {
        Self {
            task_run_id: run.task_run_id,
            task_name: run.task_name.clone(),
            queue: run.queue.clone(),
            operation_key: OperationKey::of_chain_root(run.chain_root_id()),
            idempotency_key: run.idempotency_key.clone(),
            priority: run.priority,
            max_attempts: run.max_attempts,
            origin: run.origin,
            invocation: run.invocation,
            workflow_run_id: run.workflow_run_id,
            step_seq: run.step_seq,
            hook_index: run.hook_index,
            sent_by_workflow_run_id: run.sent_by_workflow_run_id,
            sent_by_step_seq: run.sent_by_step_seq,
            schedule_name: run.schedule_name.clone(),
            fire_time: run.fire_time,
            fired_by: run.fired_by,
            fire_command_id: run.fire_command_id,
            skipped_before: run.skipped_before,
            rerun_of_task_run_id: run.rerun_of_task_run_id,
            rerun_root_task_run_id: run.rerun_root_task_run_id,
            trace_id: run.trace_id.map(TraceIdHex::of_uuid),
            sent_at: run.sent_at,
            due_at: run.due_at,
            deadline: run.deadline,
            deadline_scope: run.deadline_scope,
        }
    }
}

impl From<&LiveAttemptFacts> for PublicLiveAttempt {
    fn from(live: &LiveAttemptFacts) -> Self {
        Self {
            state: live.state,
            state_code: live.state_code,
            attempt: live.attempt,
            claims: live.claims,
            suspect_count: live.suspect_count,
            due_at: live.due_at,
            arrives_at: live.arrives_at,
            parked_at: live.parked_at,
            claimed_at: live.claimed_at,
            begun_at: live.begun_at,
            lease_until: live.lease_until,
            stop_requested_at: live.stop_requested_at,
            stop_cause: live.stop_cause,
            worker_id: live.worker_id,
            deadline: live.deadline,
        }
    }
}

impl From<&TaskRunEndRecord> for PublicTaskRunEnd {
    fn from(end: &TaskRunEndRecord) -> Self {
        Self {
            task_run_id: end.task_run_id,
            origin: end.origin,
            outcome: end.outcome,
            ended_by: end.ended_by,
            ended_at: end.ended_at,
            final_attempt: end.final_attempt,
            claims: end.claims,
            worker_id: end.worker_id,
            claimed_at: end.claimed_at,
            began_at: end.began_at,
            ended_how: end
                .ended_how
                .and_then(crate::catalog::SeatEndCode::attempt_built_in_code),
            exit_kind: end.exit_kind,
            exit_value: end.exit_value,
            cause: end.cause.clone(),
            error_code: end.error_code.clone(),
            error_message: end.error_message.clone(),
            result: end.result.clone(),
            error_data: end.error_data.clone(),
        }
    }
}

impl From<&TaskRunLifecycleState> for PublicTaskRunLifecycle {
    fn from(state: &TaskRunLifecycleState) -> Self {
        match state {
            TaskRunLifecycleState::Live(live) => Self::Live(PublicLiveAttempt::from(live)),
            TaskRunLifecycleState::Ended(end) => {
                Self::Ended(Box::new(PublicTaskRunEnd::from(end.as_ref())))
            }
        }
    }
}

impl From<&TaskRunDetail> for PublicTaskRunState {
    fn from(detail: &TaskRunDetail) -> Self {
        Self {
            run: PublicTaskRunFacts::from(&detail.run),
            state: PublicTaskRunLifecycle::from(&detail.state),
            limit_place: limit_place_of(&detail.run, &detail.state),
        }
    }
}
