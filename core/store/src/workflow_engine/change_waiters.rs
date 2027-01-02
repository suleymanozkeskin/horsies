//! Change waits: a durable function run waits for a change of another run (its
//! end, its state, or one published value).
//!
//! - The registration: under the target's lock, the frontier reads the
//!   target's fact ([`read_change_fact_in_tx`]); a fact past the member's token
//!   answers at once, else one waiter row ([`register_change_waiters_in_tx`]).
//!   A wait on more targets than one transaction locks commits its waiter rows
//!   first and reads the facts after that ([`confirm`]).
//! - The writers of each fact write one notice in a statement after their
//!   write (the end of a run, a state change, a publish).
//! - A task run has no lock that holds back its purge: one statement reads its
//!   row, its entry and its end ([`find_task_target_in`]).
//! - The change-waiter pass ([`run_change_waiter_pass`]): the oldest notices
//!   and a bounded batch of their waiter rows; for each deleted waiter row one
//!   inbox item of kind 5, and each waiter's wake. A notice is deleted when no
//!   waiter row of its fact is left. A writer that finds the live notice adds
//!   none, so the pass looks at the waiter rows again after it deleted the
//!   notice, and inserts it again for a waiter that registered in between.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod confirm;
pub mod leaves;

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{load_retention_classes_in, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_reserved, column, first_row, query_in, query_unnamed_in, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::{read_stored_task_run_state_in_tx, tree_root_in};
use crate::broker::public_state::{PublicTaskRunLifecycle, PublicWorkflowRunState};
use crate::broker::published_values::{
    publishing_step_joins, stored_role, PUBLISHED_STEP_VALUE, PUBLISHED_WORK_WITHOUT_END,
};
use crate::broker::step_value_home::completed_step_end_without_result;
use crate::broker::value_tree_root::TaskRunTreeFacts;
use crate::broker::workflow_reads::{
    classify_absent_run_in, hold_leaf_in, read_stored_workflow_run_state_in_tx, LeafPresence,
    StepFailureCode, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::history::partitions::drop_order::leaves_in_drop_order;
use crate::workflow_engine::args_merge::decode_step_error_envelope;
use crate::workflow_engine::hooks::end_cause::{
    cancel_cause_of_stopper, read_run_ending_event_in, run_end_cause, ResolvedEndCause,
};
use crate::workflow_engine::signals::target_run::{
    arm_run_wake_in_tx, lock_runs_in_key_order_in, read_target_run_facts_in,
    workflow_run_leaves_in, RunLockMode, RunRowLock, WorkflowRunLeaves,
};
use crate::workflow_engine::stored_run::{
    StoredObservedFact, StoredTaskRunState, StoredWorkflowRunEnd,
};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterBinder, ParameterType, Row, Transaction, TypedStatement,
    WorkDeadline,
};
use perennial_core_model::catalog::{
    AttemptEndedBy, CancelCause, DeadlineCause, RunEndKind, WorkflowFailureCause, WorkflowRunState,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::defaults::{CHANGE_NOTICE_BATCH, CHANGE_WAITER_BATCH};
use perennial_core_model::core::lifecycle::MAX_TASK_ATTEMPTS;
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot};
use perennial_core_model::refusal::RegisteredName;

/// A task run found by id: the id and the retention class that names its leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TaskRunLocation {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
}

/// The fact of a workflow run that a member waits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WorkflowRunFact {
    End,
    State,
    /// One published value, by its registered name id.
    PublishedValue {
        value_name_id: i32,
    },
}

/// The fact of a task run that a member waits on. A task run has no state
/// wait: its state changes on the task path, which pays no waiter probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TaskRunFact {
    End,
    /// One published value, by its registered name id.
    PublishedValue {
        value_name_id: i32,
    },
}

/// One fact of one other run that a member waits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WatchedFact {
    WorkflowRun {
        run: WorkflowRunLocation,
        fact: WorkflowRunFact,
    },
    TaskRun {
        run: TaskRunLocation,
        fact: TaskRunFact,
    },
}

impl WatchedFact {
    /// The id of the watched run.
    pub const fn target_id(self) -> Uuid {
        match self {
            Self::WorkflowRun { run, .. } => run.workflow_run_id,
            Self::TaskRun { run, .. } => run.task_run_id,
        }
    }

    /// The watched workflow run; `None` for a task run.
    pub const fn workflow_run(self) -> Option<WorkflowRunLocation> {
        match self {
            Self::WorkflowRun { run, .. } => Some(run),
            Self::TaskRun { .. } => None,
        }
    }

    /// `target_kind` of a waiter row and a notice: 1 task run, 2 workflow run.
    const fn target_kind_code(self) -> i16 {
        match self {
            Self::TaskRun { .. } => 1,
            Self::WorkflowRun { .. } => 2,
        }
    }

    /// `fact_kind` of a waiter row, a notice and an inbox item: 1 end, 2 state, 3 one published value.
    pub const fn fact_code(self) -> i16 {
        match self {
            Self::WorkflowRun {
                fact: WorkflowRunFact::End,
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::End,
                ..
            } => 1,
            Self::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            } => 2,
            Self::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { .. },
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::PublishedValue { .. },
                ..
            } => 3,
        }
    }

    /// The published value name id of fact 3; 0 for the other facts (a key column holds no NULL).
    pub const fn value_name_id(self) -> i32 {
        match self {
            Self::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { value_name_id },
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::PublishedValue { value_name_id },
                ..
            } => value_name_id,
            Self::WorkflowRun {
                fact: WorkflowRunFact::End | WorkflowRunFact::State,
                ..
            }
            | Self::TaskRun {
                fact: TaskRunFact::End,
                ..
            } => 0,
        }
    }
}

/// What the member saw last: its token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SeenToken {
    /// Nothing seen: a state wait answers at once; a value wait answers at the first publish.
    NotSeenYet,
    /// The `state_change_seq` of a workflow run that the member saw.
    StateChangeSeq(i32),
    /// The `publish_count` of a published value (of a workflow run or a task run) that the member saw.
    PublishCount(i32),
}

/// How a task run ended (`perennial_task_run_ends.outcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TaskEndOutcome {
    Completed,
    Failed,
    Cancelled,
    Expired,
}

impl TaskEndOutcome {
    fn from_db_code(code: i16) -> Result<Self, RowDecodeError> {
        match code {
            1 => Ok(Self::Completed),
            2 => Ok(Self::Failed),
            3 => Ok(Self::Cancelled),
            4 => Ok(Self::Expired),
            other => Err(shape(TASK_FACT, format!("unknown task outcome {other}"))),
        }
    }
}

/// The message of a failed run: given, or not given by the run.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum FailureMessage {
    Given(String),
    NotGiven,
}

impl FailureMessage {
    /// The message of the stored text `text`: `None` is a failure that gave no
    /// message. Pure.
    pub fn of_stored(text: Option<String>) -> Self {
        match text {
            Some(text) => Self::Given(text),
            None => Self::NotGiven,
        }
    }
}

/// Why a run ended FAILED: its code text and its message. Held by an ended
/// fact exactly when the run failed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EndFailure {
    pub code: String,
    pub message: FailureMessage,
}

/// Why a task run ended FAILED: its code and message, and the declared error
/// data in its stored (codec-framed) form. `stored_error_data` is `None` when
/// the run stored no error data. Held by an ended fact exactly when the run
/// failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskEndFailure {
    pub failure: EndFailure,
    pub stored_error_data: Option<Vec<u8>>,
}

/// A fact of a target that answered a member, as the wait returns it. Stored
/// values of published/ended facts stay in their stored form; `codec_root`
/// names their codec context. `WorkflowState` holds the full public state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObservedFact {
    WorkflowEnded {
        state: WorkflowRunState,
        ended_at: DateTime<Utc>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
        /// Held exactly when `state` is `Failed`.
        failure: Option<EndFailure>,
        /// The output of a completed run, or the error data of a failed one: both codec-framed, under `codec_root`.
        /// `None` for a run that stored neither.
        stored_result: Option<Vec<u8>>,
        codec_root: Uuid,
    },
    WorkflowState {
        state: Box<PublicWorkflowRunState>,
        /// The `state_change_seq` of the run at this read: the token of the member's next wait.
        state_change_seq: i32,
    },
    WorkflowPublished {
        step_seq: i32,
        /// The `publish_count` of the value: the token of the member's next wait.
        publish_count: i32,
        /// The registered name id of the value: the other part of the token of the member's next wait.
        value_name_id: i32,
        stored_value: Vec<u8>,
        /// The role that `stored_value` was encoded under: the kind of the step that published it decides it.
        codec_role: CodecRole,
        codec_root: Uuid,
    },
    TaskEnded {
        outcome: TaskEndOutcome,
        ended_at: DateTime<Utc>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
        /// Held exactly when `outcome` is `Failed`.
        failure: Option<TaskEndFailure>,
        stored_result: Option<Vec<u8>>,
        /// The codec root of `stored_result` and of the error data: the root of the tree of the task run, which can be
        /// another run.
        codec_root: CodecRoot,
    },
    TaskPublished {
        publish_count: i32,
        /// The registered name id of the value: the other part of the token of the member's next wait.
        value_name_id: i32,
        stored_value: Vec<u8>,
        /// The root of the tree of the task run, which can be another run.
        codec_root: CodecRoot,
    },
}

/// Why the token of a wait member does not belong to the member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TokenMismatch {
    /// The token names another run than the member.
    AnotherRun,
    /// A state wait has the token of a published value.
    OfPublishedValue,
    /// A published value wait has the token of a state.
    OfState,
    /// The token names another published value of the run.
    AnotherValue,
    /// The text of the token does not read.
    NotReadable,
}

impl TokenMismatch {
    /// Every cause, in the order of the variants.
    pub const ALL: [Self; 5] = [
        Self::AnotherRun,
        Self::OfPublishedValue,
        Self::OfState,
        Self::AnotherValue,
        Self::NotReadable,
    ];
}

/// A member that is refused: its answer is this refusal, at the call of the
/// wait.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ChangeMemberRefusal {
    RunNotFound,
    /// No row yet, and the range of the id is open: a start may still commit.
    RunNotFoundMayStillCommit,
    RunDroppedByRetention,
    /// Something other than retention dropped the partition of the run.
    RunDroppedOutsideRetention,
    /// A task run of an inline or database step: it runs inside a wake-up.
    WaitTargetRunsInsideWakeUp,
    /// The run is a run of `found`, and not of the definition or the workflow
    /// form that the ref of the member names.
    RunOfAnotherDefinition {
        found: RegisteredName,
    },
    /// `definition`, which the run is a run of, registers no published value of
    /// this name.
    PublishedValueNotDeclared {
        value_name: String,
        definition: String,
    },
    /// The token of the member does not belong to it.
    TokenOfAnotherRun {
        cause: TokenMismatch,
    },
}

/// The fact read of one member at its registration or at its wake (codec-free).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberFactRead {
    /// The fact is past the token: the member answers.
    Changed(StoredObservedFact),
    /// No change past the token: the member waits with this token.
    Unchanged(SeenToken),
    Refused(ChangeMemberRefusal),
}

// ---------------------------------------------------------------------------
// Fact reads
// ---------------------------------------------------------------------------

/// Reads the fact of one target and compares it with the token. The caller
/// holds S(target) for a workflow run, and every advisory lock of its
/// transaction (a task run's entry is locked here, see [`EntryHold`]). With several
/// task runs it called [`hold_watched_task_runs_in`] first.
#[compiled_once]
pub async fn read_change_fact_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    watched: WatchedFact,
    token: SeenToken,
    deadline: WorkDeadline,
) -> Result<MemberFactRead, BrokerError> {
    match watched {
        WatchedFact::WorkflowRun { run, fact } => {
            read_workflow_fact(tx, log, run, fact, token, deadline).await
        }
        WatchedFact::TaskRun { run, fact } => {
            read_task_fact(tx, log, run, fact, token, deadline).await
        }
    }
}

const WORKFLOW_FACT: &str = "change_waiters_read_workflow_fact";

/// The refusal of a member whose target has no row: the state of the id range
/// that covers the id decides it (an open range: the run may still commit).
async fn absent_member(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    absent_id: (Uuid, i16),
    leaf: LeafPresence,
    deadline: WorkDeadline,
) -> Result<MemberFactRead, BrokerError> {
    let reason = classify_absent_run_in(tx, log, absent_id, leaf, deadline).await?;
    Ok(MemberFactRead::Refused(match reason {
        WorkflowAbsenceReason::RunNotFound => ChangeMemberRefusal::RunNotFound,
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            ChangeMemberRefusal::RunNotFoundMayStillCommit
        }
        WorkflowAbsenceReason::RunDroppedByRetention => ChangeMemberRefusal::RunDroppedByRetention,
        WorkflowAbsenceReason::RunDroppedOutsideRetention => {
            ChangeMemberRefusal::RunDroppedOutsideRetention
        }
    }))
}

/// The state fact of a workflow run whose row is read and whose state change
/// number is `state_change_seq`: unchanged when it is not past the token of
/// the member, else the stored state.
async fn read_state_change_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    state_change_seq: i32,
    token: SeenToken,
    deadline: WorkDeadline,
) -> Result<MemberFactRead, BrokerError> {
    if !state_wait_changed(state_change_seq, token) {
        return Ok(MemberFactRead::Unchanged(token));
    }
    let Some((stored, state_change_seq)) =
        read_stored_workflow_run_state_in_tx(tx, log, leaves, location, deadline).await?
    else {
        let absent_id = (location.workflow_run_id, location.retention_class_id);
        return absent_member(tx, log, absent_id, LeafPresence::Present, deadline).await;
    };
    Ok(MemberFactRead::Changed(StoredObservedFact::WorkflowState {
        state: Box::new(stored),
        state_change_seq,
    }))
}

async fn read_workflow_fact(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    fact: WorkflowRunFact,
    token: SeenToken,
    deadline: WorkDeadline,
) -> Result<MemberFactRead, BrokerError> {
    let absent_id = (location.workflow_run_id, location.retention_class_id);
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        return absent_member(tx, log, absent_id, LeafPresence::Missing, deadline).await;
    };
    let value_name_id = WatchedFact::WorkflowRun {
        run: location,
        fact,
    }
    .value_name_id();
    let rows = query_unnamed_in(
        tx,
        log,
        WORKFLOW_FACT,
        &workflow_fact_sql(&leaves),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &location.workflow_run_id,
            &location.retention_class_id,
            &value_name_id,
        ],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return absent_member(tx, log, absent_id, LeafPresence::Present, deadline).await;
    };
    let decoded = decode_workflow_fact(&row)?;
    if let Some(task_run_id) = decoded.lost_work_of(fact, token) {
        let work = (task_run_id, location.retention_class_id);
        return absent_member(tx, log, work, LeafPresence::Missing, deadline).await;
    }
    match fact {
        WorkflowRunFact::State => {
            return read_state_change_in(
                tx,
                log,
                &leaves,
                location,
                decoded.state_change_seq,
                token,
                deadline,
            )
            .await;
        }
        WorkflowRunFact::End | WorkflowRunFact::PublishedValue { .. } => {}
    }
    let (cancel_cause, deadline_cause) =
        read_workflow_end_causes_in(tx, log, &leaves, location, fact, decoded.state, deadline)
            .await?;
    let failure =
        failure_of_end_in(tx, log, &leaves, location, fact, decoded.state, deadline).await?;
    compare_workflow_fact(
        &decoded,
        fact,
        token,
        EndedCauses {
            cancel_cause,
            deadline_cause,
            failure,
        },
    )
    .map_err(Into::into)
}

/// The failure of the end of a run that ended FAILED when `fact` is its end;
/// none for any other fact or end state.
async fn failure_of_end_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    fact: WorkflowRunFact,
    state: WorkflowRunState,
    deadline: WorkDeadline,
) -> Result<Option<EndFailure>, BrokerError> {
    match (fact, state) {
        (WorkflowRunFact::End, WorkflowRunState::Failed) => {
            read_workflow_failure_in(tx, log, leaves, location, deadline)
                .await
                .map(Some)
        }
        (
            WorkflowRunFact::End | WorkflowRunFact::State | WorkflowRunFact::PublishedValue { .. },
            _,
        ) => Ok(None),
    }
}

/// The failure of a workflow run that ended FAILED, from its stored end.
async fn read_workflow_failure_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<EndFailure, BrokerError> {
    let Some((stored, _)) =
        read_stored_workflow_run_state_in_tx(tx, log, leaves, location, deadline).await?
    else {
        return Err(shape(
            WORKFLOW_FACT,
            "a failed workflow run has no row to read its failure from".to_owned(),
        )
        .into());
    };
    match stored.end {
        Some(StoredWorkflowRunEnd::Failed { code, message, .. }) => Ok(EndFailure {
            code,
            message: FailureMessage::of_stored(message),
        }),
        Some(StoredWorkflowRunEnd::SystemFailure { code, message, .. }) => Ok(EndFailure {
            code: match code {
                StepFailureCode::BuiltIn(code) => code.as_str().to_owned(),
                StepFailureCode::Workflow(cause) => cause.as_str().to_owned(),
            },
            message: FailureMessage::of_stored(message),
        }),
        Some(StoredWorkflowRunEnd::EndJoinNotMet { .. }) => Ok(EndFailure {
            code: WorkflowFailureCause::EndJoinNotMet.as_str().to_owned(),
            message: FailureMessage::NotGiven,
        }),
        other @ (Some(
            StoredWorkflowRunEnd::Completed { .. }
            | StoredWorkflowRunEnd::Cancelled { .. }
            | StoredWorkflowRunEnd::DeadlinePassed { .. },
        )
        | None) => Err(shape(
            WORKFLOW_FACT,
            format!("a failed workflow run has the stored end {other:?}"),
        )
        .into()),
    }
}

async fn read_workflow_end_causes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    fact: WorkflowRunFact,
    state: WorkflowRunState,
    deadline: WorkDeadline,
) -> Result<(Option<CancelCause>, Option<DeadlineCause>), BrokerError> {
    let WorkflowRunFact::End = fact else {
        return Ok((None, None));
    };
    match state {
        WorkflowRunState::Cancelled => {
            let event =
                read_run_ending_event_in(tx, log, &leaves.events, location, deadline).await?;
            match run_end_cause(location.workflow_run_id, RunEndKind::Cancelled, event)? {
                ResolvedEndCause::Cancel(cause) => Ok((Some(cause), None)),
                other @ (ResolvedEndCause::NoCause
                | ResolvedEndCause::StoredError
                | ResolvedEndCause::FailedByCommand { .. }
                | ResolvedEndCause::Deadline(_)) => Err(shape(
                    WORKFLOW_FACT,
                    format!("cancelled workflow run resolved end cause {other:?}"),
                )
                .into()),
            }
        }
        WorkflowRunState::Expired => {
            let event =
                read_run_ending_event_in(tx, log, &leaves.events, location, deadline).await?;
            match run_end_cause(location.workflow_run_id, RunEndKind::DeadlinePassed, event)? {
                ResolvedEndCause::Deadline(cause) => Ok((None, Some(cause))),
                other @ (ResolvedEndCause::NoCause
                | ResolvedEndCause::StoredError
                | ResolvedEndCause::FailedByCommand { .. }
                | ResolvedEndCause::Cancel(_)) => Err(shape(
                    WORKFLOW_FACT,
                    format!("expired workflow run resolved end cause {other:?}"),
                )
                .into()),
            }
        }
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused
        | WorkflowRunState::Completed
        | WorkflowRunState::Failed => Ok((None, None)),
    }
}

fn workflow_fact_sql(leaves: &WorkflowRunLeaves) -> String {
    // The unused WITH part takes the locks of the leaves in the order of their drop
    // (`leaves_in_drop_order`): without it the joins below take them in another order. The
    // scan `core/tests/leaf_lock_order.rs` accepts this statement because of it.
    format!(
        "{in_drop_order}\
         SELECT w.state, w.state_change_seq, w.root_workflow_run_id, w.ended_at, w.result_or_error, \
                pv.step_seq AS published_step, pv.publish_count AS published_count, \
                s.kind AS published_kind, \
                {PUBLISHED_STEP_VALUE} AS published_value, \
                {PUBLISHED_WORK_WITHOUT_END} AS published_work_without_end \
         FROM perennial.{runs} w \
         LEFT JOIN perennial.{published} pv \
           ON pv.workflow_run_id = w.id AND pv.value_name_id = $3 AND pv.retention_class_id = $2 \
         {publishing_step} \
         WHERE w.id = $1 AND w.retention_class_id = $2",
        in_drop_order = leaves_in_drop_order(&[
            ("perennial_task_run_ends", &leaves.task_ends),
            ("perennial_workflow_runs", &leaves.run),
            ("perennial_workflow_run_steps", &leaves.steps),
            ("perennial_workflow_run_signals", &leaves.signals),
            ("perennial_workflow_run_published_values", &leaves.published),
        ]),
        runs = leaves.run,
        published = leaves.published,
        publishing_step = publishing_step_joins(&leaves.task_ends, &leaves.steps, &leaves.signals),
    )
}

/// The facts of a workflow run that a change wait compares.
struct WorkflowFactRow {
    state: WorkflowRunState,
    state_change_seq: i32,
    root: Uuid,
    ended_at: Option<DateTime<Utc>>,
    result: Option<Vec<u8>>,
    published: Option<PublishedFact>,
}

/// The published value of a workflow run as the fact row holds it.
struct PublishedFact {
    step_seq: i32,
    publish_count: i32,
    stored: PublishedFactValue,
}

/// Where the published value of a [`PublishedFact`] is.
enum PublishedFactValue {
    Stored {
        value: Vec<u8>,
        role: CodecRole,
    },
    /// The end row of this task run, which held the value, is gone.
    WorkEndGone {
        task_run_id: Uuid,
    },
}

impl WorkflowFactRow {
    /// The task run whose end row held the published value past `token` that `fact`
    /// watches, when that row is gone. Pure.
    fn lost_work_of(&self, fact: WorkflowRunFact, token: SeenToken) -> Option<Uuid> {
        let WorkflowRunFact::PublishedValue { .. } = fact else {
            return None;
        };
        let published = self.published.as_ref()?;
        match published.stored {
            PublishedFactValue::WorkEndGone { task_run_id }
                if published.publish_count > seen_publish_count(token) =>
            {
                Some(task_run_id)
            }
            PublishedFactValue::WorkEndGone { .. } | PublishedFactValue::Stored { .. } => None,
        }
    }
}

/// The publish count that the token of a member has seen; 0 for none. Pure.
fn seen_publish_count(token: SeenToken) -> i32 {
    match token {
        SeenToken::PublishCount(count) => count,
        SeenToken::NotSeenYet | SeenToken::StateChangeSeq(_) => 0,
    }
}

fn decode_workflow_fact(row: &Row) -> Result<WorkflowFactRow, BrokerError> {
    let state_code: i16 = value(row, WORKFLOW_FACT, "state")?;
    let state = WorkflowRunState::from_db_code(state_code).ok_or_else(|| {
        shape(
            WORKFLOW_FACT,
            format!("unknown workflow run state {state_code}"),
        )
    })?;
    let step: Option<i32> = value(row, WORKFLOW_FACT, "published_step")?;
    let count: Option<i32> = value(row, WORKFLOW_FACT, "published_count")?;
    let kind: Option<i16> = value(row, WORKFLOW_FACT, "published_kind")?;
    let stored: Option<Vec<u8>> = value(row, WORKFLOW_FACT, "published_value")?;
    let without_end: Option<Uuid> = value(row, WORKFLOW_FACT, "published_work_without_end")?;
    let stored = match (stored, kind, without_end) {
        (Some(value), Some(kind), _) => Some(PublishedFactValue::Stored {
            value,
            role: stored_role("the published step", kind)?,
        }),
        (None, Some(_), Some(task_run_id)) => Some(PublishedFactValue::WorkEndGone { task_run_id }),
        (_, None, _) | (None, Some(_), None) => None,
    };
    let published = match (step, count, stored) {
        (Some(step_seq), Some(publish_count), Some(stored)) => Some(PublishedFact {
            step_seq,
            publish_count,
            stored,
        }),
        (None, _, _) => None,
        (Some(step_seq), _, _) => {
            return Err(shape(
                WORKFLOW_FACT,
                format!("published step {step_seq} has no count, no kind or no value"),
            )
            .into());
        }
    };
    Ok(WorkflowFactRow {
        state,
        state_change_seq: value(row, WORKFLOW_FACT, "state_change_seq")?,
        root: value(row, WORKFLOW_FACT, "root_workflow_run_id")?,
        ended_at: value(row, WORKFLOW_FACT, "ended_at")?,
        result: value(row, WORKFLOW_FACT, "result_or_error")?,
        published,
    })
}

fn is_ended(state: WorkflowRunState) -> bool {
    match state {
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => true,
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => false,
    }
}

/// The facts that an ended workflow run holds besides its state.
struct EndedCauses {
    cancel_cause: Option<CancelCause>,
    deadline_cause: Option<DeadlineCause>,
    failure: Option<EndFailure>,
}

/// The codec-framed error data of a run that ended FAILED. Its result column holds an envelope (code, message, data)
/// that no codec reads, so a reader of the end gets the data alone. `None` for a run that stored no error data, and for
/// one that a fail command ended (its column is NULL). Pure.
///
/// Errors: a column that holds no such envelope.
fn stored_error_data_of(result: Option<&[u8]>) -> Result<Option<Vec<u8>>, RowDecodeError> {
    let Some(envelope) = result else {
        return Ok(None);
    };
    match decode_step_error_envelope(envelope) {
        Ok(read) => Ok(read.data_stored),
        Err(cause) => Err(shape(
            WORKFLOW_FACT,
            format!("the error envelope of a failed workflow run does not read: {cause}"),
        )),
    }
}

/// Compares a workflow run's end or published-value fact with the member's
/// token (`WorkflowRunFact::State` is handled directly in `read_workflow_fact`
/// so the full state is loaded only past the token). Pure.
fn compare_workflow_fact(
    row: &WorkflowFactRow,
    fact: WorkflowRunFact,
    token: SeenToken,
    causes: EndedCauses,
) -> Result<MemberFactRead, RowDecodeError> {
    let EndedCauses {
        cancel_cause,
        deadline_cause,
        failure,
    } = causes;
    Ok(match fact {
        WorkflowRunFact::End if is_ended(row.state) => {
            if matches!(row.state, WorkflowRunState::Failed) != failure.is_some() {
                return Err(shape(
                    WORKFLOW_FACT,
                    format!(
                        "the failure of a workflow run in state {:?} is {failure:?}",
                        row.state
                    ),
                ));
            }
            let ended_at = row.ended_at.ok_or_else(|| {
                shape(
                    WORKFLOW_FACT,
                    "ended workflow run has NULL ended_at".to_owned(),
                )
            })?;
            let stored_result = match &failure {
                Some(_) => stored_error_data_of(row.result.as_deref())?,
                None => row.result.clone(),
            };
            MemberFactRead::Changed(StoredObservedFact::WorkflowEnded {
                state: row.state,
                ended_at,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result,
                codec_root: row.root,
            })
        }
        WorkflowRunFact::End => MemberFactRead::Unchanged(SeenToken::NotSeenYet),
        WorkflowRunFact::State => {
            return Err(shape(
                WORKFLOW_FACT,
                "WorkflowRunFact::State must be resolved with full stored state".to_owned(),
            ));
        }
        WorkflowRunFact::PublishedValue { value_name_id } => {
            let seen_count = seen_publish_count(token);
            match &row.published {
                Some(PublishedFact {
                    step_seq,
                    publish_count,
                    stored: PublishedFactValue::Stored { value, role },
                }) if *publish_count > seen_count => {
                    MemberFactRead::Changed(StoredObservedFact::WorkflowPublished {
                        step_seq: *step_seq,
                        publish_count: *publish_count,
                        value_name_id,
                        stored_value: value.clone(),
                        codec_role: *role,
                        codec_root: row.root,
                    })
                }
                // The caller refused a member whose value is gone.
                Some(_) | None => MemberFactRead::Unchanged(SeenToken::PublishCount(seen_count)),
            }
        }
    })
}

/// Whether `state_change_seq` is past `token` for a state wait. Pure.
fn state_wait_changed(state_change_seq: i32, token: SeenToken) -> bool {
    match token {
        SeenToken::StateChangeSeq(seen) => state_change_seq > seen,
        SeenToken::NotSeenYet | SeenToken::PublishCount(_) => true,
    }
}

/// How a change wait holds the attempt entry of a task run, up to the end of its
/// transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryHold {
    /// The run does not end: only an end deletes the entry. A claim, a begin and a
    /// stop request change the entry, and this hold is no obstacle for them.
    AgainstTheEnd,
    /// The run does not end and publishes no value: a publish locks the entry too.
    /// A begin waits for this hold.
    AgainstTheEndAndAPublish,
}

impl EntryHold {
    /// The hold that a wait for `fact` needs. Pure.
    const fn of(fact: TaskRunFact) -> Self {
        match fact {
            TaskRunFact::End => Self::AgainstTheEnd,
            TaskRunFact::PublishedValue { .. } => Self::AgainstTheEndAndAPublish,
        }
    }

    const fn sql(self) -> &'static str {
        match self {
            Self::AgainstTheEnd => "FOR KEY SHARE",
            Self::AgainstTheEndAndAPublish => "FOR SHARE",
        }
    }

    const fn statement_of_several(self) -> &'static TypedStatement {
        match self {
            Self::AgainstTheEnd => &HOLD_ENTRIES_AGAINST_THE_END,
            Self::AgainstTheEndAndAPublish => &HOLD_ENTRIES_AGAINST_THE_END_AND_A_PUBLISH,
        }
    }
}

static HOLD_ENTRIES_AGAINST_THE_END: TypedStatement = TypedStatement::new(
    "change_waiters_hold_entries_against_the_end",
    "SELECT q.task_run_id FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[]) ORDER BY q.task_run_id FOR KEY SHARE OF q",
    &[ParameterType::UuidArray],
);

static HOLD_ENTRIES_AGAINST_THE_END_AND_A_PUBLISH: TypedStatement = TypedStatement::new(
    "change_waiters_hold_entries_against_the_end_and_a_publish",
    "SELECT q.task_run_id FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[]) ORDER BY q.task_run_id FOR SHARE OF q",
    &[ParameterType::UuidArray],
);

/// Holds the attempt entries of the task runs of `watched` up to the end of the
/// transaction, in the ascending id order in which every writer of several entries
/// locks them. So a wait that reads its runs one by one after it, in the order of its
/// members, never waits for one entry while it holds another one against that order.
///
/// All entries get one kind of hold, the strongest that a fact needs: two kinds would
/// be two passes over the ids. One run needs no statement: its own read holds it. An
/// entry that is not there is passed over: its run ended.
///
/// Errors: a failed statement.
pub async fn hold_watched_task_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    watched: impl Iterator<Item = WatchedFact>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut ids: BTreeSet<Uuid> = BTreeSet::new();
    let mut hold = EntryHold::AgainstTheEnd;
    for fact in watched {
        let WatchedFact::TaskRun { run, fact } = fact else {
            continue;
        };
        let _first = ids.insert(run.task_run_id);
        hold = match (hold, EntryHold::of(fact)) {
            (EntryHold::AgainstTheEnd, EntryHold::AgainstTheEnd) => EntryHold::AgainstTheEnd,
            (EntryHold::AgainstTheEndAndAPublish, _) | (_, EntryHold::AgainstTheEndAndAPublish) => {
                EntryHold::AgainstTheEndAndAPublish
            }
        };
    }
    if ids.len() < 2 {
        return Ok(());
    }
    let ids: Vec<Uuid> = ids.into_iter().collect();
    let statement = hold.statement_of_several().bind().value(&ids).finish();
    let _held = query_in(tx, log, &statement, deadline).await?;
    Ok(())
}

const TASK_FACT: &str = "change_waiters_read_task_fact";

/// One task run as a change wait reads it: its row, its attempt entry, its end
/// and its published value `$3`.
///
/// `held`: the statement holds the entry as `hold` says. `seen`: an entry was
/// there at the start of the statement; with no `held`, the end of that attempt
/// deleted it while the statement waited for its lock.
///
/// All parts come from one snapshot, which shows every row of a run or none:
/// the purge deletes them in one transaction. That snapshot is older than the
/// hold, so with `held` a publish can have committed after it. The stored
/// result is read for the end only (`$3` = 0): a value wait does not use it.
fn task_fact_sql(leaves: &TaskRunLeaves, hold: EntryHold) -> String {
    format!(
        "WITH entry AS ( \
             SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 {hold} \
         ) \
         SELECT r.invocation, r.workflow_run_id, r.rerun_root_task_run_id, r.step_seq, \
                EXISTS (SELECT 1 FROM entry) AS held, \
                EXISTS ( \
                    SELECT 1 FROM perennial.perennial_attempt_queue q WHERE q.task_run_id = $1 \
                ) AS seen, \
                e.origin, e.outcome, e.ended_at, e.ended_by, c.code AS error_code, \
                CASE WHEN $3 = 0 THEN e.result END AS result, \
                pv.publish_count, pv.value \
         FROM perennial.{runs} r \
         LEFT JOIN perennial.{ends} e \
           ON e.task_run_id = r.id AND e.retention_class_id = $2 \
         LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
         LEFT JOIN perennial.{published} pv \
           ON pv.task_run_id = r.id AND pv.value_name_id = $3 AND pv.retention_class_id = $2 \
         WHERE r.id = $1 AND r.retention_class_id = $2",
        hold = hold.sql(),
        runs = leaves.runs,
        ends = leaves.ends,
        published = leaves.published,
    )
}

/// The task run that a change wait watches, as [`find_task_target_in`] finds
/// it.
enum TaskTarget {
    /// The run has no row in its class.
    NoRow,
    /// An inline or a database step: it has no entry, and runs inside a
    /// wake-up.
    RunsInsideWakeUp,
    /// The run has not ended, and its entry is held ([`EntryHold`]) up to the end of
    /// the transaction.
    LiveAndHeld(TaskRunTreeFacts),
    /// The run ended: its row of [`task_fact_sql`], with its end and its
    /// published value.
    Ended(TaskRunTreeFacts, Row),
}

/// The columns of the row of a task run that decide its codec root.
fn tree_facts_of_row(row: &Row) -> Result<TaskRunTreeFacts, RowDecodeError> {
    Ok(TaskRunTreeFacts {
        workflow_run_id: value(row, TASK_FACT, "workflow_run_id")?,
        rerun_root_task_run_id: value(row, TASK_FACT, "rerun_root_task_run_id")?,
        step_seq: value(row, TASK_FACT, "step_seq")?,
    })
}

/// Reads the task run of `location` with its end and the published value of `fact`
/// ([`task_fact_sql`]), and holds its entry as `fact` needs when it has one.
///
/// The end of an attempt deletes its entry, and a retry inserts the entry of
/// the next attempt in the same transaction. A statement that waited for that
/// transaction holds nothing and does not see the new entry; the next round
/// does. Such a round saw one attempt end, so a task run has at most
/// [`MAX_TASK_ATTEMPTS`] of them.
///
/// Errors: a failed statement; a row outside its contract; more rounds than a
/// task run has attempts.
async fn find_task_target_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &TaskRunLeaves,
    location: TaskRunLocation,
    fact: TaskRunFact,
    deadline: WorkDeadline,
) -> Result<TaskTarget, BrokerError> {
    let sql = task_fact_sql(leaves, EntryHold::of(fact));
    let value_name_id = WatchedFact::TaskRun {
        run: location,
        fact,
    }
    .value_name_id();
    for _round in 0..MAX_TASK_ATTEMPTS {
        let rows = query_unnamed_in(
            tx,
            log,
            TASK_FACT,
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
            ],
            &[
                &location.task_run_id,
                &location.retention_class_id,
                &value_name_id,
            ],
            deadline,
        )
        .await?;
        let Some(row) = first_row(rows) else {
            return Ok(TaskTarget::NoRow);
        };
        match value::<i16>(&row, TASK_FACT, "invocation")? {
            1 => {}
            2 | 3 => return Ok(TaskTarget::RunsInsideWakeUp),
            other => {
                return Err(shape(TASK_FACT, format!("unknown task invocation {other}")).into())
            }
        }
        let held: bool = value(&row, TASK_FACT, "held")?;
        let seen: bool = value(&row, TASK_FACT, "seen")?;
        match (held, seen) {
            (true, _) => return Ok(TaskTarget::LiveAndHeld(tree_facts_of_row(&row)?)),
            (false, false) => return ended_target(row, location),
            (false, true) => {}
        }
    }
    Err(ContractBreach::impossible(
        format!("the entry of task run {}", location.task_run_id),
        format!("it was replaced {MAX_TASK_ATTEMPTS} times before a change wait held it"),
    )
    .into())
}

/// The target of `row`, a task run with no entry: it ended.
///
/// Errors: the run has no end, a defect of the stored data
/// ([`BrokerError::ReadContract`]). Pure.
fn ended_target(row: Row, location: TaskRunLocation) -> Result<TaskTarget, BrokerError> {
    match value::<Option<i16>>(&row, TASK_FACT, "outcome")? {
        Some(_) => Ok(TaskTarget::Ended(tree_facts_of_row(&row)?, row)),
        None => Err(ContractBreach::fact_missing(
            format!("task run {}", location.task_run_id),
            "attempt entry and no end",
        )
        .into()),
    }
}

/// The leaf tables of one task run's facts.
struct TaskRunLeaves {
    runs: String,
    ends: String,
    published: String,
    meta: RetentionClassMeta,
}

/// The leaves of one task run, whose run leaf `tx` holds from here on
/// ([`hold_leaf_in`]): no later read of `tx` finds one of them gone. `None`:
/// its class is not registered or its run leaf does not exist.
async fn task_run_leaves_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: TaskRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<TaskRunLeaves>, BrokerError> {
    let class_id = location.retention_class_id;
    let classes = load_retention_classes_in(tx, log, &[class_id], deadline).await?;
    let Some(&meta) = classes.get(&class_id) else {
        return Ok(None);
    };
    let leaf = |table: &str| retention_leaf_name(table, location.task_run_id, class_id, meta);
    let leaves = TaskRunLeaves {
        runs: leaf("perennial_task_runs")?,
        ends: leaf("perennial_task_run_ends")?,
        published: leaf("perennial_task_run_published_values")?,
        meta,
    };
    match hold_leaf_in(tx, log, &leaves.runs, deadline).await? {
        LeafPresence::Present => Ok(Some(leaves)),
        LeafPresence::Missing => Ok(None),
    }
}

async fn read_task_fact(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: TaskRunLocation,
    fact: TaskRunFact,
    token: SeenToken,
    deadline: WorkDeadline,
) -> Result<MemberFactRead, BrokerError> {
    let absent_id = (location.task_run_id, location.retention_class_id);
    let Some(leaves) = task_run_leaves_in(tx, log, location, deadline).await? else {
        return absent_member(tx, log, absent_id, LeafPresence::Missing, deadline).await;
    };
    let target = find_task_target_in(tx, log, &leaves, location, fact, deadline).await?;
    match (target, fact) {
        (TaskTarget::NoRow, TaskRunFact::End | TaskRunFact::PublishedValue { .. }) => {
            absent_member(tx, log, absent_id, LeafPresence::Present, deadline).await
        }
        (TaskTarget::RunsInsideWakeUp, TaskRunFact::End | TaskRunFact::PublishedValue { .. }) => {
            Ok(MemberFactRead::Refused(
                ChangeMemberRefusal::WaitTargetRunsInsideWakeUp,
            ))
        }
        (TaskTarget::LiveAndHeld(_), TaskRunFact::End) => {
            Ok(MemberFactRead::Unchanged(SeenToken::NotSeenYet))
        }
        (TaskTarget::LiveAndHeld(facts), TaskRunFact::PublishedValue { value_name_id }) => {
            let published =
                read_task_published_in(tx, log, &leaves, location, value_name_id, deadline).await?;
            let run = TaskRunInTree {
                location,
                meta: leaves.meta,
                facts,
            };
            answer_task_published_in(tx, log, &run, published, value_name_id, token, deadline).await
        }
        (TaskTarget::Ended(facts, row), TaskRunFact::End) => {
            let run = TaskRunInTree {
                location,
                meta: leaves.meta,
                facts,
            };
            read_task_end(tx, log, &run, &row, deadline).await
        }
        (TaskTarget::Ended(facts, row), TaskRunFact::PublishedValue { value_name_id }) => {
            let run = TaskRunInTree {
                location,
                meta: leaves.meta,
                facts,
            };
            let published = published_of_row(&row)?;
            answer_task_published_in(tx, log, &run, published, value_name_id, token, deadline).await
        }
    }
}

/// A task run with the facts that decide the codec root of its values.
struct TaskRunInTree {
    location: TaskRunLocation,
    meta: RetentionClassMeta,
    facts: TaskRunTreeFacts,
}

impl TaskRunInTree {
    /// The codec root of the values of the task run. It costs a statement only for a
    /// run that a workflow run owns.
    ///
    /// Errors: as [`tree_root_in`].
    async fn codec_root_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<CodecRoot, BrokerError> {
        tree_root_in(
            tx,
            log,
            self.location.task_run_id,
            self.location.retention_class_id,
            self.meta,
            self.facts,
            deadline,
        )
        .await
    }
}

/// The cancel cause or the deadline cause of a task run that ended `outcome`,
/// from its stopper and its stored code. Pure.
fn task_end_causes(
    outcome: TaskEndOutcome,
    ended_by: AttemptEndedBy,
    error_code: Option<&str>,
) -> Result<(Option<CancelCause>, Option<DeadlineCause>), RowDecodeError> {
    match outcome {
        TaskEndOutcome::Cancelled => {
            let cause = cancel_cause_of_stopper(ended_by).ok_or_else(|| {
                shape(
                    TASK_FACT,
                    format!(
                        "cancelled task run ended by {}, which writes no cancel cause",
                        ended_by.as_str()
                    ),
                )
            })?;
            Ok((Some(cause), None))
        }
        TaskEndOutcome::Expired => {
            let cause = error_code
                .and_then(DeadlineCause::from_str_code)
                .ok_or_else(|| {
                    shape(
                        TASK_FACT,
                        format!("expired task run error_code {error_code:?} is no deadline cause"),
                    )
                })?;
            Ok((None, Some(cause)))
        }
        TaskEndOutcome::Completed | TaskEndOutcome::Failed => Ok((None, None)),
    }
}

/// The end fact of an ended task run, from its row of [`task_fact_sql`].
///
/// The failure of a failed run is in its full stored state, which later
/// statements read. The purge can delete the run before them: the answer is then
/// the refusal of a run with no row.
///
/// Errors: a failed statement; an end outside its contract.
async fn read_task_end(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &TaskRunInTree,
    row: &Row,
    deadline: WorkDeadline,
) -> Result<MemberFactRead, BrokerError> {
    let location = run.location;
    let outcome = TaskEndOutcome::from_db_code(value(row, TASK_FACT, "outcome")?)?;
    let ended_at: DateTime<Utc> = value(row, TASK_FACT, "ended_at")?;
    let ended_by_raw: i16 = value(row, TASK_FACT, "ended_by")?;
    let ended_by = AttemptEndedBy::from_db_code(ended_by_raw)
        .ok_or_else(|| shape(TASK_FACT, format!("unknown task ended_by {ended_by_raw}")))?;
    let error_code: Option<String> = value(row, TASK_FACT, "error_code")?;
    let (cancel_cause, deadline_cause) = task_end_causes(outcome, ended_by, error_code.as_deref())?;
    let (failure, stored_result, codec_root) = match outcome {
        TaskEndOutcome::Failed => {
            let Some(stored) =
                read_stored_task_run_state_in_tx(tx, log, location, run.meta, deadline).await?
            else {
                let absent_id = (location.task_run_id, location.retention_class_id);
                return absent_member(tx, log, absent_id, LeafPresence::Present, deadline).await;
            };
            let codec_root = stored.value_codec_root;
            (Some(failure_of_stored_end(stored)?), None, codec_root)
        }
        TaskEndOutcome::Completed => (
            None,
            stored_result_of(row, location.task_run_id)?,
            run.codec_root_in(tx, log, deadline).await?,
        ),
        TaskEndOutcome::Cancelled | TaskEndOutcome::Expired => {
            (None, None, run.codec_root_in(tx, log, deadline).await?)
        }
    };
    Ok(MemberFactRead::Changed(StoredObservedFact::TaskEnded {
        outcome,
        ended_at,
        cancel_cause,
        deadline_cause,
        failure,
        stored_result,
        codec_root,
    }))
}

/// The origin of a step task run.
const STEP_ORIGIN: i16 = perennial_core_model::core::task::TaskRunOrigin::WorkflowStep.to_db_code();

/// The stored result of the completed task run of `row`, a row of
/// [`task_fact_sql`]; none for a run that returned nothing.
///
/// Errors: a completed step has no result: its value is lost.
fn stored_result_of(row: &Row, task_run_id: Uuid) -> Result<Option<Vec<u8>>, BrokerError> {
    let origin: i16 = value(row, TASK_FACT, "origin")?;
    let result: Option<Vec<u8>> = value(row, TASK_FACT, "result")?;
    match (origin, result) {
        (STEP_ORIGIN, None) => Err(completed_step_end_without_result(task_run_id).into()),
        (_, result) => Ok(result),
    }
}

/// The failure of a failed task run, from its full stored state. Pure.
///
/// Errors: the stored state holds no end or no error code.
fn failure_of_stored_end(stored: StoredTaskRunState) -> Result<TaskEndFailure, RowDecodeError> {
    let ended = match stored.state {
        PublicTaskRunLifecycle::Ended(ended) => ended,
        PublicTaskRunLifecycle::Live(live) => {
            return Err(shape(
                TASK_FACT,
                format!("a failed task run has the stored state {live:?}"),
            ));
        }
    };
    let Some(code) = ended.error_code else {
        return Err(shape(
            TASK_FACT,
            "a failed task run has no error code".to_owned(),
        ));
    };
    Ok(TaskEndFailure {
        failure: EndFailure {
            code,
            message: FailureMessage::of_stored(ended.error_message),
        },
        stored_error_data: stored.stored_error_data,
    })
}

/// A published value of a task run: how many times it was published, and its
/// stored form.
struct TaskPublishedValue {
    publish_count: i32,
    stored_value: Vec<u8>,
}

/// The published value `value_name_id` of a task run whose entry `tx` holds
/// ([`TaskTarget::LiveAndHeld`]), or none. It is a statement of its own after
/// the hold: its snapshot has a publish that committed while the hold waited
/// for the entry, and no publish commits after it.
async fn read_task_published_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &TaskRunLeaves,
    location: TaskRunLocation,
    value_name_id: i32,
    deadline: WorkDeadline,
) -> Result<Option<TaskPublishedValue>, BrokerError> {
    let sql = format!(
        "SELECT publish_count, value FROM perennial.{} \
         WHERE task_run_id = $1 AND value_name_id = $2 AND retention_class_id = $3",
        leaves.published
    );
    let rows = query_unnamed_in(
        tx,
        log,
        TASK_FACT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[
            &location.task_run_id,
            &value_name_id,
            &location.retention_class_id,
        ],
        deadline,
    )
    .await?;
    match first_row(rows) {
        Some(row) => published_of_row(&row).map_err(Into::into),
        None => Ok(None),
    }
}

/// The published value in the columns `publish_count` and `value` of `row`, or
/// none when both are NULL. Pure.
fn published_of_row(row: &Row) -> Result<Option<TaskPublishedValue>, RowDecodeError> {
    let publish_count: Option<i32> = value(row, TASK_FACT, "publish_count")?;
    let stored_value: Option<Vec<u8>> = value(row, TASK_FACT, "value")?;
    match (publish_count, stored_value) {
        (Some(publish_count), Some(stored_value)) => Ok(Some(TaskPublishedValue {
            publish_count,
            stored_value,
        })),
        (None, None) => Ok(None),
        (Some(_), None) | (None, Some(_)) => Err(shape(
            TASK_FACT,
            "a published value has only one of its count and its value".to_owned(),
        )),
    }
}

/// The published value of a task run against the token of the member: changed
/// when it was published more times than the member saw.
///
/// Errors: as [`TaskRunInTree::codec_root_in`].
async fn answer_task_published_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &TaskRunInTree,
    published: Option<TaskPublishedValue>,
    value_name_id: i32,
    token: SeenToken,
    deadline: WorkDeadline,
) -> Result<MemberFactRead, BrokerError> {
    let seen_count = match token {
        SeenToken::PublishCount(count) => count,
        SeenToken::NotSeenYet | SeenToken::StateChangeSeq(_) => 0,
    };
    Ok(match published {
        Some(TaskPublishedValue {
            publish_count,
            stored_value,
        }) if publish_count > seen_count => {
            MemberFactRead::Changed(StoredObservedFact::TaskPublished {
                publish_count,
                value_name_id,
                stored_value,
                codec_root: run.codec_root_in(tx, log, deadline).await?,
            })
        }
        Some(_) | None => MemberFactRead::Unchanged(SeenToken::PublishCount(seen_count)),
    })
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

/// One waiter row: a durable run's wait step waits for one fact of one target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeWaiterRegistration {
    pub watched: WatchedFact,
    pub token: SeenToken,
    pub waiter: WorkflowRunLocation,
    pub waiter_step_seq: i32,
}

/// Inserts the waiter rows of `$1` to `$9`, one array for each column, in key
/// order. A row that is there gets the wait step and the token of its new
/// registration.
static REGISTER_WAITERS: TypedStatement = TypedStatement::new(
    "change_waiters_register",
    "INSERT INTO perennial.perennial_run_change_waiters ( \
         target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_state_change_seq, \
         seen_publish_count, waiter_retention_class_id, target_kind, fact_kind \
     ) \
     SELECT t.target_id, t.waiter_run_id, t.waiter_step_seq, t.value_name_id, \
            t.seen_state_change_seq, t.seen_publish_count, t.waiter_retention_class_id, \
            t.target_kind, t.fact_kind \
     FROM unnest($1::uuid[], $2::uuid[], $3::integer[], $4::integer[], $5::integer[], \
                 $6::integer[], $7::smallint[], $8::smallint[], $9::smallint[]) \
          AS t(target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_state_change_seq, \
               seen_publish_count, waiter_retention_class_id, target_kind, fact_kind) \
     ORDER BY t.target_id, t.fact_kind, t.value_name_id, t.waiter_run_id \
     ON CONFLICT (target_id, fact_kind, value_name_id, waiter_run_id) DO UPDATE \
     SET waiter_step_seq = EXCLUDED.waiter_step_seq, \
         seen_state_change_seq = EXCLUDED.seen_state_change_seq, \
         seen_publish_count = EXCLUDED.seen_publish_count",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
    ],
);

/// The token columns of a waiter row, by fact.
struct TokenColumns {
    seen_state_change_seq: Option<i32>,
    seen_publish_count: Option<i32>,
}

fn token_columns(registration: &ChangeWaiterRegistration) -> TokenColumns {
    let none = TokenColumns {
        seen_state_change_seq: None,
        seen_publish_count: None,
    };
    match (registration.watched, registration.token) {
        (
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::End,
                ..
            }
            | WatchedFact::TaskRun {
                fact: TaskRunFact::End,
                ..
            },
            _,
        ) => none,
        (
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            },
            SeenToken::StateChangeSeq(seq),
        ) => TokenColumns {
            seen_state_change_seq: Some(seq),
            ..none
        },
        (
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            },
            SeenToken::NotSeenYet | SeenToken::PublishCount(_),
        ) => none,
        (
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { .. },
                ..
            }
            | WatchedFact::TaskRun {
                fact: TaskRunFact::PublishedValue { .. },
                ..
            },
            token,
        ) => TokenColumns {
            seen_publish_count: Some(match token {
                SeenToken::PublishCount(count) => count,
                SeenToken::NotSeenYet | SeenToken::StateChangeSeq(_) => 0,
            }),
            ..none
        },
    }
}

/// Whether `registration` gets a waiter row. A state of which the member has
/// seen nothing gets none: the first read of the run answers the member (CHECK
/// `perennial_run_change_waiters_fact_shape`: a state token is 1 or more). Pure.
fn has_a_waiter_row(registration: &ChangeWaiterRegistration) -> bool {
    match (registration.watched, registration.token) {
        (
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            },
            SeenToken::StateChangeSeq(seen),
        ) => seen >= 1,
        (
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            },
            SeenToken::NotSeenYet | SeenToken::PublishCount(_),
        ) => false,
        (
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::End | WorkflowRunFact::PublishedValue { .. },
                ..
            }
            | WatchedFact::TaskRun { .. },
            _,
        ) => true,
    }
}

/// Waiter rows to insert, one array for each column.
#[derive(Default)]
struct WaiterRowColumns {
    target_ids: Vec<Uuid>,
    waiter_run_ids: Vec<Uuid>,
    waiter_step_seqs: Vec<i32>,
    value_name_ids: Vec<i32>,
    seen_state_change_seqs: Vec<Option<i32>>,
    seen_publish_counts: Vec<Option<i32>>,
    waiter_retention_class_ids: Vec<i16>,
    target_kinds: Vec<i16>,
    fact_kinds: Vec<i16>,
}

impl WaiterRowColumns {
    /// The rows of `registrations`, one for each key: one statement updates a
    /// row once, so the last registration of a key gives its token. Pure.
    fn of(registrations: &[ChangeWaiterRegistration]) -> Self {
        let mut by_key: BTreeMap<(Uuid, i16, i32, Uuid), &ChangeWaiterRegistration> =
            BTreeMap::new();
        for registration in registrations
            .iter()
            .filter(|registration| has_a_waiter_row(registration))
        {
            let watched = registration.watched;
            let key = (
                watched.target_id(),
                watched.fact_code(),
                watched.value_name_id(),
                registration.waiter.workflow_run_id,
            );
            by_key.insert(key, registration);
        }
        let mut rows = Self::default();
        for ((target_id, fact_kind, value_name_id, waiter_run_id), registration) in by_key {
            let token = token_columns(registration);
            rows.target_ids.push(target_id);
            rows.waiter_run_ids.push(waiter_run_id);
            rows.waiter_step_seqs.push(registration.waiter_step_seq);
            rows.value_name_ids.push(value_name_id);
            rows.seen_state_change_seqs
                .push(token.seen_state_change_seq);
            rows.seen_publish_counts.push(token.seen_publish_count);
            rows.waiter_retention_class_ids
                .push(registration.waiter.retention_class_id);
            rows.target_kinds
                .push(registration.watched.target_kind_code());
            rows.fact_kinds.push(fact_kind);
        }
        rows
    }
}

/// Inserts or refreshes the waiter rows of `registrations` in one statement (a
/// loop that waits again adds no row).
///
/// Errors: a failed statement; it wrote nothing.
pub async fn register_change_waiters_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    registrations: &[ChangeWaiterRegistration],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let rows = WaiterRowColumns::of(registrations);
    if rows.target_ids.is_empty() {
        return Ok(());
    }
    let statement = REGISTER_WAITERS
        .bind()
        .value(&rows.target_ids)
        .value(&rows.waiter_run_ids)
        .value(&rows.waiter_step_seqs)
        .value(&rows.value_name_ids)
        .value(&rows.seen_state_change_seqs)
        .value(&rows.seen_publish_counts)
        .value(&rows.waiter_retention_class_ids)
        .value(&rows.target_kinds)
        .value(&rows.fact_kinds)
        .finish();
    let _registered = query_in(tx, log, &statement, deadline).await?;
    Ok(())
}

static DELETE_WAITER_ROWS_OF_STEP: TypedStatement = TypedStatement::new(
    "change_waiters_delete_of_step",
    "DELETE FROM perennial.perennial_run_change_waiters WHERE waiter_run_id = $1 AND waiter_step_seq = $2",
    &[ParameterType::Uuid, ParameterType::Int4],
);

/// Deletes the waiter rows that one wait step registered (its answer is recorded).
pub async fn delete_waiter_rows_of_step_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    waiter_run_id: Uuid,
    waiter_step_seq: i32,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let statement = DELETE_WAITER_ROWS_OF_STEP
        .bind()
        .value(&waiter_run_id)
        .value(&waiter_step_seq)
        .finish();
    let _deleted = query_in(tx, log, &statement, deadline).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// The change-waiter pass
// ---------------------------------------------------------------------------

/// Takes the oldest change notices for one pass. A notice that another pass
/// holds is passed over: that pass delivers it.
static TAKE_OLDEST_NOTICES: TypedStatement = TypedStatement::new(
    "change_waiters_take_oldest_notices",
    "SELECT target_id, fact_kind, value_name_id FROM perennial.perennial_run_change_notices \
     ORDER BY noticed_at, target_id LIMIT $1 FOR UPDATE SKIP LOCKED",
    &[ParameterType::Int8],
);

/// The waiter rows of the notices `$1`, `$2`, `$3`, in the order of the
/// notices, at most `$4` in all. It reads at most `$4` rows of each notice.
static WAITERS_OF_NOTICES: TypedStatement = TypedStatement::new(
    "change_waiters_of_notices",
    "SELECT n.target_id, n.fact_kind, n.value_name_id, w.waiter_run_id \
     FROM unnest($1::uuid[], $2::smallint[], $3::integer[]) WITH ORDINALITY \
          AS n(target_id, fact_kind, value_name_id, notice_order) \
     CROSS JOIN LATERAL ( \
         SELECT c.waiter_run_id FROM perennial.perennial_run_change_waiters c \
         WHERE c.target_id = n.target_id AND c.fact_kind = n.fact_kind \
           AND c.value_name_id = n.value_name_id \
         ORDER BY c.waiter_run_id LIMIT $4 \
     ) AS w \
     ORDER BY n.notice_order, w.waiter_run_id LIMIT $4",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::Int8,
    ],
);

/// The row `$row` has the fact of the row `$fact`: a lookup in the primary key for each
/// `$fact`, whatever a plan expects.
///
/// An array of one element is an index condition and no join condition, so no plan can
/// join the rows in another way. With `=` a plan that was made on an empty table compares
/// each row with every fact.
macro_rules! has_the_fact_of {
    ($row:literal, $fact:literal) => {
        concat!(
            $row,
            ".target_id = ANY(ARRAY[",
            $fact,
            ".target_id]) AND ",
            $row,
            ".fact_kind = ANY(ARRAY[",
            $fact,
            ".fact_kind]) AND ",
            $row,
            ".value_name_id = ANY(ARRAY[",
            $fact,
            ".value_name_id])"
        )
    };
}

/// Deletes the waiter rows `$1` to `$4` that are still there and writes one
/// inbox item of kind 5 for each. One row for each waiter run, in ascending
/// run id, with the count of its items.
static DELIVER_CHANGES: TypedStatement = TypedStatement::new(
    "change_waiters_deliver",
    concat!(
        "WITH delivered AS ( \
         DELETE FROM perennial.perennial_run_change_waiters w \
         USING unnest($1::uuid[], $2::smallint[], $3::integer[], $4::uuid[]) \
               AS t(target_id, fact_kind, value_name_id, waiter_run_id) \
         WHERE ",
        has_the_fact_of!("w", "t"),
        " \
           AND w.waiter_run_id = ANY(ARRAY[t.waiter_run_id]) \
         RETURNING w.target_id, w.fact_kind, w.waiter_run_id, w.waiter_retention_class_id \
     ), \
     items AS ( \
         INSERT INTO perennial.perennial_workflow_run_inbox ( \
             workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
             kind, outcome_kind, command, fact_kind, ending_task_policy \
         ) \
         SELECT d.waiter_run_id, pg_catalog.nextval('perennial.perennial_workflow_run_inbox_seq'::regclass), d.target_id, \
                NULL, NULL, 5::smallint, NULL, NULL, d.fact_kind, NULL \
         FROM delivered d \
     ) \
     SELECT waiter_run_id, waiter_retention_class_id, count(*) AS items \
     FROM delivered \
     GROUP BY waiter_run_id, waiter_retention_class_id \
     ORDER BY waiter_run_id"
    ),
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

/// Deletes the notices `$1`, `$2`, `$3` whose fact has no waiter row in the
/// snapshot of the statement.
static DELETE_SPENT_NOTICES: TypedStatement = TypedStatement::new(
    "change_waiters_delete_spent_notices",
    concat!(
        "DELETE FROM perennial.perennial_run_change_notices n \
     USING unnest($1::uuid[], $2::smallint[], $3::integer[]) \
           AS t(target_id, fact_kind, value_name_id) \
     WHERE ",
        has_the_fact_of!("n", "t"),
        " \
       AND NOT EXISTS (SELECT 1 FROM perennial.perennial_run_change_waiters w \
                       WHERE ",
        has_the_fact_of!("w", "n"),
        ") \
     RETURNING n.target_id, n.fact_kind, n.value_name_id"
    ),
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
    ],
);

/// Inserts each notice of `$1`, `$2`, `$3` whose fact has a waiter row: the
/// notices that this transaction deleted, for a waiter that registered since
/// the snapshot of [`DELETE_SPENT_NOTICES`]. A change after that registration
/// can have found the notice still live, and then its writer added none. A
/// writer that comes after the delete waits for this transaction and inserts
/// its own notice.
static KEEP_NOTICES_OF_NEW_WAITERS: TypedStatement = TypedStatement::new(
    "change_waiters_keep_notices_of_new_waiters",
    "INSERT INTO perennial.perennial_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT t.target_id, perennial.perennial_now(), t.value_name_id, w.target_kind, t.fact_kind \
     FROM unnest($1::uuid[], $2::smallint[], $3::integer[]) \
          AS t(target_id, fact_kind, value_name_id) \
     CROSS JOIN LATERAL ( \
         SELECT c.target_kind FROM perennial.perennial_run_change_waiters c \
         WHERE c.target_id = t.target_id AND c.fact_kind = t.fact_kind \
           AND c.value_name_id = t.value_name_id \
         LIMIT 1 \
     ) AS w \
     ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
    ],
);

/// What one pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChangeWaiterPassReport {
    /// The notices that the pass took.
    pub notices_read: usize,
    /// The waiter rows that the pass deleted, each with one inbox item.
    pub waiters_woken: usize,
    /// The taken notices with no waiter left, which the pass deleted.
    pub notices_deleted: usize,
}

impl ChangeWaiterPassReport {
    /// Whether a pass that follows at once can find work: this pass changed a
    /// row, and it ended at a bound or left a notice for its waiters. A pass
    /// that changed nothing never asks, so a loop over passes ends. Pure.
    pub const fn asks_for_another_pass(&self) -> bool {
        let changed = self.waiters_woken > 0 || self.notices_deleted > 0;
        let notice_bound_reached = self.notices_read >= CHANGE_NOTICE_BATCH;
        let notice_left = self.notices_deleted < self.notices_read;
        changed && (notice_bound_reached || notice_left)
    }
}

/// Facts of target runs, one array for each key column of the waiter rows and
/// the notices.
#[derive(Default)]
struct FactKeys {
    target_ids: Vec<Uuid>,
    fact_kinds: Vec<i16>,
    value_name_ids: Vec<i32>,
}

impl FactKeys {
    /// The facts of `rows`, rows of `statement` with the columns `target_id`,
    /// `fact_kind` and `value_name_id`. Pure.
    ///
    /// Errors: a column that does not decode.
    fn of_rows(rows: &[Row], statement: &TypedStatement) -> Result<Self, RowDecodeError> {
        let mut keys = Self::default();
        for row in rows {
            keys.target_ids.push(column(row, statement, "target_id")?);
            keys.fact_kinds.push(column(row, statement, "fact_kind")?);
            keys.value_name_ids
                .push(column(row, statement, "value_name_id")?);
        }
        Ok(keys)
    }

    fn len(&self) -> usize {
        self.target_ids.len()
    }

    /// `statement` with the facts as its first three parameters.
    fn bind_to<'a>(&'a self, statement: &'a TypedStatement) -> ParameterBinder<'a> {
        statement
            .bind()
            .value(&self.target_ids)
            .value(&self.fact_kinds)
            .value(&self.value_name_ids)
    }
}

/// Runs one bounded change-waiter pass in one transaction: at most
/// `CHANGE_NOTICE_BATCH` notices and at most `CHANGE_WAITER_BATCH` waiter rows
/// of them. Several passes run at the same time: each takes notices that no
/// other pass holds.
///
/// Locks, in this order: the taken notices; S(W) of every waiter in ascending
/// key; the waiter rows; the wake-up entries in ascending run id; the deleted
/// notices last, because a writer of the same notice waits for that delete
/// while it holds the lock of the target. A crash before the commit leaves the
/// notices and the waiter rows: the next pass repeats, and an item is never
/// written twice (the row delete and the item commit together).
///
/// Errors: a failed statement, or a waiter whose wake-up has no route; the
/// pass wrote nothing.
pub async fn run_change_waiter_pass(
    pool: &CorePool,
    log: StatementLog,
) -> Result<ChangeWaiterPassReport, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &TAKE_OLDEST_NOTICES, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let notice_limit = i64::try_from(CHANGE_NOTICE_BATCH).unwrap_or(i64::MAX);
    let take = TAKE_OLDEST_NOTICES.bind().value(&notice_limit).finish();
    let taken = query_in(&mut tx, log, &take, deadline).await?;
    if taken.is_empty() {
        crate::broker::core_rows::roll_back(tx, deadline).await?;
        return Ok(ChangeWaiterPassReport::default());
    }
    let notices = FactKeys::of_rows(&taken, &TAKE_OLDEST_NOTICES)?;
    let waiters_woken = deliver_notices(&mut tx, log, &notices, deadline).await?;
    let notices_deleted = delete_spent_notices(&mut tx, log, &notices, deadline).await?;
    tx.commit(deadline).await?;
    Ok(ChangeWaiterPassReport {
        notices_read: notices.len(),
        waiters_woken,
        notices_deleted,
    })
}

/// Deletes at most `CHANGE_WAITER_BATCH` waiter rows of `notices` under the
/// lock S of each waiter, writes the inbox item of each, and wakes each waiter
/// once, in ascending run id. Returns the count of deleted rows.
///
/// Errors: as [`run_change_waiter_pass`].
async fn deliver_notices(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    notices: &FactKeys,
    deadline: WorkDeadline,
) -> Result<usize, BrokerError> {
    let waiter_limit = i64::try_from(CHANGE_WAITER_BATCH).unwrap_or(i64::MAX);
    let read = notices
        .bind_to(&WAITERS_OF_NOTICES)
        .value(&waiter_limit)
        .finish();
    let rows = query_in(tx, log, &read, deadline).await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let facts = FactKeys::of_rows(&rows, &WAITERS_OF_NOTICES)?;
    let mut waiter_ids: Vec<Uuid> = Vec::with_capacity(rows.len());
    for row in &rows {
        waiter_ids.push(column(row, &WAITERS_OF_NOTICES, "waiter_run_id")?);
    }
    let locks: Vec<(Uuid, RunLockMode)> = waiter_ids
        .iter()
        .map(|waiter| (*waiter, RunLockMode::Shared))
        .collect();
    lock_runs_in_key_order_in(tx, log, &locks, deadline).await?;

    let deliver = facts.bind_to(&DELIVER_CHANGES).value(&waiter_ids).finish();
    let mut woken = 0_usize;
    for row in &query_in(tx, log, &deliver, deadline).await? {
        let waiter = WorkflowRunLocation {
            workflow_run_id: column(row, &DELIVER_CHANGES, "waiter_run_id")?,
            retention_class_id: column(row, &DELIVER_CHANGES, "waiter_retention_class_id")?,
        };
        wake_waiter(tx, log, waiter, deadline).await?;
        let items: i64 = column(row, &DELIVER_CHANGES, "items")?;
        woken = woken.saturating_add(usize::try_from(items).unwrap_or(usize::MAX));
    }
    Ok(woken)
}

/// Deletes the notices of `notices` whose fact has no waiter row left, and
/// inserts again the notice of a waiter that registered meanwhile
/// ([`KEEP_NOTICES_OF_NEW_WAITERS`]). Returns the count of notices that are
/// gone.
///
/// Errors: a failed statement.
async fn delete_spent_notices(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    notices: &FactKeys,
    deadline: WorkDeadline,
) -> Result<usize, BrokerError> {
    let spent = notices.bind_to(&DELETE_SPENT_NOTICES).finish();
    let rows = query_in(tx, log, &spent, deadline).await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let deleted = FactKeys::of_rows(&rows, &DELETE_SPENT_NOTICES)?;
    let keep = deleted.bind_to(&KEEP_NOTICES_OF_NEW_WAITERS).finish();
    let kept = crate::broker::core_rows::execute_in(tx, log, &keep, deadline).await?;
    let kept = usize::try_from(kept).unwrap_or(usize::MAX);
    Ok(deleted.len().saturating_sub(kept))
}

async fn wake_waiter(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    waiter: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, waiter, deadline).await? else {
        return Ok(());
    };
    let facts =
        read_target_run_facts_in(tx, log, &leaves, waiter, RunRowLock::NoRowLock, deadline).await?;
    if let Some(facts) = facts {
        let _wake = arm_run_wake_in_tx(tx, log, waiter, &facts, deadline).await?;
    }
    Ok(())
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement,
        column: name,
        cause,
    })
}

fn shape(statement: &'static str, reason: String) -> RowDecodeError {
    RowDecodeError::Shape { statement, reason }
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::workflow_engine::args_merge::{
        encode_end_join_not_met_envelope, encode_step_error_envelope, EndJoinNotMetDetail,
    };
    use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;

    fn no_causes() -> EndedCauses {
        EndedCauses {
            cancel_cause: None,
            deadline_cause: None,
            failure: None,
        }
    }

    fn a_failure() -> EndedCauses {
        EndedCauses {
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(EndFailure {
                code: "MY_ERROR".to_owned(),
                message: FailureMessage::NotGiven,
            }),
        }
    }

    fn row(
        state: WorkflowRunState,
        state_change_seq: i32,
        published: Option<PublishedFact>,
    ) -> WorkflowFactRow {
        WorkflowFactRow {
            state,
            state_change_seq,
            root: Uuid::nil(),
            ended_at: is_ended(state)
                .then(|| DateTime::<Utc>::from_timestamp_micros(1_000_000).expect("valid ts")),
            result: None,
            published,
        }
    }

    fn publish(step_seq: i32, publish_count: i32) -> PublishedFact {
        PublishedFact {
            step_seq,
            publish_count,
            stored: PublishedFactValue::Stored {
                value: b"v".to_vec(),
                role: CodecRole::PublishedValue,
            },
        }
    }

    #[test]
    fn a_state_wait_answers_at_once_from_not_seen_yet_and_waits_while_the_count_is_the_seen_one() {
        assert!(state_wait_changed(1, SeenToken::NotSeenYet));
        let token = SeenToken::StateChangeSeq(1);
        assert!(!state_wait_changed(1, token));
        assert!(state_wait_changed(2, token));
    }

    #[test]
    fn a_state_wait_answers_a_change_and_its_undo_that_the_state_alone_would_miss() {
        assert!(state_wait_changed(3, SeenToken::StateChangeSeq(1)));
    }

    #[test]
    fn a_published_value_wait_answers_only_for_a_publish_count_past_its_token() {
        let fact = WorkflowRunFact::PublishedValue { value_name_id: 4 };
        let published = row(WorkflowRunState::Active, 1, Some(publish(7, 2)));
        assert!(matches!(
            compare_workflow_fact(&published, fact, SeenToken::NotSeenYet, no_causes())
                .expect("compare"),
            MemberFactRead::Changed(StoredObservedFact::WorkflowPublished {
                step_seq: 7,
                publish_count: 2,
                value_name_id: 4,
                ..
            })
        ));
        assert_eq!(
            compare_workflow_fact(&published, fact, SeenToken::PublishCount(2), no_causes())
                .expect("compare"),
            MemberFactRead::Unchanged(SeenToken::PublishCount(2))
        );
        let none = row(WorkflowRunState::Active, 1, None);
        assert_eq!(
            compare_workflow_fact(&none, fact, SeenToken::NotSeenYet, no_causes())
                .expect("compare"),
            MemberFactRead::Unchanged(SeenToken::PublishCount(0))
        );
    }

    #[test]
    fn the_publish_of_a_graph_node_at_step_one_answers_a_wait_with_nothing_seen() {
        let fact = WorkflowRunFact::PublishedValue { value_name_id: 4 };
        let published = row(WorkflowRunState::Active, 1, Some(publish(1, 1)));
        assert!(matches!(
            compare_workflow_fact(&published, fact, SeenToken::NotSeenYet, no_causes())
                .expect("compare"),
            MemberFactRead::Changed(StoredObservedFact::WorkflowPublished { step_seq: 1, .. })
        ));
    }

    #[test]
    fn an_end_wait_answers_only_for_an_ended_run() {
        let ending = row(WorkflowRunState::Ending, 2, None);
        assert_eq!(
            compare_workflow_fact(
                &ending,
                WorkflowRunFact::End,
                SeenToken::NotSeenYet,
                no_causes()
            )
            .expect("compare"),
            MemberFactRead::Unchanged(SeenToken::NotSeenYet)
        );
        let failed = row(WorkflowRunState::Failed, 3, None);
        assert!(matches!(
            compare_workflow_fact(
                &failed,
                WorkflowRunFact::End,
                SeenToken::NotSeenYet,
                a_failure()
            )
            .expect("compare"),
            MemberFactRead::Changed(StoredObservedFact::WorkflowEnded {
                state: WorkflowRunState::Failed,
                ..
            })
        ));
        assert!(
            compare_workflow_fact(
                &failed,
                WorkflowRunFact::End,
                SeenToken::NotSeenYet,
                no_causes()
            )
            .is_err(),
            "a failed workflow run without its failure is a shape failure"
        );
    }

    /// The stored result in the end fact of a FAILED run whose result column holds `column`.
    fn stored_result_of_failed_end(
        column: Option<Vec<u8>>,
        code: &str,
        message: FailureMessage,
    ) -> Option<Vec<u8>> {
        let mut failed = row(WorkflowRunState::Failed, 3, None);
        failed.result = column;
        let causes = EndedCauses {
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(EndFailure {
                code: code.to_owned(),
                message,
            }),
        };
        let read =
            compare_workflow_fact(&failed, WorkflowRunFact::End, SeenToken::NotSeenYet, causes)
                .expect("compare");
        let MemberFactRead::Changed(StoredObservedFact::WorkflowEnded { stored_result, .. }) =
            &read
        else {
            panic!("a failed run gives no end fact: {read:?}");
        };
        stored_result.clone()
    }

    #[test]
    fn the_end_of_a_run_that_failed_with_a_declared_error_gives_its_data_and_not_the_envelope() {
        let data = b"\x00{\"why\":\"no funds\"}".to_vec();
        let column = encode_step_error_envelope("MY_ERROR", Some("declined"), Some(&data));
        let given = stored_result_of_failed_end(
            Some(column),
            "MY_ERROR",
            FailureMessage::Given("declined".to_owned()),
        );
        assert_eq!(given, Some(data));
    }

    #[test]
    fn the_end_of_a_graph_whose_end_join_cannot_hold_gives_the_open_nodes_and_their_total() {
        let detail = EndJoinNotMetDetail::bounded(
            vec!["pay".to_owned(), "ship".to_owned()],
            Some("DECLINED".to_owned()),
            None,
        );
        let given = stored_result_of_failed_end(
            Some(encode_end_join_not_met_envelope(&detail)),
            WorkflowFailureCause::EndJoinNotMet.as_str(),
            FailureMessage::NotGiven,
        )
        .expect("the detail of the end join");
        let (header, json) = given.split_first().expect("a codec header");
        assert_eq!(*header, CODEC_HEADER_PLAIN);
        let read: EndJoinNotMetDetail = serde_json::from_slice(json).expect("the detail");
        assert_eq!(read, detail);
        assert_eq!(read.total_not_completed, 2);
    }

    #[test]
    fn the_end_of_a_run_that_an_operator_failed_gives_no_stored_result() {
        let given = stored_result_of_failed_end(
            None,
            WorkflowFailureCause::FailedByOperator.as_str(),
            FailureMessage::Given("the order is broken".to_owned()),
        );
        assert_eq!(given, None);
    }

    #[test]
    fn the_end_of_a_failed_run_whose_error_envelope_does_not_read_is_a_shape_failure() {
        let mut failed = row(WorkflowRunState::Failed, 3, None);
        failed.result = Some(b"\x00{}".to_vec());
        assert!(compare_workflow_fact(
            &failed,
            WorkflowRunFact::End,
            SeenToken::NotSeenYet,
            a_failure()
        )
        .is_err());
    }
}

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use crate::test_support::queue_plans::{assert_linear_in_the_batch, BatchStatement};

    #[tokio::test]
    async fn the_statements_of_a_batch_of_waiters_are_linear() {
        assert_linear_in_the_batch(
            "",
            &[
                "perennial_run_change_waiters",
                "perennial_run_change_notices",
            ],
            &[
                BatchStatement {
                    name: REGISTER_WAITERS.name(),
                    sql: REGISTER_WAITERS.sql(),
                    members: &["t"],
                },
                BatchStatement {
                    name: WAITERS_OF_NOTICES.name(),
                    sql: WAITERS_OF_NOTICES.sql(),
                    members: &["n"],
                },
                BatchStatement {
                    name: DELIVER_CHANGES.name(),
                    sql: DELIVER_CHANGES.sql(),
                    members: &["t", "d", "delivered"],
                },
                BatchStatement {
                    name: DELETE_SPENT_NOTICES.name(),
                    sql: DELETE_SPENT_NOTICES.sql(),
                    members: &["t"],
                },
                BatchStatement {
                    name: KEEP_NOTICES_OF_NEW_WAITERS.name(),
                    sql: KEEP_NOTICES_OF_NEW_WAITERS.sql(),
                    members: &["t"],
                },
            ],
        )
        .await;
    }
}
