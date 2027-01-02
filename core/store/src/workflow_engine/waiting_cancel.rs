//! The cancel of a parent run that waits in the inbox of its child, and the move
//! of a run to its ending by it when no wake-up of the run can apply it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, one_row, query_in, query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use crate::workflow_engine::run_ending::{lock_run_state_in, EnterEndingAnswer, LockedRunState};
use crate::workflow_engine::signals::target_run::workflow_run_leaves_in;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    FromSql, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState, WorkflowStateChangeCause};
use perennial_core_model::compiled_once::compiled_once;

/// The widest policy of the cancels (command 3) that wait in the inbox of a
/// run; NULL when none waits.
static READ_WAITING_CANCEL: TypedStatement = TypedStatement::new(
    "child_cascade_read_waiting_cancel",
    "SELECT max(ending_task_policy) AS waiting_cancel_policy \
     FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND kind = 4 \
       AND command = 3",
    &[ParameterType::Uuid],
);

static ENTER_ENDING: TypedStatement = TypedStatement::new(
    "child_cascade_enter_ending",
    "SELECT perennial.perennial_enter_workflow_ending($1, $2, $3, $4, $5, \
         p_run_locked_at => $6) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Timestamptz,
    ],
);

const WAKE_RUNS: &str = "child_cascade_wake_runs";

/// The cancel of its parent that waits in the inbox of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitingCancel {
    NoCancel,
    /// The widest task policy of the cancels that wait.
    Cancel(EndingTaskPolicy),
}

impl WaitingCancel {
    /// The cancel in the column `waiting_cancel_policy` that `statement` read
    /// for `run`. Pure.
    ///
    /// Errors: a policy outside its CHECK.
    pub fn of_column(
        statement: &'static str,
        run: Uuid,
        policy: Option<i16>,
    ) -> Result<Self, RowDecodeError> {
        let Some(code) = policy else {
            return Ok(Self::NoCancel);
        };
        match EndingTaskPolicy::from_db_code(code) {
            Some(policy) => Ok(Self::Cancel(policy)),
            None => Err(RowDecodeError::Shape {
                statement,
                reason: format!(
                    "a cancel in the inbox of run {run} has the ending_task_policy {code}, \
                     outside 1 and 2"
                ),
            }),
        }
    }

    /// Whether a cancel with `policy` adds nothing to this one. Pure.
    pub const fn covers(self, policy: EndingTaskPolicy) -> bool {
        match self {
            Self::NoCancel => false,
            Self::Cancel(waiting) => policy_covers(waiting, policy),
        }
    }
}

/// Whether an ending with the task policy `stored` stops every step that an
/// ending with `asked` stops. Pure.
pub const fn policy_covers(stored: EndingTaskPolicy, asked: EndingTaskPolicy) -> bool {
    match (stored, asked) {
        (EndingTaskPolicy::IncludeRunning, _)
        | (EndingTaskPolicy::WaitingOrClaimedOnly, EndingTaskPolicy::WaitingOrClaimedOnly) => true,
        (EndingTaskPolicy::WaitingOrClaimedOnly, EndingTaskPolicy::IncludeRunning) => false,
    }
}

/// Makes a wake-up of each run of `runs` due at `now`, on the route of its
/// version and placement: the pending version of a run with a version move,
/// else its own version. The entries are armed in ascending run id.
///
/// Errors: a run whose version has no wake-up route.
#[compiled_once]
pub async fn wake_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (run_leaf, retention_class_id): (&str, i16),
    runs: &[Uuid],
    now: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "SELECT s.id, \
                perennial.perennial_arm_wake_up(s.id, s.retention_class_id, s.route_id, \
                    s.wake_up_priority, $3, s.run_limit_id, s.limit_key_digest) AS status \
         FROM ( \
             SELECT w.id, w.retention_class_id, r.route_id, \
                    coalesce(w.start_priority, v.wake_up_priority) AS wake_up_priority, \
                    w.run_limit_id, w.limit_key_digest \
             FROM perennial.{run_leaf} w \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = coalesce(w.pending_version_id, w.workflow_version_id) \
             JOIN perennial.perennial_claim_routes r \
               ON r.kind = 2 \
              AND r.workflow_version_id = v.workflow_version_id \
              AND r.queue_id = v.wake_up_queue_id \
              AND r.execution_mode = CASE WHEN w.wake_up_placement = 2 THEN 1::smallint \
                                          ELSE v.execution_mode END \
             WHERE w.id = ANY($1::uuid[]) AND w.retention_class_id = $2 \
             ORDER BY w.id \
         ) s"
    );
    let ids = runs.to_vec();
    let rows = query_unnamed_in(
        tx,
        log,
        WAKE_RUNS,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Timestamptz,
        ],
        &[&ids, &retention_class_id, &now],
        deadline,
    )
    .await?;
    let mut woken = BTreeSet::new();
    for row in &rows {
        let run: Uuid = leaf_column(row, WAKE_RUNS, "id")?;
        let _is_new = woken.insert(run);
    }
    match ids.iter().find(|run| !woken.contains(*run)) {
        None => Ok(()),
        Some(run) => Err(ContractBreach::fact_missing(
            format!("the workflow version of run {run}"),
            "wake-up route",
        )
        .into()),
    }
}

/// Moves `run` to its ending when a cancel of its parent waits in its inbox: the
/// run ends cancelled, with the widest task policy of those cancels, and its
/// wake-up is due now on the route of its own version.
///
/// The wake-up of an open run does the same when it applies its inbox. This is
/// for a run with no such wake-up: a quarantined run begins none, and a run with
/// a pending version move waits for a worker of that version. Without it, the
/// cancel waits for an operator or for a deployment, and the parent for the end
/// of its child.
///
/// An operator's cancel changes the state of the run itself, so a cancel that
/// waits in the inbox of a run that is active (state 1), paused (2),
/// quarantined (3) or quarantined while paused (6) is its parent's. In every
/// other state this writes nothing: the run ends already, and a run that is
/// quarantined while ending (5) waits for an operator.
///
/// Locks: the run row, then lock X of the run, then its in-flight rows. A
/// caller with other locks holds the first two already.
///
/// Errors: a statement that failed, or a run whose version has no wake-up
/// route.
#[compiled_once]
pub async fn enter_ending_by_waiting_cancel_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let run_id = run.workflow_run_id;
    let read = READ_WAITING_CANCEL.bind().value(&run_id).finish();
    let rows = query_in(tx, log, &read, deadline).await?;
    let row = one_row(rows, &READ_WAITING_CANCEL)?;
    let policy = column(&row, &READ_WAITING_CANCEL, "waiting_cancel_policy")?;
    let policy = match WaitingCancel::of_column(READ_WAITING_CANCEL.name(), run_id, policy)? {
        WaitingCancel::NoCancel => return Ok(()),
        WaitingCancel::Cancel(policy) => policy,
    };
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return Ok(());
    };
    match lock_run_state_in(tx, log, &leaves.run, run, deadline).await? {
        LockedRunState::InState(
            WorkflowRunState::Active
            | WorkflowRunState::Paused
            | WorkflowRunState::Quarantined
            | WorkflowRunState::QuarantinedWhilePaused,
        ) => {}
        LockedRunState::NoRow
        | LockedRunState::InState(
            WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired,
        ) => return Ok(()),
    }
    let (now, _limit) = read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let intended_end = WorkflowRunState::Cancelled.to_db_code();
    let task_policy = policy.to_db_code();
    let cause = WorkflowStateChangeCause::EndingByParentCancel.to_db_code();
    let enter = ENTER_ENDING
        .bind()
        .value(&run_id)
        .value(&run.retention_class_id)
        .value(&intended_end)
        .value(&task_policy)
        .value(&cause)
        .value(&now)
        .finish();
    let rows = query_in(tx, log, &enter, deadline).await?;
    EnterEndingAnswer::of_rows(rows, &ENTER_ENDING, run_id)?.require(
        EnterEndingAnswer::Entered,
        ENTER_ENDING.name(),
        run_id,
    )?;
    let leaf = (leaves.run.as_str(), run.retention_class_id);
    wake_runs_in(tx, log, leaf, &[run_id], now, deadline).await
}

/// Reads one column of a row of the leaf statement `statement`.
pub fn leaf_column<'row, T: FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement,
        column,
        cause,
    })
}
