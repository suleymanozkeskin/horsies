//! The facts of a workflow run that ends through an ending: the state it ends
//! in and the task policy of its ending. The graph engine and the durable
//! engine read them from the run row and from the inbox commands that end a
//! run; both readers take them here, so a missing fact is a defect that names
//! the run and the column, never a default end or a default policy. The
//! answer of `perennial_enter_workflow_ending` is read here too
//! ([`EnterEndingAnswer`]), for every caller of the function, and so is the
//! state of a run under its row lock ([`lock_run_state_in`]), for a writer that
//! acts only on a run in one state.

#![deny(clippy::wildcard_enum_match_arm)]

use tokio_postgres::Row;
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, one_row, query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};

/// The facts of a run in ending (state 4 `Ending`) or quarantined while
/// ending (state 5): the end state that the ending writes and the task policy
/// of the ending. The CHECKs `perennial_workflow_runs_intended_end_by_state`
/// and `perennial_workflow_runs_ending_shape` make both columns present, with
/// these values, in these two states. Only [`EndingFacts::of_run`] makes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EndingFacts {
    /// One of `Completed`, `Failed`, `Cancelled`, `Expired`.
    intended_end: WorkflowRunState,
    task_policy: EndingTaskPolicy,
}

impl EndingFacts {
    /// The ending facts of run `workflow_run_id` in `state`, from its
    /// `intended_end` and `ending_task_policy` columns as `statement` read
    /// them (or as the engine changed them in memory with the state). Pure.
    ///
    /// Errors: [`RowDecodeError::Shape`] naming `statement`, the run and the
    /// state when the state is not 4 or 5, when a column is missing, or when
    /// a column holds a code outside its CHECK. Each is a defect of a writer
    /// (the CHECKs refuse such a row), never a run that may end by default.
    pub(crate) fn of_run(
        statement: &'static str,
        workflow_run_id: Uuid,
        state: i16,
        intended_end: Option<i16>,
        ending_task_policy: Option<i16>,
    ) -> Result<Self, RowDecodeError> {
        let shape = |reason: String| RowDecodeError::Shape { statement, reason };
        match WorkflowRunState::from_db_code(state) {
            Some(WorkflowRunState::Ending | WorkflowRunState::QuarantinedWhileEnding) => {}
            Some(
                WorkflowRunState::Active
                | WorkflowRunState::Paused
                | WorkflowRunState::Quarantined
                | WorkflowRunState::QuarantinedWhilePaused
                | WorkflowRunState::Completed
                | WorkflowRunState::Failed
                | WorkflowRunState::Cancelled
                | WorkflowRunState::Expired,
            )
            | None => {
                return Err(shape(format!(
                    "workflow run {workflow_run_id} is in state {state}, not in ending (4 or 5): \
                     it has no ending facts"
                )))
            }
        }
        let Some(end_code) = intended_end else {
            return Err(shape(format!(
                "workflow run {workflow_run_id} in state {state} has no intended_end \
                 (CHECK perennial_workflow_runs_intended_end_by_state)"
            )));
        };
        let intended_end = match WorkflowRunState::from_db_code(end_code) {
            Some(
                end @ (WorkflowRunState::Completed
                | WorkflowRunState::Failed
                | WorkflowRunState::Cancelled
                | WorkflowRunState::Expired),
            ) => end,
            Some(
                WorkflowRunState::Active
                | WorkflowRunState::Paused
                | WorkflowRunState::Quarantined
                | WorkflowRunState::Ending
                | WorkflowRunState::QuarantinedWhileEnding
                | WorkflowRunState::QuarantinedWhilePaused,
            )
            | None => {
                return Err(shape(format!(
                    "workflow run {workflow_run_id} in state {state} has intended_end {end_code}, \
                     which is no end state (7 to 10)"
                )))
            }
        };
        let Some(policy_code) = ending_task_policy else {
            return Err(shape(format!(
                "workflow run {workflow_run_id} in state {state} has no ending_task_policy \
                 (CHECK perennial_workflow_runs_ending_shape)"
            )));
        };
        let Some(task_policy) = EndingTaskPolicy::from_db_code(policy_code) else {
            return Err(shape(format!(
                "workflow run {workflow_run_id} in state {state} has ending_task_policy \
                 {policy_code}, which is no task policy (1 or 2)"
            )));
        };
        Ok(Self {
            intended_end,
            task_policy,
        })
    }

    /// The end state that the ending writes: `Completed`, `Failed`,
    /// `Cancelled` or `Expired`. Pure.
    pub(crate) const fn intended_end(self) -> WorkflowRunState {
        self.intended_end
    }

    /// The task policy of the ending. Pure.
    pub(crate) const fn task_policy(self) -> EndingTaskPolicy {
        self.task_policy
    }
}

/// The task policy of the inbox command `inbox_seq` of run
/// `workflow_run_id` that ends the run (command 3 cancel or 5 fail), as
/// `statement` read it. The CHECK `perennial_workflow_run_inbox_policy_by_command`
/// makes it present for these two commands. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming `statement`, the run and the item
/// when the policy is missing or outside 1 and 2: a defect of the writer of
/// the item, never a policy by default.
pub(crate) fn ending_command_policy(
    statement: &'static str,
    workflow_run_id: Uuid,
    inbox_seq: i64,
    ending_task_policy: Option<i16>,
) -> Result<EndingTaskPolicy, RowDecodeError> {
    let shape = |reason: String| RowDecodeError::Shape { statement, reason };
    let Some(code) = ending_task_policy else {
        return Err(shape(format!(
            "inbox item {inbox_seq} of workflow run {workflow_run_id} ends the run and has no \
             ending_task_policy (CHECK perennial_workflow_run_inbox_policy_by_command)"
        )));
    };
    EndingTaskPolicy::from_db_code(code).ok_or_else(|| {
        shape(format!(
            "inbox item {inbox_seq} of workflow run {workflow_run_id} has ending_task_policy \
             {code}, which is no task policy (1 or 2)"
        ))
    })
}

/// The statement of [`lock_run_state_in`]: its text names the run leaf.
const LOCK_RUN_STATE: &str = "run_ending_lock_run_state";

/// The state of a run under its row lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockedRunState {
    /// The run has no row.
    NoRow,
    InState(WorkflowRunState),
}

/// Locks the row of `run` in its leaf `run_leaf` `FOR UPDATE` and reads its
/// state: no other transaction changes the state until `tx` ends. The row lock
/// comes before every advisory lock of `tx`. Writes nothing.
///
/// Errors: [`BrokerError`] for a statement that failed or a state outside the
/// CHECK of the column.
pub(crate) async fn lock_run_state_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<LockedRunState, BrokerError> {
    let sql = format!(
        "SELECT state FROM perennial.{run_leaf} \
         WHERE id = $1 AND retention_class_id = $2 \
         FOR UPDATE"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        LOCK_RUN_STATE,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = rows.first() else {
        return Ok(LockedRunState::NoRow);
    };
    let code: i16 = row
        .try_get("state")
        .map_err(|cause| RowDecodeError::Column {
            statement: LOCK_RUN_STATE,
            column: "state",
            cause,
        })?;
    match WorkflowRunState::from_db_code(code) {
        Some(state) => Ok(LockedRunState::InState(state)),
        None => Err(RowDecodeError::Shape {
            statement: LOCK_RUN_STATE,
            reason: format!(
                "workflow run {} has the state {code}, outside its CHECK",
                run.workflow_run_id
            ),
        }
        .into()),
    }
}

/// The answer of `perennial_enter_workflow_ending` (`core/baseline/0005_workflow_functions.sql`)
/// for one run. The function locks the run row and answers by its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EnterEndingAnswer {
    /// `ENDING`: the run was not ending and not ended; it entered its ending
    /// with the call's end, task policy, cause and result.
    Entered,
    /// `POLICY_WIDENED`: the run was ending with the policy `WaitingOrClaimedOnly`
    /// and the call named `IncludeRunning`; the policy is widened, the end of the
    /// ending stays.
    PolicyWidened,
    /// `ALREADY_ENDING`: the run was ending; nothing changed.
    AlreadyEnding,
    /// `ALREADY_ENDED`: the run had ended; nothing changed.
    AlreadyEnded,
    /// `RUN_ABSENT`: the run has no row; nothing changed.
    RunAbsent,
}

impl EnterEndingAnswer {
    /// The answer of the status text `status` that `statement` returned for
    /// run `workflow_run_id`. Pure.
    ///
    /// Errors: [`BrokerError::TerminalizationContract`] naming the statement,
    /// the run and the text, for a text that the function never answers.
    pub(crate) fn of_status(
        statement: &'static str,
        workflow_run_id: Uuid,
        status: &str,
    ) -> Result<Self, BrokerError> {
        match status {
            "ENDING" => Ok(Self::Entered),
            "POLICY_WIDENED" => Ok(Self::PolicyWidened),
            "ALREADY_ENDING" => Ok(Self::AlreadyEnding),
            "ALREADY_ENDED" => Ok(Self::AlreadyEnded),
            "RUN_ABSENT" => Ok(Self::RunAbsent),
            other => Err(BrokerError::TerminalizationContract(
                ContractBreach::impossible(
                    enter_ending_of(statement, workflow_run_id),
                    format!("it answered {other:?}, which is no answer of the function"),
                ),
            )),
        }
    }

    /// The answer in the rows of `statement` (one row, column `status`) for
    /// run `workflow_run_id`. Pure.
    ///
    /// Errors: [`BrokerError::RowDecode`] for no row or an unreadable column;
    /// as [`EnterEndingAnswer::of_status`].
    pub(crate) fn of_rows(
        rows: Vec<Row>,
        statement: &TypedStatement,
        workflow_run_id: Uuid,
    ) -> Result<Self, BrokerError> {
        let row = one_row(rows, statement)?;
        let status: String = column(&row, statement, "status")?;
        Self::of_status(statement.name(), workflow_run_id, &status)
    }

    /// Checks the answer of a call whose caller holds the run row locked in
    /// the same transaction: the locked row decides the answer, so the call
    /// must answer `expected`. Pure.
    ///
    /// Errors: [`BrokerError::TerminalizationContract`] naming the statement,
    /// the run and both answers: the caller's copy of the run row and the
    /// stored row disagree, a defect of the caller.
    pub(crate) fn require(
        self,
        expected: Self,
        statement: &'static str,
        workflow_run_id: Uuid,
    ) -> Result<(), BrokerError> {
        match self == expected {
            true => Ok(()),
            false => Err(BrokerError::TerminalizationContract(
                ContractBreach::impossible(
                    enter_ending_of(statement, workflow_run_id),
                    format!(
                        "it answered {self:?}, and the caller read the locked row as one that \
                         answers {expected:?}"
                    ),
                ),
            )),
        }
    }
}

/// The subject of a breach of the call `statement` that moves the workflow run
/// `workflow_run_id` into its ending. Pure.
fn enter_ending_of(statement: &'static str, workflow_run_id: Uuid) -> String {
    format!("perennial_enter_workflow_ending of workflow run {workflow_run_id} in {statement}")
}

#[cfg(test)]
#[path = "run_ending_tests.rs"]
mod tests;
