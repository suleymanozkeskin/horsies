//! The facts of a run that refused a signal.
//!
//! Two refusals name a fact that the refusal itself does not carry: a signal
//! to an ended run names how and when the run ended, and a signal to a run of
//! another definition names the workflow that the run belongs to. The live
//! path and the stored answer of a held signal read them here, once.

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

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, IsolationLevel, ParameterType, TypedStatement};
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};
use perennial_core_store::broker::core_rows::{
    checkout_batch, first_row, query_unnamed_in, roll_back, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::DeferredRunEntry;
use perennial_core_store::broker::workflow_reads::{
    absence_without_leaf_on, locate_workflow_run, WorkflowAbsenceReason, WorkflowReadOutcome,
    WorkflowRunLocation,
};
use perennial_core_store::workflow_engine::signals::workflow_run_leaves_in;

static READ_REFUSED_RUN_CHECKOUT: TypedStatement =
    TypedStatement::new("signal_read_refused_run_checkout", "SELECT 1", &[]);

/// What the refused run says about itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedRunFacts {
    /// The name of the workflow that the run belongs to.
    pub workflow_name: String,
    /// The state of the run when it was read.
    pub state: WorkflowRunState,
    /// When the run ended (`None`: it has not ended).
    pub ended_at: Option<DateTime<Utc>>,
}

impl RefusedRunFacts {
    /// How and when the run ended (`None`: it has not ended). Pure.
    pub fn run_end(&self) -> Option<(RunEndKind, DateTime<Utc>)> {
        Some((self.state.end_kind()?, self.ended_at?))
    }
}

/// Why the facts of the refused run were not read.
#[derive(Debug, thiserror::Error)]
pub enum RefusedRunReadError {
    /// The read statement failed.
    #[error(transparent)]
    Broker(#[from] BrokerError),
    /// The run row is gone: its leaf was dropped between the refusal and the read.
    #[error("workflow run {workflow_run_id} is gone since the refusal")]
    RunGone {
        workflow_run_id: Uuid,
        reason: WorkflowAbsenceReason,
    },
    /// The state column holds a number that is no workflow run state.
    #[error("workflow run {workflow_run_id} stores the unknown state {state}")]
    StateUnknown { workflow_run_id: Uuid, state: i16 },
}

impl From<RowDecodeError> for RefusedRunReadError {
    fn from(error: RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(error))
    }
}

/// The location of the refused run `workflow_run_id`, for the entry `receiving`
/// of the held call that the run refused. An entry in a class names the
/// class of the run. A target that the call did not find has no class: the run
/// is located by its id.
///
/// Reads only. Errors: [`RefusedRunReadError::RunGone`] for a run that no class
/// holds any more; [`RefusedRunReadError::Broker`] for a failed read.
pub(crate) async fn location_of_refused_run(
    pool: &CorePool,
    log: StatementLog,
    receiving: &DeferredRunEntry,
    workflow_run_id: Uuid,
) -> Result<WorkflowRunLocation, RefusedRunReadError> {
    match receiving {
        DeferredRunEntry::InClass {
            retention_class_id, ..
        } => Ok(WorkflowRunLocation {
            workflow_run_id,
            retention_class_id: *retention_class_id,
        }),
        DeferredRunEntry::NotYetFound { .. } => {
            match locate_workflow_run(pool, log, workflow_run_id)
                .await
                .map_err(|error| RefusedRunReadError::Broker(error.into_broker()))?
            {
                WorkflowReadOutcome::Found(location) => Ok(location),
                WorkflowReadOutcome::Absent(reason) => Err(RefusedRunReadError::RunGone {
                    workflow_run_id,
                    reason,
                }),
            }
        }
    }
}

/// Reads the workflow name, the state and the end time of the run at `location`,
/// in one short read-only transaction.
///
/// Writes nothing. Errors: [`RefusedRunReadError`].
pub(crate) async fn read_refused_run_facts(
    pool: &CorePool,
    log: StatementLog,
    location: WorkflowRunLocation,
) -> Result<RefusedRunFacts, RefusedRunReadError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_REFUSED_RUN_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let leaves = workflow_run_leaves_in(&mut tx, log, location, deadline).await?;
    let Some(leaves) = leaves else {
        roll_back(tx, deadline).await?;
        let run = (location.workflow_run_id, location.retention_class_id);
        let reason = absence_without_leaf_on(&mut conn, log, run, deadline).await?;
        return Err(RefusedRunReadError::RunGone {
            workflow_run_id: location.workflow_run_id,
            reason: reason.into(),
        });
    };
    let sql = format!(
        "SELECT wf.name AS workflow_name, w.state, w.ended_at \
         FROM perennial.{} w \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE w.id = $1 AND w.retention_class_id = $2",
        leaves.run
    );
    let rows = query_unnamed_in(
        &mut tx,
        log,
        "signal_read_refused_run",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    roll_back(tx, deadline).await?;
    let Some(row) = first_row(rows) else {
        // Its leaf is there, and only a purge by retention deletes a row of it.
        return Err(RefusedRunReadError::RunGone {
            workflow_run_id: location.workflow_run_id,
            reason: WorkflowAbsenceReason::RunDroppedByRetention,
        });
    };
    let column_error = |column: &'static str| {
        move |cause| RowDecodeError::Column {
            statement: "signal_read_refused_run",
            column,
            cause,
        }
    };
    let workflow_name: String = row
        .try_get("workflow_name")
        .map_err(column_error("workflow_name"))?;
    let state_code: i16 = row.try_get("state").map_err(column_error("state"))?;
    let state =
        WorkflowRunState::from_db_code(state_code).ok_or(RefusedRunReadError::StateUnknown {
            workflow_run_id: location.workflow_run_id,
            state: state_code,
        })?;
    let ended_at: Option<DateTime<Utc>> =
        row.try_get("ended_at").map_err(column_error("ended_at"))?;
    Ok(RefusedRunFacts {
        workflow_name,
        state,
        ended_at,
    })
}
