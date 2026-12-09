//! The step-definitions check of a durable function run: the run starts a
//! step (a queued, inline or database task step, or a child workflow run) only
//! when the step's definition is registered and is in the `step_definitions`
//! of the run's version. The registration writes that list as the version's
//! wait edges of kind 1 (`horsies_workflow_version_waits`), once, when it
//! writes the version; so the edges are the list, and every worker reads the
//! same one.
//!
//! A step outside the list quarantines the run with `STEP_NOT_IN_DEFINITIONS`
//! before any step is written: the run waits for each step, so a step outside
//! the list is a wait edge that the run limit order never checked, and its
//! fix is a version that lists the definition. The check runs in the
//! transaction (or on the connection) that resolves the step's definition; a
//! replay reads its step and checks nothing again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::{column, one_row, query_in, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::catalog::QuarantineReason;
use crate::db::{ParameterType, PooledConnection, Row, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::durable::DurableBodyError;

/// `horsies_workflow_version_waits.edge_kind` of a `step_definitions` entry.
const EDGE_KIND_STEP: i16 = 1;

static STEP_LISTED: TypedStatement = TypedStatement::new(
    "durable_step_definition_listed",
    "SELECT EXISTS ( \
         SELECT 1 FROM horsies_workflow_version_waits e \
         WHERE e.workflow_version_id = $1 AND e.edge_kind = $2 AND e.target_kind = $3 \
           AND e.target_id = $4 \
     ) AS listed",
    &[
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
    ],
);

/// The registered definition of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepDefinition<'a> {
    /// A task step: its task name id and name.
    Task { task_name_id: i32, name: &'a str },
    /// A child workflow run: its workflow id and name.
    Workflow { workflow_id: i32, name: &'a str },
}

impl StepDefinition<'_> {
    /// `horsies_workflow_version_waits.target_kind` and `target_id`. Pure.
    const fn edge_target(self) -> (i16, i32) {
        match self {
            Self::Task { task_name_id, .. } => (1, task_name_id),
            Self::Workflow { workflow_id, .. } => (2, workflow_id),
        }
    }

    const fn kind_label(self) -> &'static str {
        match self {
            Self::Task { .. } => "task",
            Self::Workflow { .. } => "workflow",
        }
    }

    fn describe(self) -> String {
        match self {
            Self::Task { name, .. } | Self::Workflow { name, .. } => {
                format!("the {} {name:?}", self.kind_label())
            }
        }
    }
}

/// Checks a step's registered definition against the version's
/// `step_definitions`, inside the caller's transaction.
///
/// Errors: [`DurableBodyError::Quarantine`] with `STEP_NOT_IN_DEFINITIONS`
/// when the definition is not in the list (the detail names the step and the
/// definition); a failed statement.
pub(crate) async fn require_step_listed_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    step_seq: i32,
    definition: StepDefinition<'_>,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let (target_kind, target_id) = definition.edge_target();
    let statement = STEP_LISTED
        .bind()
        .value(&workflow_version_id)
        .value(&EDGE_KIND_STEP)
        .value(&target_kind)
        .value(&target_id)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    listed_or_quarantine(rows, step_seq, definition)
}

/// As [`require_step_listed_in`], on a connection outside a transaction.
pub(crate) async fn require_step_listed_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    workflow_version_id: i32,
    step_seq: i32,
    definition: StepDefinition<'_>,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let (target_kind, target_id) = definition.edge_target();
    let statement = STEP_LISTED
        .bind()
        .value(&workflow_version_id)
        .value(&EDGE_KIND_STEP)
        .value(&target_kind)
        .value(&target_id)
        .finish();
    let rows = query_on(conn, log, &statement, deadline).await?;
    listed_or_quarantine(rows, step_seq, definition)
}

fn listed_or_quarantine(
    rows: Vec<Row>,
    step_seq: i32,
    definition: StepDefinition<'_>,
) -> Result<(), DurableBodyError> {
    let row = one_row(rows, &STEP_LISTED).map_err(BrokerError::from)?;
    if column::<bool>(&row, &STEP_LISTED, "listed").map_err(BrokerError::from)? {
        Ok(())
    } else {
        Err(step_not_listed(step_seq, definition))
    }
}

/// The quarantine of a step whose definition is registered but not in the
/// version's `step_definitions`. Pure.
pub(crate) fn step_not_listed(step_seq: i32, definition: StepDefinition<'_>) -> DurableBodyError {
    DurableBodyError::Quarantine {
        reason: QuarantineReason::StepNotInDefinitions,
        detail: format!(
            "step {step_seq} runs {}, which the version's step_definitions do not list",
            definition.describe()
        ),
    }
}
