//! The step-definitions check of a durable function run: the run starts a
//! step (a queued, inline or database task step, or a child workflow run) only
//! when the step's definition is registered and is in the `step_definitions`
//! of the run's version. The registration writes that list as the version's
//! wait edges of kind 1 (`perennial_workflow_version_waits`), once, when it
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
use crate::db::{ParameterType, PooledConnection, Row, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::durable::DurableBodyError;
use crate::workflow_engine::quarantine::{DetailTarget, QuarantineDetail, StepDefinitionMiss};

/// `perennial_workflow_version_waits.edge_kind` of a `step_definitions` entry.
const EDGE_KIND_STEP: i16 = 1;

static STEP_LISTED: TypedStatement = TypedStatement::new(
    "durable_step_definition_listed",
    "SELECT EXISTS ( \
         SELECT 1 FROM perennial.perennial_workflow_version_waits e \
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

/// Reads the registered task of a step that runs in the process of the
/// wake-up.
pub(super) static STEP_TASK: TypedStatement = TypedStatement::new(
    "durable_step_task",
    "SELECT t.task_name_id, t.options_id, o.options \
     FROM perennial.perennial_task_names t \
     JOIN perennial.perennial_task_options o ON o.options_id = t.options_id \
     WHERE t.name = $1",
    &[ParameterType::Text],
);

/// The definitions that the code of one step or child call can start, as the
/// call itself declares them (`among`). Not recorded, and no part of the
/// identity of a step: a changed list is no journal mismatch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CallCandidates {
    /// The call declares no list: only the version's `step_definitions` hold.
    #[default]
    NotDeclared,
    /// The names of the definitions that the call can start.
    Among(Vec<String>),
}

impl CallCandidates {
    /// Whether the call can start the definition `name`. Pure.
    pub(crate) fn hold(&self, name: &str) -> bool {
        match self {
            Self::NotDeclared => true,
            Self::Among(names) => names.iter().any(|candidate| candidate == name),
        }
    }

    /// Checks the definition `target`, with the name `name`, of the new step
    /// `step_seq` against the list. Pure.
    ///
    /// Errors: [`DurableBodyError::Quarantine`] with `STEP_NOT_IN_DEFINITIONS`
    /// when the call declares a list that does not name the definition.
    pub(crate) fn require(
        &self,
        step_seq: i32,
        name: &str,
        target: DetailTarget,
    ) -> Result<(), DurableBodyError> {
        if self.hold(name) {
            return Ok(());
        }
        Err(DurableBodyError::Quarantine(
            QuarantineDetail::StepNotInDefinitions {
                step_seq,
                target,
                miss: StepDefinitionMiss::NotInCallCandidates,
            },
        ))
    }
}

/// The registered definition of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepDefinition<'a> {
    /// A task step: its task name id and name.
    Task { task_name_id: i32, name: &'a str },
    /// A child workflow run: its workflow id and name.
    Workflow { workflow_id: i32, name: &'a str },
}

impl StepDefinition<'_> {
    /// `perennial_workflow_version_waits.target_kind` and `target_id`. Pure.
    const fn edge_target(self) -> (i16, i32) {
        match self {
            Self::Task { task_name_id, .. } => (1, task_name_id),
            Self::Workflow { workflow_id, .. } => (2, workflow_id),
        }
    }

    /// The definition as a detail's target. Pure.
    fn detail_target(self) -> DetailTarget {
        match self {
            Self::Task { name, .. } => DetailTarget::task(name),
            Self::Workflow { name, .. } => DetailTarget::workflow(name),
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

/// The task of an inline or a database step, as the definitions name it: what
/// its task run stores, and the options that bound its attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListedTask {
    pub(crate) task_name_id: i32,
    pub(crate) options_id: i32,
    /// The options of the task in their stored form.
    pub(crate) stored_options: Vec<u8>,
}

/// The registered task `task_name` of the step `step_seq`, checked against the
/// version's `step_definitions`, on a connection outside a transaction. It
/// writes nothing.
///
/// Errors: [`DurableBodyError::Quarantine`] with `STEP_NOT_IN_DEFINITIONS`
/// when the task is not registered or is not in the list; a failed statement.
pub(crate) async fn listed_task_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    workflow_version_id: i32,
    step_seq: i32,
    task_name: &str,
    deadline: WorkDeadline,
) -> Result<ListedTask, DurableBodyError> {
    let statement = STEP_TASK.bind().value(&task_name).finish();
    let rows = query_on(conn, log, &statement, deadline).await?;
    let Some(row) = rows.first() else {
        return Err(DurableBodyError::Quarantine(
            QuarantineDetail::StepNotInDefinitions {
                step_seq,
                target: DetailTarget::task(task_name),
                miss: StepDefinitionMiss::NotRegistered,
            },
        ));
    };
    let task = ListedTask {
        task_name_id: column(row, &STEP_TASK, "task_name_id")?,
        options_id: column(row, &STEP_TASK, "options_id")?,
        stored_options: column(row, &STEP_TASK, "options")?,
    };
    let definition = StepDefinition::Task {
        task_name_id: task.task_name_id,
        name: task_name,
    };
    require_step_listed_on(
        conn,
        log,
        workflow_version_id,
        step_seq,
        definition,
        deadline,
    )
    .await?;
    Ok(task)
}

/// As [`require_step_listed_in`], on a connection outside a transaction.
async fn require_step_listed_on(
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
    DurableBodyError::Quarantine(QuarantineDetail::StepNotInDefinitions {
        step_seq,
        target: definition.detail_target(),
        miss: StepDefinitionMiss::NotListed,
    })
}
