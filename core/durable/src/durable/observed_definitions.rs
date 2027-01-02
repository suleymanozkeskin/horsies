//! The observed-definitions check of a durable function run: the run reads or
//! waits on another run by a ref only when the definition of that run is in
//! the `observed_definitions` of the run's version. The registration writes
//! that list as the version's wait edges of kind 2
//! (`perennial_workflow_version_waits`), once, when it writes the version, and
//! refuses a later registration of the version with other edges; so the edges
//! are the list, and every worker reads the same one.
//!
//! A ref outside the list quarantines the run with
//! `OBSERVED_RUN_NOT_IN_OBSERVED_DEFINITIONS` before any step is written: the
//! list bounds the waits that the run limit order proves free of cycles, and
//! its fix is a version that lists the definition. The check runs in the
//! frontier transaction of a new recorded read and of a new wait with a change
//! member; a reply member observes the run that received the signal, so its
//! receiver is checked the same way. A replay reads its record and checks
//! nothing again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use crate::durable::DurableBodyError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::claims::{load_retention_classes_in, retention_leaf_name};
use perennial_core_store::broker::core_rows::{
    column, first_row, one_row, query_in, query_unnamed_in, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::{
    hold_leaf_in, LeafPresence, WorkflowRunLocation,
};
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::quarantine::{DetailTarget, QuarantineDetail};
use perennial_core_store::workflow_engine::signals::target_run::{
    read_target_run_facts_in, RunRowLock,
};
use perennial_core_store::workflow_engine::signals::workflow_run_leaves_in;

/// `perennial_workflow_version_waits.edge_kind` of an `observed_definitions` entry.
const EDGE_KIND_OBSERVED: i16 = 2;

static OBSERVED_BY_NAME: TypedStatement = TypedStatement::new(
    "durable_observed_definition_by_name",
    "SELECT EXISTS ( \
         SELECT 1 FROM perennial.perennial_workflow_version_waits e \
         WHERE e.workflow_version_id = $1 AND e.edge_kind = $2 AND e.target_kind = $3 \
           AND e.target_id = CASE $3 \
               WHEN 1 THEN (SELECT t.task_name_id FROM perennial.perennial_task_names t WHERE t.name = $4) \
               ELSE (SELECT w.workflow_id FROM perennial.perennial_workflows w WHERE w.name = $4) END \
     ) AS listed",
    &[
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Text,
    ],
);

/// The definition of a run that a ref names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObservedDefinition<'a> {
    Task { name: &'a str },
    Workflow { name: &'a str },
}

impl ObservedDefinition<'_> {
    /// `perennial_workflow_version_waits.target_kind`. Pure.
    const fn target_kind(self) -> i16 {
        match self {
            Self::Task { .. } => 1,
            Self::Workflow { .. } => 2,
        }
    }

    /// The definition as a detail's target. Pure.
    fn detail_target(self) -> DetailTarget {
        match self {
            Self::Task { name } => DetailTarget::task(name),
            Self::Workflow { name } => DetailTarget::workflow(name),
        }
    }

    fn definition_name(self) -> String {
        match self {
            Self::Task { name } | Self::Workflow { name } => name.to_owned(),
        }
    }
}

static OBSERVED_IDS: TypedStatement = TypedStatement::new(
    "durable_observed_definition_ids",
    "SELECT e.target_kind, e.target_id FROM perennial.perennial_workflow_version_waits e \
     WHERE e.workflow_version_id = $1 AND e.edge_kind = $2",
    &[ParameterType::Int4, ParameterType::Int2],
);

/// The definitions in a version's `observed_definitions`, by id.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ObservedIds {
    pub task_name_ids: BTreeSet<i32>,
    pub workflow_ids: BTreeSet<i32>,
}

/// Reads the whole `observed_definitions` of the version, for a call that
/// checks many runs.
///
/// Errors: a failed statement, or a row with a target kind that the table does
/// not have.
pub(crate) async fn observed_ids_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    deadline: WorkDeadline,
) -> Result<ObservedIds, BrokerError> {
    let statement = OBSERVED_IDS
        .bind()
        .value(&workflow_version_id)
        .value(&EDGE_KIND_OBSERVED)
        .finish();
    let mut observed = ObservedIds::default();
    for row in &query_in(tx, log, &statement, deadline).await? {
        let target_id: i32 = column(row, &OBSERVED_IDS, "target_id")?;
        match column::<i16>(row, &OBSERVED_IDS, "target_kind")? {
            1 => observed.task_name_ids.insert(target_id),
            2 => observed.workflow_ids.insert(target_id),
            other => {
                return Err(RowDecodeError::Shape {
                    statement: OBSERVED_IDS.name(),
                    reason: format!("a wait edge has the target kind {other}"),
                }
                .into());
            }
        };
    }
    Ok(observed)
}

/// Whether a definition is in a version's `observed_definitions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObservedListing {
    Listed,
    NotListed,
}

/// Reads whether `definition` is in the `observed_definitions` of the version.
pub(crate) async fn observed_listing_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    definition: ObservedDefinition<'_>,
    deadline: WorkDeadline,
) -> Result<ObservedListing, BrokerError> {
    let target_kind = definition.target_kind();
    let name = definition.definition_name();
    let statement = OBSERVED_BY_NAME
        .bind()
        .value(&workflow_version_id)
        .value(&EDGE_KIND_OBSERVED)
        .value(&target_kind)
        .value(&name)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let row = one_row(rows, &OBSERVED_BY_NAME)?;
    if column::<bool>(&row, &OBSERVED_BY_NAME, "listed")? {
        Ok(ObservedListing::Listed)
    } else {
        Ok(ObservedListing::NotListed)
    }
}

/// Checks `definition` against the version's `observed_definitions`.
///
/// Errors: [`DurableBodyError::Quarantine`] with
/// `OBSERVED_RUN_NOT_IN_OBSERVED_DEFINITIONS` when the definition is not in
/// the list (the detail names the step and the definition); a failed statement.
pub(crate) async fn require_observed_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    step_seq: i32,
    definition: ObservedDefinition<'_>,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    match observed_listing_in(tx, log, workflow_version_id, definition, deadline).await? {
        ObservedListing::Listed => Ok(()),
        ObservedListing::NotListed => Err(not_observed(step_seq, definition)),
    }
}

/// The quarantine of a ref whose definition is not in the list. Pure.
pub(crate) fn not_observed(step_seq: i32, definition: ObservedDefinition<'_>) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::ObservedRunNotInDefinitions {
        step_seq,
        target: definition.detail_target(),
    })
}

/// Checks the definition of the run that received a signal whose reply a
/// change member waits for. A receiver with no row is not checked: the member
/// records its refusal (the run is not found, or gone).
///
/// Errors: as [`require_observed_in`].
pub(crate) async fn require_observed_receiver_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    step_seq: i32,
    receiver: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let WatchedWorkflow::Found { name, .. } =
        watched_workflow_in(tx, log, receiver, deadline).await?
    else {
        return Ok(());
    };
    let definition = ObservedDefinition::Workflow { name: &name };
    require_observed_in(tx, log, workflow_version_id, step_seq, definition, deadline).await
}

/// The definition of a workflow run that a ref names by its place.
pub(crate) enum WatchedWorkflow {
    Found { name: String, form: WorkflowForm },
    NoRow,
}

/// The definition of a task run that a ref names by its place.
pub(crate) enum WatchedTask {
    Found { name: String },
    NoRow,
}

/// Reads the workflow of the run `run`, with no row lock.
pub(crate) async fn watched_workflow_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<WatchedWorkflow, BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return Ok(WatchedWorkflow::NoRow);
    };
    let facts =
        read_target_run_facts_in(tx, log, &leaves, run, RunRowLock::NoRowLock, deadline).await?;
    Ok(match facts {
        Some(facts) => WatchedWorkflow::Found {
            name: facts.workflow_name,
            form: facts.form,
        },
        None => WatchedWorkflow::NoRow,
    })
}

/// Reads the task of the run `run`, with no row lock.
pub(crate) async fn watched_task_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: TaskRunLocation,
    deadline: WorkDeadline,
) -> Result<WatchedTask, BrokerError> {
    let class_id = run.retention_class_id;
    let classes = load_retention_classes_in(tx, log, &[class_id], deadline).await?;
    let Some(&meta) = classes.get(&class_id) else {
        return Ok(WatchedTask::NoRow);
    };
    let leaf = retention_leaf_name("perennial_task_runs", run.task_run_id, class_id, meta)?;
    match hold_leaf_in(tx, log, &leaf, deadline).await? {
        LeafPresence::Present => {}
        LeafPresence::Missing => return Ok(WatchedTask::NoRow),
    }
    let sql = format!(
        "SELECT tn.name FROM perennial.{leaf} r JOIN perennial.perennial_task_names tn ON tn.task_name_id = r.task_name_id \
         WHERE r.id = $1 AND r.retention_class_id = $2"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "durable_observed_task_name",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.task_run_id, &class_id],
        deadline,
    )
    .await?;
    match first_row(rows) {
        Some(row) => Ok(WatchedTask::Found {
            name: row.try_get("name").map_err(|cause| {
                BrokerError::from(RowDecodeError::Column {
                    statement: "durable_observed_task_name",
                    column: "name",
                    cause,
                })
            })?,
        }),
        None => Ok(WatchedTask::NoRow),
    }
}
