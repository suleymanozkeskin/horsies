//! The preparation of a workflow rerun in an open transaction: of a database
//! step that makes one, and of the relay that applies one from an outbox.
//!
//! Both hold a connection of their pool, and it can be the only one that they
//! get. So every read of the source, and for a step the write of the route
//! priority pair, run on the open transaction. That transaction is
//! at `READ COMMITTED`; an ended run never changes, so its reads need no common
//! snapshot.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::caller::rerun_command;
use super::{
    decode_source, eligible_source, look_for_source_in, plain_input_of_reference,
    plain_input_of_value, validate_rerun, RerunKey, RerunSource, SourceRead, SourceRow,
    WorkflowRerunError, WorkflowRerunRefusal, WorkflowRerunRequest,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::outbox::{RunDefinition, WorkflowRerunCommand};
use crate::broker::workflow_reads::{
    classify_absent_run_in, locate_workflow_run_in, WorkflowReadOutcome, WorkflowRunLocation,
};
use crate::workflow_engine::hooks::resolve::resolve_end_hook_input_text_in;
use crate::workflow_engine::start::WorkflowStartTrace;
use crate::workflow_engine::start_statement::route_pairs::ensure_start_route_pairs_in;
use crate::workflow_engine::stored_input::StoredInputForm;
use perennial_core_db::db::{SqlScript, Transaction, WorkDeadline};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::value_codec::ValueCodec;

static SAVEPOINT_SOURCE_LOOK: SqlScript = SqlScript::new(
    "workflow_rerun_in_step_savepoint",
    "SAVEPOINT perennial_rerun_source_look",
);
static RELEASE_SAVEPOINT_SOURCE_LOOK: SqlScript = SqlScript::new(
    "workflow_rerun_in_step_release_savepoint",
    "RELEASE SAVEPOINT perennial_rerun_source_look",
);
static ROLLBACK_SAVEPOINT_SOURCE_LOOK: SqlScript = SqlScript::new(
    "workflow_rerun_in_step_rollback_savepoint",
    "ROLLBACK TO SAVEPOINT perennial_rerun_source_look",
);

/// As [`prepare_workflow_rerun_in_caller`](super::prepare_workflow_rerun_in_caller),
/// for a call on the Perennial database in the open transaction `tx` of a
/// database step.
///
/// Errors: as there. After a failed statement `tx` is aborted.
pub(crate) async fn prepare_workflow_rerun_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    request: &WorkflowRerunRequest,
    deadline: WorkDeadline,
) -> Result<(WorkflowRerunCommand, RunDefinition), WorkflowRerunError> {
    validate_rerun(request)?;
    let read = read_rerun_source_in(tx, log, request.source, deadline).await?;
    let source = eligible_source(read).map_err(WorkflowRerunError::Refused)?;
    let plain_input = source_plain_input_in(tx, log, codec, &source, deadline).await?;
    let command = rerun_command(request, &source, &plain_input, codec)?;
    match &request.key {
        RerunKey::Unkeyed => {
            let start = std::slice::from_ref(&command.start);
            ensure_start_route_pairs_in(tx, log, start, deadline).await?;
        }
        // The relay writes the pair of a held call with its run.
        RerunKey::Keyed(_) => {}
    }
    Ok((command, source.definition()))
}

/// Reads the source and prepares the rerun command of a workflow rerun from
/// the outbox, in the open transaction `tx` in which the relay applies the row.
/// The relay writes the route priority pair with the run. Reads only, and does
/// not end `tx`.
///
/// Errors: [`WorkflowRerunError`]. After a failed statement `tx` is aborted.
pub(crate) async fn prepare_workflow_rerun_for_relay(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    rerun: RelayedWorkflowRerun,
    deadline: WorkDeadline,
) -> Result<(WorkflowRerunCommand, WorkflowForm), WorkflowRerunError> {
    let located = locate_workflow_run_in(tx, log, rerun.source_run_id, deadline)
        .await
        .map_err(|error| WorkflowRerunError::Broker(error.into_broker()))?;
    let location = match located {
        WorkflowReadOutcome::Found(location) => location,
        WorkflowReadOutcome::Absent(reason) => {
            return Err(WorkflowRerunError::Refused(
                WorkflowRerunRefusal::SourceAbsent(reason),
            ))
        }
    };
    let request = WorkflowRerunRequest {
        command_id: rerun.new_run_id,
        source: location,
        operator_reason: rerun.operator_reason,
        key: rerun.key,
        trace: rerun.trace,
    };
    validate_rerun(&request)?;
    let source = read_rerun_source_in(tx, log, request.source, deadline).await?;
    let source = eligible_source(source).map_err(WorkflowRerunError::Refused)?;
    let plain_input = source_plain_input_in(tx, log, codec, &source, deadline).await?;
    let command = rerun_command(&request, &source, &plain_input, codec)?;
    Ok((command, source.form()))
}

/// A workflow rerun of an outbox row, before its source is read.
pub(crate) struct RelayedWorkflowRerun {
    /// The id of the new run, which is also the id of the command.
    pub(crate) new_run_id: Uuid,
    pub(crate) source_run_id: Uuid,
    pub(crate) operator_reason: String,
    pub(crate) key: RerunKey,
    pub(crate) trace: Option<WorkflowStartTrace>,
}

/// Reads the source run, its version, its workflow and its run limit in `tx`,
/// with no lock. The look for its row runs inside a savepoint: a leaf that
/// retention dropped ends the look, and `tx` stays usable.
async fn read_rerun_source_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<SourceRead, WorkflowRerunError> {
    log.log_script(&SAVEPOINT_SOURCE_LOOK);
    tx.run_script(&SAVEPOINT_SOURCE_LOOK, deadline)
        .await
        .map_err(BrokerError::from)?;
    let leaf = match look_for_source_in(tx, log, location, deadline).await? {
        SourceRow::Found(row) => {
            release_savepoint(tx, log, deadline).await?;
            return Ok(SourceRead::Found(Box::new(decode_source(&row, location)?)));
        }
        SourceRow::Absent(leaf) => leaf,
    };
    // A look that found no row did not fail, and one whose leaf is missing
    // did: the rollback to the savepoint is right after both.
    log.log_script(&ROLLBACK_SAVEPOINT_SOURCE_LOOK);
    tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_SOURCE_LOOK, deadline)
        .await
        .map_err(BrokerError::from)?;
    release_savepoint(tx, log, deadline).await?;
    let absent_id = (location.workflow_run_id, location.retention_class_id);
    let reason = classify_absent_run_in(tx, log, absent_id, leaf, deadline).await?;
    Ok(SourceRead::Absent(reason))
}

async fn release_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    log.log_script(&RELEASE_SAVEPOINT_SOURCE_LOOK);
    tx.run_script(&RELEASE_SAVEPOINT_SOURCE_LOOK, deadline)
        .await
        .map_err(BrokerError::from)
}

/// The plain input of the source, as
/// [`source_plain_input`](super::source_plain_input) gives it. The end that the
/// input of a hook workflow run refers to is read in `tx`.
async fn source_plain_input_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    source: &RerunSource,
    deadline: WorkDeadline,
) -> Result<Vec<u8>, WorkflowRerunError> {
    match source.input_form()? {
        StoredInputForm::HookSubject => {
            let stored = source.stored_hook_input();
            let text = resolve_end_hook_input_text_in(tx, log, stored, codec, deadline).await?;
            plain_input_of_reference(source, text)
        }
        StoredInputForm::Value(context) => plain_input_of_value(source, codec, &context),
    }
}
