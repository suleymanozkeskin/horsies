//! The rerun of a workflow run in a caller's transaction.
//!
//! The call reads its source before the caller's statements, on the client's
//! own horsies connection, with no lock (an ended run never changes), checks
//! it as the app form does, decodes its input and prepares the new run's root
//! start (its input encoded for the new run's tree, the source's version,
//! class and limit key, due now, the version's run deadline)
//! ([`prepare_workflow_rerun_in_caller`]). Then
//! ([`write_workflow_rerun_in_caller`]):
//! - same database, unkeyed: the start is written inline in the caller's
//!   transaction, with no root start id lock (its id is fresh and has no
//!   resend), no limit key lock (a limited run arrives when due, in state 7)
//!   and no route priority write (the pair is written before, in an
//!   autocommit statement of its own); no caller command row;
//! - same database, keyed: one held caller command row of kind 8 that the
//!   relay applies after the caller's commit, under the key row;
//! - a separate app database: one outbox row of kind 8 (keyed or not).
//!
//! Its command id is the new run's id; no operator command row is written.
//! Nothing here commits the caller's transaction.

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

use super::{
    eligible_source, prepare_rerun_start, read_rerun_source, rerun_root_of, source_plain_input,
    validate_rerun, RerunKey, RerunSource, WorkflowRerunError, WorkflowRerunRefusal,
    WorkflowRerunRequest,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::outbox::{
    encode_workflow_rerun_payload, hold_starts_in_caller, write_outbox_row_in_caller,
    CallerCommandKind, DeferredCallRecord, DeferredCallStorage, DeferredVerb, HeldCallOrigin,
    HeldWrite, HeldWriteError, Keying, RunDefinition, WorkflowRerunCommand,
};
use crate::broker::registries::WorkflowForm;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::caller::OwedAtCommit;
use crate::core::history::rerun::{CallerCommit, CallerTransaction};
use crate::core::value_codec::ValueCodec;
use crate::db::CorePool;
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::runner::CallerRun;
use crate::workflow_engine::start_statement::inline::{
    apply_start_inline_in_caller, InlineStartError,
};
use crate::workflow_engine::start_statement::route_pairs::ensure_start_route_pairs;
use crate::workflow_engine::start_statement::{
    StartLimitDisposition, StartLineage, StartWorkflowItemOutcome,
};

/// What a workflow rerun in a caller's transaction wrote. All hold until the
/// caller commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerWorkflowRerunOutcome {
    /// Unkeyed, on the horsies database: the new run, written inline in the
    /// caller's transaction. `notice_routes`: the route notices that the
    /// commit makes due.
    Written {
        workflow_run_id: Uuid,
        rerun_root_workflow_run_id: Uuid,
        due_at: DateTime<Utc>,
        limit: StartLimitDisposition,
        call: DeferredCallRecord,
        notice_routes: Vec<i32>,
    },
    /// Keyed, on the horsies database: held as caller command kind 8; the
    /// relay applies it after the commit and `call_answer` reads its answer.
    Held {
        call: DeferredCallRecord,
        caller_transaction_xid: i64,
    },
    /// On a separate app database: one outbox row of kind 8, keyed or not.
    Deferred { call: DeferredCallRecord },
}

/// Why the write of a rerun in the caller's transaction did not happen.
#[derive(Debug, thiserror::Error)]
pub enum CallerRerunWriteError {
    /// The inline start was refused or a statement of it failed.
    #[error(transparent)]
    Inline(#[from] InlineStartError),
    /// The held or outbox write was refused or a statement of it failed.
    #[error(transparent)]
    Held(#[from] HeldWriteError),
}

/// Reads and checks the source and prepares the new run's root start, before
/// the caller's statements; writes the route priority pair of an unkeyed
/// rerun on the horsies database. Both steps run on the client's own pool.
///
/// Errors: an invalid command, a refusal (`Refused`), an input that cannot be
/// decoded now, an invalid start, a failed statement. Nothing of the caller's
/// transaction is touched.
pub(crate) async fn prepare_workflow_rerun_in_caller(
    horsies_pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    request: &WorkflowRerunRequest,
    database: &CallerDatabase,
) -> Result<(WorkflowRerunCommand, RunDefinition), WorkflowRerunError> {
    validate_rerun(request)?;
    let source = read_rerun_source(horsies_pool, log, request.source).await?;
    let source = eligible_source(source).map_err(WorkflowRerunError::Refused)?;
    let plain_input = source_plain_input(horsies_pool, log, codec, &source).await?;
    let command = rerun_command(request, &source, &plain_input, codec)?;
    match (database, &request.key) {
        (CallerDatabase::Horsies, RerunKey::Unkeyed) => {
            ensure_start_route_pairs(horsies_pool, log, std::slice::from_ref(&command.start))
                .await?;
        }
        (CallerDatabase::Horsies, RerunKey::Keyed(_)) | (CallerDatabase::App(_), _) => {}
    }
    Ok((command, source.definition()))
}

/// The rerun command of `request` for `source` with its plain input. Pure.
///
/// Errors: an invalid start.
pub(super) fn rerun_command(
    request: &WorkflowRerunRequest,
    source: &RerunSource,
    plain_input: &[u8],
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowRerunCommand, WorkflowRerunError> {
    Ok(WorkflowRerunCommand {
        source: source.location,
        rerun_root_workflow_run_id: rerun_root_of(source),
        start: prepare_rerun_start(request, source, plain_input, codec)?,
    })
}

/// Reads the source and prepares the rerun command of a workflow rerun from
/// the outbox at the relay: the source run is read on the horsies database
/// when the relay applies the row. Reads only; writes nothing.
pub(crate) async fn prepare_workflow_rerun_for_relay(
    horsies_pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    close_id: Uuid,
    source_run_id: Uuid,
    operator_reason: &str,
    key: RerunKey,
    trace: Option<crate::workflow_engine::start::WorkflowStartTrace>,
) -> Result<(WorkflowRerunCommand, WorkflowForm), WorkflowRerunError> {
    use crate::broker::workflow_reads::{locate_workflow_run, WorkflowReadOutcome};
    let located = locate_workflow_run(horsies_pool, log, source_run_id)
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
        command_id: close_id,
        source: location,
        operator_reason: operator_reason.to_owned(),
        key,
        trace,
    };
    validate_rerun(&request)?;
    let source = read_rerun_source(horsies_pool, log, request.source).await?;
    let source = eligible_source(source).map_err(WorkflowRerunError::Refused)?;
    let plain_input = source_plain_input(horsies_pool, log, codec, &source).await?;
    let command = rerun_command(&request, &source, &plain_input, codec)?;
    Ok((command, source.form()))
}

/// Writes the rerun `command` in the caller's open transaction `run`: inline
/// when unkeyed on the horsies database, held (kind 8) when keyed there, an
/// outbox row on a separate app database. `app_database` names the call for
/// `call_answer`. The outcome comes with what the caller's transaction owes
/// at its commit: the doorbell of an inline run, the relay notice of a held
/// one, nothing for an outbox row.
///
/// Errors: [`CallerRerunWriteError`]; after one, the caller's transaction holds
/// no write of this call, or the caller rolls back an aborted transaction.
pub(crate) async fn write_workflow_rerun_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    database: &CallerDatabase,
    key: &RerunKey,
    command: &WorkflowRerunCommand,
    definition: &RunDefinition,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<CallerWorkflowRerunOutcome>, CallerRerunWriteError> {
    match (database, key) {
        (CallerDatabase::Horsies, RerunKey::Unkeyed) => {
            Ok(write_inline_rerun(run, app_database, command, definition, origin).await?)
        }
        (CallerDatabase::Horsies, RerunKey::Keyed(_)) => {
            Ok(hold_rerun(run, app_database, command, definition, origin).await?)
        }
        (CallerDatabase::App(outbox), RerunKey::Unkeyed | RerunKey::Keyed(_)) => {
            let payload =
                encode_workflow_rerun_payload(command, origin).map_err(HeldWriteError::from)?;
            let held = held_write_of(command, definition, &payload);
            let call =
                write_outbox_row_in_caller(run, outbox, &held, command.run_entries()).await?;
            Ok(CallerCommit::new(
                CallerWorkflowRerunOutcome::Deferred { call },
                OwedAtCommit::Nothing,
            ))
        }
    }
}

/// The verb of the rerun `command`: keyed when its request names a key. Pure.
fn verb_of(command: &WorkflowRerunCommand) -> DeferredVerb {
    DeferredVerb::of(
        CallerCommandKind::WorkflowRerun,
        Keying::of_once(&command.start.once),
    )
}

fn held_write_of<'a>(
    command: &WorkflowRerunCommand,
    definition: &RunDefinition,
    payload: &'a [u8],
) -> HeldWrite<'a> {
    HeldWrite {
        command_id: command.start.workflow_run_id,
        verb: verb_of(command),
        payload,
        definition: definition.clone(),
    }
}

/// Holds a keyed rerun: one caller command row of kind 8 and its relay notice.
async fn hold_rerun<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    command: &WorkflowRerunCommand,
    definition: &RunDefinition,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<CallerWorkflowRerunOutcome>, HeldWriteError> {
    let payload = encode_workflow_rerun_payload(command, origin)?;
    let held = held_write_of(command, definition, &payload);
    let items = std::slice::from_ref(&command.start);
    let caller_transaction = hold_starts_in_caller(run, &held, items).await?;
    Ok(CallerCommit::new(
        CallerWorkflowRerunOutcome::Held {
            call: DeferredCallRecord {
                app_database,
                storage: DeferredCallStorage::SameDbHeld,
                verb: verb_of(command),
                command_id: held.command_id,
                caller_transaction: Some(caller_transaction),
                run_entries: command.run_entries(),
                definition: definition.clone(),
            },
            caller_transaction_xid: caller_transaction.as_i64(),
        },
        OwedAtCommit::Notices(caller_transaction),
    ))
}

/// Writes the new run inline in the caller's transaction, with the rerun
/// lineage.
async fn write_inline_rerun<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    app_database: AppDatabaseName,
    command: &WorkflowRerunCommand,
    definition: &RunDefinition,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<CallerWorkflowRerunOutcome>, InlineStartError> {
    let lineage = origin.rerun_start_lineage(
        command.source.workflow_run_id,
        command.rerun_root_workflow_run_id,
    );
    let (applied, owed) = apply_start_inline_in_caller(run, &command.start, lineage)
        .await?
        .into_parts();
    let new_run = command.start.workflow_run_id;
    let (due_at, limit) = match applied.answer.items.first() {
        Some(StartWorkflowItemOutcome::Started { due_at, limit, .. }) => (*due_at, *limit),
        other @ (Some(StartWorkflowItemOutcome::Replayed { .. }) | None) => {
            panic!("the inline unkeyed rerun {new_run} answered {other:?}, not a started run")
        }
    };
    Ok(CallerCommit::new(
        CallerWorkflowRerunOutcome::Written {
            workflow_run_id: new_run,
            rerun_root_workflow_run_id: command.rerun_root_workflow_run_id,
            due_at,
            limit,
            call: DeferredCallRecord {
                app_database,
                storage: DeferredCallStorage::SameDbInline,
                verb: verb_of(command),
                command_id: new_run,
                caller_transaction: None,
                run_entries: command.run_entries(),
                definition: definition.clone(),
            },
            notice_routes: applied.notice_routes,
        },
        owed,
    ))
}
