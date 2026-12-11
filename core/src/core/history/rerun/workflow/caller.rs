//! The rerun of a workflow run in a caller's transaction.
//!
//! The call reads its source before the caller's statements, on the client's
//! own horsies connection, with no lock (an ended run never changes), checks
//! it as the app form does, decodes its input and prepares the new run's root
//! start (its input encoded for the new run's tree, the source's version,
//! class and limit key, due now, the version's run deadline). Then:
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
    start_failure, validate_rerun, RerunKey, WorkflowRerunError, WorkflowRerunRequest,
};
use crate::broker::core_rows::{checkout_batch, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::outbox::{
    outbox_workflow_rerun_in_tx, workflow_rerun_in_caller_tx, AppOutbox, CallerCommandKind,
    DeferredCallRecord, DeferredCallStorage, WorkflowRerunCommand,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::caller::CallerTransactionId;
use crate::core::value_codec::ValueCodec;
use crate::db::{CorePool, ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::start_statement::{
    apply_start_items_inline_on_tx, StartLimitDisposition, StartLineage, StartWorkflowItemOutcome,
};

/// Writes the route priority pair of the new run's wake-ups (its version's
/// route with the version's wake-up priority), before the caller's
/// statements. A pair once written is never deleted.
static ENSURE_RERUN_ROUTE_PRIORITY: TypedStatement = TypedStatement::new(
    "workflow_rerun_in_ensure_route_priority",
    "INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
     SELECT r.route_id, wv.wake_up_priority \
     FROM horsies.horsies_workflows w \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_id = w.workflow_id \
     JOIN horsies.horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = wv.workflow_version_id \
      AND r.execution_mode = wv.execution_mode \
     WHERE w.name = $1 AND wv.version = $2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Text, ParameterType::Int2],
);

/// What a workflow rerun in a caller's transaction on the horsies database
/// wrote. Both hold until the caller commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CallerWorkflowRerunOutcome {
    /// Unkeyed: the new run, written inline in the caller's transaction.
    /// `notice_routes`: the route notices that the commit makes due.
    Written {
        workflow_run_id: Uuid,
        rerun_root_workflow_run_id: Uuid,
        due_at: DateTime<Utc>,
        limit: StartLimitDisposition,
        call: DeferredCallRecord,
        notice_routes: Vec<i32>,
    },
    /// Keyed: held as caller command kind 8; the relay applies it after the
    /// commit and `call_answer` reads its answer.
    Held {
        call: DeferredCallRecord,
        caller_transaction: CallerTransactionId,
    },
}

/// Reads and checks the source and prepares the new run's root start, before
/// the caller's statements.
///
/// Errors: as [`super::rerun_workflow_run`] before its transaction: an invalid
/// command, a refusal (`Refused`), an input that cannot be decoded now, an
/// invalid start, a failed statement.
async fn prepare_caller_rerun(
    horsies_pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    request: &WorkflowRerunRequest,
) -> Result<WorkflowRerunCommand, WorkflowRerunError> {
    validate_rerun(request)?;
    let source = read_rerun_source(horsies_pool, log, request.source).await?;
    let source = eligible_source(source).map_err(WorkflowRerunError::Refused)?;
    let plain_input = source_plain_input(horsies_pool, log, codec, &source).await?;
    let start = prepare_rerun_start(request, &source, &plain_input, codec)?;
    Ok(WorkflowRerunCommand {
        source: source.location,
        rerun_root_workflow_run_id: rerun_root_of(&source),
        start,
    })
}

/// Reruns a workflow run in the caller's open transaction `caller_tx` on the
/// horsies database: inline when unkeyed, held (kind 8) when keyed.
///
/// Errors: the errors of the preparation; a refusal of the inline start
/// (`Refused`: the id range of the new run closed); a failed start check or
/// statement (`Start`); a failed held write (`Held`). After an error the
/// caller's transaction holds no write of this call, or the caller rolls
/// back an aborted transaction.
pub(crate) async fn rerun_workflow_in_caller_tx(
    horsies_pool: &CorePool,
    caller_tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    codec: Option<&dyn ValueCodec>,
    request: &WorkflowRerunRequest,
    deadline: WorkDeadline,
) -> Result<CallerWorkflowRerunOutcome, WorkflowRerunError> {
    let command = prepare_caller_rerun(horsies_pool, log, codec, request).await?;
    match request.key {
        RerunKey::Unkeyed => {
            ensure_route_priority(horsies_pool, log, &command).await?;
            write_inline_rerun(caller_tx, log, app_database, &command, deadline).await
        }
        RerunKey::Keyed(_) => {
            let held =
                workflow_rerun_in_caller_tx(caller_tx, log, app_database, &command, deadline)
                    .await
                    .map_err(WorkflowRerunError::Held)?;
            Ok(CallerWorkflowRerunOutcome::Held {
                call: held.call,
                caller_transaction: held.caller_transaction,
            })
        }
    }
}

/// Reruns a workflow run, keyed or not, in the caller's open transaction
/// `app_tx` on a separate app database: one outbox row of kind 8 that the
/// relay applies on the horsies database after the commit.
///
/// Errors: the errors of the preparation; a failed outbox write (`Held`).
pub(crate) async fn outbox_rerun_workflow_in_tx(
    horsies_pool: &CorePool,
    app_tx: &mut Transaction<'_>,
    log: StatementLog,
    outbox: &AppOutbox,
    codec: Option<&dyn ValueCodec>,
    request: &WorkflowRerunRequest,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, WorkflowRerunError> {
    let command = prepare_caller_rerun(horsies_pool, log, codec, request).await?;
    outbox_workflow_rerun_in_tx(app_tx, log, outbox, &command, deadline)
        .await
        .map_err(WorkflowRerunError::Held)
}

/// Writes the route priority pair of the new run's version in an autocommit
/// statement of its own.
async fn ensure_route_priority(
    horsies_pool: &CorePool,
    log: StatementLog,
    command: &WorkflowRerunCommand,
) -> Result<(), WorkflowRerunError> {
    let Some(version) = command.start.version else {
        panic!(
            "the rerun {} prepared a start with no version: a rerun runs its source's version",
            command.start.workflow_run_id
        );
    };
    let deadline = horsies_pool.caller_work_deadline();
    let mut conn = checkout_batch(horsies_pool, &ENSURE_RERUN_ROUTE_PRIORITY, deadline).await?;
    let statement = ENSURE_RERUN_ROUTE_PRIORITY
        .bind()
        .value(&command.start.workflow_name)
        .value(&version)
        .finish();
    let _no_rows = query_on(&mut conn, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

/// Writes the new run inline in the caller's transaction, with the rerun
/// lineage.
async fn write_inline_rerun(
    caller_tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    command: &WorkflowRerunCommand,
    deadline: WorkDeadline,
) -> Result<CallerWorkflowRerunOutcome, WorkflowRerunError> {
    let lineage = StartLineage::RerunOf {
        rerun_of_workflow_run_id: command.source.workflow_run_id,
        rerun_root_workflow_run_id: command.rerun_root_workflow_run_id,
    };
    let items = std::slice::from_ref(&command.start);
    let applied = apply_start_items_inline_on_tx(caller_tx, log, items, lineage, deadline)
        .await
        .map_err(start_failure)?;
    let run = command.start.workflow_run_id;
    let (due_at, limit) = match applied.answer.items.first() {
        Some(StartWorkflowItemOutcome::Started { due_at, limit, .. }) => (*due_at, *limit),
        other @ (Some(StartWorkflowItemOutcome::Replayed { .. }) | None) => {
            panic!("the inline unkeyed rerun {run} answered {other:?}, not a started run")
        }
    };
    Ok(CallerWorkflowRerunOutcome::Written {
        workflow_run_id: run,
        rerun_root_workflow_run_id: command.rerun_root_workflow_run_id,
        due_at,
        limit,
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbInline,
            kind: CallerCommandKind::WorkflowRerun,
            command_id: run,
            run_entries: vec![(run, command.start.retention_class_id)],
        },
        notice_routes: applied.notice_routes,
    })
}
