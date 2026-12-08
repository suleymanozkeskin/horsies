//! Caller-transaction task reruns (`origin = 3`) for both same-database
//! transactions and separate app-database outbox transactions.
//!
//! Two storage models share the unified `DeferredCallRecord` / `call_answer`
//! contract:
//! 1. **Same database as horsies ([`rerun_task_in_caller_tx`])**:
//!    - Pre-reads the source run on `horsies_pool` (never locking an old source
//!      leaf inside the caller's transaction).
//!    - **Unkeyed**: pre-inserts `horsies_route_priorities` in autocommit on
//!      `horsies_pool`, then runs inline inside `caller_tx` under
//!      `SendTxPolicy::InlineCallerTransaction` (zero run-limit key lock;
//!      limited reruns enter `state = 7, arrives_at = due_at`; rolls back
//!      atomically with `caller_tx`).
//!    - **Keyed (`Once` finite or `Once.forever`)**: holds a `kind = 4` row in
//!      `horsies_caller_commands` (`state = 1`) after admitting the period
//!      range and owing a `horsies_relay` notice; applied asynchronously by
//!      `worker::relay` after commit.
//! 2. **Separate app database ([`outbox_rerun_task_in_tx`])**:
//!    - Pre-reads and validates the source on `horsies_pool`, then inserts a
//!      `kind = 4` row into `horsies_app_outbox` inside `app_tx` under
//!      `LOCK_NS_APP_OUTBOX_CALL` on the app database only.

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{RerunLineage, SendItemOutcome, SendMode};
use crate::broker::outbox::{
    outbox_rerun_prepared_in_tx, pre_insert_route_priorities, rerun_prepared_in_caller_tx,
    CallerSendOutcome, DeferredCallRecord, TaskRerunCommandPayload,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::enqueue::PrepareSendConfig;
use crate::db::{CorePool, Transaction, WorkDeadline};

use super::operations::read_rerun_source_on_pool;
use super::steps::{
    prepare_task_rerun_from_source, PrepareTaskRerunOutcome, PreparedTaskRerun, TaskRerunError,
    TaskRerunRefusal, TaskRerunRequest,
};

/// Outcome of [`rerun_task_in_caller_tx`] before the caller commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerRerunOutcome {
    /// Unkeyed rerun written inline inside the caller's transaction.
    Written {
        outcome: SendItemOutcome,
        lineage: RerunLineage,
        call: DeferredCallRecord,
        notice_routes: Vec<i32>,
    },
    /// Keyed rerun held in `horsies_caller_commands` (`kind = 4`, `state = 1`)
    /// for relay application after commit.
    Deferred {
        lineage: RerunLineage,
        call: DeferredCallRecord,
        caller_transaction_xid: i64,
    },
    /// Source was not eligible, absent, or erased — nothing written to the
    /// caller's transaction.
    Refused(TaskRerunRefusal),
}

/// Outcome of [`outbox_rerun_task_in_tx`] before the caller commits on a
/// separate app database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboxRerunOutcome {
    /// Queued in `horsies_app_outbox` (`kind = 4`) inside `app_tx`.
    Queued {
        lineage: RerunLineage,
        call: DeferredCallRecord,
    },
    /// Source was not eligible, absent, or erased — nothing written to `app_tx`.
    Refused(TaskRerunRefusal),
}

/// Prepares a [`PreparedTaskRerun`] by reading the source on `horsies_pool` and
/// (when unkeyed for same-DB inline execution) pre-inserting `horsies_route_priorities`
/// in autocommit on `horsies_pool`.
pub(crate) async fn prepare_task_rerun_on_pool(
    horsies_pool: &CorePool,
    log: StatementLog,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    pre_insert_route_priority: bool,
) -> Result<PrepareTaskRerunOutcome, TaskRerunError> {
    let source = read_rerun_source_on_pool(horsies_pool, log, request, config).await?;
    let outcome = prepare_task_rerun_from_source(request, source, config)?;
    if let PrepareTaskRerunOutcome::Ready(ref prepared) = outcome {
        if pre_insert_route_priority {
            pre_insert_route_priorities(horsies_pool, log, std::slice::from_ref(&prepared.send))
                .await?;
        }
    }
    Ok(outcome)
}

/// Converts a [`PreparedTaskRerun`] into its binary relay command payload
/// (`kind = 4`).
pub(crate) fn to_rerun_command_payload(prepared: &PreparedTaskRerun) -> TaskRerunCommandPayload {
    TaskRerunCommandPayload {
        source_task_run_id: prepared.lineage.rerun_of_task_run_id,
        source_retention_class_id: Some(prepared.source_retention_class_id),
        rerun_root_task_run_id: prepared.lineage.rerun_root_task_run_id,
        send: prepared.send.clone(),
    }
}

/// Executes a task rerun inside an open caller-owned transaction on the
/// horsies database (inline when unkeyed; held `kind = 4` when keyed).
///
/// Nothing commits inside this function: the caller owns commit and rollback.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn rerun_task_in_caller_tx(
    horsies_pool: &CorePool,
    caller_tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    mode: SendMode,
    deadline: WorkDeadline,
) -> Result<CallerRerunOutcome, TaskRerunError> {
    let is_unkeyed = request.once.is_none();
    let prepared =
        match prepare_task_rerun_on_pool(horsies_pool, log, request, config, is_unkeyed).await? {
            PrepareTaskRerunOutcome::Ready(prepared) => prepared,
            PrepareTaskRerunOutcome::Refused(refusal) => {
                return Ok(CallerRerunOutcome::Refused(refusal));
            }
        };

    let payload = to_rerun_command_payload(&prepared);
    match rerun_prepared_in_caller_tx(
        caller_tx,
        log,
        app_database,
        prepared.command_id,
        &payload,
        mode,
        deadline,
    )
    .await?
    {
        CallerSendOutcome::Written {
            outcome,
            call,
            notice_routes,
        } => Ok(CallerRerunOutcome::Written {
            outcome,
            lineage: prepared.lineage,
            call,
            notice_routes,
        }),
        CallerSendOutcome::Deferred {
            call,
            caller_transaction_xid,
        } => Ok(CallerRerunOutcome::Deferred {
            lineage: prepared.lineage,
            call,
            caller_transaction_xid,
        }),
    }
}

/// Executes a task rerun inside an open caller-owned transaction on a separate
/// app database by inserting a `kind = 4` row into `horsies_app_outbox` under
/// `LOCK_NS_APP_OUTBOX_CALL`.
///
/// Nothing commits inside this function: the caller owns commit and rollback.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn outbox_rerun_task_in_tx(
    horsies_pool: &CorePool,
    app_tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    deadline: WorkDeadline,
) -> Result<OutboxRerunOutcome, TaskRerunError> {
    let prepared =
        match prepare_task_rerun_on_pool(horsies_pool, log, request, config, false).await? {
            PrepareTaskRerunOutcome::Ready(prepared) => prepared,
            PrepareTaskRerunOutcome::Refused(refusal) => {
                return Ok(OutboxRerunOutcome::Refused(refusal));
            }
        };

    let payload = to_rerun_command_payload(&prepared);
    let call = outbox_rerun_prepared_in_tx(
        app_tx,
        log,
        app_database,
        prepared.command_id,
        &payload,
        deadline,
    )
    .await?;

    Ok(OutboxRerunOutcome::Queued {
        lineage: prepared.lineage,
        call,
    })
}

/// Low-level helper returning the new task run ID for a [`CallerRerunOutcome`]
/// when accepted (`Written` or `Deferred`).
pub fn outcome_task_run_id(outcome: &CallerRerunOutcome) -> Option<Uuid> {
    match outcome {
        CallerRerunOutcome::Written { call, .. } | CallerRerunOutcome::Deferred { call, .. } => {
            call.run_entries.first().map(|(id, _)| *id)
        }
        CallerRerunOutcome::Refused(_) => None,
    }
}
