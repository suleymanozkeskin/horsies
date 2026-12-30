//! Caller-transaction task reruns (`origin = 3`) for both same-database
//! transactions and separate app-database outbox transactions.
//!
//! The outcome types of the caller-transaction task rerun, the preparation of
//! a rerun on the pool, and the relay payload of a prepared rerun. The call
//! itself runs once, in
//! [`rerun_in_caller`](crate::broker::outbox::task_caller::rerun_in_caller)
//! (same database: inline when unkeyed, held when keyed) and
//! [`outbox_rerun`](crate::broker::outbox::task_caller::outbox_rerun)
//! (separate app database).

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::ensure_route_priorities_for_items as pre_insert_route_priorities;
use crate::broker::enqueue_task::{ensure_route_priorities_in_tx, RerunLineage, SendItemOutcome};
use crate::broker::outbox::{DeferredCallRecord, DeferredRunEntry, TaskRerunCommandPayload};
use crate::history::enqueue::PrepareSendConfig;
use perennial_core_db::db::{CorePool, Transaction, WorkDeadline};

use super::operations::{read_rerun_source_in, read_rerun_source_on_pool};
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
    /// Keyed rerun held in `perennial_caller_commands` (`kind = 4`, `state = 1`)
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
    /// Queued in `perennial_app_outbox` (`kind = 4`) inside `app_tx`.
    Queued {
        lineage: RerunLineage,
        call: DeferredCallRecord,
    },
    /// Source was not eligible, absent, or erased — nothing written to `app_tx`.
    Refused(TaskRerunRefusal),
}

/// Prepares a [`PreparedTaskRerun`] by reading the source on `perennial_pool` and
/// (when unkeyed for same-DB inline execution) pre-inserting `perennial_route_priorities`
/// in autocommit on `perennial_pool`.
pub(crate) async fn prepare_task_rerun_on_pool(
    perennial_pool: &CorePool,
    log: StatementLog,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    pre_insert_route_priority: bool,
) -> Result<PrepareTaskRerunOutcome, TaskRerunError> {
    let source = read_rerun_source_on_pool(perennial_pool, log, request, config).await?;
    let outcome = prepare_task_rerun_from_source(request, source, config)?;
    if let PrepareTaskRerunOutcome::Ready(ref prepared) = outcome {
        if pre_insert_route_priority {
            pre_insert_route_priorities(perennial_pool, log, std::slice::from_ref(&prepared.send))
                .await?;
        }
    }
    Ok(outcome)
}

/// Prepares a [`PreparedTaskRerun`] in the open transaction `tx` of a database
/// step, with no other connection: reads the source and, for an unkeyed rerun
/// (it is written inline), ensures its `perennial_route_priorities` pair. The
/// relay ensures the pair of a keyed rerun, which is held.
///
/// Errors: as [`prepare_task_rerun_on_pool`]. After a failed statement `tx` is
/// aborted.
pub(crate) async fn prepare_task_rerun_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    deadline: WorkDeadline,
) -> Result<PrepareTaskRerunOutcome, TaskRerunError> {
    let source = read_rerun_source_in(tx, log, request, config, deadline).await?;
    let outcome = prepare_task_rerun_from_source(request, source, config)?;
    if let PrepareTaskRerunOutcome::Ready(prepared) = &outcome {
        if prepared.send.once.is_none() {
            let send = std::slice::from_ref(&prepared.send);
            let _pairs = ensure_route_priorities_in_tx(tx, log, send, deadline).await?;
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

/// Low-level helper returning the new task run ID for a [`CallerRerunOutcome`]
/// when accepted (`Written` or `Deferred`).
pub fn outcome_task_run_id(outcome: &CallerRerunOutcome) -> Option<Uuid> {
    match outcome {
        CallerRerunOutcome::Written { call, .. } | CallerRerunOutcome::Deferred { call, .. } => {
            call.run_entries.first().map(DeferredRunEntry::id)
        }
        CallerRerunOutcome::Refused(_) => None,
    }
}

#[cfg(test)]
mod tests;

/// The rerun calls of a caller's transaction, run on the core's own
/// transaction: test helpers that leave the commit to the test.
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod own_transaction_calls {
    #![cfg_attr(
        not(test),
        allow(
            clippy::unwrap_used,
            clippy::wildcard_enum_match_arm,
            clippy::large_futures,
            clippy::large_stack_frames,
            unused_macros,
            reason = "test helpers, open to the tests of another crate"
        )
    )]

    use crate::broker::caller_transaction::call_error::CallerCallError;
    use crate::broker::caller_transaction::runner::CallerRun;
    use crate::broker::core_rows::StatementLog;
    use crate::broker::enqueue_task::SendMode;
    use crate::broker::outbox::task_caller::{outbox_rerun, rerun_in_caller};
    use crate::broker::outbox::{AppOutbox, CallerSendOutcome, OutboxError};
    use crate::history::enqueue::PrepareSendConfig;
    use crate::history::rerun::caller::OwnTransaction;
    use crate::history::rerun::rerun_in::{
        prepare_task_rerun_on_pool, to_rerun_command_payload, CallerRerunOutcome,
        OutboxRerunOutcome,
    };
    use crate::history::rerun::steps::{PrepareTaskRerunOutcome, TaskRerunError, TaskRerunRequest};
    use perennial_core_db::db::{CorePool, Transaction, WorkDeadline};
    use perennial_core_model::core::config::app_databases::AppDatabaseName;

    /// The task rerun error of a failed call.
    fn rerun_error_of(error: CallerCallError) -> TaskRerunError {
        match error {
            CallerCallError::Call(error) => TaskRerunError::Outbox(error),
            CallerCallError::Statement(error) => {
                TaskRerunError::Outbox(OutboxError::CorruptCommandRecord {
                    reason: error.to_string(),
                })
            }
        }
    }

    /// One task rerun in the open transaction `caller_tx` on the Perennial
    /// database.
    pub(crate) async fn rerun_task_in_caller_tx(
        perennial_pool: &CorePool,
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
            match prepare_task_rerun_on_pool(perennial_pool, log, request, config, is_unkeyed)
                .await?
            {
                PrepareTaskRerunOutcome::Ready(prepared) => prepared,
                PrepareTaskRerunOutcome::Refused(refusal) => {
                    return Ok(CallerRerunOutcome::Refused(refusal));
                }
            };
        let payload = to_rerun_command_payload(&prepared);
        let mut own = OwnTransaction::new(caller_tx, deadline);
        let mut run = CallerRun::new(&mut own);
        let (sent, _owed_drained_by_the_test) =
            rerun_in_caller(&mut run, app_database, prepared.command_id, &payload, mode)
                .await
                .map_err(rerun_error_of)?
                .into_parts();
        Ok(match sent {
            CallerSendOutcome::Written {
                outcome,
                call,
                notice_routes,
            } => CallerRerunOutcome::Written {
                outcome,
                lineage: prepared.lineage,
                call,
                notice_routes,
            },
            CallerSendOutcome::Deferred {
                call,
                caller_transaction_xid,
            } => CallerRerunOutcome::Deferred {
                lineage: prepared.lineage,
                call,
                caller_transaction_xid,
            },
        })
    }

    /// One task rerun into the outbox of a separate app database, in the open
    /// transaction `app_tx` there.
    pub(crate) async fn outbox_rerun_task_in_tx(
        perennial_pool: &CorePool,
        app_tx: &mut Transaction<'_>,
        log: StatementLog,
        outbox: &AppOutbox,
        request: &TaskRerunRequest,
        config: &PrepareSendConfig<'_>,
        deadline: WorkDeadline,
    ) -> Result<OutboxRerunOutcome, TaskRerunError> {
        let prepared =
            match prepare_task_rerun_on_pool(perennial_pool, log, request, config, false).await? {
                PrepareTaskRerunOutcome::Ready(prepared) => prepared,
                PrepareTaskRerunOutcome::Refused(refusal) => {
                    return Ok(OutboxRerunOutcome::Refused(refusal));
                }
            };
        let payload = to_rerun_command_payload(&prepared);
        let mut own = OwnTransaction::new(app_tx, deadline);
        let mut run = CallerRun::new(&mut own);
        let call = outbox_rerun(&mut run, outbox, prepared.command_id, &payload)
            .await
            .map_err(rerun_error_of)?;
        Ok(OutboxRerunOutcome::Queued {
            lineage: prepared.lineage,
            call,
        })
    }
}
