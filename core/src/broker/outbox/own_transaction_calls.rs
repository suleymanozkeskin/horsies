//! The task calls of a caller's transaction, run on the core's own
//! transaction: test helpers that hold a call and leave the commit to the test.
//!
//! The one implementation of each call is in
//! [`task_caller`](super::task_caller); these helpers wrap a core
//! [`Transaction`] as a caller's transaction ([`OwnTransaction`]) and give the
//! result as an [`OutboxError`].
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

use uuid::Uuid;

use crate::broker::caller_transaction::call_error::CallerCallError;
use crate::broker::caller_transaction::runner::CallerRun;
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::SendMode;
use crate::broker::outbox::task_caller::{outbox_rerun, send_batch_in_caller, send_in_caller};
use crate::broker::outbox::{
    AppOutbox, CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord, OutboxError,
    TaskRerunCommandPayload,
};
use crate::history::enqueue::{PreparedTaskSend, PreparedTaskSendBatch};
use crate::history::rerun::caller::OwnTransaction;
use crate::history::rerun::CallerCommit;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::core::config::app_databases::AppDatabaseName;

/// The outbox error of a failed call: a refusal of the call as it is, a
/// failed statement as a corrupt record with the statement's text.
fn outbox_error_of(error: CallerCallError) -> OutboxError {
    match error {
        CallerCallError::Call(error) => error,
        CallerCallError::Statement(error) => OutboxError::CorruptCommandRecord {
            reason: error.to_string(),
        },
    }
}

/// The outcome of a call whose transaction the test commits: the test drains
/// the notices that it owes itself, so what it owes is dropped here.
fn left_to_the_test<A>(commit: CallerCommit<A>) -> A {
    let (outcome, _owed_drained_by_the_test) = commit.into_parts();
    outcome
}

/// One task send in the open transaction `tx` on the Perennial database.
pub(crate) async fn send_in_caller_tx(
    tx: &mut Transaction<'_>,
    _log: StatementLog,
    app_database: AppDatabaseName,
    item: &PreparedTaskSend,
    mode: SendMode,
    deadline: WorkDeadline,
) -> Result<CallerSendOutcome, OutboxError> {
    let mut own = OwnTransaction::new(tx, deadline);
    let mut run = CallerRun::new(&mut own);
    send_in_caller(&mut run, app_database, item, mode)
        .await
        .map(left_to_the_test)
        .map_err(outbox_error_of)
}

/// One task send batch in the open transaction `tx` on the Perennial database.
pub(crate) async fn send_batch_in_caller_tx(
    tx: &mut Transaction<'_>,
    _log: StatementLog,
    app_database: AppDatabaseName,
    batch: &PreparedTaskSendBatch,
    explicit_command_id: Option<Uuid>,
    mode: SendMode,
    deadline: WorkDeadline,
) -> Result<CallerBatchOutcome, OutboxError> {
    let mut own = OwnTransaction::new(tx, deadline);
    let mut run = CallerRun::new(&mut own);
    send_batch_in_caller(&mut run, app_database, batch, explicit_command_id, mode)
        .await
        .map(left_to_the_test)
        .map_err(outbox_error_of)
}

/// One prepared task rerun into the outbox of a separate app database.
pub(crate) async fn outbox_rerun_prepared_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    command_id: Uuid,
    rerun: &TaskRerunCommandPayload,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let mut own = OwnTransaction::new(app_tx, deadline);
    let mut run = CallerRun::new(&mut own);
    outbox_rerun(&mut run, outbox, command_id, rerun)
        .await
        .map_err(outbox_error_of)
}
