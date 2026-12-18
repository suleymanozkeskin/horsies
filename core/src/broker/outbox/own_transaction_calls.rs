//! The task calls of a caller's transaction, run on the core's own
//! transaction: test helpers that hold a call and leave the commit to the test.
//!
//! The one implementation of each call is in
//! [`task_caller`](super::task_caller); these helpers wrap a core
//! [`Transaction`] as a caller's transaction ([`OwnTransaction`]) and give the
//! result as an [`OutboxError`].

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::SendMode;
use crate::broker::outbox::task_caller::{
    outbox_rerun, outbox_send, outbox_send_batch, send_batch_in_caller, send_in_caller,
};
use crate::broker::outbox::{
    AppOutbox, CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord, OutboxError,
    TaskRerunCommandPayload,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::enqueue::{PreparedTaskSend, PreparedTaskSendBatch};
use crate::core::history::rerun::caller::OwnTransaction;
use crate::core::history::rerun::CallerCommit;
use crate::db::{Transaction, WorkDeadline};
use crate::operations::caller::call_error::CallerCallError;
use crate::operations::caller::runner::CallerRun;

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

/// One task send in the open transaction `tx` on the horsies database.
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

/// One task send batch in the open transaction `tx` on the horsies database.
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

/// One task send into the outbox of a separate app database, in the open
/// transaction `app_tx` there.
pub(crate) async fn outbox_send_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    item: &PreparedTaskSend,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let mut own = OwnTransaction::new(app_tx, deadline);
    let mut run = CallerRun::new(&mut own);
    outbox_send(&mut run, outbox, item)
        .await
        .map_err(outbox_error_of)
}

/// One task send batch into the outbox of a separate app database.
pub(crate) async fn outbox_send_batch_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    batch: &PreparedTaskSendBatch,
    explicit_command_id: Option<Uuid>,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let mut own = OwnTransaction::new(app_tx, deadline);
    let mut run = CallerRun::new(&mut own);
    outbox_send_batch(&mut run, outbox, batch, explicit_command_id)
        .await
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
