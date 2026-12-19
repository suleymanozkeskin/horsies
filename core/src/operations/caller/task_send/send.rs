//! The caller-transaction forms of the task sends: `SendTaskInCaller` (v9
//! `transaction.send`, `send_keyed`) and `SendTaskBatchInCaller` (`send_batch`).
//!
//! Each runs the own-pool prelude first (the route priorities of the items),
//! then its statements on the caller's transaction. A failure of the prelude
//! is `TransientError`, `DeployError` or `InvalidCall`: the caller's
//! transaction is untouched. A failure of a statement on the caller's
//! transaction is `CallerTransactionFailed`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    ensure_route_priorities_for_items, ensure_route_priorities_in_tx, SendMode,
};
use crate::broker::outbox::task_caller::{
    outbox_send, outbox_send_batch, send_batch_in_caller_with_origin, send_in_caller_with_origin,
};
use crate::broker::outbox::{
    CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord, HeldCallOrigin,
};
use crate::client::Connected;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::caller::OwedAtCommit;
use crate::core::history::rerun::{CallerCommit, CallerTransaction};
use crate::db::{Transaction, WorkDeadline};
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::task_send::refusals::{
    SEND_BATCH_IN_CALLER_REFUSALS, SEND_IN_CALLER_REFUSALS,
};
use crate::operations::sends::task_send::{SendTask, SendTaskBatch};
use crate::operations::{
    sealed, CallName, CallSite, CallerOperation, LostReplyRepair, OperationFuture, StatementAccess,
};
use crate::refusal::{RefusalCode, RefusalOf, RunId, SubjectTarget};

/// The site of the own-pool prelude of `call`: idempotent writes, so a lost
/// reply is a transient failure.
pub(crate) fn prelude_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The site of the statements of `call` on the caller's transaction.
pub(crate) fn caller_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::CallerTransaction,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The answer of a call queued in the outbox of a separate app database: the
/// caller's transaction owes no notice in `horsies_notice_outbox` (the relay
/// of that database wakes by its own notice or poll).
pub(crate) fn queued<A>(answer: A) -> CallerCommit<A> {
    CallerCommit::new(answer, OwedAtCommit::Nothing)
}

/// What a task send in the caller's transaction answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerSendAnswer {
    /// The call ran on the horsies database: written inline, or held.
    Horsies(CallerSendOutcome),
    /// The call is queued in the outbox of the separate app database.
    Queued { call: DeferredCallRecord },
}

/// What a task send batch in the caller's transaction answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerBatchAnswer {
    /// The call ran on the horsies database: written inline, or held.
    Horsies(CallerBatchOutcome),
    /// The call is queued in the outbox of the separate app database.
    Queued { call: DeferredCallRecord },
}

/// One task send in the caller's transaction.
#[derive(Debug, Clone)]
pub struct SendTaskInCaller {
    send: SendTask,
    database: CallerDatabase,
    app_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

impl SendTaskInCaller {
    /// The send `send` in the caller's transaction on `database`.
    /// `app_database` is the name that a record of the deferred call holds for
    /// a call on the horsies database.
    pub(crate) fn new(
        send: SendTask,
        database: CallerDatabase,
        app_database: AppDatabaseName,
    ) -> Self {
        Self {
            send,
            database,
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This send with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// Runs this send on an open database-step transaction with no extra pool
    /// checkout.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<CallerCommit<CallerSendAnswer>, crate::refusal::Failure> {
        let site = caller_site(CallName::Send);
        let item = self.send.prepared();
        if item.once.is_none() {
            let _ = ensure_route_priorities_in_tx(tx, log, std::slice::from_ref(item), deadline)
                .await
                .map_err(|error| error.failure(&site))?;
        }
        let mut own = crate::core::history::rerun::caller::OwnTransaction::new(tx, deadline);
        let mut run = CallerRun::new(&mut own);
        send_in_caller_with_origin(
            &mut run,
            self.app_database,
            item,
            SendMode::Fresh,
            self.origin,
        )
        .await
        .map(|commit| commit.map(CallerSendAnswer::Horsies))
        .map_err(|error| error.failure(&site))
    }
}

impl sealed::Sealed for SendTaskInCaller {}

impl CallerOperation for SendTaskInCaller {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = SEND_IN_CALLER_REFUSALS;
    type Answer = CallerSendAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.send.task_run_id()))
    }

    /// Writes the send inline (unkeyed, same database), holds it (keyed, same
    /// database) or queues it in the outbox (separate app database). Never
    /// commits and never rolls back `caller`.
    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<CallerSendAnswer>> {
        Box::pin(async move {
            let prelude = prelude_site(CallName::Send);
            let site = caller_site(CallName::Send);
            let item = self.send.prepared();
            let mut run = CallerRun::new(caller);
            match &self.database {
                CallerDatabase::Horsies => {
                    if item.once.is_none() {
                        let pools = on.open_pools().map_err(|error| error.failure(&prelude))?;
                        ensure_route_priorities_for_items(
                            pools.main(),
                            on.statement_log(),
                            std::slice::from_ref(item),
                        )
                        .await
                        .map_err(|error| error.failure(&prelude))?;
                    }
                    send_in_caller_with_origin(
                        &mut run,
                        self.app_database.clone(),
                        item,
                        SendMode::Fresh,
                        self.origin,
                    )
                    .await
                    .map(|commit| commit.map(CallerSendAnswer::Horsies))
                    .map_err(|error| error.failure(&site))
                }
                CallerDatabase::App(outbox) => outbox_send(&mut run, outbox, item)
                    .await
                    .map(|call| queued(CallerSendAnswer::Queued { call }))
                    .map_err(|error| error.failure(&site)),
            }
        })
    }
}

/// One task send batch in the caller's transaction.
#[derive(Debug, Clone)]
pub struct SendTaskBatchInCaller {
    batch: SendTaskBatch,
    database: CallerDatabase,
    app_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

impl SendTaskBatchInCaller {
    /// The batch `batch` in the caller's transaction on `database`.
    pub(crate) fn new(
        batch: SendTaskBatch,
        database: CallerDatabase,
        app_database: AppDatabaseName,
    ) -> Self {
        Self {
            batch,
            database,
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This send batch with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// Runs this send batch on an open database-step transaction with no extra
    /// pool checkout.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<CallerCommit<CallerBatchAnswer>, crate::refusal::Failure> {
        let site = caller_site(CallName::SendBatch);
        let batch = self.batch.prepared();
        if batch.items.iter().all(|item| item.once.is_none()) {
            let _ = ensure_route_priorities_in_tx(tx, log, &batch.items, deadline)
                .await
                .map_err(|error| error.failure(&site))?;
        }
        let mut own = crate::core::history::rerun::caller::OwnTransaction::new(tx, deadline);
        let mut run = CallerRun::new(&mut own);
        send_batch_in_caller_with_origin(
            &mut run,
            self.app_database,
            batch,
            None,
            SendMode::Fresh,
            self.origin,
        )
        .await
        .map(|commit| commit.map(CallerBatchAnswer::Horsies))
        .map_err(|error| error.failure(&site))
    }
}

impl sealed::Sealed for SendTaskBatchInCaller {}

impl CallerOperation for SendTaskBatchInCaller {
    const CALL: CallName = CallName::SendBatch;
    const REFUSALS: &'static [RefusalCode] = SEND_BATCH_IN_CALLER_REFUSALS;
    type Answer = CallerBatchAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    /// As [`SendTaskInCaller::apply`], for the whole batch: inline when every
    /// item is unkeyed, held as one command when any item is keyed.
    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<CallerBatchAnswer>> {
        Box::pin(async move {
            let prelude = prelude_site(CallName::SendBatch);
            let site = caller_site(CallName::SendBatch);
            let batch = self.batch.prepared();
            let mut run = CallerRun::new(caller);
            match &self.database {
                CallerDatabase::Horsies => {
                    if batch.items.iter().all(|item| item.once.is_none()) {
                        let pools = on.open_pools().map_err(|error| error.failure(&prelude))?;
                        ensure_route_priorities_for_items(
                            pools.main(),
                            on.statement_log(),
                            &batch.items,
                        )
                        .await
                        .map_err(|error| error.failure(&prelude))?;
                    }
                    send_batch_in_caller_with_origin(
                        &mut run,
                        self.app_database.clone(),
                        batch,
                        None,
                        SendMode::Fresh,
                        self.origin,
                    )
                    .await
                    .map(|commit| commit.map(CallerBatchAnswer::Horsies))
                    .map_err(|error| error.failure(&site))
                }
                CallerDatabase::App(outbox) => outbox_send_batch(&mut run, outbox, batch, None)
                    .await
                    .map(|call| queued(CallerBatchAnswer::Queued { call }))
                    .map_err(|error| error.failure(&site)),
            }
        })
    }
}
