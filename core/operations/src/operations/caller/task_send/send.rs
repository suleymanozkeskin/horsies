//! The caller-transaction forms of the task sends: `SendTaskInCaller` (v9
//! `transaction.send`, `send_keyed`) and `SendTaskBatchInCaller` (`send_batch`).
//!
//! A send of one task with no key is first tried as one call of a function of the
//! schema on the caller's transaction
//! ([`send_in_caller_by_one_call`]): one round trip, and nothing on the own pool. The function
//! writes the ids that a read of the registry gave, so a send whose maker read none skips it.
//! When that writes nothing, the send goes on as every other one: the own-pool
//! prelude (the options that the registry gives now, and the route priorities of the
//! items), then its statements on the caller's transaction. A failure of the prelude
//! is `TransientError`, `DeployError` or `InvalidCall`: the caller's
//! transaction holds nothing of the send. A failure of a statement on the caller's
//! transaction is `CallerTransactionFailed`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::task_send::refusals::{
    SEND_BATCH_IN_CALLER_REFUSALS, SEND_IN_CALLER_REFUSALS,
};
use crate::operations::caller::workflow_start::answer::held_failure;
use crate::operations::sends::task_send::{SendTask, SendTaskBatch};
use crate::operations::{
    CallName, CallSite, CallerOperation, LostReplyRepair, OperationFuture, StatementAccess,
};
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    ensure_route_priorities_for_items, ensure_route_priorities_in_tx, SendMode,
};
use perennial_core_store::broker::outbox::call_names::OutboxRow;
use perennial_core_store::broker::outbox::task_caller::{
    commit_of_one_call, send_batch_in_caller_with_origin, send_in_caller_by_one_call,
    send_in_caller_with_origin, FunctionSend, KnownOfRegistry, SentRun,
};
use perennial_core_store::broker::outbox::{
    CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord, HeldCallOrigin,
};
use perennial_core_store::history::enqueue::PreparedTaskSend;
use perennial_core_store::history::rerun::caller::OwedAtCommit;
use perennial_core_store::history::rerun::{CallerCommit, CallerTransaction};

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
/// caller's transaction owes no notice in `perennial_notice_outbox` (the relay
/// of that database wakes by its own notice or poll).
pub(crate) fn queued<A>(answer: A) -> CallerCommit<A> {
    CallerCommit::new(answer, OwedAtCommit::Nothing)
}

/// What a task send in the caller's transaction answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerSendAnswer {
    /// The call ran on the Perennial database: written inline, or held.
    Engine(CallerSendOutcome),
    /// The call is queued in the outbox of the separate app database.
    Queued { call: DeferredCallRecord },
}

/// What a task send batch in the caller's transaction answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerBatchAnswer {
    /// The call ran on the Perennial database: written inline, or held.
    Engine(CallerBatchOutcome),
    /// The call is queued in the outbox of the separate app database.
    Queued { call: DeferredCallRecord },
}

/// What a task send in the caller's transaction carries, by where it is
/// written. A prepared send is written on the Perennial database (inline, or
/// held). A send on a separate app database is the outbox row in the names
/// form, built at the call: it has no prepared send.
#[derive(Debug, Clone)]
enum SendSource {
    Prepared(Box<SendTask>),
    Outbox(Box<OutboxRow>),
}

/// One task send in the caller's transaction.
#[derive(Debug, Clone)]
pub struct SendTaskInCaller {
    source: SendSource,
    app_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

impl SendTaskInCaller {
    /// The send `send` in the caller's transaction on the Perennial database.
    /// `app_database` is the name that a record of the held call holds.
    pub fn new(send: SendTask, app_database: AppDatabaseName) -> Self {
        Self {
            source: SendSource::Prepared(Box::new(send)),
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This send with its held-call origin (a database step). Pure.
    pub const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// The outbox call `row` in the caller's transaction on a separate app
    /// database.
    pub fn new_outbox(row: OutboxRow, app_database: AppDatabaseName) -> Self {
        Self {
            source: SendSource::Outbox(Box::new(row)),
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    fn send(&self) -> &SendTask {
        match &self.source {
            SendSource::Prepared(send) => send,
            SendSource::Outbox(_) => {
                panic!("SendTaskInCaller: an outbox call has no prepared send")
            }
        }
    }

    /// Writes `send` on the Perennial database in the transaction of `run`: inline for a
    /// send with no key, else held.
    async fn write<T: CallerTransaction>(
        &self,
        send: &SendTask,
        on: &Connected,
        run: &mut CallerRun<'_, T>,
    ) -> Result<CallerCommit<CallerSendAnswer>, Failure> {
        let prelude = prelude_site(CallName::Send);
        if send.prepared().once.is_some() {
            return self.write_by_statements(send.prepared(), run).await;
        }
        let pools = on.open_pools().map_err(|error| error.failure(&prelude))?;
        let class = send.prepared().retention_class_id;
        let has_id_ranges = pools
            .main()
            .retention_class_cache()
            .class_has_ranges(RetentionFamily::Task, class);
        if let Some(sent) = self.write_by_one_call(send, has_id_ranges, run).await? {
            return Ok(sent);
        }
        let item = send.prepared_now(on, &prelude).await?;
        ensure_route_priorities_for_items(
            pools.main(),
            on.statement_log(),
            std::slice::from_ref(&*item),
        )
        .await
        .map_err(|error| error.failure(&prelude))?;
        self.write_by_statements(&item, run).await
    }

    /// Writes `send`, which has no key, by one call of the function of the schema.
    /// `has_id_ranges` says whether its retention class has id ranges, when the sender knows it.
    /// `None`: nothing is written, and the statements answer the send.
    async fn write_by_one_call<T: CallerTransaction>(
        &self,
        send: &SendTask,
        has_id_ranges: Option<bool>,
        run: &mut CallerRun<'_, T>,
    ) -> Result<Option<CallerCommit<CallerSendAnswer>>, Failure> {
        let Some(read) = send.read_of_the_registry() else {
            return Ok(None);
        };
        let (item, known) = (
            send.prepared(),
            KnownOfRegistry {
                has_id_ranges,
                read,
            },
        );
        match send_in_caller_by_one_call(run, item, known, self.origin)
            .await
            .map_err(|error| error.failure(&caller_site(CallName::Send)))?
        {
            FunctionSend::Sent(sent) => Ok(Some(self.answer_of(item, sent))),
            FunctionSend::NotWritten => Ok(None),
        }
    }

    /// The answer of `item`, which one call of the function wrote as `sent`. Pure.
    fn answer_of(&self, item: &PreparedTaskSend, sent: SentRun) -> CallerCommit<CallerSendAnswer> {
        commit_of_one_call(self.app_database.clone(), item, sent).map(CallerSendAnswer::Engine)
    }

    /// Writes `item` with the statements of a send in the caller's transaction.
    async fn write_by_statements<T: CallerTransaction>(
        &self,
        item: &PreparedTaskSend,
        run: &mut CallerRun<'_, T>,
    ) -> Result<CallerCommit<CallerSendAnswer>, Failure> {
        let database = self.app_database.clone();
        send_in_caller_with_origin(run, database, item, SendMode::Fresh, self.origin)
            .await
            .map(|commit| commit.map(CallerSendAnswer::Engine))
            .map_err(|error| error.failure(&caller_site(CallName::Send)))
    }

    /// Runs this send on an open database-step transaction with no extra pool
    /// checkout.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<CallerCommit<CallerSendAnswer>, perennial_core_model::refusal::Failure> {
        let site = caller_site(CallName::Send);
        let item = self.send().prepared();
        if item.once.is_none() {
            let mut own =
                perennial_core_store::history::rerun::caller::OwnTransaction::new(tx, deadline);
            let mut run = CallerRun::new(&mut own);
            if let Some(sent) = self.write_by_one_call(self.send(), None, &mut run).await? {
                return Ok(sent);
            }
            let _ = ensure_route_priorities_in_tx(tx, log, std::slice::from_ref(item), deadline)
                .await
                .map_err(|error| error.failure(&site))?;
        }
        let mut own =
            perennial_core_store::history::rerun::caller::OwnTransaction::new(tx, deadline);
        let mut run = CallerRun::new(&mut own);
        send_in_caller_with_origin(
            &mut run,
            self.app_database.clone(),
            item,
            SendMode::Fresh,
            self.origin,
        )
        .await
        .map(|commit| commit.map(CallerSendAnswer::Engine))
        .map_err(|error| error.failure(&site))
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for SendTaskInCaller {}

impl CallerOperation for SendTaskInCaller {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = SEND_IN_CALLER_REFUSALS;
    type Answer = CallerSendAnswer;

    fn target(&self) -> SubjectTarget {
        match &self.source {
            SendSource::Prepared(send) => SubjectTarget::Run(RunId::Task(send.task_run_id())),
            SendSource::Outbox(row) => SubjectTarget::Run(RunId::Task(
                perennial_core_model::refusal::TaskRunId::new(row.command_id),
            )),
        }
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.source, SendSource::Outbox(_))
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
            let site = caller_site(CallName::Send);
            let mut run = CallerRun::of_client(caller, on);
            match &self.source {
                SendSource::Prepared(send) => self.write(send, on, &mut run).await,
                SendSource::Outbox(row) => (**row)
                    .clone()
                    .write(&mut run)
                    .await
                    .map(|call| queued(CallerSendAnswer::Queued { call }))
                    .map_err(|error| held_failure(error, &site)),
            }
        })
    }
}

/// One task send batch in the caller's transaction.
#[derive(Debug, Clone)]
enum BatchSource {
    Prepared(Box<SendTaskBatch>),
    Outbox(Box<OutboxRow>),
}

/// One task send batch in the caller's transaction.
#[derive(Debug, Clone)]
pub struct SendTaskBatchInCaller {
    source: BatchSource,
    app_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

impl SendTaskBatchInCaller {
    /// The batch `batch` in the caller's transaction on the Perennial database.
    pub fn new(batch: SendTaskBatch, app_database: AppDatabaseName) -> Self {
        Self {
            source: BatchSource::Prepared(Box::new(batch)),
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This send batch with its held-call origin (a database step). Pure.
    pub const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// The outbox call `row` in the caller's transaction on a separate app
    /// database.
    pub fn new_outbox(row: OutboxRow, app_database: AppDatabaseName) -> Self {
        Self {
            source: BatchSource::Outbox(Box::new(row)),
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    fn batch(&self) -> &SendTaskBatch {
        match &self.source {
            BatchSource::Prepared(batch) => batch,
            BatchSource::Outbox(_) => {
                panic!("SendTaskBatchInCaller: an outbox call has no prepared batch")
            }
        }
    }

    /// Runs this send batch on an open database-step transaction with no extra
    /// pool checkout.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<CallerCommit<CallerBatchAnswer>, perennial_core_model::refusal::Failure> {
        let site = caller_site(CallName::SendBatch);
        let batch = self.batch().prepared();
        if batch.items.iter().all(|item| item.once.is_none()) {
            let _ = ensure_route_priorities_in_tx(tx, log, &batch.items, deadline)
                .await
                .map_err(|error| error.failure(&site))?;
        }
        let mut own =
            perennial_core_store::history::rerun::caller::OwnTransaction::new(tx, deadline);
        let mut run = CallerRun::new(&mut own);
        send_batch_in_caller_with_origin(
            &mut run,
            self.app_database.clone(),
            batch,
            None,
            SendMode::Fresh,
            self.origin,
        )
        .await
        .map(|commit| commit.map(CallerBatchAnswer::Engine))
        .map_err(|error| error.failure(&site))
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for SendTaskBatchInCaller {}

impl CallerOperation for SendTaskBatchInCaller {
    const CALL: CallName = CallName::SendBatch;
    const REFUSALS: &'static [RefusalCode] = SEND_BATCH_IN_CALLER_REFUSALS;
    type Answer = CallerBatchAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.source, BatchSource::Outbox(_))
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
            let mut run = CallerRun::of_client(caller, on);
            match &self.source {
                BatchSource::Prepared(batch) => {
                    let batch = batch.prepared();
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
                    .map(|commit| commit.map(CallerBatchAnswer::Engine))
                    .map_err(|error| error.failure(&site))
                }
                BatchSource::Outbox(row) => (**row)
                    .clone()
                    .write(&mut run)
                    .await
                    .map(|call| queued(CallerBatchAnswer::Queued { call }))
                    .map_err(|error| held_failure(error, &site)),
            }
        })
    }
}
