//! The database access of a durable context ([`ContextDatabase`]).
//!
//! The pool of a context is private to this module, and so is the end of a step that
//! the body saw and that is not written yet ([`PendingStepEnd`]). Each access of a
//! durable call goes through one of these doors:
//! - [`ContextDatabase::for_a_transaction`]: a connection that can only begin a
//!   transaction. The pending end is written before it;
//! - [`ContextDatabase::for_a_transaction_that_writes_the_pending_end`]: the same, and
//!   the transaction writes the pending end itself;
//! - [`ContextDatabase::pool_to_write`]: the pool, for code outside the context that
//!   writes what belongs to the run ([`RunWrite`]). The pending end is written before;
//! - [`ContextDatabase::without_a_pending_end`]: the proof [`NoPendingEnd`], which a step
//!   that brings a transaction of its own takes as an argument;
//! - [`ContextDatabase::for_a_read`] and [`ContextDatabase::pool_for`]: work that writes
//!   nothing of the run. [`PoolUse`] is the closed list of the second.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio_postgres::types::ToSql;

use crate::broker::core_rows::{checkout_batch, query_leaf_on, query_on, roll_back, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::{
    BoundStatement, CorePool, IsolationLevel, ParameterType, PooledConnection, Row,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::durable::frontier::PendingStepEnd;
use crate::workflow_engine::durable::step_definitions::{listed_task_on, ListedTask, STEP_TASK};
use crate::workflow_engine::durable::{DurableBodyError, DurableTurnOutcome};
use crate::workflow_engine::leaf_answer::LeafAnswer;

/// The database access of one durable context.
#[derive(Clone)]
pub(super) struct ContextDatabase {
    pool: Arc<CorePool>,
    pending: PendingEnd,
}

/// The end of a step that the body saw and that no transaction committed yet. Every
/// door to a write of the run takes it first.
#[derive(Clone, Default)]
struct PendingEnd(Arc<Mutex<Option<Arc<PendingStepEnd>>>>);

impl PendingEnd {
    fn get(&self) -> Option<Arc<PendingStepEnd>> {
        self.lock().clone()
    }

    /// The end is committed.
    fn clear(&self) {
        *self.lock() = None;
    }

    /// No code panics while it holds the lock; a poisoned lock holds a whole value.
    fn lock(&self) -> MutexGuard<'_, Option<Arc<PendingStepEnd>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Why code outside the context takes its pool, when it writes nothing of the run
/// before the pending end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PoolUse {
    /// A cached registry fact (a retention class, a value name) is read on a miss.
    RegistryRead,
    /// The stored input of a step is read, to name the fields that a replay changed.
    RecordRead,
    /// The registry rows of new end hook targets are written, before the transaction
    /// of the step that names them.
    HookTargets,
    /// The reads that tell a running step that its run stops ([`RunStopWatch`]).
    ///
    /// [`RunStopWatch`]: crate::workflow_engine::durable::run_stop_watch::RunStopWatch
    RunStopWatch,
    /// The pool that a database step gets as the one of the wake-up. The step takes
    /// [`NoPendingEnd`] before it uses it.
    DatabaseStepTarget,
    /// The delivery of a stop to child runs, after the commit that asks for it.
    ChildCascade,
}

/// Why code outside the context takes its pool to write what belongs to the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunWrite {
    /// The transactions of the attempts of an inline step.
    InlineStep,
    /// The end or the release of the wake-up, after its body.
    EndOfWakeUp,
}

/// The proof that no end of a step is pending in the context. Only
/// [`ContextDatabase::without_a_pending_end`] makes it. A step that brings a
/// transaction of its own takes it: without it, the step could end before the end
/// that its body saw.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NoPendingEnd(());

/// A connection that can only begin a transaction.
pub(super) struct TransactionConnection {
    connection: PooledConnection,
    /// The pending end that the transaction writes first.
    joins: PendingEnd,
}

/// A transaction of the context. It is a [`Transaction`] for every statement, and it
/// alone can commit or roll back: no code takes the transaction out of it.
pub(super) struct ContextTransaction<'a> {
    transaction: Transaction<'a>,
    /// The pending end that this transaction wrote.
    wrote: Option<PendingEnd>,
}

/// Why the transaction of a call, or another write of the run, did not begin. Nothing
/// of it is written, and the pending end is pending still.
#[derive(Debug, thiserror::Error)]
pub(super) enum TransactionNotBegun {
    /// The write of the pending end found a leaf of the run gone, so the run is absent.
    /// The transaction that found it is rolled back, and another one finds the same.
    #[error("a leaf of the workflow run is gone")]
    RunAbsent,
    /// The checkout, the begin or the write of the pending end failed.
    /// [`TransactionConnection::begin`] gives this too when the leaf of the steps or of
    /// their events is gone: the entry of the engine reads then whether it is.
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl TransactionNotBegun {
    /// The end of a turn that writes nothing more, because its write did not begin. Pure.
    ///
    /// Errors: the failure of the checkout, of the begin or of the write of the pending
    /// end.
    pub(super) fn into_turn_end(self) -> Result<DurableTurnOutcome, BrokerError> {
        match self {
            Self::RunAbsent => Ok(DurableTurnOutcome::RunAbsent),
            Self::Broker(error) => Err(error),
        }
    }
}

impl From<TransactionNotBegun> for DurableBodyError {
    fn from(not_begun: TransactionNotBegun) -> Self {
        match not_begun {
            TransactionNotBegun::RunAbsent => Self::RunAbsent,
            TransactionNotBegun::Broker(error) => Self::Broker(error),
        }
    }
}

/// A connection for one read in autocommit.
pub(super) struct ReadConnection(PooledConnection);

/// A read that names a leaf, with its parameters.
pub(super) struct LeafRead<'a> {
    pub(super) label: &'static str,
    pub(super) sql: &'a str,
    pub(super) types: &'a [ParameterType],
    pub(super) values: &'a [&'a (dyn ToSql + Sync)],
}

impl ContextDatabase {
    pub(super) fn new(pool: Arc<CorePool>, pending: Option<Arc<PendingStepEnd>>) -> Self {
        Self {
            pool,
            pending: PendingEnd(Arc::new(Mutex::new(pending))),
        }
    }

    /// Writes the pending end in a transaction of its own; does nothing when there is
    /// none.
    ///
    /// Errors: as [`PendingStepEnd::write`], with [`TransactionNotBegun::RunAbsent`] when
    /// a leaf of the run is gone. The end is pending still, so every later write of the
    /// turn meets the same answer.
    pub(super) async fn write_pending_end(&self) -> Result<(), TransactionNotBegun> {
        let Some(pending) = self.pending.get() else {
            return Ok(());
        };
        match pending.write(&self.pool).await? {
            LeafAnswer::Answered(()) => {
                self.pending.clear();
                Ok(())
            }
            LeafAnswer::LeafGone => Err(TransactionNotBegun::RunAbsent),
        }
    }

    /// The deadline of one unit of database work that starts now.
    pub(super) fn work_deadline(&self) -> WorkDeadline {
        self.pool.worker_parent_work_deadline()
    }

    /// A connection for the transaction of a call. `first` names the checkout.
    ///
    /// The pending end is written before it, in a transaction of its own: the call can
    /// lock another run before its own one, and a transaction that wrote the end holds
    /// the lock of its own run already.
    ///
    /// Errors: as [`Self::write_pending_end`], or the checkout failed.
    pub(super) async fn for_a_transaction(
        &self,
        first: &'static TypedStatement,
        deadline: WorkDeadline,
    ) -> Result<TransactionConnection, TransactionNotBegun> {
        self.write_pending_end().await?;
        self.for_a_transaction_that_writes_the_pending_end(first, deadline)
            .await
            .map_err(TransactionNotBegun::Broker)
    }

    /// A connection for a transaction that locks its own run before anything else. The
    /// transaction writes the pending end first, and its commit commits both.
    ///
    /// Errors: the checkout failed.
    pub(super) async fn for_a_transaction_that_writes_the_pending_end(
        &self,
        first: &'static TypedStatement,
        deadline: WorkDeadline,
    ) -> Result<TransactionConnection, BrokerError> {
        let connection = checkout_batch(&self.pool, first, deadline).await?;
        Ok(TransactionConnection {
            connection,
            joins: self.pending.clone(),
        })
    }

    /// A connection for the read `statement`.
    ///
    /// Errors: the checkout failed.
    pub(super) async fn for_a_read(
        &self,
        statement: &'static TypedStatement,
        deadline: WorkDeadline,
    ) -> Result<ReadConnection, BrokerError> {
        checkout_batch(&self.pool, statement, deadline)
            .await
            .map(ReadConnection)
    }

    /// The registry facts of the task `task_name` in the definitions of the version
    /// `workflow_version_id`, for its step `step_seq`.
    ///
    /// Errors: the quarantine `STEP_NOT_IN_DEFINITIONS`; a failed statement.
    pub(super) async fn read_listed_task(
        &self,
        log: StatementLog,
        workflow_version_id: i32,
        step_seq: i32,
        task_name: &str,
    ) -> Result<ListedTask, DurableBodyError> {
        let deadline = self.work_deadline();
        let mut read = self.for_a_read(&STEP_TASK, deadline).await?;
        let version = workflow_version_id;
        listed_task_on(&mut read.0, log, version, step_seq, task_name, deadline).await
    }

    /// Writes the pending end, and gives the proof that none is left.
    ///
    /// Errors: as [`Self::write_pending_end`].
    pub(super) async fn without_a_pending_end(&self) -> Result<NoPendingEnd, TransactionNotBegun> {
        self.write_pending_end().await?;
        Ok(NoPendingEnd(()))
    }

    /// The pool, for code outside the context that does `_write`, after the pending end
    /// is written.
    ///
    /// Errors: as [`Self::write_pending_end`].
    pub(super) async fn pool_to_write(
        &self,
        _write: RunWrite,
    ) -> Result<&Arc<CorePool>, TransactionNotBegun> {
        self.write_pending_end().await?;
        Ok(&self.pool)
    }

    /// The pool, for code outside the context that does `_use`.
    pub(super) const fn pool_for(&self, _use: PoolUse) -> &Arc<CorePool> {
        &self.pool
    }
}

impl TransactionConnection {
    /// Begins the transaction, and writes the pending end in it when there is one.
    ///
    /// Errors: as [`PooledConnection::begin`]; the write of the pending end failed, or
    /// found the leaf of the run gone ([`TransactionNotBegun`]). The transaction
    /// is rolled back, so the caller has none. The caller gives a failure on as the end of
    /// its call, and the entry of the engine reads whether a leaf of the run is gone.
    pub(super) async fn begin(
        &mut self,
        isolation: IsolationLevel,
        deadline: WorkDeadline,
    ) -> Result<ContextTransaction<'_>, TransactionNotBegun> {
        let begun = self.connection.begin(isolation, deadline).await;
        let transaction = begun.map_err(BrokerError::from)?;
        with_the_pending_end(transaction, &self.joins, deadline).await
    }

    /// As [`Self::begin`], for a transaction whose statements can return permits of
    /// claims ([`PooledConnection::begin_owing_permit_returns`]).
    ///
    /// Errors: as [`Self::begin`].
    pub(super) async fn begin_owing_permit_returns(
        &mut self,
        isolation: IsolationLevel,
        deadline: WorkDeadline,
    ) -> Result<ContextTransaction<'_>, TransactionNotBegun> {
        let begun = self
            .connection
            .begin_owing_permit_returns(isolation, deadline)
            .await;
        let transaction = begun.map_err(BrokerError::from)?;
        with_the_pending_end(transaction, &self.joins, deadline).await
    }

    /// The connection itself, for code outside the context that does `_use` after the
    /// transaction of the call committed. It takes the proof that no end is pending.
    pub(super) const fn after_commit_for(
        &mut self,
        _use: PoolUse,
        _written: NoPendingEnd,
    ) -> &mut PooledConnection {
        &mut self.connection
    }
}

/// Writes the pending end that `joins` holds in `transaction`, when there is one.
///
/// Errors: the write failed, or it found the leaf of the run gone
/// ([`TransactionNotBegun`]). The transaction is rolled back.
async fn with_the_pending_end<'a>(
    mut transaction: Transaction<'a>,
    joins: &PendingEnd,
    deadline: WorkDeadline,
) -> Result<ContextTransaction<'a>, TransactionNotBegun> {
    let Some(pending) = joins.get() else {
        return Ok(ContextTransaction {
            transaction,
            wrote: None,
        });
    };
    match pending.write_in(&mut transaction, deadline).await {
        Ok(LeafAnswer::Answered(())) => {}
        Ok(LeafAnswer::LeafGone) => {
            let _rolled_back: Result<(), BrokerError> = roll_back(transaction, deadline).await;
            return Err(TransactionNotBegun::RunAbsent);
        }
        Err(error) => {
            let _rolled_back: Result<(), BrokerError> = roll_back(transaction, deadline).await;
            return Err(TransactionNotBegun::Broker(error));
        }
    }
    Ok(ContextTransaction {
        transaction,
        wrote: Some(joins.clone()),
    })
}

impl<'a> Deref for ContextTransaction<'a> {
    type Target = Transaction<'a>;

    fn deref(&self) -> &Self::Target {
        &self.transaction
    }
}

impl DerefMut for ContextTransaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.transaction
    }
}

impl ContextTransaction<'_> {
    /// Commits the transaction, and with it the pending end that it wrote.
    ///
    /// Errors: as [`Transaction::commit`]. The end is pending still: when the commit
    /// went through all the same, its next write changes nothing.
    pub(super) async fn commit(self, deadline: WorkDeadline) -> Result<(), StatementFailure> {
        self.transaction.commit(deadline).await?;
        if let Some(pending) = self.wrote {
            pending.clear();
        }
        Ok(())
    }

    /// Rolls the transaction back.
    ///
    /// Errors: as [`roll_back`].
    pub(super) async fn roll_back(self, deadline: WorkDeadline) -> Result<(), BrokerError> {
        roll_back(self.transaction, deadline).await
    }
}

impl ReadConnection {
    /// The rows of `statement`.
    ///
    /// Errors: the statement failed.
    pub(super) async fn query(
        &mut self,
        log: StatementLog,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        query_on(&mut self.0, log, statement, deadline).await
    }

    /// The rows of `read`. The connection holds the statement prepared for its leaf
    /// ([`query_leaf_on`]).
    ///
    /// Errors: the statement failed.
    pub(super) async fn query_leaf(
        &mut self,
        log: StatementLog,
        read: LeafRead<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let LeafRead {
            label,
            sql,
            types,
            values,
        } = read;
        query_leaf_on(&mut self.0, log, label, sql, types, values, deadline).await
    }
}
