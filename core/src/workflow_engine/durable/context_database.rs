//! The database access of a durable context ([`ContextDatabase`]).
//!
//! The pool of a context is private to this module, so each access of a durable
//! call goes through one of its three doors:
//! - [`ContextDatabase::for_a_transaction`]: a connection that can only begin a
//!   transaction. Every record of a call is written in such a transaction;
//! - [`ContextDatabase::for_a_read`]: a connection that runs one statement in
//!   autocommit. The caller gives it a statement that only reads;
//! - [`ContextDatabase::pool_for`]: the pool itself, for code outside the context
//!   that takes one. [`PoolUse`] is the closed list of these uses.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use tokio_postgres::types::ToSql;

use crate::broker::core_rows::{checkout_batch, query_on, query_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::{
    BoundStatement, CorePool, IsolationLevel, ParameterType, PooledConnection, Row,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::durable::step_definitions::{listed_task_on, ListedTask, STEP_TASK};
use crate::workflow_engine::durable::DurableBodyError;

/// The database access of one durable context.
#[derive(Clone)]
pub(super) struct ContextDatabase {
    pool: Arc<CorePool>,
}

/// Why code outside the context takes its pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PoolUse {
    /// A cached registry fact (a retention class, a value name) is read on a miss.
    RegistryRead,
    /// The stored input of a step is read, to name the fields that a replay changed.
    RecordRead,
    /// The registry rows of new end hook targets are written, before the transaction
    /// of the step that names them.
    HookTargets,
    /// The transactions of the attempts of an inline step.
    InlineStep,
    /// The transaction of a database step on the pool of the wake-up.
    DatabaseStep,
    /// The reads that tell a running step that its run stops ([`RunStopWatch`]).
    ///
    /// [`RunStopWatch`]: crate::workflow_engine::durable::run_stop_watch::RunStopWatch
    RunStopWatch,
    /// The delivery of a stop to child runs, after the commit that asks for it.
    ChildCascade,
    /// The end or the release of the wake-up, after its body.
    EndOfWakeUp,
}

/// A connection that can only begin a transaction.
pub(super) struct TransactionConnection(PooledConnection);

/// A connection for one read in autocommit.
pub(super) struct ReadConnection(PooledConnection);

/// An unnamed statement with its parameters: a statement that names a leaf.
pub(super) struct UnnamedRead<'a> {
    pub(super) label: &'static str,
    pub(super) sql: &'a str,
    pub(super) types: &'a [ParameterType],
    pub(super) values: &'a [&'a (dyn ToSql + Sync)],
}

impl ContextDatabase {
    pub(super) const fn new(pool: Arc<CorePool>) -> Self {
        Self { pool }
    }

    /// The deadline of one unit of database work that starts now.
    pub(super) fn work_deadline(&self) -> WorkDeadline {
        self.pool.worker_parent_work_deadline()
    }

    /// A connection for the transaction of a call. `first` names the checkout.
    ///
    /// Errors: the checkout failed.
    pub(super) async fn for_a_transaction(
        &self,
        first: &'static TypedStatement,
        deadline: WorkDeadline,
    ) -> Result<TransactionConnection, BrokerError> {
        checkout_batch(&self.pool, first, deadline)
            .await
            .map(TransactionConnection)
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

    /// The pool, for code outside the context that does `_use`.
    pub(super) const fn pool_for(&self, _use: PoolUse) -> &Arc<CorePool> {
        &self.pool
    }
}

impl TransactionConnection {
    /// Begins the transaction.
    ///
    /// Errors: as [`PooledConnection::begin`].
    pub(super) async fn begin(
        &mut self,
        isolation: IsolationLevel,
        deadline: WorkDeadline,
    ) -> Result<Transaction<'_>, StatementFailure> {
        self.0.begin(isolation, deadline).await
    }

    /// The connection itself, for code outside the context that does `_use` after the
    /// transaction of the call committed.
    pub(super) const fn after_commit_for(&mut self, _use: PoolUse) -> &mut PooledConnection {
        &mut self.0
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

    /// The rows of the unnamed statement `read`.
    ///
    /// Errors: the statement failed.
    pub(super) async fn query_unnamed(
        &mut self,
        log: StatementLog,
        read: UnnamedRead<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let UnnamedRead {
            label,
            sql,
            types,
            values,
        } = read;
        query_unnamed_on(&mut self.0, log, label, sql, types, values, deadline).await
    }
}
