//! Transactions on a checked-out connection.
//!
//! [`PooledConnection::begin`] sends `BEGIN` and returns a [`Transaction`]
//! that holds the connection until [`Transaction::commit`] or
//! [`Transaction::rollback`]. Statements in it have the usual three outcomes;
//! nothing of them is committed before `COMMIT` succeeds.
//!
//! `COMMIT` has the three outcomes too:
//! - `Ok`: committed.
//! - `StatementRefused`: the server refused the `COMMIT` (for example a
//!   deferred constraint or a serialization failure). Nothing committed; the
//!   connection stays usable.
//! - `NotSent`: `COMMIT` was not sent, because a statement of the transaction
//!   failed (the transaction is rolled back) or the connection was discarded.
//!   Nothing committed.
//! - `OutcomeUnknown`: the `COMMIT` reply was lost. The transaction may have
//!   committed.
//!
//! A transaction dropped while open discards its connection: no `ROLLBACK`
//! can be awaited in a drop, and an open transaction must not wait in the
//! pool with its locks. The server rolls it back when the socket closes. Call
//! [`Transaction::rollback`] to keep the connection.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::Row;
use uuid::Uuid;

use super::claim_of_call::{is_claim_of_call_locked, HeldByAnother};
use super::ddl::PartitionDdl;
use super::deadline::{WorkDeadline, WORST_END_AFTER_DEADLINE};
use super::failure::{AbortedBy, NotSentCause, StatementFailure};
use super::feed_tap::{FeedTap, TappedGroup, READ_OWN_GROUPS};
use super::idle_transaction::IdleBoundAtBegin;
use super::pool::{CancelTarget, LateCancel, PooledConnection, SessionSetup};
use super::statement::{BoundStatement, CountedFirstRows, CountedRows, ParameterType, SqlScript};
use crate::broker::migrations::proof::{InstallLockHeld, SchemaChange};
use crate::broker::retention_class_cache::RetentionClassCache;
use crate::core::history::rerun::SqlStateOf;

/// The isolation level of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationLevel {
    /// `BEGIN` alone: the server's `default_transaction_isolation`.
    ServerDefault,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

/// The name of `COMMIT` in errors and logs: the
/// [`StatementFailure::statement`] of a failed [`Transaction::commit`].
pub const COMMIT_STATEMENT_NAME: &str = "commit";

/// The name of `BEGIN` (each isolation level) in errors and logs.
pub(crate) const BEGIN_STATEMENT_NAME: &str = "begin";

/// The name of `ROLLBACK` in errors and logs.
pub(crate) const ROLLBACK_STATEMENT_NAME: &str = "rollback";

/// What a statement failure of a transaction leaves of the transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailedTransactionOutcome {
    /// Nothing of the transaction committed.
    NotCommitted,
    /// The reply to `COMMIT` was lost: the transaction may have committed.
    Unknown,
}

impl FailedTransactionOutcome {
    /// The outcome of the transaction that `failure` ended: a failure of
    /// [`PooledConnection::begin`], of a statement of the [`Transaction`], or
    /// of [`Transaction::commit`]. Only a lost reply to `COMMIT` leaves it
    /// unknown: a lost reply to an earlier statement discards the connection
    /// with the transaction open, and the server rolls it back. A statement
    /// outside a transaction is not in this rule: a lost reply to it can have
    /// committed it. Pure.
    pub fn of(failure: &StatementFailure) -> Self {
        match failure {
            StatementFailure::OutcomeUnknown { statement, .. }
                if *statement == COMMIT_STATEMENT_NAME =>
            {
                Self::Unknown
            }
            StatementFailure::OutcomeUnknown { .. }
            | StatementFailure::NotSent { .. }
            | StatementFailure::StatementRefused { .. } => Self::NotCommitted,
        }
    }
}

/// The feed groups that a transaction wrote, and the tap that keeps them when
/// it commits.
type OwnFeedGroups = (Arc<FeedTap>, Vec<TappedGroup>);

/// What a rollback does with the advisory locks that the SQL of the transaction took for the
/// session (`pg_advisory_lock`). A rollback alone keeps them, on a connection that a pool uses
/// again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionLocks {
    /// `ROLLBACK` alone. Statements of the core take no such lock, and behind PgBouncer in
    /// transaction mode the server session holds locks of other clients too.
    Kept,
    /// The same message releases each of them, for a transaction that ran SQL of the user.
    Released,
}

/// A transaction-control command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TransactionCommand {
    Begin(IsolationLevel),
    Commit,
    Rollback(SessionLocks),
}

impl TransactionCommand {
    /// The name of the command in errors and logs.
    pub(crate) fn name(self) -> &'static str {
        match self {
            TransactionCommand::Begin(_) => BEGIN_STATEMENT_NAME,
            TransactionCommand::Commit => COMMIT_STATEMENT_NAME,
            TransactionCommand::Rollback(_) => ROLLBACK_STATEMENT_NAME,
        }
    }

    pub(crate) fn sql(self) -> &'static str {
        match self {
            TransactionCommand::Begin(IsolationLevel::ServerDefault) => "BEGIN",
            TransactionCommand::Begin(IsolationLevel::ReadCommitted) => {
                "BEGIN ISOLATION LEVEL READ COMMITTED"
            }
            TransactionCommand::Begin(IsolationLevel::RepeatableRead) => {
                "BEGIN ISOLATION LEVEL REPEATABLE READ"
            }
            TransactionCommand::Begin(IsolationLevel::Serializable) => {
                "BEGIN ISOLATION LEVEL SERIALIZABLE"
            }
            TransactionCommand::Commit => "COMMIT",
            TransactionCommand::Rollback(SessionLocks::Kept) => "ROLLBACK",
            TransactionCommand::Rollback(SessionLocks::Released) => {
                "ROLLBACK; SELECT pg_catalog.pg_advisory_unlock_all()"
            }
        }
    }

    /// The text that goes to the server for a command of the unit of work with
    /// `deadline`. Where `idle` says so, a `BEGIN` also sets the bound of the idle
    /// transaction, in the same message: the time left of the unit, and the longest
    /// end of a statement after its deadline
    /// ([`IdleBoundAtBegin::statement_after_begin`]). The two statements are one
    /// `Query` message of the simple query protocol, which the server answers with one
    /// `ReadyForQuery`: no pipeline, which a transaction pooler may not keep on one
    /// server session. Reads the monotonic clock.
    pub(crate) fn text(self, idle: IdleBoundAtBegin, deadline: WorkDeadline) -> Cow<'static, str> {
        let sql = self.sql();
        let set_bound = match self {
            TransactionCommand::Begin(_) => {
                let left = deadline.left().unwrap_or(Duration::ZERO);
                idle.statement_after_begin(left.saturating_add(WORST_END_AFTER_DEADLINE))
            }
            TransactionCommand::Commit | TransactionCommand::Rollback(_) => None,
        };
        match set_bound {
            Some(set_bound) => Cow::Owned(format!("{sql}; {set_bound}")),
            None => Cow::Borrowed(sql),
        }
    }
}

/// The stage of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransactionState {
    /// Statements may run.
    Open,
    /// Only a rollback is possible: the server refused a statement of the
    /// transaction, or a call of horsies in it was refused.
    Aborted { by: AbortedBy },
    /// The connection was discarded; the server ends the transaction when
    /// the socket closes.
    Broken,
    /// Committed, rolled back, or refused at `COMMIT`.
    Ended,
}

/// An open transaction. It holds its connection until it ends.
pub struct Transaction<'c> {
    connection: &'c mut PooledConnection,
    state: TransactionState,
    /// The workflow run whose end facts this transaction may write. The
    /// commit hook reads the end-fact rows this transaction wrote before
    /// `COMMIT` and submits their spans after it succeeds.
    span_watch: Option<(Uuid, i16)>,
}

/// How [`Transaction::rollback`] ended.
#[derive(Debug)]
pub enum RollbackOutcome {
    /// The server rolled the transaction back; the connection stays usable.
    RolledBack,
    /// The connection was discarded; the server rolls the transaction back
    /// when the socket closes. Nothing of it committed.
    ConnectionDiscarded(DiscardReason),
}

/// Why a rollback ended with a discarded connection.
#[derive(Debug)]
pub enum DiscardReason {
    /// An earlier failure of the transaction discarded the connection.
    EarlierFailure,
    /// The `ROLLBACK` failed.
    RollbackFailed(StatementFailure),
}

impl PooledConnection {
    /// Sends `BEGIN` with the isolation level and opens a transaction.
    /// `BEGIN`, each statement, `COMMIT` and `ROLLBACK` take the deadline of
    /// the unit of work: the caller passes the same value to all of them.
    ///
    /// Errors: the three outcomes of the `BEGIN` statement. After an error
    /// no transaction is open; a discarded connection runs nothing more.
    pub async fn begin(
        &mut self,
        isolation: IsolationLevel,
        deadline: WorkDeadline,
    ) -> Result<Transaction<'_>, StatementFailure> {
        self.command(TransactionCommand::Begin(isolation), deadline)
            .await?;
        Ok(Transaction {
            connection: self,
            state: TransactionState::Open,
            span_watch: None,
        })
    }
}

impl Transaction<'_> {
    /// Marks the workflow run whose run, wake-up, step or wait end facts this
    /// transaction writes. Before `COMMIT` the commit hook reads the end-fact
    /// rows that this transaction wrote; after the commit it builds and
    /// submits their span records.
    pub(crate) fn watch_spans(&mut self, workflow_run_id: Uuid, retention_class_id: i16) {
        self.span_watch = Some((workflow_run_id, retention_class_id));
    }

    /// The retention classes that the connections of the pool read.
    pub(crate) fn retention_class_cache(&self) -> &RetentionClassCache {
        self.connection.retention_class_cache()
    }

    /// Where a cancel request for the statements of this transaction goes.
    pub(crate) fn cancel_target(&self) -> CancelTarget {
        self.connection.cancel_target()
    }

    /// Records that another task sent a cancel request to the
    /// [`Transaction::cancel_target`] of this transaction
    /// ([`LateCancel::Possible`]): the connection serves no later checkout.
    pub(crate) fn expect_late_cancel(&mut self) {
        self.connection.expect_late_cancel();
    }

    /// Whether a cancel request of another task can still end a statement of
    /// this transaction.
    pub(crate) fn late_cancel(&self) -> LateCancel {
        self.connection.late_cancel()
    }

    /// Runs one statement in the transaction and reads every row.
    ///
    /// A failure aborts the transaction (`StatementRefused`) or breaks it
    /// (the connection was discarded); later statements are not sent.
    pub async fn query(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let name = statement.statement().name();
        self.ensure_open(name)?;
        let result = self.connection.query(statement, deadline).await;
        self.observe(name, &result);
        result
    }

    /// Runs one statement in the transaction and reads the count of affected
    /// rows. Failures as in [`Transaction::query`].
    pub async fn execute(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        let name = statement.statement().name();
        self.ensure_open(name)?;
        let result = self.connection.execute(statement, deadline).await;
        self.observe(name, &result);
        result
    }

    /// Runs a leaf-targeted query in the transaction using the unnamed
    /// statement protocol, and reads every row and the count of the command.
    /// Failures as in [`Transaction::query`].
    pub(crate) async fn query_unnamed(
        &mut self,
        name: &'static str,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&(dyn tokio_postgres::types::ToSql + Sync)],
        deadline: WorkDeadline,
    ) -> Result<CountedRows, StatementFailure> {
        self.ensure_open(name)?;
        let result = self
            .connection
            .query_unnamed(name, sql, parameter_types, values, deadline)
            .await;
        self.observe(name, &result);
        result
    }

    /// Runs a statement in the transaction as [`Transaction::query_unnamed`]
    /// and keeps the first `most` rows of its answer. It reads the answer to
    /// its end and counts every row, so the transaction stays open.
    pub(crate) async fn query_first_rows_unnamed(
        &mut self,
        name: &'static str,
        sql: &str,
        parameters: &[(ParameterType, &(dyn tokio_postgres::types::ToSql + Sync))],
        most: usize,
        deadline: WorkDeadline,
    ) -> Result<CountedFirstRows, StatementFailure> {
        self.ensure_open(name)?;
        let result = self
            .connection
            .query_first_rows_unnamed(name, sql, parameters, most, deadline)
            .await;
        self.observe(name, &result);
        result
    }

    /// Runs a leaf-targeted statement in the transaction using the unnamed
    /// statement protocol and reads the count of affected rows. Failures as
    /// in [`Transaction::query`].
    pub(crate) async fn execute_unnamed(
        &mut self,
        name: &'static str,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&(dyn tokio_postgres::types::ToSql + Sync)],
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        self.ensure_open(name)?;
        let result = self
            .connection
            .execute_unnamed(name, sql, parameter_types, values, deadline)
            .await;
        self.observe(name, &result);
        result
    }

    /// Runs in the transaction a query whose text names a leaf and that runs
    /// for each job or step, as [`PooledConnection::query_leaf`]: the
    /// connection holds the statement prepared after its first use, also
    /// when the transaction rolls back. Failures as in [`Transaction::query`]:
    /// a refusal, also the one for a leaf that is gone (`42P01`), ends the
    /// transaction, so the caller does not run the statement again in it.
    pub(crate) async fn query_leaf(
        &mut self,
        name: &'static str,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&(dyn tokio_postgres::types::ToSql + Sync)],
        deadline: WorkDeadline,
    ) -> Result<CountedRows, StatementFailure> {
        self.ensure_open(name)?;
        let result = self
            .connection
            .query_leaf(name, sql, parameter_types, values, deadline)
            .await;
        self.observe(name, &result);
        result
    }

    /// Runs a transactional [`PartitionDdl`] statement inside this
    /// transaction.
    ///
    /// # Panics
    ///
    /// Panics if `ddl` is an autocommit-only statement (`DetachConcurrently`,
    /// `DetachFinalize`, or `AnalyzeTable`). Those must run on
    /// [`PooledConnection::run_partition_ddl`].
    pub async fn run_partition_ddl(
        &mut self,
        ddl: &PartitionDdl,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        assert!(
            ddl.allowed_in_transaction(),
            "partition DDL `{}` must run in autocommit on PooledConnection, not inside a Transaction",
            ddl.name(),
        );
        let name = ddl.name();
        self.ensure_open(name)?;
        let result = self.connection.run_partition_ddl(ddl, deadline).await;
        self.observe(name, &result);
        result
    }

    /// Runs a script in the transaction (simple query protocol, no
    /// parameters). Failures as in [`Transaction::query`]: a server ERROR in
    /// any statement of the script aborts the transaction.
    pub async fn run_script(
        &mut self,
        script: &SqlScript,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        self.run_script_text(script.name(), script.sql(), deadline)
            .await
    }

    /// [`Self::run_script`] of a text that is known only at run time. `name` names it in
    /// errors and logs. The text holds no transaction control, as a [`SqlScript`].
    pub(crate) async fn run_script_text(
        &mut self,
        name: &'static str,
        sql: &str,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        self.ensure_open(name)?;
        let result = self.connection.run_script_text(name, sql, deadline).await;
        self.observe(name, &result);
        result
    }

    /// What the connection of the transaction set for its session when it opened.
    pub(crate) fn session_setup(&self) -> &SessionSetup {
        self.connection.session_setup()
    }

    /// Makes the transaction able only to roll back, because a call of
    /// horsies in it was refused: no later statement is sent, and a commit
    /// rolls back. It sends nothing itself. A transaction that is not open
    /// stays as it is.
    pub(crate) fn abort_for_refused_call(&mut self) {
        match self.state {
            TransactionState::Open => {
                self.state = TransactionState::Aborted {
                    by: AbortedBy::RefusedCall,
                };
            }
            TransactionState::Aborted { .. }
            | TransactionState::Broken
            | TransactionState::Ended => {}
        }
    }

    /// What made the transaction able only to roll back. `None` for a
    /// transaction whose statements may run, and for one whose connection is
    /// gone or that ended.
    pub(crate) fn aborted_by(&self) -> Option<AbortedBy> {
        match self.state {
            TransactionState::Aborted { by } => Some(by),
            TransactionState::Open | TransactionState::Broken | TransactionState::Ended => None,
        }
    }

    /// Rolls back to a previously established savepoint using `script` (e.g.
    /// `ROLLBACK TO SAVEPOINT <name>`), recovering the outer transaction from
    /// either `Open` or `Aborted` (after a statement error or a refused call
    /// inside the savepoint) back to `Open`.
    ///
    /// A `Broken` or `Ended` transaction cannot recover and fails with
    /// [`NotSentCause::ConnectionDiscarded`].
    pub(crate) async fn rollback_to_savepoint(
        &mut self,
        script: &SqlScript,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        let name = script.name();
        match self.state {
            TransactionState::Open | TransactionState::Aborted { .. } => {
                let result = self.connection.run_script(script, deadline).await;
                match &result {
                    Ok(()) => self.state = TransactionState::Open,
                    Err(_) => self.observe(name, &result),
                }
                result
            }
            TransactionState::Broken | TransactionState::Ended => Err(StatementFailure::NotSent {
                statement: name,
                cause: NotSentCause::ConnectionDiscarded,
            }),
        }
    }

    /// Runs a schema change in the transaction with no deadline, after
    /// setting `statement_timeout` to 0 for the rest of the transaction
    /// ([`PooledConnection::run_schema_change_in_transaction`]). Failures as
    /// in [`Transaction::query`].
    pub(crate) async fn run_schema_change(
        &mut self,
        change: &SchemaChange<'_>,
        lock: &InstallLockHeld,
    ) -> Result<(), StatementFailure> {
        let name = change.script().name();
        self.ensure_open(name)?;
        let result = self
            .connection
            .run_schema_change_in_transaction(change, lock)
            .await;
        self.observe(name, &result);
        result
    }

    /// Commits the transaction within `deadline`. The outcomes are in the
    /// module documentation; a `COMMIT` with no reply at its deadline and its
    /// cancel grace is `OutcomeUnknown`. The failure of the read of a feed tap
    /// is the failure of the commit: nothing committed, and the cause of the
    /// read says whether it may clear.
    ///
    /// In a call of an attempt, `COMMIT` is sent only while the attempt holds
    /// its claim ([`super::claim_of_call`]). A claim that is gone is a refused
    /// statement: nothing committed.
    pub async fn commit(mut self, deadline: WorkDeadline) -> Result<(), StatementFailure> {
        let name = TransactionCommand::Commit.name();
        let tapped = match self.read_feed_groups(deadline).await {
            Ok(tapped) => tapped,
            Err(failure) => {
                // A failed ROLLBACK discards the connection, and the server
                // ends the transaction when the socket closes.
                let _rollback = self.rollback(deadline).await;
                return Err(failure);
            }
        };
        let span_rows = self.read_span_rows(deadline).await;
        self.hold_claim_of_call(deadline).await?;
        match self.state {
            TransactionState::Open => {
                let result = self
                    .connection
                    .command(TransactionCommand::Commit, deadline)
                    .await;
                self.state = TransactionState::Ended;
                if let (Some(bell), Ok(()) | Err(StatementFailure::OutcomeUnknown { .. })) =
                    (&self.connection.commit_bell, &result)
                {
                    bell.notify_one();
                }
                if let (Ok(()), Some((tap, groups))) = (&result, tapped) {
                    tap.keep(groups);
                }
                if result.is_ok() {
                    if let Some(rows) = span_rows {
                        crate::telemetry::hierarchy::submit_commit_spans(&rows);
                    }
                }
                if let Err(StatementFailure::NotSent { .. }) = &result {
                    // `COMMIT` was not sent (its deadline had passed), so the
                    // transaction is still open on the server. The connection
                    // runs nothing more; the server rolls the transaction
                    // back when the socket closes.
                    self.connection.discard();
                }
                result
            }
            TransactionState::Aborted { by } => {
                // A failed ROLLBACK discards the connection, and the server
                // ends the transaction when the socket closes; the answer to
                // the caller is the same either way.
                let _rollback = self
                    .finish_with_rollback(SessionLocks::Kept, deadline)
                    .await;
                Err(StatementFailure::NotSent {
                    statement: name,
                    cause: NotSentCause::TransactionAborted { by },
                })
            }
            TransactionState::Broken | TransactionState::Ended => {
                self.state = TransactionState::Ended;
                Err(StatementFailure::NotSent {
                    statement: name,
                    cause: NotSentCause::ConnectionDiscarded,
                })
            }
        }
    }

    /// In a call of an attempt, holds the claim of the attempt up to the end
    /// of the transaction. It is the last lock of the transaction and only
    /// `COMMIT` follows it, so nothing that waits for the claim waits for a
    /// lock of another transaction. Outside such a call, and in a transaction
    /// that is not open, it does nothing.
    ///
    /// When another transaction holds the claim, this one rolls back, and then
    /// waits with no lock held: most often that transaction ends the attempt.
    ///
    /// Errors: the transaction is rolled back. The claim is gone; or it is
    /// still held after the other transaction, which changed nothing of it (the
    /// same call again can pass); or the statement failed.
    async fn hold_claim_of_call(&mut self, deadline: WorkDeadline) -> Result<(), StatementFailure> {
        let Some(claim) = self.connection.claim_of_call else {
            return Ok(());
        };
        let TransactionState::Open = self.state else {
            return Ok(());
        };
        let tried = claim
            .hold_on(self.connection, HeldByAnother::Fail, deadline)
            .await;
        self.observe(claim.statement_name(), &tried);
        let Err(refused) = tried else {
            return Ok(());
        };
        match self.state {
            // A failed ROLLBACK discards the connection, and the server ends
            // the transaction when the socket closes.
            TransactionState::Aborted { .. } => {
                let _rollback = self
                    .finish_with_rollback(SessionLocks::Kept, deadline)
                    .await;
            }
            // The connection was discarded: there is nothing to roll back on it.
            TransactionState::Open | TransactionState::Broken | TransactionState::Ended => {}
        }
        if !is_claim_of_call_locked(&refused) {
            return Err(refused);
        }
        match claim
            .hold_on(self.connection, HeldByAnother::Wait, deadline)
            .await
        {
            Ok(()) => Err(refused),
            Err(ended) => Err(ended),
        }
    }

    /// Reads the end-fact rows of the watched workflow run that this
    /// transaction wrote, in a savepoint so a failure never aborts the commit.
    /// Reads nothing without a watched run, without a span sink, or when the
    /// transaction is not open.
    async fn read_span_rows(
        &mut self,
        deadline: WorkDeadline,
    ) -> Option<crate::telemetry::hierarchy::CommitSpanRows> {
        let (run_id, class) = self.span_watch?;
        if !crate::telemetry::hierarchy::has_sink() {
            return None;
        }
        let TransactionState::Open = self.state else {
            return None;
        };
        match crate::telemetry::hierarchy::read_commit_span_rows_in(self, run_id, class, deadline)
            .await
        {
            Ok(rows) => Some(rows),
            Err(error) => {
                tracing::warn!(
                    "the end-fact rows of the transaction could not be read; no span is \
                     exported for it: {error}"
                );
                None
            }
        }
    }

    /// With a feed tap on the connection, reads the feed groups that this
    /// transaction wrote, in the transaction, for the tap to keep when the
    /// `COMMIT` succeeds. Without a tap, or when the transaction is not open,
    /// it reads nothing.
    ///
    /// Errors: the failure of the read, which failed the transaction like any
    /// other statement of it.
    async fn read_feed_groups(
        &mut self,
        deadline: WorkDeadline,
    ) -> Result<Option<OwnFeedGroups>, StatementFailure> {
        let Some(tap) = self.connection.feed_tap.clone() else {
            return Ok(None);
        };
        let TransactionState::Open = self.state else {
            return Ok(None);
        };
        let rows = self
            .query(&READ_OWN_GROUPS.bind().finish(), deadline)
            .await?;
        let mut groups = Vec::with_capacity(rows.len());
        for row in &rows {
            match (
                row.try_get::<_, i16>("event_count"),
                row.try_get::<_, Vec<u8>>("events"),
            ) {
                (Ok(event_count), Ok(packed)) => groups.push(TappedGroup {
                    event_count,
                    packed,
                }),
                (Err(error), _) | (_, Err(error)) => {
                    tracing::error!(
                        "a feed group of the transaction has a form that this build does not \
                         read, so the handlers of this worker do not get it: {error}"
                    );
                }
            }
        }
        Ok(Some((tap, groups)))
    }

    /// Rolls the transaction back within `deadline`. Nothing of it commits in
    /// any outcome. A `ROLLBACK` that was not sent or has no reply discards
    /// the connection.
    pub async fn rollback(self, deadline: WorkDeadline) -> RollbackOutcome {
        self.rollback_with(SessionLocks::Kept, deadline).await
    }

    /// [`Self::rollback`] of a transaction that ran SQL of the user: in the same message it
    /// releases the advisory locks that this SQL took for the session. Behind PgBouncer in
    /// transaction mode it releases none, because the server session holds locks of other
    /// clients too.
    pub(crate) async fn rollback_after_sql_of_the_user(
        self,
        deadline: WorkDeadline,
    ) -> RollbackOutcome {
        let locks = match self.session_setup() {
            SessionSetup::Ran(_) => SessionLocks::Released,
            SessionSetup::SharedSession => SessionLocks::Kept,
        };
        self.rollback_with(locks, deadline).await
    }

    async fn rollback_with(
        mut self,
        locks: SessionLocks,
        deadline: WorkDeadline,
    ) -> RollbackOutcome {
        match self.state {
            TransactionState::Open | TransactionState::Aborted { .. } => {
                self.finish_with_rollback(locks, deadline).await
            }
            TransactionState::Broken | TransactionState::Ended => {
                self.state = TransactionState::Ended;
                RollbackOutcome::ConnectionDiscarded(DiscardReason::EarlierFailure)
            }
        }
    }

    async fn finish_with_rollback(
        &mut self,
        locks: SessionLocks,
        deadline: WorkDeadline,
    ) -> RollbackOutcome {
        let result = self
            .connection
            .command(TransactionCommand::Rollback(locks), deadline)
            .await;
        self.state = TransactionState::Ended;
        match result {
            Ok(()) => RollbackOutcome::RolledBack,
            Err(failure) => {
                self.connection.discard();
                RollbackOutcome::ConnectionDiscarded(DiscardReason::RollbackFailed(failure))
            }
        }
    }

    fn ensure_open(&self, statement: &'static str) -> Result<(), StatementFailure> {
        match self.state {
            TransactionState::Open => Ok(()),
            TransactionState::Aborted { by } => Err(StatementFailure::NotSent {
                statement,
                cause: NotSentCause::TransactionAborted { by },
            }),
            TransactionState::Broken | TransactionState::Ended => Err(StatementFailure::NotSent {
                statement,
                cause: NotSentCause::ConnectionDiscarded,
            }),
        }
    }

    /// A server ERROR aborts the transaction; any other failure discarded
    /// the connection.
    fn observe<T>(&mut self, statement: &'static str, result: &Result<T, StatementFailure>) {
        match result {
            Ok(_) => {}
            Err(StatementFailure::StatementRefused { cause, .. }) => {
                let code = cause.server_error().code().code();
                self.state = TransactionState::Aborted {
                    by: AbortedBy::Statement {
                        name: statement,
                        state: SqlStateOf::of_database_error_code(Some(code)),
                    },
                };
            }
            // The transaction is open on the server, or may be: a statement
            // that was not sent (its deadline had passed) leaves it open. The
            // connection runs nothing more; the server rolls the transaction
            // back when the socket closes.
            Err(StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. }) => {
                self.connection.discard();
                self.state = TransactionState::Broken;
            }
        }
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        match self.state {
            TransactionState::Open | TransactionState::Aborted { .. } => {
                self.connection.discard();
            }
            TransactionState::Broken | TransactionState::Ended => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::db::{CancelRequestOutcome, UnknownOutcomeCause};

    fn lost_reply(statement: &'static str) -> StatementFailure {
        StatementFailure::OutcomeUnknown {
            statement,
            cause: UnknownOutcomeCause::NoReplyWithinBound {
                bound: Duration::from_secs(30),
                grace: Duration::from_secs(1),
                cancel: CancelRequestOutcome::Sent,
            },
        }
    }

    #[test]
    fn each_command_has_its_sql() {
        assert_eq!(
            TransactionCommand::Begin(IsolationLevel::ServerDefault).sql(),
            "BEGIN"
        );
        assert_eq!(
            TransactionCommand::Begin(IsolationLevel::Serializable).sql(),
            "BEGIN ISOLATION LEVEL SERIALIZABLE"
        );
        assert_eq!(TransactionCommand::Commit.sql(), "COMMIT");
        assert_eq!(
            TransactionCommand::Rollback(SessionLocks::Kept).sql(),
            "ROLLBACK"
        );
        assert_eq!(
            TransactionCommand::Rollback(SessionLocks::Released).sql(),
            "ROLLBACK; SELECT pg_catalog.pg_advisory_unlock_all()"
        );
        assert_eq!(TransactionCommand::Commit.name(), "commit");
    }

    #[test]
    fn the_commit_command_has_the_commit_statement_name() {
        assert_eq!(TransactionCommand::Commit.name(), COMMIT_STATEMENT_NAME);
    }

    #[test]
    fn a_lost_reply_to_commit_leaves_the_outcome_unknown() {
        assert_eq!(
            FailedTransactionOutcome::of(&lost_reply(TransactionCommand::Commit.name())),
            FailedTransactionOutcome::Unknown
        );
    }

    #[test]
    fn a_lost_reply_before_commit_committed_nothing() {
        for command in [
            TransactionCommand::Begin(IsolationLevel::ServerDefault),
            TransactionCommand::Rollback(SessionLocks::Kept),
            TransactionCommand::Rollback(SessionLocks::Released),
        ] {
            assert_eq!(
                FailedTransactionOutcome::of(&lost_reply(command.name())),
                FailedTransactionOutcome::NotCommitted,
                "{command:?}"
            );
        }
        assert_eq!(
            FailedTransactionOutcome::of(&lost_reply("rerun_enqueue")),
            FailedTransactionOutcome::NotCommitted
        );
    }

    #[test]
    fn a_commit_that_was_not_sent_committed_nothing() {
        let failure = StatementFailure::NotSent {
            statement: COMMIT_STATEMENT_NAME,
            cause: NotSentCause::TransactionAborted {
                by: AbortedBy::Statement {
                    name: "rerun_enqueue",
                    state: SqlStateOf::DatabaseCodeAbsent,
                },
            },
        };
        assert_eq!(
            FailedTransactionOutcome::of(&failure),
            FailedTransactionOutcome::NotCommitted
        );
    }
}
