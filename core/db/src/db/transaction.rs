//! Transactions on a checked-out connection.
//!
//! [`PooledConnection::begin`] sends `BEGIN` and returns a [`Transaction`]
//! that holds the connection until [`Transaction::commit`] or
//! [`Transaction::rollback`]. Statements in it have the usual three outcomes;
//! nothing of them is committed before `COMMIT` succeeds.
//!
//! A transaction whose statements can return a permit of a claim begins with
//! [`PooledConnection::begin_owing_permit_returns`]. It owes the returns: no
//! statement of it locks a permit stripe, and its commit command returns the
//! permits before the `COMMIT`. So the stripes are the last locks of the
//! transaction, and no permit is lost:
//! - only that begin sets the setting that makes the returns owed. A database
//!   step sets it again in its own such transaction, after the SQL of the user;
//! - [`Transaction::commit`] is the only way to commit, and it sends the return
//!   and the `COMMIT` as one command;
//! - a rollback and a dropped transaction owe nothing: the server drops the
//!   setting and the list with the transaction.
//!
//! `COMMIT` has the three outcomes too:
//! - `Ok`: committed.
//! - `StatementRefused`: the server refused the `COMMIT` (for example a
//!   deferred constraint or a serialization failure), or the return of the owed
//!   permits before it. Nothing committed; the connection stays usable.
//! - `NotSent`: `COMMIT` was not sent, because a statement of the transaction
//!   failed (the transaction is rolled back) or the connection was discarded.
//!   Nothing committed.
//! - `OutcomeUnknown`: the `COMMIT` reply was lost, or did not come before the
//!   deadline. The transaction may have committed, or can still commit: the core
//!   does not cancel a `COMMIT` ([`super::pool`]).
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
use super::idle_transaction::{push_postgres_millis, IdleBoundAtBegin};
use super::install_lock::InstallLockHeld;
use super::pool::{CancelTarget, LateCancel, PooledConnection, SessionSetup};
use super::read_ahead::{AheadAnswers, AheadRead, NextAhead};
use super::retention_class_cache::RetentionClassCache;
use super::statement::{
    BoundStatement, CommitOfRun, CountedFirstRows, CountedRows, ParameterType, SchemaChangeText,
    SqlScript,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::sql_state::SqlStateOf;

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

/// The shortest `statement_timeout` that is a limit: PostgreSQL reads 0 as no
/// limit, and counts in milliseconds.
const SHORTEST_STATEMENT_LIMIT: Duration = Duration::from_millis(1);

/// The name of `BEGIN` (each isolation level) in errors and logs.
pub const BEGIN_STATEMENT_NAME: &str = "begin";

/// The name of `ROLLBACK` in errors and logs.
pub const ROLLBACK_STATEMENT_NAME: &str = "rollback";

/// What a statement failure of a transaction leaves of the transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailedTransactionOutcome {
    /// Nothing of the transaction committed.
    NotCommitted,
    /// The reply to `COMMIT` was lost or did not come in time: the transaction
    /// may have committed, or can still commit.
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
pub enum SessionLocks {
    /// `ROLLBACK` alone. Statements of the core take no such lock, and behind PgBouncer in
    /// transaction mode the server session holds locks of other clients too.
    Kept,
    /// The same message releases each of them, for a transaction that ran SQL of the user.
    Released,
}

/// When a transaction returns the permits of the claims that it releases or
/// ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermitReturns {
    /// The function that releases or ends a claim returns its permits. No
    /// statement of such a transaction may call one ([`PooledConnection::begin`]).
    AtOnce,
    /// The commit command returns the permits of the whole transaction, as its
    /// last locks ([`PooledConnection::begin_owing_permit_returns`]).
    OwedUntilCommit,
}

/// The statement that makes the permit returns of its transaction owed. The
/// setting ends with the transaction. Only a transaction that was begun with
/// [`PooledConnection::begin_owing_permit_returns`] may run it: the commit
/// command of another one returns no permit.
#[macro_export]
macro_rules! owe_permit_returns {
    () => {
        "SET LOCAL perennial.permit_returns = 'owed'"
    };
}
pub use owe_permit_returns;

/// The statement that makes every permit return that its transaction owes, and
/// leaves the list of them empty. The commit command of a transaction of
/// [`PooledConnection::begin_owing_permit_returns`] starts with it. A script of
/// such a transaction sends it before SQL that the core did not write: that SQL
/// can clear the list (`RESET ALL`), and a return in the list would be lost.
#[macro_export]
macro_rules! return_owed_permits {
    () => {
        "SELECT perennial.perennial_return_owed_permits()"
    };
}
pub use return_owed_permits;

/// `RESET ALL` in a transaction that can owe permit returns. The list of the
/// owed returns is a setting too, so a plain `RESET ALL` drops it, and its
/// permits stay in use after the commit. [`owe_permit_returns`] must come after
/// it.
#[macro_export]
macro_rules! reset_all_but_owed_returns {
    () => {
        "DO $reset$ DECLARE v_owed text := \
             coalesce(pg_catalog.current_setting('perennial.permit_returns_owed', true), ''); \
         BEGIN \
             RESET ALL; \
             PERFORM pg_catalog.set_config('perennial.permit_returns_owed', v_owed, true); \
         END $reset$"
    };
}
pub use reset_all_but_owed_returns;

/// The begin `$begin` with the statement that makes the permit returns of the
/// transaction owed.
macro_rules! with_owed_returns {
    ($begin:literal) => {
        concat!($begin, "; ", owe_permit_returns!())
    };
}

/// A transaction-control command. Each one is one simple query, so one round
/// trip, however many statements its text has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionCommand {
    Begin(IsolationLevel, PermitReturns),
    Commit(PermitReturns),
    Rollback(SessionLocks),
}

impl TransactionCommand {
    /// The name of the command in errors and logs.
    pub fn name(self) -> &'static str {
        match self {
            TransactionCommand::Begin(_, _) => BEGIN_STATEMENT_NAME,
            TransactionCommand::Commit(_) => COMMIT_STATEMENT_NAME,
            TransactionCommand::Rollback(_) => ROLLBACK_STATEMENT_NAME,
        }
    }

    pub fn sql(self) -> &'static str {
        match self {
            TransactionCommand::Begin(isolation, PermitReturns::AtOnce) => begin_sql(isolation),
            TransactionCommand::Begin(isolation, PermitReturns::OwedUntilCommit) => {
                begin_owing_sql(isolation)
            }
            TransactionCommand::Commit(PermitReturns::AtOnce) => "COMMIT",
            TransactionCommand::Commit(PermitReturns::OwedUntilCommit) => {
                concat!(return_owed_permits!(), "; COMMIT")
            }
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
    /// ([`IdleBoundAtBegin::push_statement_after_begin`]). The two statements are one
    /// `Query` message of the simple query protocol, which the server answers with one
    /// `ReadyForQuery`: no pipeline, which a transaction pooler may not keep on one
    /// server session. Reads the monotonic clock.
    pub fn text(self, idle: IdleBoundAtBegin, deadline: WorkDeadline) -> Cow<'static, str> {
        let sql = self.sql();
        match self {
            TransactionCommand::Begin(_, _) => {
                let left = deadline.left().unwrap_or(Duration::ZERO);
                let bound = left.saturating_add(WORST_END_AFTER_DEADLINE);
                if !idle.needs_statement_after_begin(bound) {
                    return Cow::Borrowed(sql);
                }
                let mut combined = String::with_capacity(sql.len() + 72);
                combined.push_str(sql);
                combined.push_str("; ");
                idle.push_statement_after_begin(bound, &mut combined);
                Cow::Owned(combined)
            }
            // The return of the permits can wait for a lock, and the core cancels no
            // commit command: the server ends that statement at the deadline. The limit
            // does not reach the `COMMIT` behind it: PostgreSQL ends no commit by it.
            TransactionCommand::Commit(PermitReturns::OwedUntilCommit) => {
                let left = deadline.statement_left().unwrap_or(Duration::ZERO);
                let mut combined = String::with_capacity(sql.len() + 56);
                combined.push_str("SET LOCAL statement_timeout = '");
                push_postgres_millis(left.max(SHORTEST_STATEMENT_LIMIT), &mut combined);
                combined.push_str("'; ");
                combined.push_str(sql);
                Cow::Owned(combined)
            }
            TransactionCommand::Commit(PermitReturns::AtOnce) | TransactionCommand::Rollback(_) => {
                Cow::Borrowed(sql)
            }
        }
    }
}

/// The text of a begin at `isolation`. Pure.
const fn begin_sql(isolation: IsolationLevel) -> &'static str {
    match isolation {
        IsolationLevel::ServerDefault => "BEGIN",
        IsolationLevel::ReadCommitted => "BEGIN ISOLATION LEVEL READ COMMITTED",
        IsolationLevel::RepeatableRead => "BEGIN ISOLATION LEVEL REPEATABLE READ",
        IsolationLevel::Serializable => "BEGIN ISOLATION LEVEL SERIALIZABLE",
    }
}

/// The text of a begin at `isolation` whose transaction owes its permit
/// returns. Pure.
const fn begin_owing_sql(isolation: IsolationLevel) -> &'static str {
    match isolation {
        IsolationLevel::ServerDefault => with_owed_returns!("BEGIN"),
        IsolationLevel::ReadCommitted => {
            with_owed_returns!("BEGIN ISOLATION LEVEL READ COMMITTED")
        }
        IsolationLevel::RepeatableRead => {
            with_owed_returns!("BEGIN ISOLATION LEVEL REPEATABLE READ")
        }
        IsolationLevel::Serializable => {
            with_owed_returns!("BEGIN ISOLATION LEVEL SERIALIZABLE")
        }
    }
}

/// The functions of the baseline that return a permit, or that call one that
/// does. `core/tests/permit_return_order.rs` compares the list with the text of
/// the baseline.
#[cfg(any(test, feature = "test-support"))]
const PERMIT_RETURNING_FUNCTIONS: [&str; 25] = [
    "perennial_begin_wake_up",
    "perennial_count_failed_begin",
    "perennial_end_task_run",
    "perennial_end_task_run_batch",
    "perennial_end_workflow_run",
    "perennial_give_back_unbegun_wake_up",
    "perennial_keep_wake_up_for_fresh_confirmation",
    "perennial_lease_expiry_pass",
    "perennial_quarantine_workflow_run",
    "perennial_release_attempt",
    "perennial_release_attempt_to_isolated_route",
    "perennial_release_begun_attempt",
    "perennial_release_unreached_attempt",
    "perennial_release_unreached_wake_up",
    "perennial_release_wake_up",
    "perennial_return_attempt_permits",
    "perennial_return_owed_permits",
    "perennial_return_permits",
    "perennial_return_permits_now",
    "perennial_return_permits_of_entries",
    "perennial_return_wake_up_permits",
    "perennial_run_limit_arrive_attempt_locked",
    "perennial_run_limit_arrive_wake_up_locked",
    "perennial_send_attempts_alone",
    "perennial_wake_up_claim_expiry_pass",
];

/// The function of [`PERMIT_RETURNING_FUNCTIONS`] that the text `sql` calls.
/// Pure.
#[cfg(any(test, feature = "test-support"))]
fn permit_returning_call(sql: &str) -> Option<&'static str> {
    PERMIT_RETURNING_FUNCTIONS.into_iter().find(|name| {
        sql.match_indices(name)
            .any(|(at, _)| sql[at + name.len()..].trim_start().starts_with('('))
    })
}

/// The stage of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransactionState {
    /// Statements may run.
    Open,
    /// Only a rollback is possible: the server refused a statement of the
    /// transaction, or a call of Perennial in it was refused.
    Aborted { by: AbortedBy },
    /// The connection was discarded; the server ends the transaction when
    /// the socket closes.
    Broken,
    /// Committed, rolled back, or refused at `COMMIT`.
    Ended,
}

/// What a commit command left on the server session of its transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeftByCommit {
    /// The transaction ended, or its connection was discarded by the run of the
    /// command (the outcome is unknown).
    NothingOpen,
    /// The server refused one of the two statements of the command. After a
    /// refused return of the permits it skips the `COMMIT`, and the failed
    /// transaction stays open until a `ROLLBACK`. After a refused `COMMIT`
    /// nothing is open, and a `ROLLBACK` gives a warning only.
    MaybeFailedTransaction,
    /// The command was not sent: its deadline had passed, or the connection was
    /// closed. The transaction is open.
    OpenTransaction,
}

impl LeftByCommit {
    /// What the commit command of a transaction with `permit_returns` left when
    /// it was answered with `result`. Pure.
    fn of(result: &Result<(), StatementFailure>, permit_returns: PermitReturns) -> Self {
        match (result, permit_returns) {
            (
                Ok(()) | Err(StatementFailure::OutcomeUnknown { .. }),
                PermitReturns::AtOnce | PermitReturns::OwedUntilCommit,
            )
            | (Err(StatementFailure::StatementRefused { .. }), PermitReturns::AtOnce) => {
                Self::NothingOpen
            }
            (Err(StatementFailure::StatementRefused { .. }), PermitReturns::OwedUntilCommit) => {
                Self::MaybeFailedTransaction
            }
            (
                Err(StatementFailure::NotSent { .. }),
                PermitReturns::AtOnce | PermitReturns::OwedUntilCommit,
            ) => Self::OpenTransaction,
        }
    }
}

/// An open transaction. It holds its connection until it ends.
pub struct Transaction<'c> {
    connection: &'c mut PooledConnection,
    state: TransactionState,
    /// How the transaction was begun: its commit command follows it.
    permit_returns: PermitReturns,
    /// The workflow run whose end facts this transaction may write. The
    /// commit hook reads the end-fact rows this transaction wrote before
    /// `COMMIT` and submits their spans after it succeeds.
    span_watch: Option<(Uuid, i16)>,
    /// The answers of [`Self::read_ahead`] that no call took yet.
    ahead: AheadAnswers,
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
    /// No statement of the transaction may call a function that returns a
    /// permit of a claim: the permit stripe would stay locked while a later
    /// statement waits for another lock. Such a transaction begins with
    /// `begin_owing_permit_returns`.
    ///
    /// Errors: the three outcomes of the `BEGIN` statement. After an error
    /// no transaction is open; a discarded connection runs nothing more.
    #[compiled_once]
    pub async fn begin(
        &mut self,
        isolation: IsolationLevel,
        deadline: WorkDeadline,
    ) -> Result<Transaction<'_>, StatementFailure> {
        self.command(
            TransactionCommand::Begin(isolation, PermitReturns::AtOnce),
            deadline,
        )
        .await?;
        Ok(Transaction {
            connection: self,
            state: TransactionState::Open,
            permit_returns: PermitReturns::AtOnce,
            span_watch: None,
            ahead: AheadAnswers::default(),
        })
    }

    /// Opens a transaction at `isolation` and runs the leaf query
    /// `(name, sql, parameter_types, values)` as its first statement, within
    /// `deadline`.
    ///
    /// On a connection that prepares statements and already holds `sql`, both
    /// `BEGIN` and the leaf query go in one round trip. On the first use of
    /// `sql` on that connection, or through a transaction pooler, `BEGIN` and
    /// the leaf query run in sequence.
    ///
    /// Errors: the failure of `BEGIN` when no transaction opened. A failure of
    /// the leaf query returns `Ok((tx, Err(failure)))` with `tx` observing that
    /// failure, as [`Transaction::query_leaf`] does.
    pub async fn begin_and_query_leaf(
        &mut self,
        isolation: IsolationLevel,
        name: &'static str,
        (sql, parameter_types, values): (&str, &[ParameterType], &[&dyn crate::db::SizedValue]),
        deadline: WorkDeadline,
    ) -> Result<(Transaction<'_>, Result<CountedRows, StatementFailure>), StatementFailure> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(function) = permit_returning_call(sql) {
            panic!(
                "the statement `{name}` calls {function}, which can return a permit: \
                 begin its transaction with begin_owing_permit_returns"
            );
        }
        let begin = TransactionCommand::Begin(isolation, PermitReturns::AtOnce);
        if let Some(pipelined) = self
            .pipeline_begin_and_leaf(begin, (name, sql, parameter_types, values), deadline)
            .await
        {
            let result = pipelined?;
            let mut tx = Transaction {
                connection: self,
                state: TransactionState::Open,
                permit_returns: PermitReturns::AtOnce,
                span_watch: None,
                ahead: AheadAnswers::default(),
            };
            tx.observe(name, &result);
            return Ok((tx, result));
        }
        let mut tx = self.begin(isolation, deadline).await?;
        let result = tx
            .query_leaf(name, sql, parameter_types, values, deadline)
            .await;
        Ok((tx, result))
    }

    /// As [`PooledConnection::begin`], for a transaction whose statements can
    /// return permits of claims. The returns are owed: the commit command makes
    /// them, summed by stripe, as the last locks of the transaction. So a later
    /// statement can wait for a queue entry or another row, and no other writer
    /// waits for a stripe of this transaction then.
    ///
    /// The begin and the commit are one round trip each, as those of a plain
    /// transaction: each is one simple query of two statements. Through
    /// PgBouncer in transaction mode each is one message to one server session,
    /// and the setting ends with the transaction, so the next client of that
    /// session does not see it.
    ///
    /// Errors: as [`PooledConnection::begin`]. A refusal can come after the
    /// `BEGIN` of the command, so the connection is discarded then. A command
    /// that was not sent opened nothing, so it discards no connection.
    #[compiled_once]
    pub async fn begin_owing_permit_returns(
        &mut self,
        isolation: IsolationLevel,
        deadline: WorkDeadline,
    ) -> Result<Transaction<'_>, StatementFailure> {
        let begin = TransactionCommand::Begin(isolation, PermitReturns::OwedUntilCommit);
        if let Err(failure) = self.command(begin, deadline).await {
            match &failure {
                StatementFailure::NotSent { .. } => {}
                StatementFailure::StatementRefused { .. }
                | StatementFailure::OutcomeUnknown { .. } => self.discard(),
            }
            return Err(failure);
        }
        Ok(Transaction {
            connection: self,
            state: TransactionState::Open,
            permit_returns: PermitReturns::OwedUntilCommit,
            span_watch: None,
            ahead: AheadAnswers::default(),
        })
    }
}

impl<'conn> Transaction<'conn> {
    /// Marks the workflow run whose run, wake-up, step or wait end facts this
    /// transaction writes. Before `COMMIT` the commit hook reads the end-fact
    /// rows that this transaction wrote; after the commit it builds and
    /// submits their span records.
    pub fn watch_spans(&mut self, workflow_run_id: Uuid, retention_class_id: i16) {
        self.span_watch = Some((workflow_run_id, retention_class_id));
    }

    /// The retention classes that the connections of the pool read.
    pub fn retention_class_cache(&self) -> &RetentionClassCache {
        self.connection.retention_class_cache()
    }

    /// Where a cancel request for the statements of this transaction goes.
    pub fn cancel_target(&self) -> CancelTarget {
        self.connection.cancel_target()
    }

    /// Records that another task sent a cancel request to the
    /// [`Transaction::cancel_target`] of this transaction
    /// ([`LateCancel::Possible`]): the connection serves no later checkout.
    pub fn expect_late_cancel(&mut self) {
        self.connection.expect_late_cancel();
    }

    /// Whether a cancel request of another task can still end a statement of
    /// this transaction.
    pub fn late_cancel(&self) -> LateCancel {
        self.connection.late_cancel()
    }

    /// Sends `reads` in one write, in their order, and keeps their answers for the calls of
    /// the same statements that follow ([`super::read_ahead`]). It changes no answer of a
    /// call: where the connection cannot send a group, nothing is sent, and each call sends
    /// its own statement.
    ///
    /// The caller gives reads and locks only, in the order of its calls. A statement that
    /// takes a lock comes before the reads that must see what committed before the lock came.
    /// `deadline` bounds the group.
    ///
    /// A failure of a read is the answer of its call. The statement log has each statement at
    /// its call, not here.
    pub async fn read_ahead(&mut self, reads: Vec<AheadRead<'_>>, deadline: WorkDeadline) {
        match self.state {
            TransactionState::Open => {}
            TransactionState::Aborted { .. }
            | TransactionState::Broken
            | TransactionState::Ended => return,
        }
        #[cfg(any(test, feature = "test-support"))]
        for read in &reads {
            self.assert_permit_returns_are_owed(read.name, &read.sql);
        }
        if let Some(answers) = self.connection.run_together(&reads, deadline).await {
            self.ahead = AheadAnswers::of(reads, answers);
        }
    }

    /// The answer that was read ahead for the statement `name`; `None`: it is not there, and
    /// the statement goes to the server.
    fn answer_read_ahead(
        &mut self,
        name: &'static str,
        (sql, parameter_types): (&str, &[ParameterType]),
        values: &[&dyn crate::db::SizedValue],
    ) -> Option<Result<CountedRows, StatementFailure>> {
        match self.ahead.next(sql, parameter_types, values) {
            NextAhead::Answered(rows) => Some(Ok(rows)),
            NextAhead::Failed(failure) => {
                let failed = Err(failure);
                self.observe(name, &failed);
                Some(failed)
            }
            NextAhead::NotRead => None,
        }
    }

    /// Runs one statement in the transaction and reads every row.
    ///
    /// A failure aborts the transaction (`StatementRefused`) or breaks it
    /// (the connection was discarded); later statements are not sent.
    #[compiled_once('conn)]
    pub async fn query(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let name = statement.statement().name();
        self.ensure_state_open(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.assert_permit_returns_are_owed(name, statement.statement().sql());
        let text = (
            statement.statement().sql(),
            statement.statement().parameter_types(),
        );
        if let Some(answer) = self.answer_read_ahead(name, text, statement.values()) {
            return answer.map(|answer| answer.rows);
        }
        let result = self
            .connection
            .query_in_transaction(statement, deadline)
            .await;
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
        #[cfg(any(test, feature = "test-support"))]
        self.assert_permit_returns_are_owed(name, statement.statement().sql());
        let result = self
            .connection
            .execute_in_transaction(statement, deadline)
            .await;
        self.observe(name, &result);
        result
    }

    /// Runs a leaf-targeted query in the transaction using the unnamed
    /// statement protocol, and reads every row and the count of the command.
    /// Failures as in [`Transaction::query`].
    pub async fn query_unnamed(
        &mut self,
        name: &'static str,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&dyn crate::db::SizedValue],
        deadline: WorkDeadline,
    ) -> Result<CountedRows, StatementFailure> {
        self.ensure_open(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.assert_permit_returns_are_owed(name, sql);
        let result = self
            .connection
            .query_unnamed(
                name,
                CommitOfRun::ShowsNothing,
                sql,
                parameter_types,
                values,
                deadline,
            )
            .await;
        self.observe(name, &result);
        result
    }

    /// Runs a statement in the transaction as [`Transaction::query_unnamed`]
    /// and keeps the first `most` rows of its answer. It reads the answer to
    /// its end and counts every row, so the transaction stays open.
    pub async fn query_first_rows_unnamed(
        &mut self,
        name: &'static str,
        sql: &str,
        parameters: &[(ParameterType, &dyn crate::db::SizedValue)],
        most: usize,
        deadline: WorkDeadline,
    ) -> Result<CountedFirstRows, StatementFailure> {
        self.ensure_open(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.assert_permit_returns_are_owed(name, sql);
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
    pub async fn execute_unnamed(
        &mut self,
        name: &'static str,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&dyn crate::db::SizedValue],
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        self.ensure_open(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.assert_permit_returns_are_owed(name, sql);
        let result = self
            .connection
            .execute_unnamed(
                name,
                CommitOfRun::ShowsNothing,
                sql,
                parameter_types,
                values,
                deadline,
            )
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
    pub async fn query_leaf(
        &mut self,
        name: &'static str,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&dyn crate::db::SizedValue],
        deadline: WorkDeadline,
    ) -> Result<CountedRows, StatementFailure> {
        self.ensure_state_open(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.assert_permit_returns_are_owed(name, sql);
        if let Some(answer) = self.answer_read_ahead(name, (sql, parameter_types), values) {
            return answer;
        }
        let result = self
            .connection
            .query_leaf(
                name,
                CommitOfRun::ShowsNothing,
                sql,
                parameter_types,
                values,
                deadline,
            )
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

    /// Runs the partition DDL statements `steps` in their order, as one script
    /// named `name`: one round trip. Failures as in [`Transaction::run_script`].
    pub async fn run_partition_ddl_steps(
        &mut self,
        name: &'static str,
        steps: &[&PartitionDdl],
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        let mut script = String::new();
        for step in steps {
            assert!(
                step.allowed_in_transaction(),
                "partition DDL `{}` must run in autocommit on PooledConnection, not inside a Transaction",
                step.name(),
            );
            script.push_str(&step.sql());
            script.push(';');
        }
        self.run_script_text(name, &script, deadline).await
    }

    /// Runs a script in the transaction (simple query protocol, no
    /// parameters). Failures as in [`Transaction::query`]: a server ERROR in
    /// any statement of the script aborts the transaction.
    #[compiled_once('conn)]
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
    #[compiled_once('conn)]
    pub async fn run_script_text(
        &mut self,
        name: &'static str,
        sql: &str,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        self.ensure_open(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.assert_permit_returns_are_owed(name, sql);
        let result = self.connection.run_script_text(name, sql, deadline).await;
        self.observe(name, &result);
        result
    }

    /// What the connection of the transaction set for its session when it opened.
    pub fn session_setup(&self) -> &SessionSetup {
        self.connection.session_setup()
    }

    /// Makes the transaction able only to roll back, because a call of
    /// Perennial in it was refused: no later statement is sent, and a commit
    /// rolls back. It sends nothing itself. A transaction that is not open
    /// stays as it is.
    pub fn abort_for_refused_call(&mut self) {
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

    /// Whether the connection of the transaction was discarded: nothing more
    /// runs on it, and the server ends the transaction when the socket closes.
    pub fn is_broken(&self) -> bool {
        match self.state {
            TransactionState::Broken => true,
            TransactionState::Open | TransactionState::Aborted { .. } | TransactionState::Ended => {
                false
            }
        }
    }

    /// What made the transaction able only to roll back. `None` for a
    /// transaction whose statements may run, and for one whose connection is
    /// gone or that ended.
    pub fn aborted_by(&self) -> Option<AbortedBy> {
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
    #[compiled_once('conn)]
    pub async fn rollback_to_savepoint(
        &mut self,
        script: &SqlScript,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        let name = script.name();
        match self.state {
            TransactionState::Open | TransactionState::Aborted { .. } => {
                #[cfg(any(test, feature = "test-support"))]
                self.assert_permit_returns_are_owed(name, script.sql());
                // The savepoint is older than every answer that is left, so its rollback
                // undoes a refusal among them too.
                let _undone = self.ahead.drop_all();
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
    #[compiled_once('conn)]
    pub async fn run_schema_change(
        &mut self,
        change: &SchemaChangeText,
        lock: &InstallLockHeld,
    ) -> Result<(), StatementFailure> {
        let name = change.name();
        self.ensure_open(name)?;
        let result = self
            .connection
            .run_schema_change_in_transaction(change, lock)
            .await;
        self.observe(name, &result);
        result
    }

    /// Commits the transaction within `deadline`. The outcomes are in the
    /// module documentation; a `COMMIT` with no reply at its deadline is
    /// `OutcomeUnknown` and is not cancelled. The failure of the read of a feed tap
    /// is the failure of the commit: nothing committed, and the cause of the
    /// read says whether it may clear.
    ///
    /// In a call of an attempt, `COMMIT` is sent only while the attempt holds
    /// its claim ([`super::claim_of_call`]). A claim that is gone is a refused
    /// statement: nothing committed.
    ///
    /// The commit command of a transaction that owes permit returns
    /// (`begin_owing_permit_returns`) makes them first, in the same round trip.
    /// A refused return is a refused commit: nothing committed.
    #[compiled_once('conn)]
    pub async fn commit(mut self, deadline: WorkDeadline) -> Result<(), StatementFailure> {
        let name = COMMIT_STATEMENT_NAME;
        if let Some(failure) = self.ahead.drop_all() {
            let statement = failure.statement();
            self.observe::<()>(statement, &Err(failure));
        }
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
                let commit = TransactionCommand::Commit(self.permit_returns);
                let result = self.connection.command(commit, deadline).await;
                let left = LeftByCommit::of(&result, self.permit_returns);
                self.end_after_commit_command(left, deadline).await;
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
                        crate::db::commit_spans::submit_commit_spans(&rows);
                    }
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

    /// Ends the transaction on this side after its commit command. The
    /// connection holds no open transaction after it, or it is discarded.
    async fn end_after_commit_command(&mut self, left: LeftByCommit, deadline: WorkDeadline) {
        match left {
            LeftByCommit::NothingOpen => self.state = TransactionState::Ended,
            LeftByCommit::MaybeFailedTransaction => {
                // The answer to the caller is the refusal, also when the
                // ROLLBACK fails: it discards the connection then.
                let _rollback = self
                    .finish_with_rollback(SessionLocks::Kept, deadline)
                    .await;
            }
            LeftByCommit::OpenTransaction => {
                // The connection runs nothing more; the server rolls the
                // transaction back when the socket closes.
                self.connection.discard();
                self.state = TransactionState::Ended;
            }
        }
    }

    /// In a call of an attempt, holds the claim of the attempt up to the end
    /// of the transaction. Only the commit command follows it. The command of a
    /// transaction that owes permits can wait for a permit stripe first. The
    /// holder of a stripe waits for no claim and for no queue entry, so no
    /// circle of waiters goes through the claim. Outside such a call, and in a
    /// transaction that is not open, it does nothing.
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
    ) -> Option<crate::db::commit_spans::CommitSpanRows> {
        let (run_id, class) = self.span_watch?;
        if !perennial_core_telemetry::telemetry::hierarchy::has_sink() {
            return None;
        }
        let TransactionState::Open = self.state else {
            return None;
        };
        match crate::db::commit_spans::read_commit_span_rows_in(self, run_id, class, deadline).await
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
    #[compiled_once('conn)]
    pub async fn rollback(self, deadline: WorkDeadline) -> RollbackOutcome {
        self.rollback_with(SessionLocks::Kept, deadline).await
    }

    /// [`Self::rollback`] of a transaction that ran SQL of the user: in the same message it
    /// releases the advisory locks that this SQL took for the session. Behind PgBouncer in
    /// transaction mode it releases none, because the server session holds locks of other
    /// clients too.
    pub async fn rollback_after_sql_of_the_user(self, deadline: WorkDeadline) -> RollbackOutcome {
        let locks = match self.session_setup() {
            SessionSetup::Ran(_) => SessionLocks::Released,
            SessionSetup::SharedSession(_) => SessionLocks::Kept,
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

    /// Tests only: a statement that calls a function which returns permits needs
    /// a transaction that owes them. A schema change and a partition DDL do not
    /// come here: the text of the baseline names every function, and it calls
    /// none.
    ///
    /// # Panics
    ///
    /// When the text `sql` of `statement` calls such a function and the
    /// transaction was begun with [`PooledConnection::begin`].
    #[cfg(any(test, feature = "test-support"))]
    fn assert_permit_returns_are_owed(&self, statement: &'static str, sql: &str) {
        match self.permit_returns {
            PermitReturns::OwedUntilCommit => {}
            PermitReturns::AtOnce => {
                if let Some(function) = permit_returning_call(sql) {
                    panic!(
                        "the statement `{statement}` calls {function}, which can return a permit: \
                         begin its transaction with begin_owing_permit_returns"
                    );
                }
            }
        }
    }

    /// Whether the transaction takes `statement`, which is not one of the reads that go ahead:
    /// the answers that are left are dropped.
    ///
    /// Errors: the transaction is not open, or a read that went ahead was refused.
    fn ensure_open(&mut self, statement: &'static str) -> Result<(), StatementFailure> {
        self.ensure_state_open(statement)?;
        match self.ahead.drop_all() {
            None => Ok(()),
            Some(failure) => {
                let failed = Err(failure);
                self.observe(statement, &failed);
                failed
            }
        }
    }

    fn ensure_state_open(&self, statement: &'static str) -> Result<(), StatementFailure> {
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
        for (isolation, begin) in [
            (IsolationLevel::ServerDefault, "BEGIN"),
            (
                IsolationLevel::ReadCommitted,
                "BEGIN ISOLATION LEVEL READ COMMITTED",
            ),
            (
                IsolationLevel::RepeatableRead,
                "BEGIN ISOLATION LEVEL REPEATABLE READ",
            ),
            (
                IsolationLevel::Serializable,
                "BEGIN ISOLATION LEVEL SERIALIZABLE",
            ),
        ] {
            let plain = TransactionCommand::Begin(isolation, PermitReturns::AtOnce);
            assert_eq!(plain.sql(), begin);
            let owing = TransactionCommand::Begin(isolation, PermitReturns::OwedUntilCommit);
            assert_eq!(
                owing.sql(),
                format!("{begin}; SET LOCAL perennial.permit_returns = 'owed'")
            );
        }
        assert_eq!(
            TransactionCommand::Commit(PermitReturns::AtOnce).sql(),
            "COMMIT"
        );
        assert_eq!(
            TransactionCommand::Commit(PermitReturns::OwedUntilCommit).sql(),
            "SELECT perennial.perennial_return_owed_permits(); COMMIT"
        );
        assert_eq!(
            TransactionCommand::Rollback(SessionLocks::Kept).sql(),
            "ROLLBACK"
        );
        assert_eq!(
            TransactionCommand::Rollback(SessionLocks::Released).sql(),
            "ROLLBACK; SELECT pg_catalog.pg_advisory_unlock_all()"
        );
    }

    #[test]
    fn a_command_has_one_name_with_and_without_owed_permits() {
        for returns in [PermitReturns::AtOnce, PermitReturns::OwedUntilCommit] {
            let begin = TransactionCommand::Begin(IsolationLevel::ReadCommitted, returns);
            assert_eq!(begin.name(), "begin");
            assert_eq!(TransactionCommand::Commit(returns).name(), "commit");
        }
    }

    #[test]
    fn a_text_that_calls_a_permit_returning_function_is_found_by_the_whole_name() {
        for (sql, found) in [
            (
                "SELECT write_status FROM perennial.perennial_end_task_run( $1)",
                Some("perennial_end_task_run"),
            ),
            (
                "SELECT write_status FROM perennial.perennial_end_task_run_batch( $1)",
                Some("perennial_end_task_run_batch"),
            ),
            (
                "SELECT perennial.perennial_run_limit_arrive_locked($1, $2, $3, $4, $5)",
                None,
            ),
            (
                "SELECT 1 FROM pg_proc WHERE proname = 'perennial_end_task_run'",
                None,
            ),
        ] {
            assert_eq!(permit_returning_call(sql), found, "{sql}");
        }
    }

    /// The refused commits are in the live tests of the owed permits.
    #[test]
    fn only_a_commit_command_that_was_not_sent_leaves_its_transaction_open() {
        let not_sent = StatementFailure::NotSent {
            statement: COMMIT_STATEMENT_NAME,
            cause: NotSentCause::ConnectionClosed,
        };
        let lost = lost_reply(COMMIT_STATEMENT_NAME);
        for (result, left) in [
            (Ok(()), LeftByCommit::NothingOpen),
            (Err(lost), LeftByCommit::NothingOpen),
            (Err(not_sent), LeftByCommit::OpenTransaction),
        ] {
            for returns in [PermitReturns::AtOnce, PermitReturns::OwedUntilCommit] {
                assert_eq!(
                    LeftByCommit::of(&result, returns),
                    left,
                    "{result:?} {returns:?}"
                );
            }
        }
    }

    #[test]
    fn a_lost_reply_to_commit_leaves_the_outcome_unknown() {
        assert_eq!(
            FailedTransactionOutcome::of(&lost_reply(COMMIT_STATEMENT_NAME)),
            FailedTransactionOutcome::Unknown
        );
    }

    #[test]
    fn a_lost_reply_before_commit_committed_nothing() {
        for command in [
            TransactionCommand::Begin(IsolationLevel::ServerDefault, PermitReturns::AtOnce),
            TransactionCommand::Begin(
                IsolationLevel::ServerDefault,
                PermitReturns::OwedUntilCommit,
            ),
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

    #[test]
    fn db_transaction_begin_text_under_pgbouncer_makes_one_alloc() {
        use crate::db::idle_transaction::ServerIdleLimit;
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let cmd = TransactionCommand::Begin(
            IsolationLevel::ReadCommitted,
            PermitReturns::OwedUntilCommit,
        );
        let idle = IdleBoundAtBegin::SetForEachTransaction(ServerIdleLimit::NoLimit);
        let deadline = WorkDeadline::runner_beat(Duration::from_secs(10));

        let before = alloc_count_of_this_thread();
        let text = cmd.text(idle, deadline);
        let allocs = alloc_count_of_this_thread() - before;

        assert!(text.starts_with("BEGIN ISOLATION LEVEL READ COMMITTED"));
        assert!(text.contains("; SET LOCAL idle_in_transaction_session_timeout = '"));
        assert!(text.ends_with("ms'"));
        assert_eq!(
            allocs, 1,
            "PgBouncer BEGIN + SET LOCAL text must make 1 String alloc (was 3), got {allocs}"
        );
    }
}
