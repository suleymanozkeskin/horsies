//! Running core statements (`perennial_core_db::db`) and reading their rows: the
//! statement log, checkout and run helpers, the row helpers and the readers
//! of the broker's row types. Each reader takes the columns by name, with
//! the Rust type of the field.

use std::future::Future;
use std::pin::Pin;

use crate::broker::error::BrokerError;
use perennial_core_db::db::read_ahead::AheadRead;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_db::db::ReadOnlyProof;
use perennial_core_db::db::{
    BoundStatement, CheckoutClass, CommitOfRun, CorePool, DiscardReason, Followed, FromSql,
    NotSentCause, ParameterType, PartitionDdl, PooledConnection, RollbackOutcome, Row, SizedValue,
    SqlScript, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};

use perennial_core_db::db::row_decode::RowDecodeError;

/// Whether the broker logs each core statement it runs
/// (`PostgresConfig::echo`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementLog {
    Off,
    /// One INFO event per statement on the target `perennial.sql`: the SQL
    /// text is the message, the statement name is the field `statement`.
    /// Bound values are never logged. INFO is the level of Python's `echo`
    /// (SQLAlchemy's `sqlalchemy.engine.Engine` records).
    Info,
}

impl StatementLog {
    pub fn from_echo(echo: bool) -> Self {
        match echo {
            true => Self::Info,
            false => Self::Off,
        }
    }

    /// The value of [`PostgresConfig::echo`](perennial_core_model::core::config::PostgresConfig::echo) that gives this log.
    pub const fn echo(self) -> bool {
        match self {
            Self::Off => false,
            Self::Info => true,
        }
    }

    /// Logs one statement before it runs.
    pub fn log(self, statement: &TypedStatement) {
        self.log_text(statement.name(), statement.sql());
    }

    /// Logs the statement `name` with the SQL text `sql` before it runs. Each
    /// record of the statement log is written here.
    pub fn log_text(self, name: &'static str, sql: &str) {
        match self {
            Self::Off => {}
            Self::Info => {
                tracing::info!(target: "perennial.sql", statement = name, "{sql}");
            }
        }
    }

    /// Logs one partition DDL statement before it runs.
    pub(crate) fn log_ddl(self, ddl: &PartitionDdl) {
        match self {
            Self::Off => {}
            Self::Info => self.log_text(ddl.name(), &ddl.sql()),
        }
    }

    /// Logs one SQL script before it runs.
    pub fn log_script(self, script: &SqlScript) {
        self.log_text(script.name(), script.sql());
    }
}

/// Who a read on the main core pool runs for: it sets the checkout class
/// and the deadline of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadUnit {
    /// A caller of the handle: a batch checkout ([`CheckoutClass::Batch`]),
    /// within the caller bound ([`CorePool::caller_work_deadline`]).
    Caller,
    /// The reaper of a worker: a reserved checkout
    /// ([`CheckoutClass::Reserved`]), within one unit of the worker parent
    /// ([`CorePool::worker_parent_work_deadline`]), as every other statement
    /// of a reaper pass.
    Reaper,
}

impl ReadUnit {
    /// The checkout class of the read. Pure.
    pub fn checkout_class(self) -> CheckoutClass {
        match self {
            ReadUnit::Caller => CheckoutClass::Batch,
            ReadUnit::Reaper => CheckoutClass::Reserved,
        }
    }

    /// The deadline of a read on `pool` that starts now. Reads the monotonic
    /// clock.
    pub fn deadline(self, pool: &CorePool) -> WorkDeadline {
        match self {
            ReadUnit::Caller => pool.caller_work_deadline(),
            ReadUnit::Reaper => pool.worker_parent_work_deadline(),
        }
    }
}

/// The future of one database call, on the heap.
///
/// The future of a statement has several kilobytes, and a debug build keeps a
/// slot for each future in the frame of the function that awaits it. Functions
/// of the engine await up to forty statements, and several of them are on the
/// stack at once. On the heap, a statement costs its caller one pointer. The
/// price is one allocation for each round trip to the server.
pub type DatabaseCall<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Checks out a connection of `pool` for a unit of broker work whose first
/// statement is `first` and whose deadline is `deadline`, built by the
/// caller before this checkout. Broker work passes the reserve gate
/// ([`CheckoutClass::Batch`]).
///
/// Errors: the failed checkout as `first`'s `NotSent`.
pub fn checkout_batch<'a>(
    pool: &'a CorePool,
    first: &'a TypedStatement,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<PooledConnection, BrokerError>> {
    Box::pin(checkout(pool, CheckoutClass::Batch, first, deadline))
}

/// Checks out a connection of `pool` on the worker's reserved connections
/// ([`CheckoutClass::Reserved`]) for a reaper pass step whose first statement
/// is `first` and whose deadline is `deadline`.
///
/// Errors: the failed checkout as `first`'s `NotSent`.
pub fn checkout_reserved<'a>(
    pool: &'a CorePool,
    first: &'a TypedStatement,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<PooledConnection, BrokerError>> {
    Box::pin(checkout(pool, CheckoutClass::Reserved, first, deadline))
}

/// Checks out a connection of `pool` as `class`, for work whose first
/// statement is `first`.
///
/// Errors: the failed checkout as `first`'s `NotSent`.
async fn checkout(
    pool: &CorePool,
    class: CheckoutClass,
    first: &TypedStatement,
    deadline: WorkDeadline,
) -> Result<PooledConnection, BrokerError> {
    pool.checkout_before(class, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}

/// Runs one statement on a checked-out connection and reads every row,
/// within `deadline`. The statement can write, so the core never cancels it
/// ([`CommitOfRun`]). Use [`read_on`] for one that only reads.
pub fn query_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    statement: &'a BoundStatement<'_>,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log(statement.statement());
        connection.query(statement, deadline).await
    })
}

/// Runs one write that a later pass repeats until it holds on a checked-out connection, and
/// reads the count of its rows, within `deadline` ([`PooledConnection::execute_repeated`]).
pub fn repeated_write_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    statement: &'a BoundStatement<'_>,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<u64, StatementFailure>> {
    Box::pin(async move {
        log.log(statement.statement());
        connection.execute_repeated(statement, deadline).await
    })
}

/// Runs one statement that writes and locks no row on a checked-out connection
/// and reads every row, within `deadline` ([`PooledConnection::read`]).
pub fn read_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    statement: &'a BoundStatement<'_>,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log(statement.statement());
        connection.read(statement, deadline).await
    })
}

/// Runs `statement` and then its `follower` on a checked-out connection,
/// within `deadline` ([`PooledConnection::query_with_follower`]): the server
/// runs `follower` in a transaction of its own, after the commit of
/// `statement`. The pair costs one round trip on a connection that holds the
/// prepared form of the follower. On its first pair the two go one after the
/// other, with the prepare of the follower between them. Both are logged.
pub(crate) fn query_with_follower_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    statement: &'a BoundStatement<'_>,
    follower: &'a BoundStatement<'_>,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Followed, StatementFailure>> {
    Box::pin(async move {
        log.log(statement.statement());
        log.log(follower.statement());
        connection
            .query_with_follower(statement, follower, deadline)
            .await
    })
}

/// Sends `reads` ahead of their calls in `transaction`, in one round trip
/// ([`Transaction::read_ahead`]). The calls that follow take the answers, and each logs its
/// statement.
pub fn read_ahead_in<'a>(
    transaction: &'a mut Transaction<'_>,
    reads: Vec<AheadRead<'a>>,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, ()> {
    Box::pin(transaction.read_ahead(reads, deadline))
}

/// Runs one statement in a transaction and reads every row, within
/// `deadline`.
pub fn query_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    statement: &'a BoundStatement<'_>,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log(statement.statement());
        transaction.query(statement, deadline).await
    })
}

/// Runs one statement in a transaction and reads the count of affected
/// rows, within `deadline`.
pub fn execute_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    statement: &'a BoundStatement<'_>,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<u64, StatementFailure>> {
    Box::pin(async move {
        log.log(statement.statement());
        transaction.execute(statement, deadline).await
    })
}

/// Runs a partition DDL statement in autocommit on `connection` within `deadline`.
pub(crate) fn run_ddl_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    ddl: &'a PartitionDdl,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<(), StatementFailure>> {
    Box::pin(async move {
        log.log_ddl(ddl);
        connection.run_partition_ddl(ddl, deadline).await
    })
}

/// Runs the partition DDL statements `steps` inside `transaction`, in their order and in one
/// round trip, within `deadline`. `name` names them in errors; the log has a line for each.
///
/// Errors: the first statement that the server refused, or an unknown outcome. The statements
/// after a refused one did not run, and the transaction is aborted.
pub(crate) fn run_ddl_steps_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    name: &'static str,
    steps: &'a [&'a PartitionDdl],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<(), StatementFailure>> {
    Box::pin(async move {
        for step in steps {
            log.log_ddl(step);
        }
        transaction
            .run_partition_ddl_steps(name, steps, deadline)
            .await
    })
}

/// Runs a transactional partition DDL statement inside `transaction` within `deadline`.
pub(crate) fn run_ddl_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    ddl: &'a PartitionDdl,
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<(), StatementFailure>> {
    Box::pin(async move {
        log.log_ddl(ddl);
        transaction.run_partition_ddl(ddl, deadline).await
    })
}

/// Runs a leaf-targeted unnamed query inside `transaction` within `deadline`.
pub fn query_unnamed_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        transaction
            .query_unnamed(name, sql, parameter_types, values, deadline)
            .await
            .map(|answer| answer.rows)
    })
}

/// Runs a leaf-targeted unnamed DML statement inside `transaction` within `deadline`.
/// Use [`query_unnamed_in`] with a `RETURNING` clause whenever affected-row presence is needed.
pub fn execute_unnamed_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<(), StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        transaction
            .query_unnamed(name, sql, parameter_types, values, deadline)
            .await
            .map(|_answer| ())
    })
}

/// Runs a leaf-targeted unnamed query on `connection` within `deadline`.
/// The statement can write or lock rows, so the core never cancels it. Use
/// [`read_unnamed_on`] for one that only reads.
pub fn query_unnamed_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        connection
            .query_unnamed(
                name,
                CommitOfRun::ShowsItsWrites,
                sql,
                parameter_types,
                values,
                deadline,
            )
            .await
            .map(|answer| answer.rows)
    })
}

/// Runs a leaf-targeted unnamed query on `connection` within `deadline`.
/// The statement writes and locks no row ([`PooledConnection::read`]).
pub fn read_unnamed_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        #[cfg(any(test, feature = "test-support"))]
        connection.set_read_only_proof(ReadOnlyProof::On).await;
        let answer = connection
            .query_unnamed(
                name,
                CommitOfRun::ShowsNothing,
                sql,
                parameter_types,
                values,
                deadline,
            )
            .await;
        #[cfg(any(test, feature = "test-support"))]
        connection.set_read_only_proof(ReadOnlyProof::Off).await;
        answer.map(|answer| answer.rows)
    })
}

/// Runs on `connection`, within `deadline`, a query that names a leaf and
/// runs for each job: the connection holds it prepared after its first use
/// ([`PooledConnection::query_leaf`]). A query that runs once for a leaf
/// goes through [`query_unnamed_on`].
/// The statement can write or lock rows, so the core never cancels it. Use
/// [`read_leaf_on`] for one that only reads.
pub fn query_leaf_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        connection
            .query_leaf(
                name,
                CommitOfRun::ShowsItsWrites,
                sql,
                parameter_types,
                values,
                deadline,
            )
            .await
            .map(|answer| answer.rows)
    })
}

/// Runs on `connection`, within `deadline`, a query that names a leaf and
/// runs for each job: the connection holds it prepared after its first use
/// ([`PooledConnection::query_leaf`]). A query that runs once for a leaf
/// goes through [`query_unnamed_on`].
/// The statement writes and locks no row ([`PooledConnection::read`]).
pub fn read_leaf_on<'a>(
    connection: &'a mut PooledConnection,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        #[cfg(any(test, feature = "test-support"))]
        connection.set_read_only_proof(ReadOnlyProof::On).await;
        let answer = connection
            .query_leaf(
                name,
                CommitOfRun::ShowsNothing,
                sql,
                parameter_types,
                values,
                deadline,
            )
            .await;
        #[cfg(any(test, feature = "test-support"))]
        connection.set_read_only_proof(ReadOnlyProof::Off).await;
        answer.map(|answer| answer.rows)
    })
}

/// Runs inside `transaction`, within `deadline`, a query that names a leaf
/// and runs for each job or step: the connection holds it prepared after its
/// first use ([`Transaction::query_leaf`]). A query that runs once for a
/// leaf goes through [`query_unnamed_in`].
pub fn query_leaf_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<Vec<Row>, StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        transaction
            .query_leaf(name, sql, parameter_types, values, deadline)
            .await
            .map(|answer| answer.rows)
    })
}

/// Runs inside `transaction`, within `deadline`, a DML statement that names a
/// leaf and runs for each job or step, held prepared as [`query_leaf_in`]
/// holds a query. Use [`query_leaf_in`] with a `RETURNING` clause whenever
/// affected-row presence is needed. A DML statement that runs once for a leaf
/// goes through [`execute_unnamed_in`].
pub fn execute_leaf_in<'a>(
    transaction: &'a mut Transaction<'_>,
    log: StatementLog,
    name: &'static str,
    sql: &'a str,
    parameter_types: &'a [ParameterType],
    values: &'a [&'a dyn SizedValue],
    deadline: WorkDeadline,
) -> DatabaseCall<'a, Result<(), StatementFailure>> {
    Box::pin(async move {
        log.log_text(name, sql);
        transaction
            .query_leaf(name, sql, parameter_types, values, deadline)
            .await
            .map(|_answer| ())
    })
}

/// Rolls back a transaction, within `deadline`. Nothing of it commits in any
/// outcome.
///
/// A transaction that a failed statement left behind is rolled back too. A
/// statement that the server refused leaves the transaction aborted: the
/// `ROLLBACK` ends it and the connection stays usable. A statement that was not
/// sent, or that has no reply, discarded the connection: the server rolls the
/// transaction back when the socket closes, and this function answers `Ok`
/// without a `ROLLBACK`.
///
/// Errors: the failed `ROLLBACK` as [`BrokerError::Statement`] (the
/// connection was discarded; the server rolls the transaction back when the
/// socket closes).
pub fn roll_back(
    transaction: Transaction<'_>,
    deadline: WorkDeadline,
) -> DatabaseCall<'_, Result<(), BrokerError>> {
    Box::pin(async move {
        match transaction.rollback(deadline).await {
            RollbackOutcome::RolledBack
            | RollbackOutcome::ConnectionDiscarded(DiscardReason::EarlierFailure) => Ok(()),
            RollbackOutcome::ConnectionDiscarded(DiscardReason::RollbackFailed(failure)) => {
                Err(BrokerError::Statement(failure))
            }
        }
    })
}

/// Decodes one column of a row of `statement`.
pub fn column<'row, T: FromSql<'row>>(
    row: &'row Row,
    statement: &TypedStatement,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: statement.name(),
        column,
        cause,
    })
}

/// The first row, when the reader takes zero or one row (the rest is not
/// read).
pub fn first_row(rows: Vec<Row>) -> Option<Row> {
    rows.into_iter().next()
}

/// The first row, when the reader requires one.
///
/// Errors: [`RowDecodeError::NoRow`] when the statement returned no row.
pub fn one_row(rows: Vec<Row>, statement: &TypedStatement) -> Result<Row, RowDecodeError> {
    first_row(rows).ok_or(RowDecodeError::NoRow {
        statement: statement.name(),
    })
}

/// The value of a column that the schema requires in the state the reader
/// has met.
///
/// A missing value is a row that breaks its table's rule, not a value to
/// replace by a default: the caller propagates the error and the fact stays
/// unknown. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming `statement` and `column` when
/// `value` is `None`.
pub(crate) fn required_column<T>(
    statement: &'static str,
    column: &'static str,
    value: Option<T>,
) -> Result<T, RowDecodeError> {
    value.ok_or_else(|| RowDecodeError::Shape {
        statement,
        reason: format!("column `{column}` is missing where its table requires a value"),
    })
}

/// A count or an index that a statement read, in the unsigned or narrower
/// type of its reader.
///
/// No row count and no index is negative, so a negative value is a corrupt
/// answer of the statement: it is refused and never read as zero. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming `statement` and `column` for a
/// value below zero or above the range of `T`.
pub fn count_column<T: TryFrom<i64>>(
    statement: &'static str,
    column: &'static str,
    value: impl Into<i64>,
) -> Result<T, RowDecodeError> {
    let value: i64 = value.into();
    T::try_from(value).map_err(|_| RowDecodeError::Shape {
        statement,
        reason: format!("column `{column}` holds {value}, which is no count of its reader"),
    })
}

/// An age or elapsed time read in seconds from a statement. A finite negative
/// value comes from bounded clock skew and reads as zero; a NaN, an infinity,
/// or a value that does not fit `Duration` is refused and never read as zero.
/// Pure.
pub fn non_negative_age_seconds(seconds: f64) -> Result<std::time::Duration, String> {
    if seconds.is_nan() {
        return Err("not a number".to_owned());
    }
    if !seconds.is_finite() {
        return Err("not finite".to_owned());
    }
    std::time::Duration::try_from_secs_f64(seconds.max(0.0)).map_err(|error| error.to_string())
}

// Deferred to observability phase: `stored_worker_state` and `listed_worker_state_row`.

#[cfg(test)]
mod tests;
