//! Running core statements (`crate::db`) and reading their rows: the
//! statement log, checkout and run helpers, the row helpers and the readers
//! of the broker's row types. Each reader takes the columns by name, with
//! the Rust type of the field.

use crate::broker::error::BrokerError;
use crate::broker::row::task::{TaskAttemptRow, TaskInfoRow};
use crate::db::{
    BoundStatement, CheckoutClass, CorePool, DiscardReason, FromSql, NotSentCause, ParameterType,
    PartitionDdl, PooledConnection, RollbackOutcome, Row, SqlScript, StatementFailure, ToSql,
    Transaction, TypedStatement, WorkDeadline,
};

/// Whether the broker logs each core statement it runs
/// (`PostgresConfig::echo`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StatementLog {
    Off,
    /// One INFO event per statement on the target `horsies.sql`: the SQL
    /// text is the message, the statement name is the field `statement`.
    /// Bound values are never logged. INFO is the level of Python's `echo`
    /// (SQLAlchemy's `sqlalchemy.engine.Engine` records).
    Info,
}

impl StatementLog {
    pub(crate) fn from_echo(echo: bool) -> Self {
        match echo {
            true => Self::Info,
            false => Self::Off,
        }
    }

    /// Logs one statement before it runs.
    pub(crate) fn log(self, statement: &TypedStatement) {
        match self {
            Self::Off => {}
            Self::Info => {
                let sql = statement.sql();
                tracing::info!(target: "horsies.sql", statement = statement.name(), "{sql}");
            }
        }
    }

    /// Logs one partition DDL statement before it runs.
    pub(crate) fn log_ddl(self, ddl: &PartitionDdl) {
        match self {
            Self::Off => {}
            Self::Info => {
                let sql = ddl.sql();
                tracing::info!(target: "horsies.sql", statement = ddl.name(), "{sql}");
            }
        }
    }

    /// Logs one SQL script before it runs.
    pub(crate) fn log_script(self, script: &SqlScript) {
        match self {
            Self::Off => {}
            Self::Info => {
                let sql = script.sql();
                tracing::info!(target: "horsies.sql", statement = script.name(), "{sql}");
            }
        }
    }
}

/// Who a read on the main core pool runs for: it sets the checkout class
/// and the deadline of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadUnit {
    /// A caller of the handle: a batch checkout ([`CheckoutClass::Batch`]),
    /// within `pool_timeout_seconds` ([`CorePool::caller_work_deadline`]).
    Caller,
    /// The reaper of a worker: a reserved checkout
    /// ([`CheckoutClass::Reserved`]), within one unit of the worker parent
    /// ([`CorePool::worker_parent_work_deadline`]), as every other statement
    /// of a reaper pass.
    Reaper,
}

impl ReadUnit {
    /// The checkout class of the read. Pure.
    pub(crate) fn checkout_class(self) -> CheckoutClass {
        match self {
            ReadUnit::Caller => CheckoutClass::Batch,
            ReadUnit::Reaper => CheckoutClass::Reserved,
        }
    }

    /// The deadline of a read on `pool` that starts now. Reads the monotonic
    /// clock.
    pub(crate) fn deadline(self, pool: &CorePool) -> WorkDeadline {
        match self {
            ReadUnit::Caller => pool.caller_work_deadline(),
            ReadUnit::Reaper => pool.worker_parent_work_deadline(),
        }
    }
}

/// Checks out a connection of `pool` for a unit of broker work whose first
/// statement is `first` and whose deadline is `deadline`, built by the
/// caller before this checkout. Broker work is never reserved work, so the
/// checkout passes the reserve gate ([`CheckoutClass::Batch`]).
///
/// Errors: the failed checkout as `first`'s `NotSent`.
pub(crate) async fn checkout_batch(
    pool: &CorePool,
    first: &TypedStatement,
    deadline: WorkDeadline,
) -> Result<PooledConnection, BrokerError> {
    pool.checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}

/// Runs one statement on a checked-out connection and reads every row,
/// within `deadline`.
pub(crate) async fn query_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    statement: &BoundStatement<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StatementFailure> {
    log.log(statement.statement());
    connection.query(statement, deadline).await
}

/// Runs one statement in a transaction and reads every row, within
/// `deadline`.
pub(crate) async fn query_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    statement: &BoundStatement<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StatementFailure> {
    log.log(statement.statement());
    transaction.query(statement, deadline).await
}

/// Runs one statement in a transaction and reads the count of affected
/// rows, within `deadline`.
pub(crate) async fn execute_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    statement: &BoundStatement<'_>,
    deadline: WorkDeadline,
) -> Result<u64, StatementFailure> {
    log.log(statement.statement());
    transaction.execute(statement, deadline).await
}

/// Runs a partition DDL statement in autocommit on `connection` within `deadline`.
pub(crate) async fn run_ddl_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    ddl: &PartitionDdl,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    log.log_ddl(ddl);
    connection.run_partition_ddl(ddl, deadline).await
}

/// Runs a transactional partition DDL statement inside `transaction` within `deadline`.
pub(crate) async fn run_ddl_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    ddl: &PartitionDdl,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    log.log_ddl(ddl);
    transaction.run_partition_ddl(ddl, deadline).await
}

/// Runs a leaf-targeted unnamed query inside `transaction` within `deadline`.
pub(crate) async fn query_unnamed_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    name: &'static str,
    sql: &str,
    parameter_types: &[ParameterType],
    values: &[&(dyn ToSql + Sync)],
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StatementFailure> {
    match log {
        StatementLog::Off => {}
        StatementLog::Info => {
            tracing::info!(target: "horsies.sql", statement = name, "{sql}");
        }
    }
    transaction
        .query_unnamed(name, sql, parameter_types, values, deadline)
        .await
}

/// Runs a leaf-targeted unnamed DML statement inside `transaction` within `deadline`.
/// Use [`query_unnamed_in`] with a `RETURNING` clause whenever affected-row presence is needed.
pub(crate) async fn execute_unnamed_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    name: &'static str,
    sql: &str,
    parameter_types: &[ParameterType],
    values: &[&(dyn ToSql + Sync)],
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let _ = query_unnamed_in(
        transaction,
        log,
        name,
        sql,
        parameter_types,
        values,
        deadline,
    )
    .await?;
    Ok(())
}

/// Runs a leaf-targeted unnamed query on `connection` within `deadline`.
pub(crate) async fn query_unnamed_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    name: &'static str,
    sql: &str,
    parameter_types: &[ParameterType],
    values: &[&(dyn ToSql + Sync)],
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StatementFailure> {
    match log {
        StatementLog::Off => {}
        StatementLog::Info => {
            tracing::info!(target: "horsies.sql", statement = name, "{sql}");
        }
    }
    connection
        .query_unnamed(name, sql, parameter_types, values, deadline)
        .await
}

/// Rolls back a transaction whose statements all succeeded, within
/// `deadline`. Nothing of it commits in any outcome.
///
/// Errors: the failed `ROLLBACK` as [`BrokerError::Statement`] (the
/// connection was discarded; the server rolls the transaction back when the
/// socket closes).
///
/// Panics when the transaction had a failed statement: every caller returns
/// at a failed statement, so its rollback never meets one.
pub(crate) async fn roll_back(
    transaction: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    match transaction.rollback(deadline).await {
        RollbackOutcome::RolledBack => Ok(()),
        RollbackOutcome::ConnectionDiscarded(DiscardReason::RollbackFailed(failure)) => {
            Err(BrokerError::Statement(failure))
        }
        RollbackOutcome::ConnectionDiscarded(DiscardReason::EarlierFailure) => unreachable!(
            "a broker transaction was rolled back after a failed statement; every caller \
             returns at the failed statement"
        ),
    }
}

/// A row of a core statement that does not have the shape its reader
/// requires. The same statement meets it again, so it is not retryable.
#[derive(Debug, thiserror::Error)]
pub enum RowDecodeError {
    /// The statement returned no row where its reader requires one.
    #[error("statement `{statement}` returned no row")]
    NoRow { statement: &'static str },
    /// A column is missing, or its value does not decode into the reader's
    /// Rust type.
    #[error("statement `{statement}`: column `{column}` did not decode: {cause}")]
    Column {
        statement: &'static str,
        column: &'static str,
        cause: tokio_postgres::Error,
    },
    /// The rows break the result contract of the SQL function the statement
    /// calls (an unknown row kind, a missing end row).
    #[error("statement `{statement}` returned rows outside its contract: {reason}")]
    Shape {
        statement: &'static str,
        reason: String,
    },
}

/// Decodes one column of a row of `statement`.
pub(crate) fn column<'row, T: FromSql<'row>>(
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

/// The name a [`RowDecodeError::Column`] gives the first column of a
/// statement that returns one unnamed value.
const FIRST_COLUMN: &str = "(first column)";

/// Decodes the first column of a row of `statement`: the one value of a
/// statement such as `SELECT to_regprocedure($1) IS NOT NULL`.
pub(crate) fn scalar<'row, T: FromSql<'row>>(
    row: &'row Row,
    statement: &TypedStatement,
) -> Result<T, RowDecodeError> {
    row.try_get(0_usize)
        .map_err(|cause| RowDecodeError::Column {
            statement: statement.name(),
            column: FIRST_COLUMN,
            cause,
        })
}

/// The first row, when the reader takes zero or one row (the rest is not
/// read).
pub(crate) fn first_row(rows: Vec<Row>) -> Option<Row> {
    rows.into_iter().next()
}

/// The first row, when the reader requires one.
///
/// Errors: [`RowDecodeError::NoRow`] when the statement returned no row.
pub(crate) fn one_row(rows: Vec<Row>, statement: &TypedStatement) -> Result<Row, RowDecodeError> {
    first_row(rows).ok_or(RowDecodeError::NoRow {
        statement: statement.name(),
    })
}

/// Reads a [`TaskInfoRow`].
pub(crate) fn task_info_row(
    row: &Row,
    statement: &TypedStatement,
) -> Result<TaskInfoRow, RowDecodeError> {
    Ok(TaskInfoRow {
        id: column(row, statement, "id")?,
        task_name: column(row, statement, "task_name")?,
        status: column(row, statement, "status")?,
        queue_name: column(row, statement, "queue_name")?,
        priority: column(row, statement, "priority")?,
        retry_count: column(row, statement, "retry_count")?,
        max_retries: column(row, statement, "max_retries")?,
        next_retry_at: column(row, statement, "next_retry_at")?,
        sent_at: column(row, statement, "sent_at")?,
        enqueued_at: column(row, statement, "enqueued_at")?,
        claimed_at: column(row, statement, "claimed_at")?,
        started_at: column(row, statement, "started_at")?,
        completed_at: column(row, statement, "completed_at")?,
        failed_at: column(row, statement, "failed_at")?,
        worker_hostname: column(row, statement, "worker_hostname")?,
        worker_pid: column(row, statement, "worker_pid")?,
        worker_process_name: column(row, statement, "worker_process_name")?,
        error_code: column(row, statement, "error_code")?,
        failed_reason: column(row, statement, "failed_reason")?,
        execution: column(row, statement, "execution")?,
    })
}

/// Reads a [`TaskAttemptRow`].
pub(crate) fn task_attempt_row(
    row: &Row,
    statement: &TypedStatement,
) -> Result<TaskAttemptRow, RowDecodeError> {
    Ok(TaskAttemptRow {
        task_id: column(row, statement, "task_id")?,
        attempt: column(row, statement, "attempt")?,
        outcome: column(row, statement, "outcome")?,
        will_retry: column(row, statement, "will_retry")?,
        started_at: column(row, statement, "started_at")?,
        finished_at: column(row, statement, "finished_at")?,
        error_code: column(row, statement, "error_code")?,
        error_message: column(row, statement, "error_message")?,
        failed_reason: column(row, statement, "failed_reason")?,
        worker_id: column(row, statement, "worker_id")?,
        worker_hostname: column(row, statement, "worker_hostname")?,
        worker_pid: column(row, statement, "worker_pid")?,
        worker_process_name: column(row, statement, "worker_process_name")?,
    })
}

// Deferred to observability phase: `stored_worker_state` and `listed_worker_state_row`.

/// Reads a closed `smallint` code column using an explicit decoder function.
pub(crate) fn decode_smallint_code<T>(
    row: &Row,
    statement: &TypedStatement,
    name: &'static str,
    decode: fn(i16) -> Option<T>,
) -> Result<T, RowDecodeError> {
    let raw: i16 = column(row, statement, name)?;
    decode(raw).ok_or_else(|| RowDecodeError::Shape {
        statement: statement.name(),
        reason: format!("unknown smallint code {raw} for column `{name}`"),
    })
}

/// Reads every row with `read`; the first row that does not read is the
/// error.
pub(crate) fn read_rows<T>(
    rows: &[Row],
    statement: &TypedStatement,
    read: fn(&Row, &TypedStatement) -> Result<T, RowDecodeError>,
) -> Result<Vec<T>, RowDecodeError> {
    rows.iter().map(|row| read(row, statement)).collect()
}

#[cfg(test)]
mod tests;
