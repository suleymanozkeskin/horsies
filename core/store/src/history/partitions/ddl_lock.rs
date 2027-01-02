//! The tried lock of one partition DDL.
//!
//! Two workers can run the same DDL at once: the creation of one leaf, the
//! creation of one feed leaf, the detach of one leaf, the build of one index
//! of a purging leaf. The partition passes hold no cluster-wide gate. Each of
//! these four DDL units tries a lock on its relation first and, when another
//! session holds the lock, writes nothing and reports that another worker
//! holds it. The next pass tries again.
//!
//! - A DDL that runs in a transaction (a leaf creation, a feed leaf creation)
//!   takes a transaction lock on the relation that it creates ([`try_ddl_lock_in`]): the commit or the
//!   rollback of the transaction ends it.
//! - `DETACH PARTITION ... CONCURRENTLY`, `CREATE INDEX CONCURRENTLY` and
//!   `DROP INDEX CONCURRENTLY` cannot run in a transaction block, so no
//!   transaction lock can span them. Their caller takes a session lock on
//!   the connection that runs them ([`try_ddl_session_lock_on`]) and releases
//!   it after the statement ([`release_ddl_session_lock_on`]). The lock of a
//!   detach is on the parent of the leaf, not on the leaf: the server allows
//!   one pending detach for each parent, so two leaves of one parent must not
//!   detach at the same time. The lock of an index build is on the leaf that
//!   carries the index. A connection that fails to release is discarded, which
//!   ends its session and the lock.
//!
//! Correctness of the creation and of the detach does not depend on the lock:
//! the server arbitrates two concurrent DDL on one relation itself (a
//! duplicate relation, a detach that waits for its lock). The lock keeps one
//! worker from meeting the other worker's error. An index build does depend on
//! it: the index of a build that runs now and the index of a build that was
//! cancelled are both invalid, and only the holder of the lock may drop one.
//! Two relations whose names share a hash share the lock: more skipped units,
//! never a wrong result.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::error::SqlState;

use crate::broker::core_rows::{column, execute_in, one_row, query_in, read_on, StatementLog};
use crate::broker::migrations::SET_LOCAL_LOCK_TIMEOUT;
use crate::history::errors::HistoryError;
use perennial_core_db::db::{
    ParameterType, PartitionDdlBound, PooledConnection, StatementFailure, Transaction,
    TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::LOCK_NS_PARTITION_DDL;
use perennial_core_model::core::length::postgres_millis_setting;

/// What a try of the partition DDL lock answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DdlLockAnswer {
    /// This session holds the lock.
    Held,
    /// Another session holds the lock; this session wrote nothing.
    HeldByAnotherSession,
}

/// What a bounded wait for the partition DDL lock answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DdlLockWaitAnswer {
    /// This session holds the lock.
    Held,
    /// The holder did not release before the deadline; this session wrote
    /// nothing.
    WaitTimedOut,
}

static TRY_PARTITION_DDL_TRANSACTION_LOCK: TypedStatement = TypedStatement::new(
    "partition_ddl_try_transaction_lock",
    "SELECT pg_try_advisory_xact_lock($1::integer, hashtext($2::text)) AS got",
    &[ParameterType::Int4, ParameterType::Text],
);

static WAIT_PARTITION_DDL_TRANSACTION_LOCK: TypedStatement = TypedStatement::new(
    "partition_ddl_wait_transaction_lock",
    "SELECT pg_advisory_xact_lock($1::integer, hashtext($2::text))",
    &[ParameterType::Int4, ParameterType::Text],
);

static TRY_PARTITION_DDL_SESSION_LOCK: TypedStatement = TypedStatement::new(
    "partition_ddl_try_session_lock",
    "SELECT pg_try_advisory_lock($1::integer, hashtext($2::text)) AS got",
    &[ParameterType::Int4, ParameterType::Text],
);

static RELEASE_PARTITION_DDL_SESSION_LOCK: TypedStatement = TypedStatement::new(
    "partition_ddl_release_session_lock",
    "SELECT pg_advisory_unlock($1::integer, hashtext($2::text)) AS released",
    &[ParameterType::Int4, ParameterType::Text],
);

/// Reads the answer of a try statement from its one row.
fn answer_of_row(
    rows: Vec<perennial_core_db::db::Row>,
    statement: &TypedStatement,
) -> Result<DdlLockAnswer, HistoryError> {
    let row = one_row(rows, statement)?;
    let got: bool = column(&row, statement, "got")?;
    Ok(match got {
        true => DdlLockAnswer::Held,
        false => DdlLockAnswer::HeldByAnotherSession,
    })
}

/// Tries the transaction lock of the DDL on `relation` inside `transaction`.
/// Waits for nothing.
///
/// Errors: the statement failed ([`HistoryError::Statement`]); the
/// transaction is then unusable and the caller rolls it back.
pub(crate) async fn try_ddl_lock_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    relation: &str,
    deadline: WorkDeadline,
) -> Result<DdlLockAnswer, HistoryError> {
    let namespace = LOCK_NS_PARTITION_DDL;
    let relation_text = relation.to_owned();
    let bound = TRY_PARTITION_DDL_TRANSACTION_LOCK
        .bind()
        .value(&namespace)
        .value(&relation_text)
        .finish();
    let rows = query_in(transaction, log, &bound, deadline).await?;
    answer_of_row(rows, &TRY_PARTITION_DDL_TRANSACTION_LOCK)
}

/// Waits for the transaction lock of the DDL on `relation` inside
/// `transaction` until `wait_deadline`, using PostgreSQL `SET LOCAL
/// lock_timeout` so the server ends the wait with `55P03` before the client
/// deadline. Restores `lock_timeout` to `'0'` once the lock is held.
///
/// Errors: a statement failure other than `55P03` (`LOCK_NOT_AVAILABLE`); the
/// transaction is then unusable and the caller rolls it back.
pub(crate) async fn wait_ddl_lock_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    relation: &str,
    wait_deadline: WorkDeadline,
) -> Result<DdlLockWaitAnswer, HistoryError> {
    let Some(lock_wait) = wait_deadline.left() else {
        return Ok(DdlLockWaitAnswer::WaitTimedOut);
    };
    let timeout_text = postgres_millis_setting(lock_wait);
    let call_deadline =
        WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(lock_wait));
    let _set = query_in(
        transaction,
        log,
        &SET_LOCAL_LOCK_TIMEOUT.bind().value(&timeout_text).finish(),
        call_deadline,
    )
    .await?;

    let namespace = LOCK_NS_PARTITION_DDL;
    let relation_text = relation.to_owned();
    let bound = WAIT_PARTITION_DDL_TRANSACTION_LOCK
        .bind()
        .value(&namespace)
        .value(&relation_text)
        .finish();
    match execute_in(transaction, log, &bound, call_deadline).await {
        Ok(_rows) => {}
        Err(StatementFailure::StatementRefused { cause, .. })
            if *cause.server_error().code() == SqlState::LOCK_NOT_AVAILABLE =>
        {
            return Ok(DdlLockWaitAnswer::WaitTimedOut);
        }
        Err(failure) => return Err(HistoryError::Statement(failure)),
    }

    let default_timeout = "0".to_owned();
    let _reset = query_in(
        transaction,
        log,
        &SET_LOCAL_LOCK_TIMEOUT
            .bind()
            .value(&default_timeout)
            .finish(),
        call_deadline,
    )
    .await?;
    Ok(DdlLockWaitAnswer::Held)
}

/// Tries the session lock of the DDL on `relation` on `connection`. Waits
/// for nothing. A caller that got [`DdlLockAnswer::Held`] releases the lock
/// with [`release_ddl_session_lock_on`].
///
/// Errors: the statement failed ([`HistoryError::Statement`]). The lock may
/// be held then; the caller discards the connection, which ends the session
/// and the lock.
pub(crate) async fn try_ddl_session_lock_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    relation: &str,
    deadline: WorkDeadline,
) -> Result<DdlLockAnswer, HistoryError> {
    let namespace = LOCK_NS_PARTITION_DDL;
    let relation_text = relation.to_owned();
    let bound = TRY_PARTITION_DDL_SESSION_LOCK
        .bind()
        .value(&namespace)
        .value(&relation_text)
        .finish();
    let rows = read_on(connection, log, &bound, deadline).await?;
    answer_of_row(rows, &TRY_PARTITION_DDL_SESSION_LOCK)
}

/// Releases the session lock of the DDL on `relation` that `connection`
/// holds. A release that fails, or that finds no lock held, discards the
/// connection: the end of its session ends the lock.
pub(crate) async fn release_ddl_session_lock_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    relation: &str,
    deadline: WorkDeadline,
) {
    let namespace = LOCK_NS_PARTITION_DDL;
    let relation_text = relation.to_owned();
    let bound = RELEASE_PARTITION_DDL_SESSION_LOCK
        .bind()
        .value(&namespace)
        .value(&relation_text)
        .finish();
    let released = match read_on(connection, log, &bound, deadline).await {
        Ok(rows) => match one_row(rows, &RELEASE_PARTITION_DDL_SESSION_LOCK) {
            Ok(row) => column::<bool>(&row, &RELEASE_PARTITION_DDL_SESSION_LOCK, "released")
                .unwrap_or(false),
            Err(_no_row) => false,
        },
        Err(_failure) => false,
    };
    if !released {
        connection.discard();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::defaults::{
        LOCK_NS_APP_OUTBOX_CALL, LOCK_NS_APP_OUTBOX_RELAY, LOCK_NS_FEED_REGISTRY,
        LOCK_NS_FEED_SEQUENCER, LOCK_NS_ID_RANGE, LOCK_NS_LIMIT_KEY, LOCK_NS_REGISTRY_ORDER,
        LOCK_NS_ROOT_START_ID, LOCK_NS_SHAPE, LOCK_NS_WORKFLOW_RUN,
    };

    #[test]
    fn the_partition_ddl_namespace_is_distinct_from_every_other_namespace() {
        let others = [
            LOCK_NS_WORKFLOW_RUN,
            LOCK_NS_SHAPE,
            LOCK_NS_ID_RANGE,
            LOCK_NS_ROOT_START_ID,
            LOCK_NS_FEED_REGISTRY,
            LOCK_NS_LIMIT_KEY,
            LOCK_NS_REGISTRY_ORDER,
            LOCK_NS_APP_OUTBOX_CALL,
            LOCK_NS_FEED_SEQUENCER,
            LOCK_NS_APP_OUTBOX_RELAY,
        ];
        assert!(!others.contains(&LOCK_NS_PARTITION_DDL));
        assert_eq!(LOCK_NS_PARTITION_DDL, LOCK_NS_APP_OUTBOX_RELAY + 1);
    }
}
