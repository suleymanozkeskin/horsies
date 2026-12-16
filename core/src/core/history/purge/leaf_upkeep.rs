//! The upkeep of the leaves of a purging range: the leaf-local indexes, the
//! autovacuum settings, and `VACUUM`.
//!
//! These statements run in autocommit on a connection of the session pool:
//! `CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY` and `VACUUM` do not
//! run inside a transaction block. Each takes `SHARE UPDATE EXCLUSIVE` on one
//! leaf, which no writer of the leaf waits for. A build that is cancelled
//! leaves an invalid index; the next pass drops it and builds again. The
//! indexes exist only on leaves that a purge handles, and go with the leaf at
//! its drop. The engine never runs `VACUUM FULL` or `CLUSTER` (`ACCESS
//! EXCLUSIVE`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::error::SqlState;

use crate::broker::core_rows::{column, first_row, query_on, query_unnamed_on, StatementLog};
use crate::broker::registries::RetentionFamily;
use crate::core::history::errors::HistoryError;
use crate::core::history::partitions::catalog::{
    checkout_maintenance, inspect_leaf_attachment_on, LeafAttachState,
};
use crate::core::history::purge::leaf_sql::{
    task_family_indexes, workflow_family_indexes, LeafIndex,
};
use crate::core::history::purge::options::PurgeOptions;
use crate::core::history::purge::range::{PurgeRange, RangeLeaves};
use crate::core::length::postgres_millis_setting;
use crate::db::{
    CorePool, ParameterType, PartitionDdlBound, StatementFailure, TypedStatement, WorkDeadline,
    HORSIES_SCHEMA,
};

/// The autovacuum scale factor of a purging leaf (and of its TOAST table).
const LEAF_AUTOVACUUM_SCALE_FACTOR: &str = "0.02";
/// The autovacuum threshold of a purging leaf (and of its TOAST table), in
/// rows.
const LEAF_AUTOVACUUM_THRESHOLD: u32 = 1_000;

static READ_INDEX_VALIDITY: TypedStatement = TypedStatement::new(
    "purge_read_index_validity",
    "SELECT i.indisvalid AS valid \
     FROM pg_class c \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     JOIN pg_index i ON i.indexrelid = c.oid \
     WHERE n.nspname = $2 AND c.relname = $1",
    &[ParameterType::Text, ParameterType::Text],
);

static READ_LEAF_STORAGE: TypedStatement = TypedStatement::new(
    "purge_read_leaf_storage",
    "SELECT c.relname::text AS leaf, \
            c.reltoastrelid <> 0 AS has_toast, \
            coalesce(c.reloptions @> ARRAY['autovacuum_vacuum_scale_factor=0.02']::text[], false) \
                AS tuned \
     FROM pg_class c \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = $2 AND c.relname = ANY($1::text[]) \
     ORDER BY c.relname",
    &[ParameterType::TextArray, ParameterType::Text],
);

/// Whether an index of a leaf exists, and whether the server may use it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexState {
    Absent,
    Valid,
    /// A build was cancelled or crashed: the server keeps the entry and does
    /// not use it.
    Invalid,
}

/// The deadline of one unit of upkeep of `bound`.
fn upkeep_deadline(bound: Duration) -> WorkDeadline {
    WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(bound))
}

/// The name of the first leaf of the range that is not attached to its class
/// partition, or `None` when every leaf is attached.
///
/// Errors: a statement failed ([`HistoryError::Statement`]).
pub(super) async fn first_unattached_leaf(
    pool: &CorePool,
    log: StatementLog,
    leaves: &RangeLeaves,
) -> Result<Option<String>, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, "purge_inspect_leaves", deadline).await?;
    for leaf in leaves.names() {
        match inspect_leaf_attachment_on(&mut conn, log, leaf, deadline).await? {
            LeafAttachState::Attached {
                detach_pending: false,
                ..
            } => {}
            LeafAttachState::Attached {
                detach_pending: true,
                ..
            }
            | LeafAttachState::Absent
            | LeafAttachState::Detached => return Ok(Some(leaf.to_owned())),
        }
    }
    Ok(None)
}

async fn read_index_state(
    pool: &CorePool,
    log: StatementLog,
    index_name: &str,
) -> Result<IndexState, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, READ_INDEX_VALIDITY.name(), deadline).await?;
    let name = index_name.to_owned();
    let schema = HORSIES_SCHEMA;
    let bound = READ_INDEX_VALIDITY
        .bind()
        .value(&name)
        .value(&schema)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    match first_row(rows) {
        None => Ok(IndexState::Absent),
        Some(row) => match column::<bool>(&row, &READ_INDEX_VALIDITY, "valid")? {
            true => Ok(IndexState::Valid),
            false => Ok(IndexState::Invalid),
        },
    }
}

/// Runs one autocommit statement of the upkeep of a leaf.
async fn run_upkeep_statement(
    pool: &CorePool,
    log: StatementLog,
    name: &'static str,
    sql: &str,
    bound: Duration,
) -> Result<(), HistoryError> {
    let deadline = upkeep_deadline(bound);
    let mut conn = checkout_maintenance(pool, name, deadline).await?;
    let _rows = query_unnamed_on(&mut conn, log, name, sql, &[], &[], deadline).await?;
    Ok(())
}

/// What one index of the range needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexBuild {
    /// A valid index existed; nothing ran.
    AlreadyValid,
    /// This call built it (dropping an invalid one first).
    Built,
    /// A build or drop waited for an older transaction past the wait limit
    /// and was cancelled.
    WaitedForOlderTransactions,
}

/// What the indexes of a range need before its first delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeafIndexes {
    /// Every index is valid; `built` of them were built by this call.
    Ready { built: usize },
    /// An index could not be built now; `built` were built before it.
    WaitingForOlderTransactions { built: usize },
}

static SET_LOCK_TIMEOUT: TypedStatement = TypedStatement::new(
    "purge_set_lock_timeout",
    "SELECT set_config('lock_timeout', $1::text, false)",
    &[ParameterType::Text],
);

/// Runs one index statement in autocommit under a session `lock_timeout` of
/// `wait_limit`, which ends the wait for older transactions. A refusal with
/// SQLSTATE `55P03` is the wait limit; the lock timeout is reset after the
/// statement, or the connection is discarded.
async fn run_index_statement(
    pool: &CorePool,
    log: StatementLog,
    name: &'static str,
    sql: &str,
    options: &PurgeOptions,
) -> Result<IndexBuild, HistoryError> {
    let deadline = upkeep_deadline(options.leaf_upkeep_bound);
    let mut conn = checkout_maintenance(pool, name, deadline).await?;
    let timeout = postgres_millis_setting(options.index_wait_limit);
    let _set = query_unnamed_on(
        &mut conn,
        log,
        SET_LOCK_TIMEOUT.name(),
        SET_LOCK_TIMEOUT.sql(),
        &[ParameterType::Text],
        &[&timeout],
        deadline,
    )
    .await?;
    let ran = query_unnamed_on(&mut conn, log, name, sql, &[], &[], deadline).await;
    let reset = query_unnamed_on(
        &mut conn,
        log,
        "purge_reset_lock_timeout",
        "RESET lock_timeout",
        &[],
        &[],
        deadline,
    )
    .await;
    if reset.is_err() {
        conn.discard();
    }
    match ran {
        Ok(_rows) => Ok(IndexBuild::Built),
        Err(StatementFailure::StatementRefused { cause, .. })
            if *cause.server_error().code() == SqlState::LOCK_NOT_AVAILABLE =>
        {
            Ok(IndexBuild::WaitedForOlderTransactions)
        }
        Err(failure) => Err(HistoryError::Statement(failure)),
    }
}

/// Builds the leaf-local index when it is absent; drops and builds it again
/// when a cancelled build left it invalid; keeps it when valid.
async fn ensure_index(
    pool: &CorePool,
    log: StatementLog,
    index: &LeafIndex,
    options: &PurgeOptions,
) -> Result<IndexBuild, HistoryError> {
    match read_index_state(pool, log, &index.name).await? {
        IndexState::Valid => return Ok(IndexBuild::AlreadyValid),
        IndexState::Invalid => {
            let drop_sql = format!("DROP INDEX CONCURRENTLY IF EXISTS horsies.{}", index.name);
            let dropped =
                run_index_statement(pool, log, "purge_drop_invalid_index", &drop_sql, options)
                    .await?;
            if dropped == IndexBuild::WaitedForOlderTransactions {
                return Ok(dropped);
            }
        }
        IndexState::Absent => {}
    }
    run_index_statement(pool, log, "purge_create_index", &index.create_sql, options).await
}

/// Makes sure every leaf-local purge index of the range exists and is valid.
///
/// Errors: a statement failed or ran past the upkeep bound
/// ([`HistoryError::Statement`]); the indexes built before stay, and the next
/// pass continues.
pub(super) async fn ensure_leaf_indexes(
    pool: &CorePool,
    log: StatementLog,
    range: &PurgeRange,
    leaves: &RangeLeaves,
    options: &PurgeOptions,
) -> Result<LeafIndexes, HistoryError> {
    let indexes = match range.family {
        RetentionFamily::Workflow => workflow_family_indexes(leaves)?,
        RetentionFamily::Task => task_family_indexes(leaves)?,
    };
    let mut built = 0_usize;
    for index in &indexes {
        match ensure_index(pool, log, index, options).await? {
            IndexBuild::AlreadyValid => {}
            IndexBuild::Built => built += 1,
            IndexBuild::WaitedForOlderTransactions => {
                return Ok(LeafIndexes::WaitingForOlderTransactions { built });
            }
        }
    }
    Ok(LeafIndexes::Ready { built })
}

/// Lowers the autovacuum scale factor and threshold of every leaf of the
/// range (and of its TOAST table, where it has one) that is not set yet.
///
/// Errors: a statement failed ([`HistoryError::Statement`]).
pub(super) async fn tune_leaf_autovacuum(
    pool: &CorePool,
    log: StatementLog,
    leaves: &RangeLeaves,
    bound: Duration,
) -> Result<(), HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, READ_LEAF_STORAGE.name(), deadline).await?;
    let names: Vec<String> = leaves.names().into_iter().map(str::to_owned).collect();
    let schema = HORSIES_SCHEMA;
    let read = READ_LEAF_STORAGE
        .bind()
        .value(&names)
        .value(&schema)
        .finish();
    let rows = query_on(&mut conn, log, &read, deadline).await?;
    drop(conn);

    for row in &rows {
        let leaf: String = column(row, &READ_LEAF_STORAGE, "leaf")?;
        let has_toast: bool = column(row, &READ_LEAF_STORAGE, "has_toast")?;
        let tuned: bool = column(row, &READ_LEAF_STORAGE, "tuned")?;
        if tuned {
            continue;
        }
        let heap = format!(
            "autovacuum_vacuum_scale_factor = {LEAF_AUTOVACUUM_SCALE_FACTOR}, \
             autovacuum_vacuum_threshold = {LEAF_AUTOVACUUM_THRESHOLD}"
        );
        let settings = match has_toast {
            true => format!(
                "{heap}, toast.autovacuum_vacuum_scale_factor = {LEAF_AUTOVACUUM_SCALE_FACTOR}, \
                 toast.autovacuum_vacuum_threshold = {LEAF_AUTOVACUUM_THRESHOLD}"
            ),
            false => heap,
        };
        let sql = format!("ALTER TABLE horsies.{leaf} SET ({settings})");
        run_upkeep_statement(pool, log, "purge_tune_leaf_autovacuum", &sql, bound).await?;
    }
    Ok(())
}

/// Runs `VACUUM (TRUNCATE ON)` on each leaf of the range. Returns the count
/// of leaves vacuumed.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); the leaves before
/// it are vacuumed.
pub(super) async fn vacuum_leaves(
    pool: &CorePool,
    log: StatementLog,
    leaves: &RangeLeaves,
    bound: Duration,
) -> Result<usize, HistoryError> {
    let mut vacuumed = 0_usize;
    for leaf in leaves.names() {
        let sql = format!("VACUUM (TRUNCATE ON) horsies.{leaf}");
        run_upkeep_statement(pool, log, "purge_vacuum_leaf", &sql, bound).await?;
        vacuumed += 1;
    }
    Ok(vacuumed)
}
