//! The upkeep of the leaves of a purging range: the leaf-local indexes, the
//! autovacuum settings, and `VACUUM`.
//!
//! These statements run in autocommit on a connection of the session pool:
//! `CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY` and `VACUUM` do not
//! run inside a transaction block. Each takes `SHARE UPDATE EXCLUSIVE` on one
//! leaf, which no writer of the leaf waits for, and each runs under its own
//! `lock_timeout` and `statement_timeout`. `VACUUM` takes `ACCESS EXCLUSIVE`
//! too when it gives empty pages back to the system: it does that only in a
//! closed range, whose leaves no run writes ([`EmptyPages`]), and autovacuum
//! does it in no purging leaf. A caller that drops the upkeep (the
//! stop of a worker) cancels the running statement on the server. A build that
//! is cancelled leaves an invalid index; the next pass drops it and builds
//! again.
//!
//! A build that runs now looks like a cancelled one: its index is invalid until
//! the build ends. So a worker works on an index of a leaf only while it holds
//! the tried DDL lock of the leaf, and it reads the index again under the lock.
//!
//! The indexes exist only on leaves that a purge handles, and go with the leaf
//! at its drop. The engine never runs `VACUUM FULL` or `CLUSTER` (`ACCESS
//! EXCLUSIVE`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use tokio_postgres::error::SqlState;

use crate::broker::core_rows::{column, first_row, read_on, StatementLog};
use crate::history::errors::HistoryError;
use crate::history::partitions::catalog::checkout_maintenance;
use crate::history::partitions::ddl_lock::{
    release_ddl_session_lock_on, try_ddl_session_lock_on, DdlLockAnswer,
};
use crate::history::partitions::session_timeouts::{
    reset_session_timeouts_on, set_session_timeouts_on, StatementTimeouts,
};
use crate::history::purge::leaf_sql::{task_family_indexes, workflow_family_indexes, LeafIndex};
use crate::history::purge::options::PurgeOptions;
use crate::history::purge::range::{PurgeRange, RangeLeaves};
use perennial_core_db::db::{
    CorePool, ParameterType, PooledConnection, StatementFailure, TypedStatement, WorkDeadline,
    PERENNIAL_SCHEMA,
};
use perennial_core_model::core::declarations::RetentionFamily;

/// The autovacuum scale factor of a purging leaf (and of its TOAST table).
const LEAF_AUTOVACUUM_SCALE_FACTOR: &str = "0.02";
/// The autovacuum threshold of a purging leaf (and of its TOAST table), in
/// rows.
const LEAF_AUTOVACUUM_THRESHOLD: u32 = 1_000;

static READ_FIRST_UNATTACHED_LEAF: TypedStatement = TypedStatement::new(
    "purge_read_first_unattached_leaf",
    "SELECT q.name AS leaf \
     FROM pg_catalog.unnest($1::text[]) WITH ORDINALITY AS q(name, place) \
     LEFT JOIN pg_namespace n ON n.nspname = $2 \
     LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = q.name \
     LEFT JOIN pg_inherits i ON i.inhrelid = c.oid \
     WHERE i.inhrelid IS NULL OR i.inhdetachpending \
     ORDER BY q.place \
     LIMIT 1",
    &[ParameterType::TextArray, ParameterType::Text],
);

static READ_INDEX_VALIDITY: TypedStatement = TypedStatement::new(
    "purge_read_index_validity",
    "SELECT c.relname::text AS name, i.indisvalid AS valid \
     FROM pg_class c \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     JOIN pg_index i ON i.indexrelid = c.oid \
     WHERE n.nspname = $2 AND c.relname = ANY($1::text[])",
    &[ParameterType::TextArray, ParameterType::Text],
);

static READ_LEAF_STORAGE: TypedStatement = TypedStatement::new(
    "purge_read_leaf_storage",
    "SELECT c.relname::text AS leaf, \
            c.reltoastrelid <> 0::oid AS has_toast, \
            coalesce(c.reloptions OPERATOR(pg_catalog.@>) ARRAY['autovacuum_vacuum_scale_factor=0.02']::text[], false) \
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
    /// A build runs now, or a build was cancelled or crashed: the server keeps
    /// the entry and does not use it. Only the DDL lock of the leaf tells the
    /// two apart.
    Invalid,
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
    let statement = &READ_FIRST_UNATTACHED_LEAF;
    let mut conn = checkout_maintenance(pool, statement.name(), deadline).await?;
    let names: Vec<String> = leaves.names().into_iter().map(str::to_owned).collect();
    let schema = PERENNIAL_SCHEMA;
    let bound = statement.bind().value(&names).value(&schema).finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    match first_row(rows) {
        Some(row) => Ok(Some(column::<String>(&row, statement, "leaf")?)),
        None => Ok(None),
    }
}

/// The state of each index of `names` that exists.
///
/// Errors: a statement failed ([`HistoryError::Statement`]).
async fn read_index_states_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    names: &[String],
    deadline: WorkDeadline,
) -> Result<BTreeMap<String, IndexState>, HistoryError> {
    let names = names.to_vec();
    let schema = PERENNIAL_SCHEMA;
    let bound = READ_INDEX_VALIDITY
        .bind()
        .value(&names)
        .value(&schema)
        .finish();
    let rows = read_on(conn, log, &bound, deadline).await?;
    let mut states = BTreeMap::new();
    for row in &rows {
        let name: String = column(row, &READ_INDEX_VALIDITY, "name")?;
        let state = match column::<bool>(row, &READ_INDEX_VALIDITY, "valid")? {
            true => IndexState::Valid,
            false => IndexState::Invalid,
        };
        states.insert(name, state);
    }
    Ok(states)
}

/// How one statement of the upkeep ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UpkeepEnd {
    Ran,
    /// The statement waited for one lock past the wait limit (55P03): for an
    /// index statement, an older transaction of the database; for the others,
    /// the work of another session on the leaf. The server cancelled it.
    WaitLimitReached,
}

/// Runs one autocommit statement of the upkeep on `conn` under its own
/// `lock_timeout` and `statement_timeout`, and resets both after it. A drop of
/// the call cancels the statement on the server.
///
/// Errors: the statement failed, or ran past the upkeep bound
/// ([`HistoryError::Statement`]).
async fn run_upkeep_statement_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    name: &'static str,
    sql: &str,
    options: &PurgeOptions,
) -> Result<UpkeepEnd, HistoryError> {
    let timeouts = StatementTimeouts {
        lock_wait: options.index_wait_limit,
        run: options.leaf_upkeep_bound,
    };
    set_session_timeouts_on(conn, log, timeouts).await?;
    let ran = conn
        .run_cancelled_on_drop(name, sql, timeouts.deadline())
        .await;
    reset_session_timeouts_on(conn, log, timeouts).await;
    match ran {
        Ok(()) => Ok(UpkeepEnd::Ran),
        Err(StatementFailure::StatementRefused { cause, .. })
            if *cause.server_error().code() == SqlState::LOCK_NOT_AVAILABLE =>
        {
            Ok(UpkeepEnd::WaitLimitReached)
        }
        Err(failure) => Err(HistoryError::Statement(failure)),
    }
}

/// What one index of the range needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexBuild {
    /// Another worker had built it before this call held the lock.
    AlreadyValid,
    /// This call built it (dropping an invalid one first).
    Built,
    /// A build or drop waited for an older transaction past the wait limit
    /// and was cancelled.
    WaitedForOlderTransactions,
    /// Another worker holds the DDL lock of the leaf; nothing ran.
    HeldByAnotherWorker,
}

/// What the indexes of a range need before its first delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeafIndexes {
    /// Every index is valid; `built` of them were built by this call.
    Ready { built: usize },
    /// An index could not be built now; `built` were built before it.
    WaitingForOlderTransactions { built: usize },
    /// Another worker works on an index of a leaf; `built` were built before
    /// it.
    HeldByAnotherWorker { built: usize },
}

/// Builds the index `index` on `conn`, which holds the DDL lock of its leaf:
/// when it is absent; again, after a drop, when a cancelled build left it
/// invalid; not when it is valid.
async fn build_locked_index(
    conn: &mut PooledConnection,
    log: StatementLog,
    index: &LeafIndex,
    options: &PurgeOptions,
    read_deadline: WorkDeadline,
) -> Result<IndexBuild, HistoryError> {
    let name = std::slice::from_ref(&index.name);
    let states = read_index_states_on(conn, log, name, read_deadline).await?;
    let state = states
        .get(&index.name)
        .copied()
        .unwrap_or(IndexState::Absent);
    match state {
        IndexState::Valid => return Ok(IndexBuild::AlreadyValid),
        IndexState::Invalid => {
            let drop_sql = format!("DROP INDEX CONCURRENTLY IF EXISTS perennial.{}", index.name);
            let step = "purge_drop_invalid_index";
            match run_upkeep_statement_on(conn, log, step, &drop_sql, options).await? {
                UpkeepEnd::Ran => {}
                UpkeepEnd::WaitLimitReached => {
                    return Ok(IndexBuild::WaitedForOlderTransactions);
                }
            }
        }
        IndexState::Absent => {}
    }
    let step = "purge_create_index";
    match run_upkeep_statement_on(conn, log, step, &index.create_sql, options).await? {
        UpkeepEnd::Ran => Ok(IndexBuild::Built),
        UpkeepEnd::WaitLimitReached => Ok(IndexBuild::WaitedForOlderTransactions),
    }
}

/// Builds the index `index` under the tried session DDL lock of its leaf, on
/// one connection that holds the lock through the work.
async fn ensure_index(
    pool: &CorePool,
    log: StatementLog,
    index: &LeafIndex,
    options: &PurgeOptions,
) -> Result<IndexBuild, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, "purge_build_index", deadline).await?;
    match try_ddl_session_lock_on(&mut conn, log, &index.leaf, deadline).await {
        Ok(DdlLockAnswer::Held) => {}
        Ok(DdlLockAnswer::HeldByAnotherSession) => return Ok(IndexBuild::HeldByAnotherWorker),
        Err(error) => {
            conn.discard();
            return Err(error);
        }
    }
    let built = build_locked_index(&mut conn, log, index, options, deadline).await;
    let release_deadline = pool.worker_parent_work_deadline();
    release_ddl_session_lock_on(&mut conn, log, &index.leaf, release_deadline).await;
    built
}

/// Makes sure every leaf-local purge index of the range exists and is valid.
/// One worker at a time works on the indexes of a leaf.
///
/// Errors: a statement failed or ran past the upkeep bound
/// ([`HistoryError::Statement`]); the indexes built before stay, and the next
/// pass continues.
pub async fn ensure_leaf_indexes(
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
    let names: Vec<String> = indexes.iter().map(|index| index.name.clone()).collect();
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, READ_INDEX_VALIDITY.name(), deadline).await?;
    let states = read_index_states_on(&mut conn, log, &names, deadline).await?;
    drop(conn);

    let mut built = 0_usize;
    for index in &indexes {
        if states.get(&index.name) == Some(&IndexState::Valid) {
            continue;
        }
        match ensure_index(pool, log, index, options).await? {
            IndexBuild::AlreadyValid => {}
            IndexBuild::Built => built += 1,
            IndexBuild::WaitedForOlderTransactions => {
                return Ok(LeafIndexes::WaitingForOlderTransactions { built });
            }
            IndexBuild::HeldByAnotherWorker => {
                return Ok(LeafIndexes::HeldByAnotherWorker { built });
            }
        }
    }
    Ok(LeafIndexes::Ready { built })
}

/// Lowers the autovacuum scale factor and threshold of every leaf of the
/// range (and of its TOAST table, where it has one) that is not set yet, and
/// keeps autovacuum from giving its empty pages back ([`EmptyPages`]). A leaf
/// whose lock another session keeps past the wait limit is left to the next
/// pass.
///
/// Errors: a statement failed ([`HistoryError::Statement`]).
pub(super) async fn tune_leaf_autovacuum(
    pool: &CorePool,
    log: StatementLog,
    leaves: &RangeLeaves,
    options: &PurgeOptions,
) -> Result<(), HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, READ_LEAF_STORAGE.name(), deadline).await?;
    let names: Vec<String> = leaves.names().into_iter().map(str::to_owned).collect();
    let schema = PERENNIAL_SCHEMA;
    let read = READ_LEAF_STORAGE
        .bind()
        .value(&names)
        .value(&schema)
        .finish();
    let rows = read_on(&mut conn, log, &read, deadline).await?;

    for row in &rows {
        let leaf: String = column(row, &READ_LEAF_STORAGE, "leaf")?;
        let has_toast: bool = column(row, &READ_LEAF_STORAGE, "has_toast")?;
        let tuned: bool = column(row, &READ_LEAF_STORAGE, "tuned")?;
        if tuned {
            continue;
        }
        let heap = format!(
            "autovacuum_vacuum_scale_factor = {LEAF_AUTOVACUUM_SCALE_FACTOR}, \
             autovacuum_vacuum_threshold = {LEAF_AUTOVACUUM_THRESHOLD}, \
             vacuum_truncate = off"
        );
        let settings = match has_toast {
            true => format!(
                "{heap}, toast.autovacuum_vacuum_scale_factor = {LEAF_AUTOVACUUM_SCALE_FACTOR}, \
                 toast.autovacuum_vacuum_threshold = {LEAF_AUTOVACUUM_THRESHOLD}, \
                 toast.vacuum_truncate = off"
            ),
            false => heap,
        };
        let sql = format!("ALTER TABLE perennial.{leaf} SET ({settings})");
        let step = "purge_tune_leaf_autovacuum";
        match run_upkeep_statement_on(&mut conn, log, step, &sql, options).await? {
            UpkeepEnd::Ran | UpkeepEnd::WaitLimitReached => {}
        }
    }
    Ok(())
}

/// What `VACUUM` does with the empty pages at the end of a leaf. To give them
/// back to the system it takes `ACCESS EXCLUSIVE` on the leaf, which each reader
/// and each writer waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EmptyPages {
    /// For a pinned range, whose live runs write the leaves. The drop of the
    /// leaf gives the pages back.
    Keep,
    /// For a closed range: no run writes its leaves.
    GiveBack,
}

/// Runs `VACUUM` on each leaf of the range. Returns the count
/// of leaves vacuumed. A leaf that another session vacuums past the wait limit
/// is left to that session.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); the leaves before
/// it are vacuumed.
pub(super) async fn vacuum_leaves(
    pool: &CorePool,
    log: StatementLog,
    leaves: &RangeLeaves,
    empty_pages: EmptyPages,
    options: &PurgeOptions,
) -> Result<usize, HistoryError> {
    let truncate = match empty_pages {
        EmptyPages::Keep => "OFF",
        EmptyPages::GiveBack => "ON",
    };
    let mut vacuumed = 0_usize;
    for leaf in leaves.names() {
        let deadline = pool.worker_parent_work_deadline();
        let step = "purge_vacuum_leaf";
        let mut conn = checkout_maintenance(pool, step, deadline).await?;
        let sql = format!("VACUUM (TRUNCATE {truncate}) perennial.{leaf}");
        match run_upkeep_statement_on(&mut conn, log, step, &sql, options).await? {
            UpkeepEnd::Ran => vacuumed += 1,
            UpkeepEnd::WaitLimitReached => {}
        }
    }
    Ok(vacuumed)
}
