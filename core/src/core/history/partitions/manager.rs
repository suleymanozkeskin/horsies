//! Partition coverage creation, feed leaf creation, and 32-page one-time
//! open-leaf `ANALYZE`.
//!
//! - Period classes (`kind = 1`): ensures `<table_name>_c<class_id>` RANGE
//!   class partitions exist, then creates aligned `[lower, upper)` plain tables
//!   with exact storage profiles and pre-validated range CHECK constraints and
//!   attaches them via `ATTACH PARTITION` (`SHARE UPDATE EXCLUSIVE` — never
//!   blocks concurrent writers holding `ROW EXCLUSIVE`).
//! - Forever classes (`kind = 2`): ensures one `<table_name>_c<class_id>` leaf
//!   per family fact table with that table's storage profile.
//! - Feed leaves: invokes `horsies_feed_make_leaf` (one transaction per leaf)
//!   until `NULL` when `horsies_feed_counter` is initialized.
//! - Open-leaf `ANALYZE`: never analyzes an empty leaf; analyzes each attached
//!   open or forever leaf once when `pg_relation_size(oid) >= 32 * 8192` and
//!   both `last_analyze` and `last_autoanalyze` are `NULL`.

use std::collections::BTreeSet;

use chrono::NaiveDate;
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::broker::core_rows::{
    column, one_row, query_in, query_on, run_ddl_in, run_ddl_on, StatementLog,
};
#[cfg(test)]
use crate::broker::registries::RetentionFamily;
use crate::core::history::commands::{AnalyzeOptions, CoverageOptions};
use crate::core::history::ddl::classes::{
    class_partition_name, create_forever_class_partition_ddl, create_period_class_partition_ddl,
};
use crate::core::history::ddl::runtime_names::{build_leaf_attach_plan, period_leaf_name};
use crate::core::history::errors::HistoryError;
use crate::core::history::maintenance::coverage::{LEAF_CREATE_LOCK_STEPS, LEAF_CREATE_LOCK_WAIT};
use crate::core::history::names::{fact_tables_for_family, FactTableSpec, FEED_EVENTS};
use crate::core::history::outcomes::{
    contain_unit, AnalyzePassReport, CoveragePassReport, FeedLeavesEnsured, LeafCreation,
    PartitionUnit, RangeState,
};
use crate::core::history::partitions::catalog::{
    checkout_maintenance, current_utc_date, decode_family, ensure_partition_range_row,
    feed_counter_exists, has_constraint_in, inspect_leaf_attachment_in, inspect_leaf_attachment_on,
    list_retention_classes, lookup_range_by_lower, LeafAttachState, RetentionClassKind,
    RetentionClassRow,
};
use crate::core::history::partitions::ddl_lock::{
    try_ddl_lock_in, wait_ddl_lock_in, DdlLockAnswer, DdlLockWaitAnswer,
};
#[cfg(test)]
use crate::core::history::periods::aligned_range_for_date;
use crate::core::history::periods::{
    aligned_ranges_ahead, aligned_ranges_spanning, boundary_uuid, uuid_utc_date,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PartitionDdl, SqlIdentifier, StatementFailure,
    Transaction, TypedStatement, WorkDeadline, HORSIES_SCHEMA,
};

/// How a coverage pass handles a partition DDL lock held by another worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoverageLockMode {
    /// Periodic maintenance pass: try without waiting and skip held units.
    TrySkip,
    /// Worker boot pass: wait up to the boot work deadline, then re-read the
    /// relation's attach state.
    WaitUntil(WorkDeadline),
}

/// Outcome of trying (and, at boot, optionally waiting for) a partition DDL
/// lock inside a transaction.
enum AcquiredDdlLock {
    Held,
    HeldByAnotherWorker,
    WaitTimedOut,
}

async fn acquire_ddl_lock_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    relation: &str,
    lock_mode: CoverageLockMode,
    deadline: WorkDeadline,
) -> Result<AcquiredDdlLock, HistoryError> {
    match try_ddl_lock_in(transaction, log, relation, deadline).await? {
        DdlLockAnswer::Held => Ok(AcquiredDdlLock::Held),
        DdlLockAnswer::HeldByAnotherSession => match lock_mode {
            CoverageLockMode::TrySkip => Ok(AcquiredDdlLock::HeldByAnotherWorker),
            CoverageLockMode::WaitUntil(wait_deadline) => {
                match wait_ddl_lock_in(transaction, log, relation, wait_deadline).await? {
                    DdlLockWaitAnswer::Held => Ok(AcquiredDdlLock::Held),
                    DdlLockWaitAnswer::WaitTimedOut => Ok(AcquiredDdlLock::WaitTimedOut),
                }
            }
        },
    }
}

/// Safety ceiling on feed leaf creation iterations in a single pass.
const FEED_MAKE_LEAF_EXTRA_CAP: usize = 16;

static FEED_MAKE_LEAF: TypedStatement = TypedStatement::new(
    "partition_feed_make_leaf",
    "SELECT horsies.horsies_feed_make_leaf($1::bigint, $2::integer) AS lower_position",
    &[ParameterType::Int8, ParameterType::Int4],
);

static LIST_OPEN_RANGES: TypedStatement = TypedStatement::new(
    "partition_list_open_ranges",
    "SELECT r.retention_class_id, r.lower_id, c.family \
     FROM horsies.horsies_partition_ranges r \
     JOIN horsies.horsies_retention_classes c ON c.retention_class_id = r.retention_class_id \
     WHERE r.state IN (1, 5) \
     ORDER BY r.range_id",
    &[],
);

static FIND_UNANALYZED_GROWN_LEAVES: TypedStatement = TypedStatement::new(
    "partition_find_unanalyzed_grown_leaves",
    "SELECT c.relname::text AS leaf_name \
     FROM pg_class c \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     JOIN pg_inherits i ON i.inhrelid = c.oid \
     LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid \
     WHERE n.nspname = $3 \
       AND c.relkind = 'r' \
       AND NOT i.inhdetachpending \
       AND c.relname = ANY($1::text[]) \
       AND pg_relation_size(c.oid) >= $2::bigint \
       AND s.last_analyze IS NULL \
       AND s.last_autoanalyze IS NULL \
     ORDER BY c.relname",
    &[
        ParameterType::TextArray,
        ParameterType::Int8,
        ParameterType::Text,
    ],
);

#[cfg(test)]
/// Result of ensuring one specific aligned range is physically covered and
/// cataloged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoveredRangeInfo {
    pub range_id: i32,
    pub retention_class_id: i16,
    pub lower_date: NaiveDate,
    pub upper_date: NaiveDate,
    pub lower_id: Uuid,
    pub upper_id: Uuid,
}

/// Runs one partition coverage pass across all registered retention classes
/// and (when initialized) the sequenced event feed.
///
/// A leaf, a class partition or a feed leaf whose creation another worker is
/// running is left to that worker and counted in
/// [`CoveragePassReport::units_held_by_another_worker`]; the next pass tries
/// it again.
///
/// A class partition, a leaf, a catalog row or the feed leaves that fail are
/// recorded in [`CoveragePassReport::failures`], and the pass goes on with
/// the other units.
///
/// Errors: [`HistoryError`] when the date or the class list cannot be read,
/// or when the pool is closed.
pub async fn ensure_partition_coverage(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
) -> Result<CoveragePassReport, HistoryError> {
    ensure_coverage_with_mode(pool, log, options, CoverageLockMode::TrySkip).await
}

/// Runs one partition coverage pass for worker boot.
///
/// Unlike [`ensure_partition_coverage`], when another worker holds the DDL
/// lock of a class partition, leaf or feed table, this pass waits up to
/// `pool.worker_parent_work_deadline()` (one `beat_interval` on the worker's
/// `session_work` pool, or `pool_timeout_seconds` on a pool with no loops),
/// then re-reads the relation's attach state. A window's range row is written
/// once every leaf of the window is attached, by this worker or another.
///
/// A holder that keeps a lock past the boot work deadline is recorded in
/// [`CoveragePassReport::units_wait_timed_out`]; nothing is written for that
/// unit, and the next coverage pass tries it again.
///
/// Errors: [`HistoryError`] when the date or the class list cannot be read,
/// or when the pool is closed.
pub async fn ensure_partition_coverage_at_boot(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
) -> Result<CoveragePassReport, HistoryError> {
    let boot_deadline = pool.worker_parent_work_deadline();
    ensure_coverage_with_mode(
        pool,
        log,
        options,
        CoverageLockMode::WaitUntil(boot_deadline),
    )
    .await
}

async fn ensure_coverage_with_mode(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
    lock_mode: CoverageLockMode,
) -> Result<CoveragePassReport, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let today = current_utc_date(pool, log, deadline).await?;
    let classes = list_retention_classes(pool, log, deadline).await?;

    let mut report = CoveragePassReport {
        classes_inspected: classes.len(),
        ..CoveragePassReport::default()
    };

    for class in classes {
        cover_class(pool, log, class, today, options, lock_mode, &mut report).await?;
    }

    cover_feed(pool, log, options, lock_mode, &mut report).await?;
    Ok(report)
}

/// Counts one leaf creation into `report`.
fn count_class_partition(report: &mut CoveragePassReport, creation: LeafCreation) {
    match creation {
        LeafCreation::Created => report.class_partitions_created += 1,
        LeafCreation::AlreadyAttached => {}
        LeafCreation::HeldByAnotherWorker => report.units_held_by_another_worker += 1,
        LeafCreation::WaitTimedOut => report.units_wait_timed_out += 1,
    }
}

/// Counts one period or forever leaf creation into `report`.
fn count_leaf(report: &mut CoveragePassReport, creation: LeafCreation) {
    match creation {
        LeafCreation::Created => report.leaves_attached += 1,
        LeafCreation::AlreadyAttached => report.leaves_already_attached += 1,
        LeafCreation::HeldByAnotherWorker => report.units_held_by_another_worker += 1,
        LeafCreation::WaitTimedOut => report.units_wait_timed_out += 1,
    }
}

/// Creates the feed leaves when the feed is initialized. A failure is
/// recorded in `report`.
async fn cover_feed(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
    lock_mode: CoverageLockMode,
    report: &mut CoveragePassReport,
) -> Result<(), HistoryError> {
    let feed = async {
        match feed_counter_exists(pool, log, pool.worker_parent_work_deadline()).await? {
            true => ensure_feed_leaves_with_mode(
                pool,
                log,
                options.feed_leaf_positions,
                options.feed_leaves_ahead,
                lock_mode,
            )
            .await
            .map(Some),
            false => Ok(None),
        }
    }
    .await;
    if let Some(Some(created)) =
        contain_unit(&mut report.failures, PartitionUnit::FeedLeaves, feed)?
    {
        report.feed_leaves_created = created.created;
        if created.stopped_by_another_worker {
            report.units_held_by_another_worker += 1;
        }
        if created.wait_timed_out {
            report.units_wait_timed_out += 1;
        }
    }
    Ok(())
}

/// Covers one class. A class partition that fails is recorded, and a period
/// class whose parent failed is left to the next pass.
async fn cover_class(
    pool: &CorePool,
    log: StatementLog,
    class: RetentionClassRow,
    today: NaiveDate,
    options: &CoverageOptions,
    lock_mode: CoverageLockMode,
    report: &mut CoveragePassReport,
) -> Result<(), HistoryError> {
    let tables = fact_tables_for_family(class.family);

    match class.kind {
        RetentionClassKind::Forever => {
            for &spec in tables {
                let unit = PartitionUnit::ClassPartition {
                    retention_class_id: class.retention_class_id,
                    table_name: spec.table_name,
                };
                let creation =
                    ensure_forever_class_leaf(pool, log, spec, class.retention_class_id, lock_mode)
                        .await;
                match contain_unit(&mut report.failures, unit, creation)? {
                    Some(LeafCreation::Created) => report.class_partitions_created += 1,
                    Some(LeafCreation::AlreadyAttached) => report.leaves_already_attached += 1,
                    Some(LeafCreation::HeldByAnotherWorker) => {
                        report.units_held_by_another_worker += 1;
                    }
                    Some(LeafCreation::WaitTimedOut) => report.units_wait_timed_out += 1,
                    None => {}
                }
            }
            Ok(())
        }
        RetentionClassKind::Period { leaf_days, .. } => {
            let mut every_parent_ready = true;
            for &spec in tables {
                let unit = PartitionUnit::ClassPartition {
                    retention_class_id: class.retention_class_id,
                    table_name: spec.table_name,
                };
                let creation = ensure_period_class_parent(
                    pool,
                    log,
                    spec,
                    class.retention_class_id,
                    lock_mode,
                )
                .await;
                match contain_unit(&mut report.failures, unit, creation)? {
                    Some(creation) => count_class_partition(report, creation),
                    None => every_parent_ready = false,
                }
            }
            if !every_parent_ready {
                return Ok(());
            }

            let windows = match options.explicit_dates {
                Some((from_date, to_date)) => {
                    aligned_ranges_spanning(from_date, to_date, leaf_days)
                }
                None => aligned_ranges_ahead(today, leaf_days, options.lead_leaves),
            };

            for (lower_date, upper_date) in windows {
                cover_window(
                    pool, log, &class, tables, lower_date, upper_date, lock_mode, report,
                )
                .await?;
            }
            Ok(())
        }
    }
}

/// Covers one aligned window of a period class: its leaves, then its catalog
/// row. A closed, detaching or dropped range is never covered again. The
/// catalog row is written only when every leaf of the window is attached, so
/// a window with a leaf that another worker is still creating, or whose
/// creation failed, gets its row at a later pass. Each failure is recorded in
/// `report`.
#[allow(
    clippy::too_many_arguments,
    reason = "window bounds plus report and lock mode match existing helper shape"
)]
async fn cover_window(
    pool: &CorePool,
    log: StatementLog,
    class: &RetentionClassRow,
    tables: &[FactTableSpec],
    lower_date: NaiveDate,
    upper_date: NaiveDate,
    lock_mode: CoverageLockMode,
    report: &mut CoveragePassReport,
) -> Result<(), HistoryError> {
    let lower_id = boundary_uuid(lower_date);
    let upper_id = boundary_uuid(upper_date);
    let row_unit = PartitionUnit::RangeRow {
        retention_class_id: class.retention_class_id,
        lower_date,
    };

    let lookup = lookup_range_by_lower(
        pool,
        log,
        class.retention_class_id,
        lower_id,
        pool.worker_parent_work_deadline(),
    )
    .await;
    let Some(existing) = contain_unit(&mut report.failures, row_unit.clone(), lookup)? else {
        return Ok(());
    };
    if let Some(row) = existing {
        match row.state {
            RangeState::Closed { .. }
            | RangeState::Detaching { .. }
            | RangeState::Dropped { .. } => {
                return Ok(());
            }
            RangeState::Open | RangeState::Pinned { .. } => {}
        }
    }

    let mut every_leaf_attached = true;
    for &spec in tables {
        let unit = PartitionUnit::Leaf {
            retention_class_id: class.retention_class_id,
            table_name: spec.table_name,
            lower_date,
        };
        let creation = ensure_period_leaf(
            pool,
            log,
            spec,
            class.retention_class_id,
            lower_date,
            upper_date,
            lock_mode,
        )
        .await;
        match contain_unit(&mut report.failures, unit, creation)? {
            Some(creation) => {
                every_leaf_attached &= !matches!(
                    creation,
                    LeafCreation::HeldByAnotherWorker | LeafCreation::WaitTimedOut
                );
                count_leaf(report, creation);
            }
            None => every_leaf_attached = false,
        }
    }
    if !every_leaf_attached {
        return Ok(());
    }

    let recorded =
        ensure_partition_range_row(pool, log, class.retention_class_id, lower_id, upper_id).await;
    if let Some((_range_id, true)) = contain_unit(&mut report.failures, row_unit, recorded)? {
        report.ranges_recorded += 1;
    }
    Ok(())
}

#[cfg(test)]
/// How many times an explicit coverage call tries again while another worker
/// holds the lock of a DDL that it needs.
const EXPLICIT_COVERAGE_ATTEMPTS: usize = 100;

#[cfg(test)]
/// The wait between two tries of an explicit coverage call.
const EXPLICIT_COVERAGE_RETRY_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

#[cfg(test)]
/// Ensures the single aligned period range covering `target_date` exists across
/// all fact tables of `family` and is recorded in `horsies_partition_ranges`.
///
/// A DDL that another worker is running is tried again up to
/// [`EXPLICIT_COVERAGE_ATTEMPTS`] times, [`EXPLICIT_COVERAGE_RETRY_WAIT`]
/// apart.
///
/// Errors: [`HistoryError::Contract`] when another worker still holds a
/// needed DDL lock after the last try; the leaves made so far stay.
pub async fn ensure_range_covered(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    family: RetentionFamily,
    leaf_days: u16,
    target_date: NaiveDate,
) -> Result<CoveredRangeInfo, HistoryError> {
    let tables = fact_tables_for_family(family);
    let (lower_date, upper_date) = aligned_range_for_date(target_date, leaf_days);
    for attempt in 1..=EXPLICIT_COVERAGE_ATTEMPTS {
        let mut held_by_another_worker = false;
        for &spec in tables {
            let creation = ensure_period_class_parent(
                pool,
                log,
                spec,
                retention_class_id,
                CoverageLockMode::TrySkip,
            )
            .await?;
            held_by_another_worker |= creation == LeafCreation::HeldByAnotherWorker;
        }
        for &spec in tables {
            let creation = ensure_period_leaf(
                pool,
                log,
                spec,
                retention_class_id,
                lower_date,
                upper_date,
                CoverageLockMode::TrySkip,
            )
            .await?;
            held_by_another_worker |= creation == LeafCreation::HeldByAnotherWorker;
        }
        if !held_by_another_worker {
            break;
        }
        if attempt == EXPLICIT_COVERAGE_ATTEMPTS {
            return Err(HistoryError::contract(format!(
                "range of class {retention_class_id} at {lower_date}: another worker held the \
                 DDL lock of a leaf through {EXPLICIT_COVERAGE_ATTEMPTS} tries"
            )));
        }
        tokio::time::sleep(EXPLICIT_COVERAGE_RETRY_WAIT).await;
    }
    let lower_id = boundary_uuid(lower_date);
    let upper_id = boundary_uuid(upper_date);
    let (range_id, _) =
        ensure_partition_range_row(pool, log, retention_class_id, lower_id, upper_id).await?;
    Ok(CoveredRangeInfo {
        range_id,
        retention_class_id,
        lower_date,
        upper_date,
        lower_id,
        upper_id,
    })
}

async fn ensure_forever_class_leaf(
    pool: &CorePool,
    log: StatementLog,
    spec: FactTableSpec,
    class_id: i16,
    lock_mode: CoverageLockMode,
) -> Result<LeafCreation, HistoryError> {
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let ddl = create_forever_class_partition_ddl(spec, class_id)?;
    ensure_class_partition_ddl(
        pool,
        log,
        spec.table_name,
        &class_partition,
        &ddl,
        lock_mode,
    )
    .await
}

async fn ensure_period_class_parent(
    pool: &CorePool,
    log: StatementLog,
    spec: FactTableSpec,
    class_id: i16,
    lock_mode: CoverageLockMode,
) -> Result<LeafCreation, HistoryError> {
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let ddl = create_period_class_partition_ddl(spec, class_id)?;
    ensure_class_partition_ddl(
        pool,
        log,
        spec.table_name,
        &class_partition,
        &ddl,
        lock_mode,
    )
    .await
}

async fn ensure_class_partition_ddl(
    pool: &CorePool,
    log: StatementLog,
    expected_parent: &str,
    class_partition: &SqlIdentifier,
    ddl: &PartitionDdl,
    lock_mode: CoverageLockMode,
) -> Result<LeafCreation, HistoryError> {
    let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
    let mut conn = checkout_maintenance(pool, ddl.name(), deadline).await?;
    match inspect_leaf_attachment_on(&mut conn, log, class_partition.as_str(), deadline).await? {
        LeafAttachState::Attached { parent_name, .. } if parent_name == expected_parent => {
            return Ok(LeafCreation::AlreadyAttached);
        }
        LeafAttachState::Attached { parent_name, .. } => {
            return Err(HistoryError::contract(format!(
                "class partition {} is attached to unexpected parent {} (expected {})",
                class_partition, parent_name, expected_parent
            )));
        }
        LeafAttachState::Detached => {
            return Err(HistoryError::contract(format!(
                "relation {} already exists as an unattached table",
                class_partition
            )));
        }
        LeafAttachState::Absent => {}
    }

    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match acquire_ddl_lock_in(&mut tx, log, class_partition.as_str(), lock_mode, deadline).await {
        Ok(AcquiredDdlLock::Held) => {}
        Ok(AcquiredDdlLock::HeldByAnotherWorker) => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(LeafCreation::HeldByAnotherWorker);
        }
        Ok(AcquiredDdlLock::WaitTimedOut) => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(LeafCreation::WaitTimedOut);
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(error);
        }
    }
    match inspect_leaf_attachment_in(&mut tx, log, class_partition.as_str(), deadline).await {
        Ok(LeafAttachState::Attached { parent_name, .. }) if parent_name == expected_parent => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(LeafCreation::AlreadyAttached);
        }
        Ok(LeafAttachState::Attached { parent_name, .. }) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(HistoryError::contract(format!(
                "class partition {} is attached to unexpected parent {} (expected {})",
                class_partition, parent_name, expected_parent
            )));
        }
        Ok(LeafAttachState::Detached) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(HistoryError::contract(format!(
                "relation {} already exists as an unattached table",
                class_partition
            )));
        }
        Ok(LeafAttachState::Absent) => {}
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(error);
        }
    }
    match run_ddl_in(&mut tx, log, ddl, deadline).await {
        Ok(()) => {
            tx.commit(deadline).await?;
            Ok(LeafCreation::Created)
        }
        Err(failure) if is_concurrent_create_race(&failure) => {
            let _rolled = tx.rollback(deadline).await;
            match inspect_leaf_attachment_on(&mut conn, log, class_partition.as_str(), deadline)
                .await?
            {
                LeafAttachState::Attached { parent_name, .. } if parent_name == expected_parent => {
                    Ok(LeafCreation::AlreadyAttached)
                }
                LeafAttachState::Attached { .. }
                | LeafAttachState::Detached
                | LeafAttachState::Absent => Err(HistoryError::Statement(failure)),
            }
        }
        Err(failure) => {
            let _rolled = tx.rollback(deadline).await;
            Err(HistoryError::Statement(failure))
        }
    }
}

/// Ensures one aligned period leaf is created as a plain table with its
/// storage profile and pre-validated range CHECK constraint, then attached
/// via `ATTACH PARTITION` (`SHARE UPDATE EXCLUSIVE`). The creation holds the
/// DDL lock of the leaf ([`acquire_ddl_lock_in`]).
async fn ensure_period_leaf(
    pool: &CorePool,
    log: StatementLog,
    spec: FactTableSpec,
    class_id: i16,
    lower_date: NaiveDate,
    upper_date: NaiveDate,
    lock_mode: CoverageLockMode,
) -> Result<LeafCreation, HistoryError> {
    let plan = build_leaf_attach_plan(spec, class_id, lower_date, upper_date)?;
    let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
    let mut conn = checkout_maintenance(pool, plan.attach.name(), deadline).await?;

    match inspect_leaf_attachment_on(&mut conn, log, plan.leaf.as_str(), deadline).await? {
        LeafAttachState::Attached { parent_name, .. }
            if parent_name == plan.class_partition.as_str() =>
        {
            return Ok(LeafCreation::AlreadyAttached);
        }
        LeafAttachState::Attached { parent_name, .. } => {
            return Err(HistoryError::contract(format!(
                "leaf {} is attached to unexpected parent {} (expected {})",
                plan.leaf, parent_name, plan.class_partition
            )));
        }
        LeafAttachState::Absent | LeafAttachState::Detached => {}
    }

    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match acquire_ddl_lock_in(&mut tx, log, plan.leaf.as_str(), lock_mode, deadline).await {
        Ok(AcquiredDdlLock::Held) => {}
        Ok(AcquiredDdlLock::HeldByAnotherWorker) => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(LeafCreation::HeldByAnotherWorker);
        }
        Ok(AcquiredDdlLock::WaitTimedOut) => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(LeafCreation::WaitTimedOut);
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(error);
        }
    }
    let attach_result: Result<bool, HistoryError> = async {
        match inspect_leaf_attachment_in(&mut tx, log, plan.leaf.as_str(), deadline).await {
            Ok(LeafAttachState::Attached { parent_name, .. })
                if parent_name == plan.class_partition.as_str() =>
            {
                return Ok(false);
            }
            Ok(LeafAttachState::Detached) => {
                let exists = has_constraint_in(
                    &mut tx,
                    log,
                    plan.leaf.as_str(),
                    plan.constraint_name.as_str(),
                    deadline,
                )
                .await?;
                if !exists {
                    run_ddl_in(&mut tx, log, &plan.add_check, deadline).await?;
                }
                run_ddl_in(&mut tx, log, &plan.attach, deadline).await?;
                return Ok(true);
            }
            Ok(LeafAttachState::Absent) | Ok(LeafAttachState::Attached { .. }) => {}
            Err(error) => return Err(error),
        }

        run_ddl_in(&mut tx, log, &plan.create_plain, deadline).await?;
        let exists = has_constraint_in(
            &mut tx,
            log,
            plan.leaf.as_str(),
            plan.constraint_name.as_str(),
            deadline,
        )
        .await?;
        if !exists {
            run_ddl_in(&mut tx, log, &plan.add_check, deadline).await?;
        }
        run_ddl_in(&mut tx, log, &plan.attach, deadline).await?;
        Ok(true)
    }
    .await;

    match attach_result {
        Ok(attached_now) => {
            tx.commit(deadline).await?;
            Ok(match attached_now {
                true => LeafCreation::Created,
                false => LeafCreation::AlreadyAttached,
            })
        }
        Err(HistoryError::Statement(failure)) if is_concurrent_create_race(&failure) => {
            let _rolled = tx.rollback(deadline).await;
            match inspect_leaf_attachment_on(&mut conn, log, plan.leaf.as_str(), deadline).await? {
                LeafAttachState::Attached { parent_name, .. }
                    if parent_name == plan.class_partition.as_str() =>
                {
                    Ok(LeafCreation::AlreadyAttached)
                }
                LeafAttachState::Attached { .. }
                | LeafAttachState::Detached
                | LeafAttachState::Absent => Err(HistoryError::Statement(failure)),
            }
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            Err(error)
        }
    }
}

fn is_concurrent_create_race(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            let code = cause.server_error().code();
            *code == SqlState::DUPLICATE_TABLE
                || *code == SqlState::DUPLICATE_OBJECT
                || *code == SqlState::UNIQUE_VIOLATION
        }
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

/// Calls `horsies_feed_make_leaf(leaf_positions, leaves_ahead)` in one
/// transaction per leaf until it returns `NULL`. Each transaction first tries
/// the DDL lock of the feed events table; when another worker holds it, the
/// call stops there ([`FeedLeavesEnsured::stopped_by_another_worker`]).
pub async fn ensure_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    leaf_positions: i64,
    leaves_ahead: i32,
) -> Result<FeedLeavesEnsured, HistoryError> {
    ensure_feed_leaves_with_mode(
        pool,
        log,
        leaf_positions,
        leaves_ahead,
        CoverageLockMode::TrySkip,
    )
    .await
}

async fn ensure_feed_leaves_with_mode(
    pool: &CorePool,
    log: StatementLog,
    leaf_positions: i64,
    leaves_ahead: i32,
    lock_mode: CoverageLockMode,
) -> Result<FeedLeavesEnsured, HistoryError> {
    if leaf_positions < 1 {
        return Err(HistoryError::contract(format!(
            "feed_leaf_positions must be >= 1, got {leaf_positions}"
        )));
    }
    if leaves_ahead < 0 {
        return Err(HistoryError::contract(format!(
            "feed_leaves_ahead must be >= 0, got {leaves_ahead}"
        )));
    }
    let max_iterations = usize::try_from(leaves_ahead)
        .unwrap_or(0)
        .saturating_add(FEED_MAKE_LEAF_EXTRA_CAP);
    let mut ensured = FeedLeavesEnsured::default();

    for _ in 0..max_iterations {
        match make_one_feed_leaf(pool, log, leaf_positions, leaves_ahead, lock_mode).await? {
            FeedLeafStep::Created(position) => ensured.created.push(position),
            FeedLeafStep::RaceLost => {}
            FeedLeafStep::NoneNeeded => break,
            FeedLeafStep::HeldByAnotherWorker => {
                ensured.stopped_by_another_worker = true;
                break;
            }
            FeedLeafStep::WaitTimedOut => {
                ensured.wait_timed_out = true;
                break;
            }
        }
    }

    Ok(ensured)
}

/// What one transaction of the feed leaf creation did.
enum FeedLeafStep {
    /// The leaf at this lower position was created and attached.
    Created(i64),
    /// Another transaction created the same leaf first; the next step reads
    /// the new state.
    RaceLost,
    /// The feed holds enough leaves ahead.
    NoneNeeded,
    /// Another session holds the DDL lock of the feed events table.
    HeldByAnotherWorker,
    /// At boot, waiting for another session's DDL lock reached the boot work
    /// deadline.
    WaitTimedOut,
}

async fn make_one_feed_leaf(
    pool: &CorePool,
    log: StatementLog,
    leaf_positions: i64,
    leaves_ahead: i32,
    lock_mode: CoverageLockMode,
) -> Result<FeedLeafStep, HistoryError> {
    let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
    let mut conn = checkout_maintenance(pool, FEED_MAKE_LEAF.name(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match acquire_ddl_lock_in(&mut tx, log, FEED_EVENTS, lock_mode, deadline).await {
        Ok(AcquiredDdlLock::Held) => {}
        Ok(AcquiredDdlLock::HeldByAnotherWorker) => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(FeedLeafStep::HeldByAnotherWorker);
        }
        Ok(AcquiredDdlLock::WaitTimedOut) => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(FeedLeafStep::WaitTimedOut);
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(error);
        }
    }
    let bound = FEED_MAKE_LEAF
        .bind()
        .value(&leaf_positions)
        .value(&leaves_ahead)
        .finish();
    let rows = match query_in(&mut tx, log, &bound, deadline).await {
        Ok(rows) => rows,
        Err(failure) if is_concurrent_create_race(&failure) => {
            let _rolled = tx.rollback(deadline).await;
            return Ok(FeedLeafStep::RaceLost);
        }
        Err(failure) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(HistoryError::Statement(failure));
        }
    };
    let row = one_row(rows, &FEED_MAKE_LEAF)?;
    let lower_position: Option<i64> = column(&row, &FEED_MAKE_LEAF, "lower_position")?;
    tx.commit(deadline).await?;
    Ok(match lower_position {
        Some(position) => FeedLeafStep::Created(position),
        None => FeedLeafStep::NoneNeeded,
    })
}

/// Runs the one-time 32-page `ANALYZE` pass across attached open (`state IN (1, 5)`)
/// and forever class leaves.
///
/// Empty leaves (`pg_relation_size < min_heap_pages * 8192`) are never analyzed.
/// Once analyzed (`last_analyze IS NOT NULL` or `last_autoanalyze IS NOT NULL`),
/// a leaf is skipped on all subsequent passes so autovacuum manages ongoing
/// statistics refreshes.
pub async fn analyze_grown_open_leaves(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
) -> Result<AnalyzePassReport, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let candidate_names = collect_open_leaf_names(pool, log, deadline).await?;
    let mut report = AnalyzePassReport {
        candidates_inspected: candidate_names.len(),
        leaves_analyzed: Vec::new(),
        failures: Vec::new(),
    };
    if candidate_names.is_empty() {
        return Ok(report);
    }

    let min_bytes = options.min_bytes();
    let mut conn =
        checkout_maintenance(pool, FIND_UNANALYZED_GROWN_LEAVES.name(), deadline).await?;
    let schema = HORSIES_SCHEMA;
    let bound = FIND_UNANALYZED_GROWN_LEAVES
        .bind()
        .value(&candidate_names)
        .value(&min_bytes)
        .value(&schema)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    drop(conn);

    let mut to_analyze = Vec::with_capacity(rows.len());
    for row in &rows {
        let leaf_name: String = column(row, &FIND_UNANALYZED_GROWN_LEAVES, "leaf_name")?;
        to_analyze.push(leaf_name);
    }
    if let Some(limit) = options.max_leaves_per_pass {
        to_analyze.truncate(limit);
    }

    for leaf_name in to_analyze {
        let analyzed = analyze_one_leaf(pool, log, &leaf_name).await;
        let unit = PartitionUnit::OpenLeaf {
            leaf_name: leaf_name.clone(),
        };
        if contain_unit(&mut report.failures, unit, analyzed)?.is_some() {
            report.leaves_analyzed.push(leaf_name);
        }
    }

    Ok(report)
}

/// Analyzes the leaf `leaf_name` on its own connection.
async fn analyze_one_leaf(
    pool: &CorePool,
    log: StatementLog,
    leaf_name: &str,
) -> Result<(), HistoryError> {
    let table = SqlIdentifier::parse(leaf_name).map_err(|error| {
        HistoryError::contract(format!(
            "open leaf name {leaf_name:?} is not a safe SQL identifier: {error}"
        ))
    })?;
    let ddl = PartitionDdl::AnalyzeTable { table };
    let step_deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, ddl.name(), step_deadline).await?;
    run_ddl_on(&mut conn, log, &ddl, step_deadline).await?;
    Ok(())
}

async fn collect_open_leaf_names(
    pool: &CorePool,
    log: StatementLog,
    deadline: crate::db::WorkDeadline,
) -> Result<Vec<String>, HistoryError> {
    let mut names = BTreeSet::new();
    let classes = list_retention_classes(pool, log, deadline).await?;
    for class in classes {
        if matches!(class.kind, RetentionClassKind::Forever) {
            for &spec in fact_tables_for_family(class.family) {
                let ident = class_partition_name(spec.table_name, class.retention_class_id)?;
                names.insert(ident.as_str().to_owned());
            }
        }
    }

    let mut conn = checkout_maintenance(pool, LIST_OPEN_RANGES.name(), deadline).await?;
    let rows = query_on(&mut conn, log, &LIST_OPEN_RANGES.bind().finish(), deadline).await?;
    for row in &rows {
        let class_id: i16 = column(row, &LIST_OPEN_RANGES, "retention_class_id")?;
        let lower_id: Uuid = column(row, &LIST_OPEN_RANGES, "lower_id")?;
        let family_code: i16 = column(row, &LIST_OPEN_RANGES, "family")?;
        let family = decode_family(family_code)?;
        let Some(lower_date) = uuid_utc_date(lower_id) else {
            return Err(HistoryError::contract(format!(
                "open range for class {class_id} has non-timestamp lower_id {lower_id}"
            )));
        };
        for &spec in fact_tables_for_family(family) {
            let ident = period_leaf_name(spec.table_name, class_id, lower_date)?;
            names.insert(ident.as_str().to_owned());
        }
    }

    Ok(names.into_iter().collect())
}
