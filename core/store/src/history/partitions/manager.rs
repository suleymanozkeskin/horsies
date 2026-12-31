//! Partition coverage creation, feed leaf creation, and 32-page one-time
//! open-leaf `ANALYZE`.
//!
//! - Period classes (`kind = 1`): ensures `<table_name>_c<class_id>` RANGE
//!   class partitions exist, then creates aligned `[lower, upper)` plain tables
//!   with exact storage profiles and pre-validated range CHECK constraints.
//! - Forever classes (`kind = 2`): ensures one `<table_name>_c<class_id>` leaf
//!   per family fact table with that table's storage profile.
//! - Every class partition and every leaf is created as a plain table and then
//!   attached via `ATTACH PARTITION` (`SHARE UPDATE EXCLUSIVE` — never blocks
//!   concurrent writers holding `ROW EXCLUSIVE`).
//! - A closed range whose end is still ahead is opened again ([`super::reopen`]).
//! - Feed leaves: invokes `perennial_feed_make_leaf` (one transaction per leaf)
//!   until `NULL` when `perennial_feed_counter` is initialized.
//! - Open-leaf `ANALYZE`: never analyzes an empty leaf; analyzes each attached
//!   open or forever leaf once when `pg_relation_size(oid) >= 32 * 8192` and
//!   both `last_analyze` and `last_autoanalyze` are `NULL`.

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::NaiveDate;
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, one_row, query_in, read_on, run_ddl_on, run_ddl_steps_in, StatementLog,
};
use crate::broker::migrations::SET_LOCAL_LOCK_TIMEOUT;
use crate::history::commands::{AnalyzeOptions, CoverageOptions};
use crate::history::ddl::classes::{
    built_identifier, class_partition_name, forever_class_partition_plan,
    period_class_partition_plan, ClassPartitionPlan,
};
use crate::history::ddl::runtime_names::{
    build_leaf_attach_plan, period_leaf_name, LeafAttachPlan,
};
use crate::history::errors::HistoryError;
use crate::history::maintenance::coverage::{LEAF_CREATE_LOCK_STEPS, LEAF_CREATE_LOCK_WAIT};
use crate::history::names::{fact_tables_for_family, holds_run_rows, FactTableSpec, FEED_EVENTS};
use crate::history::outcomes::{
    contain_unit, AnalyzePassReport, CoveragePassReport, FeedLeavesEnsured, LeafCreation,
    PartitionRangeRow, PartitionUnit, RangeState,
};
use crate::history::partitions::catalog::{
    checkout_maintenance, current_utc_date, ensure_partition_range_row, family_of_class,
    feed_counter_exists, has_constraint_in, inspect_leaf_attachment_in, inspect_leaf_attachment_on,
    list_retention_classes, lookup_range_by_lower, LeafAttachState, RetentionClassKind,
    RetentionClassRow,
};
use crate::history::partitions::ddl_lock::{
    try_ddl_lock_in, wait_ddl_lock_in, DdlLockAnswer, DdlLockWaitAnswer,
};
use crate::history::partitions::reopen::{reopen_range_before_its_end, RangeReopening};
use crate::history::partitions::standing::{ClassWindowStart, StandingPartitions};
#[cfg(any(test, feature = "test-support"))]
use crate::history::periods::aligned_range_for_date;
use crate::history::periods::{
    aligned_ranges_ahead, aligned_ranges_spanning, boundary_uuid, first_day_of_range,
};
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PartitionDdl, StatementFailure, Transaction,
    TypedStatement, WorkDeadline, PERENNIAL_SCHEMA,
};
use perennial_core_model::compiled_once::compiled_once;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::length::postgres_millis_setting;

static RECORD_LOST_LEAF: TypedStatement = TypedStatement::new(
    "partition_record_lost_leaf",
    "UPDATE perennial.perennial_partition_ranges \
     SET run_rows_lost_at = CASE WHEN $3 \
                                 THEN perennial.perennial_clock_timestamp() \
                                 ELSE run_rows_lost_at END \
     WHERE retention_class_id = $1 AND lower_id = $2 AND state IN (1, 5) \
     RETURNING range_id",
    &[
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Bool,
    ],
);

/// How a coverage pass handles a partition DDL lock held by another worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CoverageLockMode {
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

#[compiled_once]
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

/// The longest wait for one lock of the creation of a class partition: all the
/// lock waits that its unit has time for, because only the lock on the fact
/// table can be held by others for long (a maintenance statement of an
/// operator).
const CLASS_PARTITION_LOCK_WAIT: Duration =
    LEAF_CREATE_LOCK_WAIT.saturating_mul(LEAF_CREATE_LOCK_STEPS.get());

/// The name of the DDL statements that create a class partition, in errors.
const CREATE_CLASS_PARTITION: &str = "create_and_attach_class_partition";

/// The name of the DDL statements that create or attach a period leaf, in errors.
const CREATE_PERIOD_LEAF: &str = "create_and_attach_period_leaf";

/// Safety ceiling on feed leaf creation iterations in a single pass.
const FEED_MAKE_LEAF_EXTRA_CAP: usize = 16;

static FEED_MAKE_LEAF: TypedStatement = TypedStatement::new(
    "partition_feed_make_leaf",
    "SELECT perennial.perennial_feed_make_leaf($1::bigint, $2::integer) AS lower_position",
    &[ParameterType::Int8, ParameterType::Int4],
);

static LIST_OPEN_RANGES: TypedStatement = TypedStatement::new(
    "partition_list_open_ranges",
    "SELECT r.retention_class_id, r.lower_id, c.family \
     FROM perennial.perennial_partition_ranges r \
     JOIN perennial.perennial_retention_classes c ON c.retention_class_id = r.retention_class_id \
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
       AND pg_catalog.pg_relation_size(c.oid) >= $2::bigint \
       AND s.last_analyze IS NULL \
       AND s.last_autoanalyze IS NULL \
     ORDER BY c.relname",
    &[
        ParameterType::TextArray,
        ParameterType::Int8,
        ParameterType::Text,
    ],
);

#[cfg(any(test, feature = "test-support"))]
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
/// Errors: [`HistoryError`] when the date, the class list or the standing
/// partitions cannot be read, or when the pool is closed.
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
/// `session_work` pool, or the caller bound on a pool with no loops),
/// then re-reads the relation's attach state. A window's range row is written
/// once every leaf of the window is attached, by this worker or another.
///
/// A holder that keeps a lock past the boot work deadline is recorded in
/// [`CoveragePassReport::units_wait_timed_out`]; nothing is written for that
/// unit, and the next coverage pass tries it again.
///
/// Errors: [`HistoryError`] when the date, the class list or the standing
/// partitions cannot be read, or when the pool is closed.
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

    let windows: Vec<ClassWindowStart> = classes
        .iter()
        .flat_map(|class| {
            windows_of_class(class, today, options)
                .into_iter()
                .map(|(lower_date, _)| ClassWindowStart {
                    class: *class,
                    lower_date,
                })
        })
        .collect();
    let standing = StandingPartitions::read(pool, log, &classes, &windows, deadline).await?;
    for class in classes {
        cover_class(
            pool,
            log,
            class,
            today,
            options,
            &standing,
            lock_mode,
            &mut report,
        )
        .await?;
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

/// The windows `[lower, upper)` that a pass covers for `class`; a forever class has none. Pure.
fn windows_of_class(
    class: &RetentionClassRow,
    today: NaiveDate,
    options: &CoverageOptions,
) -> Vec<(NaiveDate, NaiveDate)> {
    match (class.kind, options.explicit_dates) {
        (RetentionClassKind::Forever, _) => Vec::new(),
        (RetentionClassKind::Period { leaf_days, .. }, Some((from_date, to_date))) => {
            aligned_ranges_spanning(from_date, to_date, leaf_days)
        }
        (RetentionClassKind::Period { leaf_days, .. }, None) => {
            aligned_ranges_ahead(today, leaf_days, options.lead_leaves)
        }
    }
}

/// Covers one class. A class partition that fails is recorded, and a period
/// class whose parent failed is left to the next pass. A part that `standing`
/// holds is counted and takes no statement.
#[allow(
    clippy::too_many_arguments,
    reason = "the pass state of cover_window, for all windows of one class"
)]
pub(super) async fn cover_class(
    pool: &CorePool,
    log: StatementLog,
    class: RetentionClassRow,
    today: NaiveDate,
    options: &CoverageOptions,
    standing: &StandingPartitions,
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
                let creation = ensure_forever_class_leaf(
                    pool,
                    log,
                    spec,
                    class.retention_class_id,
                    standing,
                    lock_mode,
                )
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
        RetentionClassKind::Period { .. } => {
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
                    standing,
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

            for (lower_date, upper_date) in windows_of_class(&class, today, options) {
                if standing.has_window(ClassWindowStart { class, lower_date }, tables) {
                    report.leaves_already_attached += tables.len();
                    continue;
                }
                cover_window(
                    pool, log, &class, tables, lower_date, upper_date, lock_mode, report,
                )
                .await?;
            }
            Ok(())
        }
    }
}

/// What a coverage pass does with a window whose range is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordedWindow {
    /// The range is open, pinned, or open again: a missing leaf is created.
    TakesLeaves,
    /// The range is closed, detaching or dropped: nothing is created in it.
    LeftAsItIs,
}

/// Decides on the window of the recorded range `row`. A closed range whose end
/// is still ahead is opened again first ([`reopen_range_before_its_end`]). A
/// failure of that is recorded in `report` for `unit`.
///
/// Errors: the pool is closed ([`HistoryError::Statement`]).
async fn window_of_range(
    pool: &CorePool,
    log: StatementLog,
    row: PartitionRangeRow,
    unit: &PartitionUnit,
    report: &mut CoveragePassReport,
) -> Result<RecordedWindow, HistoryError> {
    match row.state {
        RangeState::Open | RangeState::Pinned { .. } => Ok(RecordedWindow::TakesLeaves),
        RangeState::Closed {
            purged_at: None, ..
        } => {
            let reopened = reopen_range_before_its_end(pool, log, row.range_id).await;
            match contain_unit(&mut report.failures, unit.clone(), reopened)? {
                Some(RangeReopening::Reopened) => {
                    report.ranges_reopened += 1;
                    Ok(RecordedWindow::TakesLeaves)
                }
                Some(RangeReopening::StaysClosed | RangeReopening::LockHeldByAnotherSession)
                | None => Ok(RecordedWindow::LeftAsItIs),
            }
        }
        RangeState::Closed {
            purged_at: Some(_), ..
        }
        | RangeState::Detaching { .. }
        | RangeState::Dropped { .. } => Ok(RecordedWindow::LeftAsItIs),
    }
}

/// Covers one aligned window of a period class: its leaves, then its catalog
/// row. The window of a recorded range that is closed, detaching or dropped is
/// left as it is ([`window_of_range`]). The catalog row is written only when
/// every leaf of the window is attached, so a window with a leaf that another
/// worker is still creating, or whose creation failed, gets its row at a later
/// pass. Each failure is recorded in `report`.
#[allow(
    clippy::too_many_arguments,
    reason = "window bounds plus report and lock mode match existing helper shape"
)]
#[compiled_once]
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
        match window_of_range(pool, log, row, &row_unit, report).await? {
            RecordedWindow::TakesLeaves => {}
            RecordedWindow::LeftAsItIs => return Ok(()),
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

#[cfg(any(test, feature = "test-support"))]
/// How many times an explicit coverage call tries again while another worker
/// holds the lock of a DDL that it needs.
const EXPLICIT_COVERAGE_ATTEMPTS: usize = 100;

#[cfg(any(test, feature = "test-support"))]
/// The wait between two tries of an explicit coverage call.
const EXPLICIT_COVERAGE_RETRY_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

#[cfg(any(test, feature = "test-support"))]
/// Ensures the single aligned period range covering `target_date` exists across
/// all fact tables of `family` and is recorded in `perennial_partition_ranges`.
///
/// A DDL that another worker is running is tried again up to
/// [`EXPLICIT_COVERAGE_ATTEMPTS`] times, [`EXPLICIT_COVERAGE_RETRY_WAIT`]
/// apart.
///
/// Panics when another worker still holds a needed DDL lock after the last try;
/// the leaves made so far stay.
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
                &StandingPartitions::unknown(),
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
        assert!(
            attempt < EXPLICIT_COVERAGE_ATTEMPTS,
            "range of class {retention_class_id} at {lower_date}: another worker held the DDL lock \
             of a leaf through {EXPLICIT_COVERAGE_ATTEMPTS} tries"
        );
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
    standing: &StandingPartitions,
    lock_mode: CoverageLockMode,
) -> Result<LeafCreation, HistoryError> {
    let plan = forever_class_partition_plan(spec, class_id)?;
    if standing.has_class_partition(&plan) {
        return Ok(LeafCreation::AlreadyAttached);
    }
    ensure_class_partition(pool, log, &plan, lock_mode).await
}

async fn ensure_period_class_parent(
    pool: &CorePool,
    log: StatementLog,
    spec: FactTableSpec,
    class_id: i16,
    standing: &StandingPartitions,
    lock_mode: CoverageLockMode,
) -> Result<LeafCreation, HistoryError> {
    let plan = period_class_partition_plan(spec, class_id)?;
    if standing.has_class_partition(&plan) {
        return Ok(LeafCreation::AlreadyAttached);
    }
    ensure_class_partition(pool, log, &plan, lock_mode).await
}

/// What the creation of a period leaf found and did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeafInItsPlace {
    WasThere,
    /// A new leaf of a new window, or a detached leaf with its rows.
    Attached,
    /// The recorded range `range_id` had no leaf here, and has an empty one now: the
    /// rows of the leaf are lost.
    MadeAgain {
        range_id: i32,
    },
}

/// Records in `tx` that the leaf of `spec` at `window` (class and first day), which
/// `tx` made, stands for a lost one. A range is recorded only when every leaf of its
/// window is attached, so a recorded range that had no leaf lost it, and no retention
/// did that: a drop by retention closes the range first. The range keeps the time of the latest loss of run
/// rows. Writes nothing for a new window.
///
/// Errors: the statement failed. The caller rolls `tx` back.
async fn record_a_lost_leaf_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    spec: FactTableSpec,
    (class_id, lower_date): (i16, NaiveDate),
    deadline: WorkDeadline,
) -> Result<LeafInItsPlace, HistoryError> {
    let lower_id = boundary_uuid(lower_date);
    let is_run_leaf = holds_run_rows(spec.table_name);
    let bound = RECORD_LOST_LEAF
        .bind()
        .value(&class_id)
        .value(&lower_id)
        .value(&is_run_leaf)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    Ok(match rows.first() {
        Some(row) => LeafInItsPlace::MadeAgain {
            range_id: column(row, &RECORD_LOST_LEAF, "range_id")?,
        },
        None => LeafInItsPlace::Attached,
    })
}

/// Tells the operator that rows are gone. Call it after the commit.
fn log_a_lost_leaf(range_id: i32, leaf: &str, table: &'static str) {
    tracing::error!(
        range_id,
        leaf,
        table,
        "the partition {leaf} of {table} was missing and is made again, empty: something other \
         than the retention of Perennial dropped it, and its rows are gone"
    );
}

/// Whether `state` is the state of an attached class partition of `plan`;
/// `false`: the relation does not exist.
///
/// Errors: the relation exists, and is attached to another table or to none.
fn is_attached_as_planned(
    state: LeafAttachState,
    plan: &ClassPartitionPlan,
) -> Result<bool, ContractBreach> {
    let partition = format!("the class partition {}", plan.class_partition);
    match state {
        LeafAttachState::Attached { parent_name, .. } if parent_name == plan.parent.as_str() => {
            Ok(true)
        }
        LeafAttachState::Attached { parent_name, .. } => Err(ContractBreach::impossible(
            partition,
            format!("it is attached to {parent_name}, not to {}", plan.parent),
        )),
        LeafAttachState::Detached => Err(ContractBreach::impossible(
            partition,
            "it exists already as a table that is attached to none",
        )),
        LeafAttachState::Absent => Ok(false),
    }
}

/// Ensures the class partition of `plan` exists and is attached to its fact
/// table. The creation holds the DDL lock of the class partition
/// ([`acquire_ddl_lock_in`]), and creates and attaches the table in one
/// transaction.
#[compiled_once]
async fn ensure_class_partition(
    pool: &CorePool,
    log: StatementLog,
    plan: &ClassPartitionPlan,
    lock_mode: CoverageLockMode,
) -> Result<LeafCreation, HistoryError> {
    let name = plan.class_partition.as_str();
    let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
    let mut conn = checkout_maintenance(pool, plan.attach.name(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match create_class_partition_in(&mut tx, log, plan, lock_mode, deadline).await {
        Ok(LeafCreation::Created) => {
            tx.commit(deadline).await?;
            Ok(LeafCreation::Created)
        }
        Ok(LeafCreation::AlreadyAttached) => {
            let _rolled = tx.rollback(deadline).await;
            Ok(LeafCreation::AlreadyAttached)
        }
        Ok(not_locked @ (LeafCreation::HeldByAnotherWorker | LeafCreation::WaitTimedOut)) => {
            let _rolled = tx.rollback(deadline).await;
            let state = inspect_leaf_attachment_on(&mut conn, log, name, deadline).await?;
            Ok(match is_attached_as_planned(state, plan)? {
                true => LeafCreation::AlreadyAttached,
                false => not_locked,
            })
        }
        Err(HistoryError::Statement(failure)) if is_concurrent_create_race(&failure) => {
            let _rolled = tx.rollback(deadline).await;
            match inspect_leaf_attachment_on(&mut conn, log, name, deadline).await? {
                LeafAttachState::Attached { parent_name, .. }
                    if parent_name == plan.parent.as_str() =>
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

/// Creates and attaches the class partition of `plan` inside `tx`, under its
/// DDL lock, unless it is attached already. A wait for one lock ends after
/// [`CLASS_PARTITION_LOCK_WAIT`].
///
/// Errors: a statement failed ([`HistoryError::Statement`]), or the relation
/// exists in another shape ([`HistoryError::ReadContract`]); the caller rolls
/// the transaction back.
async fn create_class_partition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    plan: &ClassPartitionPlan,
    lock_mode: CoverageLockMode,
    deadline: WorkDeadline,
) -> Result<LeafCreation, HistoryError> {
    let name = plan.class_partition.as_str();
    match acquire_ddl_lock_in(tx, log, name, lock_mode, deadline).await? {
        AcquiredDdlLock::Held => {}
        AcquiredDdlLock::HeldByAnotherWorker => return Ok(LeafCreation::HeldByAnotherWorker),
        AcquiredDdlLock::WaitTimedOut => return Ok(LeafCreation::WaitTimedOut),
    }
    let state = inspect_leaf_attachment_in(tx, log, name, deadline).await?;
    if is_attached_as_planned(state, plan)? {
        return Ok(LeafCreation::AlreadyAttached);
    }
    let lock_wait = postgres_millis_setting(CLASS_PARTITION_LOCK_WAIT);
    let set_lock_wait = SET_LOCAL_LOCK_TIMEOUT.bind().value(&lock_wait).finish();
    let _set = query_in(tx, log, &set_lock_wait, deadline).await?;
    let steps = [&plan.create_plain, &plan.attach];
    run_ddl_steps_in(tx, log, CREATE_CLASS_PARTITION, &steps, deadline).await?;
    Ok(LeafCreation::Created)
}

/// Where a period leaf is, against its plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeafPlace {
    /// Attached to its class partition.
    InPlace,
    /// A table that is attached to none.
    Detached,
    Absent,
}

/// The place of the leaf of `plan` whose state is `state`. Pure.
///
/// Errors: the leaf is attached to another table.
fn place_of_leaf(
    state: LeafAttachState,
    plan: &LeafAttachPlan,
) -> Result<LeafPlace, ContractBreach> {
    match state {
        LeafAttachState::Attached { parent_name, .. }
            if parent_name == plan.class_partition.as_str() =>
        {
            Ok(LeafPlace::InPlace)
        }
        LeafAttachState::Attached { parent_name, .. } => Err(ContractBreach::impossible(
            format!("the leaf {}", plan.leaf),
            format!(
                "it is attached to {parent_name}, not to {}",
                plan.class_partition
            ),
        )),
        LeafAttachState::Detached => Ok(LeafPlace::Detached),
        LeafAttachState::Absent => Ok(LeafPlace::Absent),
    }
}

/// Ensures one aligned period leaf is created as a plain table with its
/// storage profile and pre-validated range CHECK constraint, then attached
/// via `ATTACH PARTITION` (`SHARE UPDATE EXCLUSIVE`). The range CHECK lets
/// the attach skip its scan of the leaf; the same transaction drops it after
/// the attach, because the partition bound then holds the range and a
/// statement that writes the leaf reads the stored text of each of its
/// CHECKs. The creation holds the DDL lock of the leaf
/// ([`acquire_ddl_lock_in`]).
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

    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match acquire_ddl_lock_in(&mut tx, log, plan.leaf.as_str(), lock_mode, deadline).await {
        Ok(AcquiredDdlLock::Held) => {}
        Ok(AcquiredDdlLock::HeldByAnotherWorker) => {
            let _rolled = tx.rollback(deadline).await;
            let state =
                inspect_leaf_attachment_on(&mut conn, log, plan.leaf.as_str(), deadline).await?;
            return Ok(match place_of_leaf(state, &plan)? {
                LeafPlace::InPlace => LeafCreation::AlreadyAttached,
                LeafPlace::Detached | LeafPlace::Absent => LeafCreation::HeldByAnotherWorker,
            });
        }
        Ok(AcquiredDdlLock::WaitTimedOut) => {
            let _rolled = tx.rollback(deadline).await;
            let state =
                inspect_leaf_attachment_on(&mut conn, log, plan.leaf.as_str(), deadline).await?;
            return Ok(match place_of_leaf(state, &plan)? {
                LeafPlace::InPlace => LeafCreation::AlreadyAttached,
                LeafPlace::Detached | LeafPlace::Absent => LeafCreation::WaitTimedOut,
            });
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(error);
        }
    }
    let attach_result: Result<LeafInItsPlace, HistoryError> = async {
        let state = inspect_leaf_attachment_in(&mut tx, log, plan.leaf.as_str(), deadline).await?;
        match place_of_leaf(state, &plan)? {
            LeafPlace::InPlace => Ok(LeafInItsPlace::WasThere),
            LeafPlace::Detached => {
                // A leaf has no range CHECK after its creation, so this
                // adds it again: its validation scans the leaf under the
                // lock of the leaf alone, and the attach then does not scan
                // the leaf while it holds the lock of the class partition.
                // The retirement attaches the leaves of its own detach
                // again by itself; this arm serves a leaf that was detached
                // in another way.
                let exists = has_constraint_in(
                    &mut tx,
                    log,
                    plan.leaf.as_str(),
                    plan.constraint_name.as_str(),
                    deadline,
                )
                .await?;
                let with_check = [&plan.add_check, &plan.attach, &plan.drop_check];
                let steps = match exists {
                    true => &with_check[1..],
                    false => &with_check[..],
                };
                // The drop of the CHECK is no lock step more: this transaction
                // holds the lock of the leaf since the attach.
                run_ddl_steps_in(&mut tx, log, CREATE_PERIOD_LEAF, steps, deadline).await?;
                Ok(LeafInItsPlace::Attached)
            }
            LeafPlace::Absent => {
                // The new table has no CHECK of this name. A table that a session
                // without the DDL lock made meanwhile can have one: the server then
                // refuses the second one, which is the race of two creations.
                let steps = [
                    &plan.create_plain,
                    &plan.add_check,
                    &plan.attach,
                    &plan.drop_check,
                ];
                run_ddl_steps_in(&mut tx, log, CREATE_PERIOD_LEAF, &steps, deadline).await?;
                record_a_lost_leaf_in(&mut tx, log, spec, (class_id, lower_date), deadline).await
            }
        }
    }
    .await;

    match attach_result {
        Ok(in_its_place) => {
            tx.commit(deadline).await?;
            Ok(match in_its_place {
                LeafInItsPlace::WasThere => LeafCreation::AlreadyAttached,
                LeafInItsPlace::Attached => LeafCreation::Created,
                LeafInItsPlace::MadeAgain { range_id } => {
                    log_a_lost_leaf(range_id, plan.leaf.as_str(), spec.table_name);
                    LeafCreation::Created
                }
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

/// Calls `perennial_feed_make_leaf(leaf_positions, leaves_ahead)` in one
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
        return Err(ContractBreach::impossible(
            "the width of the feed leaves",
            format!("it is {leaf_positions} positions"),
        )
        .into());
    }
    if leaves_ahead < 0 {
        return Err(ContractBreach::impossible(
            "the count of the feed leaves ahead",
            format!("it is {leaves_ahead}"),
        )
        .into());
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
    let schema = PERENNIAL_SCHEMA;
    let bound = FIND_UNANALYZED_GROWN_LEAVES
        .bind()
        .value(&candidate_names)
        .value(&min_bytes)
        .value(&schema)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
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
    let table = built_identifier("name of the open leaf", leaf_name)?;
    let ddl = PartitionDdl::AnalyzeTable { table };
    let step_deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, ddl.name(), step_deadline).await?;
    run_ddl_on(&mut conn, log, &ddl, step_deadline).await?;
    Ok(())
}

async fn collect_open_leaf_names(
    pool: &CorePool,
    log: StatementLog,
    deadline: perennial_core_db::db::WorkDeadline,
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
    let rows = read_on(&mut conn, log, &LIST_OPEN_RANGES.bind().finish(), deadline).await?;
    for row in &rows {
        let class_id: i16 = column(row, &LIST_OPEN_RANGES, "retention_class_id")?;
        let lower_id: Uuid = column(row, &LIST_OPEN_RANGES, "lower_id")?;
        let family = family_of_class(row, &LIST_OPEN_RANGES, class_id)?;
        let lower_date = first_day_of_range(
            &format!("an open id range of retention class {class_id}"),
            lower_id,
        )?;
        for &spec in fact_tables_for_family(family) {
            let ident = period_leaf_name(spec.table_name, class_id, lower_date)?;
            names.insert(ident.as_str().to_owned());
        }
    }

    Ok(names.into_iter().collect())
}

#[cfg(test)]
mod made_by_another_tests;
