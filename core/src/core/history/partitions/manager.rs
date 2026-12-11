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
use crate::broker::registries::RetentionFamily;
use crate::core::history::commands::{AnalyzeOptions, CoverageOptions};
use crate::core::history::ddl::classes::{
    class_partition_name, create_forever_class_partition_ddl, create_period_class_partition_ddl,
};
use crate::core::history::ddl::runtime_names::{build_leaf_attach_plan, period_leaf_name};
use crate::core::history::errors::HistoryError;
use crate::core::history::maintenance::coverage::{LEAF_CREATE_LOCK_STEPS, LEAF_CREATE_LOCK_WAIT};
use crate::core::history::names::{fact_tables_for_family, FactTableSpec};
use crate::core::history::outcomes::{AnalyzePassReport, CoveragePassReport, RangeState};
use crate::core::history::partitions::catalog::{
    checkout_maintenance, current_utc_date, decode_family, ensure_partition_range_row,
    feed_counter_exists, has_constraint_in, inspect_leaf_attachment_in, inspect_leaf_attachment_on,
    list_retention_classes, lookup_range_by_lower, LeafAttachState, RetentionClassKind,
    RetentionClassRow,
};
use crate::core::history::periods::{
    aligned_range_for_date, aligned_ranges_ahead, aligned_ranges_spanning, boundary_uuid,
    uuid_utc_date,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PartitionDdl, SqlIdentifier, StatementFailure,
    TypedStatement, HORSIES_SCHEMA,
};
use crate::worker::recovery::fence::{Fenced, PassFence, PassUnit, Unfenced};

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

/// Runs one unfenced partition coverage pass across all registered retention
/// classes and (when initialized) the sequenced event feed.
pub async fn ensure_partition_coverage(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
) -> Result<CoveragePassReport, HistoryError> {
    ensure_partition_coverage_under(pool, log, options, &Unfenced)
        .await
        .map(Fenced::ran)
}

/// Runs one partition coverage pass under `fence`, stopping cleanly between
/// units if the fence refuses admission.
pub(crate) async fn ensure_partition_coverage_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &CoverageOptions,
    fence: &F,
) -> Result<Fenced<CoveragePassReport, F::Refusal>, HistoryError> {
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    let deadline = pool.worker_parent_work_deadline();
    let today = current_utc_date(pool, log, deadline).await?;
    let classes = list_retention_classes(pool, log, deadline).await?;

    let mut report = CoveragePassReport {
        classes_inspected: classes.len(),
        ..CoveragePassReport::default()
    };

    for class in classes {
        match cover_class_under(pool, log, class, today, options, fence, &mut report).await? {
            Fenced::Ran(()) => {}
            Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
        }
    }

    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    let has_feed = feed_counter_exists(pool, log, pool.worker_parent_work_deadline()).await?;
    if has_feed {
        match ensure_feed_leaves_under(
            pool,
            log,
            options.feed_leaf_positions,
            options.feed_leaves_ahead,
            fence,
        )
        .await?
        {
            Fenced::Ran(created) => report.feed_leaves_created = created,
            Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
        }
    }

    Ok(Fenced::Ran(report))
}

async fn cover_class_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    class: RetentionClassRow,
    today: NaiveDate,
    options: &CoverageOptions,
    fence: &F,
    report: &mut CoveragePassReport,
) -> Result<Fenced<(), F::Refusal>, HistoryError> {
    let tables = fact_tables_for_family(class.family);

    match class.kind {
        RetentionClassKind::Forever => {
            for &spec in tables {
                if let Err(refusal) = fence.admit(PassUnit::LeafCreation) {
                    return Ok(Fenced::Stopped(refusal));
                }
                let created =
                    ensure_forever_class_leaf(pool, log, spec, class.retention_class_id).await?;
                if created {
                    report.class_partitions_created += 1;
                } else {
                    report.leaves_already_attached += 1;
                }
            }
            Ok(Fenced::Ran(()))
        }
        RetentionClassKind::Period { leaf_days, .. } => {
            for &spec in tables {
                if let Err(refusal) = fence.admit(PassUnit::LeafCreation) {
                    return Ok(Fenced::Stopped(refusal));
                }
                let created =
                    ensure_period_class_parent(pool, log, spec, class.retention_class_id).await?;
                if created {
                    report.class_partitions_created += 1;
                }
            }

            let windows = match options.explicit_dates {
                Some((from_date, to_date)) => {
                    aligned_ranges_spanning(from_date, to_date, leaf_days)
                }
                None => aligned_ranges_ahead(today, leaf_days, options.lead_leaves),
            };

            for (lower_date, upper_date) in windows {
                let lower_id = boundary_uuid(lower_date);
                let upper_id = boundary_uuid(upper_date);

                if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
                    return Ok(Fenced::Stopped(refusal));
                }
                let existing = lookup_range_by_lower(
                    pool,
                    log,
                    class.retention_class_id,
                    lower_id,
                    pool.worker_parent_work_deadline(),
                )
                .await?;
                if let Some(row) = existing {
                    match row.state {
                        RangeState::Closed { .. }
                        | RangeState::Detaching { .. }
                        | RangeState::Dropped { .. } => {
                            // Never re-attach leaves for a closed, detaching, or dropped range.
                            continue;
                        }
                        RangeState::Open | RangeState::Pinned { .. } => {}
                    }
                }

                for &spec in tables {
                    if let Err(refusal) = fence.admit(PassUnit::LeafCreation) {
                        return Ok(Fenced::Stopped(refusal));
                    }
                    let attached_now = ensure_period_leaf(
                        pool,
                        log,
                        spec,
                        class.retention_class_id,
                        lower_date,
                        upper_date,
                    )
                    .await?;
                    if attached_now {
                        report.leaves_attached += 1;
                    } else {
                        report.leaves_already_attached += 1;
                    }
                }

                if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
                    return Ok(Fenced::Stopped(refusal));
                }
                let (_range_id, inserted) = ensure_partition_range_row(
                    pool,
                    log,
                    class.retention_class_id,
                    lower_id,
                    upper_id,
                )
                .await?;
                if inserted {
                    report.ranges_recorded += 1;
                }
            }

            Ok(Fenced::Ran(()))
        }
    }
}

/// Ensures the single aligned period range covering `target_date` exists across
/// all fact tables of `family` and is recorded in `horsies_partition_ranges`.
pub async fn ensure_range_covered(
    pool: &CorePool,
    log: StatementLog,
    retention_class_id: i16,
    family: RetentionFamily,
    leaf_days: u16,
    target_date: NaiveDate,
) -> Result<CoveredRangeInfo, HistoryError> {
    let tables = fact_tables_for_family(family);
    for &spec in tables {
        let _ = ensure_period_class_parent(pool, log, spec, retention_class_id).await?;
    }
    let (lower_date, upper_date) = aligned_range_for_date(target_date, leaf_days);
    for &spec in tables {
        let _ =
            ensure_period_leaf(pool, log, spec, retention_class_id, lower_date, upper_date).await?;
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
) -> Result<bool, HistoryError> {
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let ddl = create_forever_class_partition_ddl(spec, class_id)?;
    ensure_class_partition_ddl(pool, log, spec.table_name, &class_partition, &ddl).await
}

async fn ensure_period_class_parent(
    pool: &CorePool,
    log: StatementLog,
    spec: FactTableSpec,
    class_id: i16,
) -> Result<bool, HistoryError> {
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let ddl = create_period_class_partition_ddl(spec, class_id)?;
    ensure_class_partition_ddl(pool, log, spec.table_name, &class_partition, &ddl).await
}

async fn ensure_class_partition_ddl(
    pool: &CorePool,
    log: StatementLog,
    expected_parent: &str,
    class_partition: &SqlIdentifier,
    ddl: &PartitionDdl,
) -> Result<bool, HistoryError> {
    let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
    let mut conn = checkout_maintenance(pool, ddl.name(), deadline).await?;
    match inspect_leaf_attachment_on(&mut conn, log, class_partition.as_str(), deadline).await? {
        LeafAttachState::Attached { parent_name, .. } if parent_name == expected_parent => {
            return Ok(false);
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
    match run_ddl_in(&mut tx, log, ddl, deadline).await {
        Ok(()) => {
            tx.commit(deadline).await?;
            Ok(true)
        }
        Err(failure) if is_concurrent_create_race(&failure) => {
            let _rolled = tx.rollback(deadline).await;
            match inspect_leaf_attachment_on(&mut conn, log, class_partition.as_str(), deadline)
                .await?
            {
                LeafAttachState::Attached { parent_name, .. } if parent_name == expected_parent => {
                    Ok(false)
                }
                _ => Err(HistoryError::Statement(failure)),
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
/// via `ATTACH PARTITION` (`SHARE UPDATE EXCLUSIVE`).
///
/// Returns `true` if newly attached by this call, `false` if already attached.
async fn ensure_period_leaf(
    pool: &CorePool,
    log: StatementLog,
    spec: FactTableSpec,
    class_id: i16,
    lower_date: NaiveDate,
    upper_date: NaiveDate,
) -> Result<bool, HistoryError> {
    let plan = build_leaf_attach_plan(spec, class_id, lower_date, upper_date)?;
    let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
    let mut conn = checkout_maintenance(pool, plan.attach.name(), deadline).await?;

    match inspect_leaf_attachment_on(&mut conn, log, plan.leaf.as_str(), deadline).await? {
        LeafAttachState::Attached { parent_name, .. }
            if parent_name == plan.class_partition.as_str() =>
        {
            return Ok(false);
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
    let attach_result: Result<bool, StatementFailure> = async {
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
                .await
                .unwrap_or(false);
                if !exists {
                    run_ddl_in(&mut tx, log, &plan.add_check, deadline).await?;
                }
                run_ddl_in(&mut tx, log, &plan.attach, deadline).await?;
                return Ok(true);
            }
            Ok(LeafAttachState::Absent) | Ok(LeafAttachState::Attached { .. }) => {}
            Err(HistoryError::Statement(failure)) => return Err(failure),
            Err(_) => {}
        }

        run_ddl_in(&mut tx, log, &plan.create_plain, deadline).await?;
        let exists = has_constraint_in(
            &mut tx,
            log,
            plan.leaf.as_str(),
            plan.constraint_name.as_str(),
            deadline,
        )
        .await
        .unwrap_or(false);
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
            Ok(attached_now)
        }
        Err(failure) if is_concurrent_create_race(&failure) => {
            let _rolled = tx.rollback(deadline).await;
            match inspect_leaf_attachment_on(&mut conn, log, plan.leaf.as_str(), deadline).await? {
                LeafAttachState::Attached { parent_name, .. }
                    if parent_name == plan.class_partition.as_str() =>
                {
                    Ok(false)
                }
                _ => Err(HistoryError::Statement(failure)),
            }
        }
        Err(failure) => {
            let _rolled = tx.rollback(deadline).await;
            Err(HistoryError::Statement(failure))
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
/// transaction per leaf until it returns `NULL`.
pub async fn ensure_feed_leaves(
    pool: &CorePool,
    log: StatementLog,
    leaf_positions: i64,
    leaves_ahead: i32,
) -> Result<Vec<i64>, HistoryError> {
    ensure_feed_leaves_under(pool, log, leaf_positions, leaves_ahead, &Unfenced)
        .await
        .map(Fenced::ran)
}

pub(crate) async fn ensure_feed_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    leaf_positions: i64,
    leaves_ahead: i32,
    fence: &F,
) -> Result<Fenced<Vec<i64>, F::Refusal>, HistoryError> {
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
    let mut created = Vec::new();

    for _ in 0..max_iterations {
        if let Err(refusal) = fence.admit(PassUnit::LeafCreation) {
            return Ok(Fenced::Stopped(refusal));
        }
        let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
        let mut conn = checkout_maintenance(pool, FEED_MAKE_LEAF.name(), deadline).await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let bound = FEED_MAKE_LEAF
            .bind()
            .value(&leaf_positions)
            .value(&leaves_ahead)
            .finish();
        let rows = match query_in(&mut tx, log, &bound, deadline).await {
            Ok(rows) => rows,
            Err(failure) if is_concurrent_create_race(&failure) => {
                let _rolled = tx.rollback(deadline).await;
                continue;
            }
            Err(failure) => {
                let _rolled = tx.rollback(deadline).await;
                return Err(HistoryError::Statement(failure));
            }
        };
        let row = one_row(rows, &FEED_MAKE_LEAF)?;
        let lower_position: Option<i64> = column(&row, &FEED_MAKE_LEAF, "lower_position")?;
        tx.commit(deadline).await?;
        match lower_position {
            Some(position) => created.push(position),
            None => break,
        }
    }

    Ok(Fenced::Ran(created))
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
    analyze_grown_open_leaves_under(pool, log, options, &Unfenced)
        .await
        .map(Fenced::ran)
}

pub(crate) async fn analyze_grown_open_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    options: &AnalyzeOptions,
    fence: &F,
) -> Result<Fenced<AnalyzePassReport, F::Refusal>, HistoryError> {
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    let deadline = pool.worker_parent_work_deadline();
    let candidate_names = collect_open_leaf_names(pool, log, deadline).await?;
    let mut report = AnalyzePassReport {
        candidates_inspected: candidate_names.len(),
        leaves_analyzed: Vec::new(),
    };
    if candidate_names.is_empty() {
        return Ok(Fenced::Ran(report));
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
        if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
            return Ok(Fenced::Stopped(refusal));
        }
        let table = SqlIdentifier::parse(&leaf_name).map_err(|error| {
            HistoryError::contract(format!(
                "open leaf name {leaf_name:?} is not a safe SQL identifier: {error}"
            ))
        })?;
        let ddl = PartitionDdl::AnalyzeTable { table };
        let step_deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_maintenance(pool, ddl.name(), step_deadline).await?;
        run_ddl_on(&mut conn, log, &ddl, step_deadline).await?;
        report.leaves_analyzed.push(leaf_name);
    }

    Ok(Fenced::Ran(report))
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
