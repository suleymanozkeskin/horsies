//! Partition coverage guards for test-code seeds into the 15 partitioned
//! tables (`tests/partition_seed_guard.rs`).
//!
//! Any test function inserting or updating a non-clock key into one of the
//! 6 task fact tables, 8 workflow fact tables, or `perennial_feed_events` goes
//! through [`covered_task_range`], [`covered_workflow_range`], or
//! [`covered_feed_leaf`] so the covering aligned partition leaf is provisioned
//! deterministically before the write.

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::history::commands::DropOptions;
use crate::history::ddl::runtime_names::{feed_leaf_name, period_leaf_name};
use crate::history::outcomes::RangeDropOutcome;
use crate::history::partitions::catalog::{list_retention_classes, RetentionClassKind};
use crate::history::partitions::manager::{ensure_feed_leaves, ensure_range_covered};
use crate::history::partitions::retirement::drop_expired_ranges;
use perennial_core_db::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::declarations::RetentionFamily;

/// Proof returned by [`covered_task_range`] that all 6 task fact tables have
/// an attached leaf covering `[lower_id, upper_id)` for `retention_class_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoveredTaskRange {
    pub retention_class_id: i16,
    pub range_id: i32,
    pub lower_id: Uuid,
    pub upper_id: Uuid,
    pub lower_date: NaiveDate,
    pub upper_date: NaiveDate,
    pub period_days: i16,
    pub leaf_days: u16,
}

/// Proof returned by [`covered_workflow_range`] that all 14 fact tables (the
/// 8 workflow fact tables plus the 6 task fact tables for workflow-owned step
/// and hook task runs) have an attached leaf covering `[lower_id, upper_id)`
/// for `retention_class_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoveredWorkflowRange {
    pub retention_class_id: i16,
    pub range_id: i32,
    pub lower_id: Uuid,
    pub upper_id: Uuid,
    pub lower_date: NaiveDate,
    pub upper_date: NaiveDate,
    pub period_days: i16,
    pub leaf_days: u16,
}

/// Proof returned by [`covered_feed_leaf`] that `perennial_feed_events` has an
/// attached leaf covering `[lower_position, upper_position)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoveredFeedLeaf {
    pub lower_position: i64,
    pub upper_position: i64,
    pub leaf_name: String,
}

static INIT_FEED_COUNTER: TypedStatement = TypedStatement::new(
    "test_init_feed_counter",
    "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below) \
     VALUES (1, 1) \
     ON CONFLICT ((true)) DO NOTHING",
    &[],
);

static FIND_FEED_LEAF_COVERING: TypedStatement = TypedStatement::new(
    "test_find_feed_leaf_covering",
    "SELECT lower_position, upper_position \
     FROM perennial.perennial_feed_leaves \
     WHERE state = 1 AND lower_position <= $1 AND upper_position > $1 \
     ORDER BY lower_position \
     LIMIT 1",
    &[ParameterType::Int8],
);

/// Ensures the aligned task-family partition range covering `at` exists across
/// all 6 task fact tables for `retention_class_id` and is recorded in
/// `perennial_partition_ranges`.
pub async fn covered_task_range(
    pool: &CorePool,
    retention_class_id: i16,
    at: DateTime<Utc>,
) -> CoveredTaskRange {
    covered_task_range_for_date(pool, retention_class_id, at.date_naive()).await
}

/// Date-level variant of [`covered_task_range`].
pub(crate) async fn covered_task_range_for_date(
    pool: &CorePool,
    retention_class_id: i16,
    date: NaiveDate,
) -> CoveredTaskRange {
    let classes = list_retention_classes(pool, StatementLog::Off, pool.caller_work_deadline())
        .await
        .expect("list retention classes for covered_task_range");
    let class = classes
        .into_iter()
        .find(|row| row.retention_class_id == retention_class_id)
        .unwrap_or_else(|| {
            panic!(
                "retention_class_id {retention_class_id} not found in perennial_retention_classes"
            )
        });
    assert_eq!(
        class.family,
        RetentionFamily::Task,
        "retention_class_id {retention_class_id} is not in task family"
    );
    let RetentionClassKind::Period {
        period_days,
        leaf_days,
    } = class.kind
    else {
        panic!("covered_task_range requires a period retention class, got forever");
    };
    let info = ensure_range_covered(
        pool,
        StatementLog::Off,
        retention_class_id,
        RetentionFamily::Task,
        leaf_days,
        date,
    )
    .await
    .expect("ensure task range covered");
    CoveredTaskRange {
        retention_class_id,
        range_id: info.range_id,
        lower_id: info.lower_id,
        upper_id: info.upper_id,
        lower_date: info.lower_date,
        upper_date: info.upper_date,
        period_days,
        leaf_days,
    }
}

/// Ensures the aligned workflow-family partition range covering `at` exists
/// across all 14 fact tables (8 workflow + 6 task) for `retention_class_id`
/// and is recorded in `perennial_partition_ranges`.
pub async fn covered_workflow_range(
    pool: &CorePool,
    retention_class_id: i16,
    at: DateTime<Utc>,
) -> CoveredWorkflowRange {
    covered_workflow_range_for_date(pool, retention_class_id, at.date_naive()).await
}

/// Date-level variant of [`covered_workflow_range`].
pub(crate) async fn covered_workflow_range_for_date(
    pool: &CorePool,
    retention_class_id: i16,
    date: NaiveDate,
) -> CoveredWorkflowRange {
    let classes = list_retention_classes(pool, StatementLog::Off, pool.caller_work_deadline())
        .await
        .expect("list retention classes for covered_workflow_range");
    let class = classes
        .into_iter()
        .find(|row| row.retention_class_id == retention_class_id)
        .unwrap_or_else(|| {
            panic!(
                "retention_class_id {retention_class_id} not found in perennial_retention_classes"
            )
        });
    assert_eq!(
        class.family,
        RetentionFamily::Workflow,
        "retention_class_id {retention_class_id} is not in workflow family"
    );
    let RetentionClassKind::Period {
        period_days,
        leaf_days,
    } = class.kind
    else {
        panic!("covered_workflow_range requires a period retention class, got forever");
    };
    let info = ensure_range_covered(
        pool,
        StatementLog::Off,
        retention_class_id,
        RetentionFamily::Workflow,
        leaf_days,
        date,
    )
    .await
    .expect("ensure workflow range covered");
    CoveredWorkflowRange {
        retention_class_id,
        range_id: info.range_id,
        lower_id: info.lower_id,
        upper_id: info.upper_id,
        lower_date: info.lower_date,
        upper_date: info.upper_date,
        period_days,
        leaf_days,
    }
}

static EXPIRE_RANGE: TypedStatement = TypedStatement::new(
    "test_expire_range",
    "UPDATE perennial.perennial_partition_ranges \
     SET state = 2, closed_at = perennial.perennial_now() - interval '100 years' \
     WHERE range_id = $1 AND state = 1",
    &[ParameterType::Int4],
);

/// Leaves `range` as a drop pass leaves it that ends at its lock timeout: the
/// range is detaching (`state = 3`), the leaf of `table` has a pending detach,
/// and the leaf of each fact table before `table` is detached with its rows. The
/// engine does the work itself; an open reader of `table` stops it there.
///
/// The range is open and holds no live work, and `session_pool` keeps its
/// sessions. Gives the name of the pending leaf.
///
/// Panics: the pass ended in another way.
pub async fn range_left_in_detaching(
    session_pool: &CorePool,
    database_url: &str,
    range: &CoveredWorkflowRange,
    table: &str,
) -> String {
    let expired = session_pool
        .execute(
            CheckoutClass::Reserved,
            &EXPIRE_RANGE.bind().value(&range.range_id).finish(),
            session_pool.caller_work_deadline(),
        )
        .await
        .expect("close the range long ago");
    assert_eq!(expired, 1, "the range {} is not open", range.range_id);
    let reader = super::connect(database_url).await;
    reader
        .batch_execute(&format!("BEGIN; SELECT count(*) FROM perennial.{table}"))
        .await
        .expect("open a reader of the table");
    let options = DropOptions {
        detach_lock_timeout_micros: 150_000,
        ..DropOptions::default()
    };
    let pass = drop_expired_ranges(session_pool, StatementLog::Off, &options)
        .await
        .expect("a drop pass beside the reader");
    reader
        .batch_execute("COMMIT")
        .await
        .expect("end the reader");
    let pending_leaf = period_leaf_name(table, range.retention_class_id, range.lower_date)
        .expect("the name of the leaf")
        .as_str()
        .to_owned();
    let deferred = RangeDropOutcome::DetachDeferred {
        range_id: range.range_id,
        retention_class_id: range.retention_class_id,
        pending_leaf: pending_leaf.clone(),
    };
    assert!(pass.fact_outcomes.contains(&deferred), "{pass:?}");
    pending_leaf
}

/// Ensures `perennial_feed_counter` is initialized and an attached
/// `perennial_feed_events` leaf covers `position` with leaves of width
/// `leaf_positions`.
pub async fn covered_feed_leaf(
    pool: &CorePool,
    position: i64,
    leaf_positions: i64,
) -> CoveredFeedLeaf {
    assert!(position >= 1, "feed position must be >= 1, got {position}");
    assert!(
        leaf_positions >= 1,
        "leaf_positions must be >= 1, got {leaf_positions}"
    );
    let deadline = pool.caller_work_deadline();
    let _inserted = pool
        .execute(
            CheckoutClass::Reserved,
            &INIT_FEED_COUNTER.bind().finish(),
            deadline,
        )
        .await
        .expect("initialize perennial_feed_counter");

    let needed_leaves = i32::try_from((position - 1) / leaf_positions + 2).unwrap_or(2);
    let _created = ensure_feed_leaves(pool, StatementLog::Off, leaf_positions, needed_leaves)
        .await
        .expect("create feed leaves covering position");

    let bound = FIND_FEED_LEAF_COVERING.bind().value(&position).finish();
    let rows = pool
        .query(CheckoutClass::Reserved, &bound, pool.caller_work_deadline())
        .await
        .expect("find covering feed leaf");
    let row = rows
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no attached feed leaf covers position {position}"));
    let lower_position: i64 = row.get("lower_position");
    let upper_position: i64 = row.get("upper_position");
    let leaf_name = feed_leaf_name(lower_position)
        .expect("valid feed leaf name")
        .as_str()
        .to_owned();
    CoveredFeedLeaf {
        lower_position,
        upper_position,
        leaf_name,
    }
}
