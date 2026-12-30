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
use crate::history::ddl::runtime_names::feed_leaf_name;
use crate::history::partitions::catalog::{list_retention_classes, RetentionClassKind};
use crate::history::partitions::manager::{ensure_feed_leaves, ensure_range_covered};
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
    "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at) \
     VALUES (1, 1, pg_current_xact_id()::text::bigint, '{}', '-infinity') \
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
