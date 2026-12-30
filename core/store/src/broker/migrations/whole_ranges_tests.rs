//! The first part of migration 2: each id range is whole before a table changes.
//! The databases have the baseline alone and a range that the drop pass of the
//! engine left in the middle of its work.

use chrono::{DateTime, Duration, Utc};

use super::schema_rule_tests::installed_database;
use super::*;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::history::commands::{CloseOptions, DropOptions};
use crate::history::partitions::retirement::{close_eligible_ranges, drop_expired_ranges};
use crate::test_support::partitions::{
    covered_workflow_range, range_left_in_detaching, CoveredWorkflowRange,
};
use crate::test_support::TestDatabase;

/// The workflow class of the tests: runs are kept for one day, a leaf for each day.
const CLASS: i16 = 3;

/// The leaves of a workflow class: one for each of its fact tables.
const LEAVES: i64 = 14;

/// A database with the baseline alone and the class [`CLASS`], and a pool of
/// sessions for the maintenance passes.
async fn database_with_the_class() -> (TestDatabase, CorePool, CorePool) {
    let (database, pool) = installed_database().await;
    let sessions = session_core_pool_for_test_url(database.url(), 4);
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_retention_classes \
                 (retention_class_id, family, kind, period_days, leaf_days) \
             VALUES ($1, 2, 1, 1, 1)",
            &[&CLASS],
        )
        .await
        .expect("register the class");
    (database, pool, sessions)
}

fn five_days_ago() -> DateTime<Utc> {
    Utc::now() - Duration::days(5)
}

/// Stores one row in the output leaf of `range`, whose table stands before the
/// step table in the order of the drop.
async fn store_a_row(database: &TestDatabase, range: &CoveredWorkflowRange) {
    let _stored = database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_task_run_output \
                 (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, \
                  kind, data) \
             VALUES ($1, perennial.perennial_now(), 1, 1, 1, $2, 1, '\\x0061'::bytea)",
            &[&range.lower_id, &range.retention_class_id],
        )
        .await
        .expect("store a row of the range");
}

/// The rows of the output table, read through the table.
async fn rows_through_the_table(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_output",
            &[],
        )
        .await
        .expect("read the output table")
        .get(0)
}

/// The leaves of `range`: how many are attached, how many have a pending detach,
/// and how many are attached to none.
async fn leaves_of(database: &TestDatabase, range: &CoveredWorkflowRange) -> (i64, i64, i64) {
    let suffix = format!(
        "_c{}_{}",
        range.retention_class_id,
        range.lower_date.format("%Y%m%d")
    );
    let row = database
        .client()
        .query_one(
            "SELECT count(*) FILTER (WHERE NOT i.inhdetachpending), \
                    count(*) FILTER (WHERE i.inhdetachpending), \
                    count(*) FILTER (WHERE i.inhrelid IS NULL) \
             FROM pg_class c LEFT JOIN pg_inherits i ON i.inhrelid = c.oid \
             WHERE c.relnamespace = 'perennial'::regnamespace AND c.relkind = 'r' \
               AND right(c.relname, length($1)) = $1",
            &[&suffix],
        )
        .await
        .expect("read the leaves of the range");
    (row.get(0), row.get(1), row.get(2))
}

async fn state_of(database: &TestDatabase, range: &CoveredWorkflowRange) -> i16 {
    database
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_partition_ranges WHERE range_id = $1",
            &[&range.range_id],
        )
        .await
        .expect("read the range")
        .get(0)
}

async fn newest_version(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT max(version) FROM perennial.perennial_migrations",
            &[],
        )
        .await
        .expect("read the bookkeeping")
        .get(0)
}

async fn install_the_chain(pool: &CorePool) -> Result<InstallRan, SchemaInstallError> {
    install_schema_with_later_on(
        pool,
        ClientFamily::Rust,
        LATER_MIGRATIONS,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
}

/// A drop pass ended at the step table: the leaves before it are detached with
/// their rows, and its own leaf has a pending detach. The migration attaches all
/// of them and opens the range, and the next passes close and drop it.
#[tokio::test]
async fn a_range_whose_drop_stopped_in_the_middle_is_whole_after_the_migration() {
    let (database, pool, sessions) = database_with_the_class().await;
    let range = covered_workflow_range(&sessions, CLASS, five_days_ago()).await;
    store_a_row(&database, &range).await;
    let _pending_leaf = range_left_in_detaching(
        &sessions,
        database.url(),
        &range,
        "perennial_workflow_run_steps",
    )
    .await;
    let (attached, pending, detached) = leaves_of(&database, &range).await;
    assert_eq!((pending, attached + detached), (1, LEAVES - 1));
    assert!(attached > 0 && detached > 0, "{attached} and {detached}");
    assert_eq!(state_of(&database, &range).await, 3);
    assert_eq!(rows_through_the_table(&database).await, 0);

    let ran = install_the_chain(&pool).await.expect("the migration runs");

    assert_eq!(ran, InstallRan::Migrations);
    assert_eq!(leaves_of(&database, &range).await, (LEAVES, 0, 0));
    assert_eq!(state_of(&database, &range).await, 1);
    assert_eq!(rows_through_the_table(&database).await, 1);

    let _closed = close_eligible_ranges(&sessions, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("the next close pass");
    assert_eq!(state_of(&database, &range).await, 2);
    let _expired = database
        .client()
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET closed_at = perennial.perennial_now() - interval '2 days' WHERE range_id = $1",
            &[&range.range_id],
        )
        .await
        .expect("expire the closed range");
    let _dropped = drop_expired_ranges(&sessions, StatementLog::Off, &DropOptions::default())
        .await
        .expect("the next drop pass");
    assert_eq!(state_of(&database, &range).await, 4);
    assert_eq!(leaves_of(&database, &range).await, (0, 0, 0));
    sessions.close();
    pool.close();
    database.drop().await;
}

/// A range that a purge marked opens to the state of the purge, not to the open
/// one: an absent run of it stays explained by retention.
#[tokio::test]
async fn a_purged_range_whose_drop_stopped_opens_to_the_state_of_the_purge() {
    let (database, pool, sessions) = database_with_the_class().await;
    let range = covered_workflow_range(&sessions, CLASS, five_days_ago()).await;
    let _pending_leaf =
        range_left_in_detaching(&sessions, database.url(), &range, "perennial_task_runs").await;
    let _marked = database
        .client()
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET purged_at = perennial.perennial_now() WHERE range_id = $1",
            &[&range.range_id],
        )
        .await
        .expect("mark the range as purged");

    let _ran = install_the_chain(&pool).await.expect("the migration runs");

    assert_eq!(state_of(&database, &range).await, 5);
    assert_eq!(leaves_of(&database, &range).await, (LEAVES, 0, 0));
    sessions.close();
    pool.close();
    database.drop().await;
}

/// A partition that is detached and that no range names stops the migration, with
/// its name. Nothing of the migration stays, and it runs once the partition is
/// attached again.
#[tokio::test]
async fn a_detached_partition_that_no_range_names_refuses_the_migration() {
    let (database, pool, sessions) = database_with_the_class().await;
    let range = covered_workflow_range(&sessions, CLASS, five_days_ago()).await;
    let class_partition = format!("perennial_workflow_run_steps_c{CLASS}");
    database
        .client()
        .batch_execute(&format!(
            "ALTER TABLE perennial.perennial_workflow_run_steps \
             DETACH PARTITION perennial.{class_partition}"
        ))
        .await
        .expect("detach the partition of the class");

    let refused = install_the_chain(&pool)
        .await
        .expect_err("the migration is refused");

    let SchemaInstallError::InMigration { version, failure } = refused else {
        panic!("another refusal: {refused:?}");
    };
    assert_eq!(version, 2);
    assert!(
        format!("{failure:?}").contains(&class_partition),
        "{failure:?}"
    );
    assert_eq!(newest_version(&database).await, 1);
    assert_eq!(state_of(&database, &range).await, 1);

    database
        .client()
        .batch_execute(&format!(
            "ALTER TABLE perennial.perennial_workflow_run_steps \
             ATTACH PARTITION perennial.{class_partition} FOR VALUES IN ({CLASS})"
        ))
        .await
        .expect("attach the partition again");
    let ran = install_the_chain(&pool).await.expect("the migration runs");
    assert_eq!(ran, InstallRan::Migrations);
    assert_eq!(newest_version(&database).await, 2);
    sessions.close();
    pool.close();
    database.drop().await;
}
