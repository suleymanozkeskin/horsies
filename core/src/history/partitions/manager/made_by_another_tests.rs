//! A leaf that another worker makes after a coverage pass read what stands, and
//! before the pass comes to that leaf: the pass counts it as attached already,
//! never as made by itself.

use super::*;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::test_support::{connect, migrated_pool};

/// One daily class of task runs, and what stood before any partition of it was made.
struct Fixture {
    /// Keeps the database until the test ends.
    _database: crate::test_support::sql::TestPool,
    core: CorePool,
    url: String,
    class: RetentionClassRow,
    today: NaiveDate,
    before: StandingPartitions,
}

impl Fixture {
    async fn new() -> Self {
        let database = migrated_pool().await;
        let core = session_core_pool_for_test_url(database.url(), 4);
        connect(database.url())
            .await
            .batch_execute(
                "INSERT INTO perennial.perennial_retention_classes \
                     (retention_class_id, family, kind, period_days, leaf_days) \
                 VALUES (1, 1, 1, 7, 1)",
            )
            .await
            .expect("register a daily class");
        let deadline = core.worker_parent_work_deadline();
        let log = StatementLog::Off;
        let today = current_utc_date(&core, log, deadline).await.expect("today");
        let classes = list_retention_classes(&core, log, deadline)
            .await
            .expect("the classes");
        let class = *classes.first().expect("the daily class");
        let windows: Vec<ClassWindowStart> = windows_of_class(&class, today, &options(today))
            .into_iter()
            .map(|(lower_date, _)| ClassWindowStart { class, lower_date })
            .collect();
        let before = StandingPartitions::read(&core, log, &classes, &windows, deadline)
            .await
            .expect("what stands before");
        Self {
            url: database.url().to_owned(),
            _database: database,
            core,
            class,
            today,
            before,
        }
    }

    /// Covers the class as a pass that read `self.before`.
    async fn cover_with_the_old_read(&self) -> CoveragePassReport {
        let mut report = CoveragePassReport::default();
        cover_class(
            &self.core,
            StatementLog::Off,
            self.class,
            self.today,
            &options(self.today),
            &self.before,
            CoverageLockMode::TrySkip,
            &mut report,
        )
        .await
        .expect("cover the class");
        report
    }
}

/// The window of one day.
fn options(day: NaiveDate) -> CoverageOptions {
    CoverageOptions {
        explicit_dates: Some((day, day)),
        ..CoverageOptions::default()
    }
}

/// The leaves of one window of a class of task runs.
fn leaves_of_a_window() -> usize {
    fact_tables_for_family(perennial_core_model::core::declarations::RetentionFamily::Task).len()
}

#[tokio::test]
async fn leaves_that_another_worker_made_after_the_read_are_counted_as_attached_already() {
    let fixture = Fixture::new().await;
    let by_another = fixture.cover_with_the_old_read().await;
    assert_eq!(by_another.leaves_attached, leaves_of_a_window());

    let report = fixture.cover_with_the_old_read().await;
    assert_eq!(report.leaves_already_attached, leaves_of_a_window());
    assert_eq!(
        (report.leaves_attached, report.class_partitions_created),
        (0, 0)
    );
    assert_eq!(report.units_held_by_another_worker, 0);
    assert!(report.failures.is_empty(), "{report:?}");
}

/// The leaf stands, and another session holds its DDL lock: the leaf is still
/// counted as attached already, not as held.
#[tokio::test]
async fn a_leaf_that_stands_while_its_lock_is_held_is_counted_as_attached_already() {
    let fixture = Fixture::new().await;
    let _by_another = fixture.cover_with_the_old_read().await;
    let table =
        fact_tables_for_family(perennial_core_model::core::declarations::RetentionFamily::Task)[0];
    let leaf = period_leaf_name(table.table_name, 1, fixture.today).expect("a leaf name");
    let class_partition = class_partition_name(table.table_name, 1).expect("a partition name");
    let holder = connect(&fixture.url).await;
    for relation in [leaf.as_str(), class_partition.as_str()] {
        let got: bool = holder
            .query_one(
                "SELECT pg_try_advisory_lock($1::integer, hashtext($2::text))",
                &[
                    &perennial_core_model::core::defaults::LOCK_NS_PARTITION_DDL,
                    &relation,
                ],
            )
            .await
            .expect("take the DDL lock")
            .get(0);
        assert!(got, "the DDL lock of {relation} was free");
    }

    let report = fixture.cover_with_the_old_read().await;
    assert_eq!(report.leaves_already_attached, leaves_of_a_window());
    assert_eq!(report.units_held_by_another_worker, 0, "{report:?}");
    assert!(report.failures.is_empty(), "{report:?}");
}
