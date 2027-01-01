//! The upkeep of a purging leaf on PostgreSQL 18.2: an index build that waits
//! for an older transaction of the database is held there, and the tests look
//! at what another worker, a short default `statement_timeout`, and a caller
//! that stops do to it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_postgres::Client;

use super::leaf_sql::{INDEX_ENDED_SUFFIX, TASK_RUN_ENDS};
use super::pass_tests::{pinned_days, PinnedDay};
use super::{run_purge_pass, PurgeOptions, PurgePassReport, PurgePlaces, RangePurgeOutcome};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::history::errors::HistoryError;
use crate::test_support::purge::plain_rows_of;
use crate::test_support::purge_pass::leaf_of;
use crate::test_support::purge_ranges::range_id_of;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::CorePool;

/// The longest time that a test waits for a state of the server.
const STATE_WAIT_LIMIT: Duration = Duration::from_secs(30);
/// The pause between two reads of the state of the server.
const POLL: Duration = Duration::from_millis(20);

/// A backend of the database runs an index build now.
const BUILD_RUNS: &str = "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
     WHERE datname = current_database() AND state = 'active' \
       AND query LIKE 'CREATE INDEX CONCURRENTLY%')";

/// A backend of the database has run one index build for three seconds.
const BUILD_RAN_THREE_SECONDS: &str = "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
     WHERE datname = current_database() AND state = 'active' \
       AND query LIKE 'CREATE INDEX CONCURRENTLY%' \
       AND clock_timestamp() - query_start > interval '3 seconds')";

/// A backend of the database waits for the lock of a leaf to drop an index.
const DROP_WAITS: &str = "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
     WHERE datname = current_database() AND wait_event_type = 'Lock' \
       AND query LIKE 'DROP INDEX CONCURRENTLY%')";

/// Whether `condition`, a query of one boolean, holds now.
async fn holds(observer: &Client, condition: &str) -> bool {
    observer
        .query_one(condition, &[])
        .await
        .expect("read the state of the server")
        .get(0)
}

/// Waits until `condition` holds or `ended` is true.
async fn wait_until(observer: &Client, what: &str, condition: &str, ended: impl Fn() -> bool) {
    let started = Instant::now();
    while !ended() && !holds(observer, condition).await {
        assert!(
            started.elapsed() < STATE_WAIT_LIMIT,
            "{what}: not within {STATE_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// A transaction with a snapshot older than every index build that starts
/// after it: each build waits for its end.
async fn older_transaction(fx: &TaskSendFixture) -> Client {
    let older = crate::test_support::connect(fx.pool.url()).await;
    older
        .batch_execute(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM perennial.perennial_workers",
        )
        .await
        .expect("open a transaction with a snapshot");
    older
}

type PassTask = tokio::task::JoinHandle<Result<PurgePassReport, HistoryError>>;

/// One purge pass of a worker of its own within `options`, on its own task.
fn pass_of_a_worker(fx: &TaskSendFixture, options: PurgeOptions) -> PassTask {
    let pool: Arc<CorePool> = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4));
    tokio::spawn(async move {
        run_purge_pass(
            &pool,
            StatementLog::Off,
            &options,
            &mut PurgePlaces::default(),
        )
        .await
    })
}

/// The object id of the index `name`, a new one at each build, and whether the
/// index is valid.
async fn index_of(client: &Client, name: &str) -> Option<(u32, bool)> {
    client
        .query_opt(
            "SELECT c.oid, i.indisvalid FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_index i ON i.indexrelid = c.oid \
             WHERE n.nspname = 'perennial' AND c.relname = $1",
            &[&name],
        )
        .await
        .expect("read the index")
        .map(|row| (row.get(0), row.get(1)))
}

/// Two workers purge one range at once. The index of a build that runs is
/// invalid, as the index of a cancelled build is: the second worker leaves it
/// to the first one, and the index that the first worker built stays.
#[tokio::test]
async fn a_worker_does_not_drop_the_index_that_another_worker_builds() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let days = pinned_days(&fx, 1, 2).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let ends = leaf_of(TASK_RUN_ENDS, class, days[0].waiting);
    let index = format!("{ends}{INDEX_ENDED_SUFFIX}");
    let range_id = range_id_of(&client, days[0].waiting, class).await;
    let older = older_transaction(&fx).await;

    let first = pass_of_a_worker(&fx, PurgeOptions::default());
    let index_exists = format!("SELECT to_regclass('perennial.{index}') IS NOT NULL");
    wait_until(&client, "the first worker builds", &index_exists, || {
        first.is_finished()
    })
    .await;
    let while_built = index_of(&client, &index).await;
    let second = pass_of_a_worker(&fx, PurgeOptions::default());
    wait_until(
        &client,
        "the second worker ends or waits",
        DROP_WAITS,
        || second.is_finished(),
    )
    .await;
    older.batch_execute("COMMIT").await.expect("commit");
    let first = first.await.expect("the task of the first worker");
    let second = second.await.expect("the task of the second worker");

    let (built, _still_invalid) = while_built.expect("the first worker builds the index");
    assert_eq!(
        index_of(&client, &index).await,
        Some((built, true)),
        "the index of the first worker stays: {first:?}, {second:?}"
    );
    let second = second.expect("the pass of the second worker");
    assert!(
        second.ranges.iter().any(|outcome| matches!(
            outcome,
            RangePurgeOutcome::IndexWorkHeldByAnotherWorker { range_id: held, .. }
                if *held == range_id
        )),
        "the second worker leaves the index to the first: {second:?}"
    );
    let first = first.expect("the pass of the first worker");
    assert!(first.failures.is_empty(), "{:?}", first.failures);
    assert_eq!(plain_rows_of(&client, &days[0].ended).await, 0);
}

/// The database has a default `statement_timeout` that is shorter than an index
/// build: the build has its own timeout and goes on to its end.
#[tokio::test]
async fn a_short_default_statement_timeout_does_not_cancel_an_index_build() {
    let fx = TaskSendFixture::new().await;
    let days = pinned_days(&fx, 1, 2).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let older = older_transaction(&fx).await;
    client
        .batch_execute(
            "DO $$ BEGIN \
                 EXECUTE format('ALTER DATABASE %I SET statement_timeout = ''2s''', \
                                current_database()); \
             END $$",
        )
        .await
        .expect("set a short default statement timeout");

    let pass = pass_of_a_worker(&fx, PurgeOptions::default());
    wait_until(
        &client,
        "the build runs longer than the default timeout",
        BUILD_RAN_THREE_SECONDS,
        || pass.is_finished(),
    )
    .await;
    older.batch_execute("COMMIT").await.expect("commit");
    let report = pass.await.expect("the task of the pass");

    assert_eq!(
        plain_rows_of(&client, &days[0].ended).await,
        0,
        "the pass builds its index and purges: {report:?}"
    );
    let report = report.expect("a purge pass");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
}

/// A caller that stops drops its pass in the middle of an index build. The
/// server does not see a closed socket while a statement runs, so the drop
/// cancels the build: it ends although the older transaction is still open.
#[tokio::test]
async fn a_pass_that_is_dropped_cancels_its_index_build_on_the_server() {
    let fx = TaskSendFixture::new().await;
    let _days = pinned_days(&fx, 1, 1).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let older = older_transaction(&fx).await;
    // The build would wait for longer than this test does: only a cancel ends it in time.
    let options = PurgeOptions {
        index_wait_limit: 10 * STATE_WAIT_LIMIT,
        ..PurgeOptions::default()
    };
    let pass = pass_of_a_worker(&fx, options);
    wait_until(&client, "the pass builds", BUILD_RUNS, || {
        pass.is_finished()
    })
    .await;
    assert!(!pass.is_finished(), "the build waits for the transaction");

    pass.abort();
    let ended = pass.await;

    assert!(
        ended.as_ref().is_err_and(|error| error.is_cancelled()),
        "the pass was dropped: {ended:?}"
    );
    let build_ended = format!("SELECT NOT ({BUILD_RUNS})");
    wait_until(&client, "the server ends the build", &build_ended, || false).await;
    older.batch_execute("COMMIT").await.expect("commit");
}

/// The bytes of the table `leaf`, with no index and no TOAST table.
async fn table_bytes(client: &Client, leaf: &str) -> i64 {
    client
        .query_one(
            "SELECT pg_relation_size(format('perennial.%I', $1::text)::regclass)",
            &[&leaf],
        )
        .await
        .expect("read the size of a leaf")
        .get(0)
}

/// One pass over the range of `day`, which deletes its ended run. Returns the bytes of the
/// leaf of the ends before and after the pass: the ended run has the only row there.
async fn ends_leaf_bytes_around_a_pass(fx: &TaskSendFixture, day: &PinnedDay) -> (i64, i64) {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let ends = leaf_of(TASK_RUN_ENDS, fx.period_14d_class, day.waiting);
    let before = table_bytes(&client, &ends).await;
    let report = pass_of_a_worker(fx, PurgeOptions::default())
        .await
        .expect("the task of the worker")
        .expect("a purge pass");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(plain_rows_of(&client, &day.ended).await, 0);
    let vacuumed = report.ranges.iter().any(|outcome| {
        matches!(outcome, RangePurgeOutcome::Purged(purged) if purged.leaves_vacuumed > 0)
    });
    assert!(vacuumed, "the pass vacuums the leaves: {report:?}");
    (before, table_bytes(&client, &ends).await)
}

/// `VACUUM` gives the empty pages at the end of a table back to the system only under
/// `ACCESS EXCLUSIVE`, which each writer and each reader of the table waits for. The live
/// run of a pinned range writes its leaves, so the pages stay, and autovacuum keeps them too.
#[tokio::test]
async fn a_pass_keeps_the_empty_pages_of_a_leaf_that_a_live_run_writes() {
    let fx = TaskSendFixture::new().await;
    let days = pinned_days(&fx, 1, 1).await;

    let (before, after) = ends_leaf_bytes_around_a_pass(&fx, &days[0]).await;

    assert!(before > 0, "the ended run has a row in the leaf");
    assert_eq!(after, before, "the vacuum took no ACCESS EXCLUSIVE");
    let client = crate::test_support::connect(fx.pool.url()).await;
    let ends = leaf_of(TASK_RUN_ENDS, fx.period_14d_class, days[0].waiting);
    let truncates: Vec<String> = client
        .query(
            "SELECT t.relname::text FROM pg_class c \
             JOIN pg_class t ON t.oid IN (c.oid, c.reltoastrelid) \
             WHERE c.oid = format('perennial.%I', $1::text)::regclass \
               AND NOT coalesce(t.reloptions @> ARRAY['vacuum_truncate=off'], false)",
            &[&ends],
        )
        .await
        .expect("read the storage settings of the leaf")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(truncates, Vec::<String>::new(), "autovacuum truncates");
}

/// No run writes the leaves of a closed range: the pass gives their empty pages back.
#[tokio::test]
async fn a_pass_gives_back_the_empty_pages_of_a_leaf_of_a_closed_range() {
    let fx = TaskSendFixture::new().await;
    let days = pinned_days(&fx, 1, 1).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let range_id = range_id_of(&client, days[0].waiting, fx.period_14d_class).await;
    let closed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = perennial.perennial_now() WHERE range_id = $1",
            &[&range_id],
        )
        .await
        .expect("close the range");
    assert_eq!(closed, 1);

    let (before, after) = ends_leaf_bytes_around_a_pass(&fx, &days[0]).await;

    assert!(before > 0, "the ended run has a row in the leaf");
    assert_eq!(after, 0, "the leaf has no row left, so it has no page left");
}
