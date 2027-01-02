//! The tests of `history::purge::pass_tests` that use the layer durable.

use crate::durable_test_support::purge_runs::{
    harness, members_of, move_clock_past_the_period, rows_of, PinnedLeaf, KEEP, MAIN,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::errors::HistoryError;
use perennial_core_store::history::names::WORKFLOW_RUNS_TABLE;
use perennial_core_store::history::outcomes::PartitionUnit;
use perennial_core_store::history::purge::leaf_sql::TASK_RUNS;
use perennial_core_store::history::purge::pass_tests::refuse_the_delete_of;
use perennial_core_store::history::purge::{
    run_purge_pass, PurgeOptions, PurgePassReport, PurgePlaces,
};
use perennial_core_store::test_support::purge_pass::leaf_of;
use perennial_core_store::test_support::purge_ranges::range_id_of;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use std::num::NonZeroU32;
use std::time::Duration;
use tokio_postgres::Client;

/// Runs one pass of a worker that remembers `places`.
async fn one_pass(
    pool: &CorePool,
    options: &PurgeOptions,
    places: &mut PurgePlaces,
) -> Result<PurgePassReport, HistoryError> {
    run_purge_pass(pool, StatementLog::Off, options, places).await
}

/// The delete of one row of `leaf` takes `seconds`.
async fn delete_slowly_from(client: &Client, leaf: &str, seconds: f64) {
    client
        .batch_execute(&format!(
            "CREATE FUNCTION perennial.delete_slowly() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_sleep({seconds}); RETURN OLD; END $$; \
             CREATE TRIGGER delete_slowly BEFORE DELETE ON perennial.{leaf} \
             FOR EACH ROW EXECUTE FUNCTION perennial.delete_slowly()"
        ))
        .await
        .expect("slow the deletes of a leaf down");
}

/// The bounds of a pass that reads one run and deletes one batch.
fn one_by_one() -> PurgeOptions {
    PurgeOptions {
        trees_per_batch: NonZeroU32::MIN,
        plain_task_runs_per_batch: NonZeroU32::MIN,
        max_batches_per_pass: NonZeroU32::MIN,
        ..PurgeOptions::default()
    }
}

/// A tree that stays (the child that its root released is still open) does not
/// hide the tree behind it.
#[tokio::test]
async fn a_tree_that_stays_does_not_hide_the_tree_behind_it() {
    let h = harness().await;
    let stays = h.start_graph(KEEP, 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 80).await;
    assert_eq!(report.running_attempts.len(), 1, "the kept child runs");
    h.command_applies(
        stays,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 80).await;
    let goes = h.start_graph(MAIN, 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 80).await;
    move_clock_past_the_period(&h).await;
    let pool = session_core_pool_for_test_url(h.db.url(), 4);
    let (stays_members, goes_members) = (
        members_of(h.db.client(), stays).await,
        members_of(h.db.client(), goes).await,
    );

    let mut places = PurgePlaces::default();
    let mut reports = Vec::new();
    for _pass in 0..2 {
        reports.push(one_pass(&pool, &one_by_one(), &mut places).await);
    }

    assert_eq!(
        rows_of(h.db.client(), &goes_members).await,
        0,
        "the second pass reaches the tree behind the one that stays: {reports:?}"
    );
    assert!(
        rows_of(h.db.client(), &stays_members).await > 0,
        "a tree with an open run stays"
    );
    h.teardown().await;
}

/// A tree that the server does not delete keeps no other tree of its batch.
#[tokio::test]
async fn a_tree_that_cannot_be_deleted_keeps_no_other_tree_of_its_batch() {
    let leaf = PinnedLeaf::new(3).await;
    let class = leaf.h.workflow_class_id;
    let client = leaf.client();
    let refused = leaf.ended[1];
    let runs = leaf_of(WORKFLOW_RUNS_TABLE, class, refused);
    refuse_the_delete_of(client, &runs, refused).await;
    let refused_members = members_of(client, refused).await;
    let refused_rows = rows_of(client, &refused_members).await;
    let others = [
        members_of(client, leaf.ended[0]).await,
        members_of(client, leaf.ended[2]).await,
    ];

    let report = one_pass(
        &leaf.pool,
        &PurgeOptions::default(),
        &mut PurgePlaces::default(),
    )
    .await;

    for members in &others {
        assert_eq!(
            rows_of(client, members).await,
            0,
            "the other trees of the batch are gone: {report:?}"
        );
    }
    assert_eq!(
        rows_of(client, &refused_members).await,
        refused_rows,
        "the refused tree is whole"
    );
    let report = report.expect("a tree that fails does not end the pass");
    let units: Vec<&PartitionUnit> = report.failures.iter().map(|failed| &failed.unit).collect();
    assert_eq!(
        units,
        [&PartitionUnit::EndedRun {
            range_id: range_id_of(client, refused, class).await,
            retention_class_id: class,
            run_id: refused,
        }]
    );
    leaf.h.teardown().await;
}

/// A tree whose delete the server cancels at the statement timeout is cut into
/// its runs, and each run is deleted in time.
#[tokio::test]
async fn a_tree_that_one_statement_cannot_delete_goes_run_by_run() {
    let leaf = PinnedLeaf::new(1).await;
    let client = leaf.client();
    let members = members_of(client, leaf.ended[0]).await;
    assert_eq!(members.task_runs.len(), 2, "the tree has two task runs");
    // The two task runs of the tree take 3 s in one statement, 1.5 s each.
    let task_runs = leaf_of(TASK_RUNS, leaf.h.workflow_class_id, leaf.ended[0]);
    delete_slowly_from(client, &task_runs, 1.5).await;
    let options = PurgeOptions {
        batch_statement_timeout: Duration::from_millis(2_500),
        ..PurgeOptions::default()
    };

    let report = one_pass(&leaf.pool, &options, &mut PurgePlaces::default()).await;

    assert_eq!(
        rows_of(client, &members).await,
        0,
        "every row of the tree is gone: {report:?}"
    );
    let report = report.expect("a purge pass");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.totals().trees, 1);
    leaf.h.teardown().await;
}

/// A run of a tree that goes in chunks is held by another session: its chunk is
/// left, and so is every chunk after it, because the root is the only way to
/// find the rest of the tree. The next pass deletes the whole tree.
#[tokio::test]
async fn a_held_run_of_a_tree_in_chunks_keeps_the_root_of_its_tree() {
    let leaf = PinnedLeaf::new(1).await;
    leaf.seal_and_index().await;
    let client = leaf.client();
    let root = leaf.ended[0];
    let members = members_of(client, root).await;
    let child = *members
        .workflow_runs
        .iter()
        .find(|id| **id != root)
        .expect("a child run");
    let holder = perennial_core_store::test_support::connect(leaf.h.db.url()).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    holder
        .query(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE id = $1 FOR UPDATE",
            &[&child],
        )
        .await
        .expect("hold the row of the child run");
    let options = PurgeOptions {
        workflow_runs_per_batch: NonZeroU32::MIN,
        task_runs_per_batch: NonZeroU32::MIN,
        ..PurgeOptions::default()
    };

    let mut places = PurgePlaces::default();
    let report = one_pass(&leaf.pool, &options, &mut places).await;
    let found: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&root],
        )
        .await
        .expect("count the root")
        .get(0);
    assert_eq!(
        found, 1,
        "the root stays while a run of its tree stays: {report:?}"
    );

    holder.batch_execute("COMMIT").await.expect("commit");
    let later = one_pass(&leaf.pool, &options, &mut places).await;
    assert_eq!(rows_of(client, &members).await, 0, "{later:?}");
    leaf.h.teardown().await;
}
