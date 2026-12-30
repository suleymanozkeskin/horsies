//! The tests of `broker::terminalization::batch_statement_tests` that use the layer durable.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::terminalization_batch_statement::begun_steps;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_store::broker::round_trip_ceilings::END_BATCH_ONE_ITEM;
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
};
use perennial_core_store::test_support::terminalization_batch_statement::{
    hold, locks_of_the_end, of_a_worker, round_trips, HeldLock, LOG,
};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[tokio::test]
async fn the_end_of_a_step_holds_the_shared_lock_of_its_workflow_run() {
    let mut h = GraphTestHarness::default_harness().await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let (run, item) = begun_steps(&mut h, 1).await.remove(0);
    let key: i32 = client
        .query_one(
            "SELECT perennial.perennial_workflow_run_lock_key($1)",
            &[&run],
        )
        .await
        .expect("the key of the run")
        .get(0);
    let expected = HeldLock {
        namespace: LOCK_NS_WORKFLOW_RUN,
        key,
        mode: "ShareLock".to_owned(),
    };
    assert_eq!(locks_of_the_end(&h.pool, &client, item).await, [expected]);
    drop(client);
    h.teardown().await;
}

#[tokio::test]
async fn the_end_of_a_step_takes_the_round_trips_of_a_plain_end() {
    let mut h = GraphTestHarness::default_harness().await;
    let mut steps = begun_steps(&mut h, 2).await;
    let (_, second) = steps.remove(1);
    let (_, first) = steps.remove(0);
    assert_eq!(
        round_trips(&h.pool, [first, second]).await,
        END_BATCH_ONE_ITEM
    );
    h.teardown().await;
}

const LOCK_OF_THE_RUN: &str = "SELECT pg_advisory_xact_lock( \
     1213354823, perennial.perennial_workflow_run_lock_key($1))";

/// Three of the four runs of a batch are held for the whole test. The free end is written, the
/// others come back as held, and all three together cost the wait of the batch once. When the
/// holders are gone, a second send writes them.
#[tokio::test]
async fn an_end_does_not_wait_for_the_held_runs_of_other_ends() {
    let mut h = GraphTestHarness::default_harness().await;
    let steps = begun_steps(&mut h, 4).await;
    let mut holders = Vec::new();
    for (run, _item) in &steps[..3] {
        holders.push(hold(h.db.url(), LOCK_OF_THE_RUN, *run).await);
    }
    let batch: Vec<EndTaskRunItem> = steps.into_iter().map(|(_run, item)| item).collect();
    let ids: Vec<Uuid> = batch.iter().map(|item| item.task_run_id).collect();
    let wait = Duration::from_secs(2);

    let started = Instant::now();
    let ended = end_task_run_batch(&h.pool, LOG, None, &batch, of_a_worker(wait), None)
        .await
        .expect("the batch");
    let took = started.elapsed();

    assert_eq!(ended.held, ids[..3]);
    assert_eq!(ended.results.len(), 1, "{ended:?}");
    assert_eq!(ended.results[0].0, ids[3]);
    assert!(matches!(
        ended.results[0].1,
        EndTaskRunItemOutcome::Applied { .. }
    ));
    assert!(took >= wait, "the batch waits for a short holder: {took:?}");
    assert!(took < wait * 2, "one wait for all held runs: {took:?}");

    drop(holders);
    let options = EndBatchOptions::default();
    let again = end_task_run_batch(&h.pool, LOG, None, &batch[..3], options, None)
        .await
        .expect("the second send");
    assert!(
        again
            .results
            .iter()
            .all(|(_, outcome)| matches!(outcome, EndTaskRunItemOutcome::Applied { .. })),
        "{again:?}"
    );
    h.teardown().await;
}
