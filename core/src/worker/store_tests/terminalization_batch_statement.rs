//! The tests of `broker::terminalization::batch_statement_tests` that use the layer worker.

use crate::worker::finalize_batch::statement::HELD_LOCK_WAIT;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_durable::durable_test_support::terminalization_batch_statement::begun_steps;
use perennial_core_store::broker::round_trip_ceilings::END_BATCH_ONE_ITEM;
use perennial_core_store::broker::terminalization::end_task_run_batch;
use perennial_core_store::test_support::terminalization_batch_statement::{
    held_locks, of_a_worker, LOG,
};
use uuid::Uuid;

/// With no held lock, a batch that answers held locks sends the statements of a batch that waits for
/// them, and it holds the same lock.
#[tokio::test]
async fn a_batch_of_a_worker_with_no_held_lock_costs_what_a_waiting_batch_costs() {
    let mut h = GraphTestHarness::default_harness().await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let options = of_a_worker(HELD_LOCK_WAIT);
    let mut count = 0;
    for (_run, item) in begun_steps(&mut h, 2).await {
        let before = h.pool.statements_sent();
        let ended = end_task_run_batch(&h.pool, LOG, None, &[item], options, None)
            .await
            .expect("the end");
        // The first end prepares the statement.
        count = h.pool.statements_sent() - before;
        assert_eq!(ended.results.len(), 1);
        assert_eq!(ended.held, Vec::<Uuid>::new());
    }
    assert_eq!(count, END_BATCH_ONE_ITEM);
    assert_eq!(held_locks(&client).await, []);
    drop(client);
    h.teardown().await;
}
