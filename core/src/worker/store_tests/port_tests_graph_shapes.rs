//! The tests of `workflow_engine::port_tests::graph_shapes` that use the layer worker.

use crate::worker::recovery::pass_memory::ReaperPassMemory;
use crate::worker::recovery::{
    run_reaper_pass, ReaperPassContext, ReaperPassOptions, ReaperRelayInputs,
    TaskEndDeadWorkerReleaser,
};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_durable::durable_test_support::graph_shapes::{
    completed_run_of, delete_run, harness, shape_of_run, GRAPH, OTHER_GRAPH,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url;
use std::time::Instant;
use tokio_util::sync::CancellationToken;

/// The ids of the stored shapes.
async fn shape_ids(h: &GraphTestHarness) -> Vec<i32> {
    h.db.client()
        .query(
            "SELECT shape_id FROM perennial.perennial_graph_shapes ORDER BY shape_id",
            &[],
        )
        .await
        .expect("read the shapes")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Runs one recovery pass of the worker of the harness.
async fn recovery_pass(h: &GraphTestHarness) {
    let releaser =
        TaskEndDeadWorkerReleaser::new(open_pools_with_held_pump_for_test_url(h.db.url()));
    let never_stopped = CancellationToken::new();
    let context = ReaperPassContext {
        main_pool: &h.pool,
        session_pool: &h.pool,
        log: StatementLog::Off,
        self_worker_id: Some(h.ids.worker_id),
        release_hook: &releaser,
        relay_inputs: ReaperRelayInputs { codec: None },
        stop: &never_stopped,
    };
    let mut memory = ReaperPassMemory::new();
    let options = ReaperPassOptions::default();
    let _report = Box::pin(run_reaper_pass(
        context,
        &mut memory,
        Instant::now(),
        &options,
    ))
    .await;
}

#[tokio::test]
async fn a_recovery_pass_deletes_the_shape_that_no_run_names_and_a_later_run_writes_it_again() {
    let h = harness().await;
    let run = completed_run_of(&h, GRAPH).await;
    let other = completed_run_of(&h, OTHER_GRAPH).await;
    delete_run(&h, run).await;
    recovery_pass(&h).await;
    assert_eq!(shape_ids(&h).await, vec![shape_of_run(&h, other).await]);

    let again = completed_run_of(&h, GRAPH).await;
    assert_ne!(shape_of_run(&h, again).await, shape_of_run(&h, other).await);
    h.teardown().await;
}
