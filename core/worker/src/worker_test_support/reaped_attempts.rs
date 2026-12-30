//! Helpers of the tests of `workflow_engine::port_tests::joins_and_patterns`.

use perennial_core_durable::durable_test_support::held_graph::HeldGraph;

/// The worker of the held attempt of `node` dies and a reaper pass settles its begun attempt, as the reaper of a
/// live worker does (`TaskEndDeadWorkerReleaser`): the attempt is lost with its worker, no retry. Gives the
/// report of the pass.
pub(crate) async fn lose_by_reaper(
    graph: &mut HeldGraph,
    node: &str,
) -> crate::worker::recovery::ReapWorkersReport {
    use crate::worker::recovery::{
        reap_unreaped_workers, ReapWorkersOptions, TaskEndDeadWorkerReleaser,
    };
    use perennial_core_store::broker::core_rows::StatementLog;

    let _held = graph.take_held(graph.run, node).await;
    let client = perennial_core_store::test_support::connect(graph.h.db.url()).await;
    let marked = client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET dead_at = greatest(perennial.perennial_now(), alive_at) WHERE worker_id = $1",
            &[&graph.h.ids.worker_id],
        )
        .await
        .expect("mark the worker dead");
    assert_eq!(marked, 1, "one worker row");
    let report = reap_unreaped_workers(
        &graph.h.pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&TaskEndDeadWorkerReleaser::new(
            perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(
                graph.h.db.url(),
            ),
        )),
    )
    .await
    .expect("the reaper pass");
    // The harness drives its wake-ups with the one worker id of its registration: the row lives again, as the
    // worker that serves the run after the reaper pass.
    let revived = client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = NULL, reaped_at = NULL WHERE worker_id = $1",
            &[&graph.h.ids.worker_id],
        )
        .await
        .expect("the worker lives again");
    assert_eq!(revived, 1, "one worker row");
    graph.settle().await;
    report
}
