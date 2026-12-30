//! Helpers of the tests of `broker::terminalization::batch_statement_tests`.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::terminalization::EndTaskRunItem;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use uuid::Uuid;

/// A run of one step, begun `times` times: the ends of the steps.
pub(crate) async fn begun_steps(
    h: &mut GraphTestHarness,
    times: usize,
) -> Vec<(Uuid, EndTaskRunItem)> {
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.echo"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let mut begun = Vec::with_capacity(times);
    for _ in 0..times {
        let run = h.start_graph("wf.main", 1, b"{}").await;
        let _dispatched = h.pump_one_wake_up(None).await;
        let step = h.claim_and_begin_one_task().await.expect("a begun step");
        let claimed = &step.claimed;
        let fence = AttemptFence::new(
            claimed.task_run_id,
            claimed.claim_generation,
            h.ids.worker_id,
            claimed.attempt,
        )
        .expect("a fence");
        let result = Some(b"{}".to_vec());
        begun.push((
            run,
            EndTaskRunItem::worker_completed(fence, claimed.retention_class_id, result),
        ));
    }
    begun
}
