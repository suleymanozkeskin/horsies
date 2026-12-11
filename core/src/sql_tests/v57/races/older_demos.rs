//! Two-session races that earlier forms of the engine's statements lost:
//! each is a test of the current statements, in a fixed lock order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};

/// A graph of one task step with its own priority.
const PRIORITIZED: &str = "wf.prioritized";
/// The priority of the step: no send of the test wrote a pair with it.
const STEP_PRIORITY: i16 = 7;

/// A step that a graph slice starts on a (route, priority) pair that no send
/// wrote is claimed: the slice writes the pair with the step's task run. A
/// claim reads the pairs of `horsies_route_priorities`, so an entry on a
/// pair that is not there would wait for ever.
#[tokio::test]
async fn a_step_task_run_on_a_route_priority_pair_that_no_send_wrote_is_claimed_by_the_next_claim()
{
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph(PRIORITIZED));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(PRIORITIZED, 1, |_| {
        let mut step = GraphTaskNodeSpec::new("t.a");
        step.priority_override = Some(STEP_PRIORITY);
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(0, "only", step, vec![])],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    let observer = h.db.connect().await;
    let pairs = "SELECT count(*) FROM horsies.horsies_route_priorities WHERE priority = $1";
    let before: i64 = observer
        .query_one(pairs, &[&STEP_PRIORITY])
        .await
        .expect("count the pairs")
        .get(0);
    assert_eq!(before, 0, "no send wrote the pair");
    let run = h.start_graph(PRIORITIZED, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let after: i64 = observer
        .query_one(pairs, &[&STEP_PRIORITY])
        .await
        .expect("count the pairs")
        .get(0);
    assert_eq!(after, 1, "the slice wrote the pair of its step");
    let claimed = h
        .claim_and_begin_one_task()
        .await
        .expect("the claim takes the step on its new pair");
    let owner: Uuid = observer
        .query_one(
            "SELECT workflow_run_id FROM horsies.horsies_task_runs WHERE id = $1",
            &[&claimed.claimed.task_run_id],
        )
        .await
        .expect("the claimed task run")
        .get(0);
    assert_eq!(owner, run);
    h.teardown().await;
}
