//! Live PostgreSQL tests of the end of a wake-up whose run waits. A graph and a
//! durable function that wait for the same thing have the same end: suspended when
//! only an event starts the next wake-up, re-armed when a time starts it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use crate::durable::{DurableBodyResult, DurableContext, DurableSleepRequest, DurableTaskRequest};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::declarations::WaitTarget;

const GRAPH: &str = "wf.main";
const DURABLE: &str = "dur.main";
const STEP: &str = "t.slow";
const A_MINUTE: Duration = Duration::from_secs(60);

/// A graph of the one node `node`, and a durable function whose code each test gives.
async fn harness(node: GraphNodeSpec) -> GraphTestHarness {
    let cfg = HarnessConfig::default().with_workflow(
        durable_spec(DURABLE).with_step_definitions(vec![WaitTarget::Task(STEP.to_owned())]),
    );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, move |_| {
        Ok(GraphBlueprint {
            nodes: vec![node.clone()],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

/// The end of the one wake-up of `run`.
async fn end_of_the_wake_up(h: &GraphTestHarness, run: Uuid) -> SeatEndCode {
    let row =
        h.db.client()
            .query_one(
                "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("the record of the one wake-up");
    SeatEndCode::from_db_code(row.get("ended_how")).expect("a seat end code")
}

/// The ends of the first wake-ups of a graph run and of a durable run with `body`.
async fn ends_of_both_forms<F>(h: &GraphTestHarness, body: F) -> [SeatEndCode; 2]
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let graph = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h
        .pump_one_wake_up(None)
        .await
        .expect("the wake-up of the graph");
    let durable = h.start_graph(DURABLE, 1, b"{}").await;
    let _turn = h.durable_turn_of(DURABLE, body).await;
    [
        end_of_the_wake_up(h, graph).await,
        end_of_the_wake_up(h, durable).await,
    ]
}

fn sleeps_a_minute(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.sleep(DurableSleepRequest::after(A_MINUTE)).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

fn awaits_its_step(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let step = ctx
            .start_task(DurableTaskRequest::new(STEP, b"1".to_vec()))
            .await?;
        ctx.await_step(step)?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

#[tokio::test]
async fn a_wake_up_whose_run_waits_for_a_time_is_re_armed_in_both_forms() {
    let target = GraphTimerTarget::after_duration(A_MINUTE);
    let h = harness(GraphNodeSpec::sleep(1, "nap", target, vec![])).await;
    assert_eq!(
        ends_of_both_forms(&h, sleeps_a_minute).await,
        [SeatEndCode::ReArmed, SeatEndCode::ReArmed]
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_wake_up_whose_run_waits_for_an_event_is_suspended_in_both_forms() {
    let step = GraphNodeSpec::task(1, "step", GraphTaskNodeSpec::new(STEP), vec![]);
    let h = harness(step).await;
    assert_eq!(
        ends_of_both_forms(&h, awaits_its_step).await,
        [SeatEndCode::Suspended, SeatEndCode::Suspended]
    );
    h.teardown().await;
}
