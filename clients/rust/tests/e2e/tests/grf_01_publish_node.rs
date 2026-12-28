//! Scenario GRF-01 publish_as: a graph node publishes its output value with its node completion.

use perennial::{
    Client, GraphRunRef, PublishedReadAnswer, RunEndKind, StartOutcome, StepFacts, StepState,
    WorkflowRef,
};
use perennial_e2e::flt_helpers::check_fresh_read;
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::publish_node::{
    self as program, AFTER_GATE, NODE_VALUE, NodeIn, PUBLISH_GATE, PUBLISHED_VALUE,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

async fn wait_body(url: &str, body: &str, key: &str, what: &str) {
    let read = async || {
        let starts = invariants::ledger_starts(url, Some(body)).await;
        starts.iter().any(|start| start.key == key).then_some(())
    };
    wait_until(read, STEP_BOUND, what).await;
}

async fn read_publish<W: WorkflowRef<Step = String>>(
    app: &Client,
    run: &W,
) -> StepState<Result<i64, perennial::StepError<perennial::NoError, perennial::sets::NodeEndReason>>>
{
    app.step(run, "publish".to_owned(), program::produce_definition())
        .await
        .unwrap_or_else(|reason| panic!("node publish: {reason}"))
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "grf01_publish")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::PublishNode, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _w1_id = live_worker_id(&app, scenario.workers.pid(first)).await;
    let call = program::publish_graph_call(
        mode,
        NodeIn {
            label: "P1".to_owned(),
        },
    );
    let started = when_range_open(async || app.start(call.clone()).await).await;
    let run: GraphRunRef<NodeIn, i64> = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start publish_graph: {other:?}"),
    };
    wait_body(
        &url,
        "publish_produce",
        "P1",
        "the publish node body at its gate",
    )
    .await;
    // guarantee: G12p
    assert!(
        matches!(
            app.published(&run, NODE_VALUE).await,
            Ok(PublishedReadAnswer::NotPublishedYet)
        ),
        "the node value was already published at its gate"
    );
    ledger::open_gate(&url, PUBLISH_GATE)
        .await
        .expect("the publish gate opens");
    let _ended = wait_until(
        async || {
            let state = read_publish(&app, &run).await;
            matches!(state.facts, StepFacts::Ended(_)).then_some(())
        },
        STEP_BOUND,
        "the publish node ended",
    )
    .await;
    let published_after_node = app.published(&run, NODE_VALUE).await;
    // guarantee: G12p
    assert!(
        matches!(published_after_node, Ok(PublishedReadAnswer::Published(value)) if value == PUBLISHED_VALUE),
        "published after node end: {published_after_node:?}"
    );
    wait_body(
        &url,
        "publish_after",
        "P1",
        "the next node body at its gate",
    )
    .await;
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of w1");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _w2_id = live_worker_id(&app, scenario.workers.pid(second)).await;
    let published_after_restart = app.published(&run, NODE_VALUE).await;
    // guarantee: G12p
    assert!(
        matches!(published_after_restart, Ok(PublishedReadAnswer::Published(value)) if value == PUBLISHED_VALUE),
        "published after worker replacement: {published_after_restart:?}"
    );
    ledger::open_gate(&url, AFTER_GATE)
        .await
        .expect("the after gate opens");
    let end = match wait_for_end(&app, &run, RECOVERY_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("publish_graph did not complete: {failure}"),
    };
    // guarantee: G12p
    assert_eq!(end, 0, "the publish_graph value");
    let end_text = completed_text(&end);
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &end_text).await;
    let published_at_end = app.published(&run, NODE_VALUE).await;
    // guarantee: G12p
    assert!(
        matches!(published_at_end, Ok(PublishedReadAnswer::Published(value)) if value == PUBLISHED_VALUE),
        "published after run end: {published_at_end:?}"
    );
    check_fresh_read(program::definitions(mode), &url, &run, &end_text).await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[("publish_produce", &["P1"]), ("publish_after", &["P1"])]),
    )
    .await;
    let starts = std::collections::BTreeMap::from([
        (body_key("publish_produce", "P1"), 1),
        (body_key("publish_after", "P1"), 2),
    ]);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => grf_01_publish_as_writes_the_node_value_with_the_node_completion_isolated,
        SharedAsync => grf_01_publish_as_writes_the_node_value_with_the_node_completion_shared_async,
    ]
);
