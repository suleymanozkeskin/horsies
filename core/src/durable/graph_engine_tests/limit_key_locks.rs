//! The run limit key locks of a graph run that names more keys than one wake-up may lock: each wake-up starts and cancels the nodes whose keys it locked, and the next one goes on.

use crate::durable::graph_steps::execute_graph_wake_up;
use crate::durable_test_support::gated_wake_ups::with_locks_counted;
use crate::durable_test_support::graph_harness::{plain_stored, GraphTestHarness};
use crate::durable_test_support::limit_key_locks::{
    config_with_a_keyed_task, KEYED_TASK, KEY_FIELD, LOCKS_OF_A_WAKE_UP,
};
use crate::durable_test_support::run_end::try_begin_wake_up_of;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use tokio_postgres::Client;
use uuid::Uuid;

const GRAPH: &str = "wf.main";

/// The nodes of the graph, each with a key of its own.
const NODES: i32 = 100;

fn keyed_node(step_seq: i32) -> GraphNodeSpec {
    let mut spec = GraphTaskNodeSpec::new(KEYED_TASK);
    let input = format!(r#"{{"{KEY_FIELD}":"tenant{step_seq}"}}"#);
    spec.static_input = Some(plain_stored(input.as_bytes()));
    spec.run_limit_key_field = Some(KEY_FIELD.to_owned());
    spec.limit_key_json = Some(format!(r#""tenant{step_seq}""#).into_bytes());
    GraphNodeSpec::task(step_seq, format!("n{step_seq}"), spec, vec![])
}

async fn harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(config_with_a_keyed_task()).await;
    h.register_builder(GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: (1..=NODES).map(keyed_node).collect(),
            end: GraphEndRule::all_of(None, (1..=NODES).map(GraphEdge::succeeded).collect()),
        })
    });
    h
}

/// Runs the due wake-ups of the graph until none is due. Answers the most advisory
/// locks that one of their transactions held.
async fn most_locks_of_the_due_wake_ups(h: &GraphTestHarness, observer: &Client) -> usize {
    let mut most: i64 = 0;
    while let Some(begun) = try_begin_wake_up_of(h, GRAPH).await {
        let turn = execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        );
        let (outcome, locks) = Box::pin(with_locks_counted(observer, turn)).await;
        let _outcome = outcome.expect("the graph wake-up");
        most = most.max(locks);
    }
    usize::try_from(most).expect("a count")
}

async fn task_runs_of(observer: &Client, run: Uuid) -> i64 {
    observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the task runs")
        .get(0)
}

#[tokio::test]
async fn a_graph_with_a_key_for_each_node_takes_a_bounded_number_of_locks_in_each_wake_up() {
    let h = harness().await;
    let observer = h.db.connect().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let of_the_starts = most_locks_of_the_due_wake_ups(&h, &observer).await;
    assert!(
        of_the_starts <= LOCKS_OF_A_WAKE_UP,
        "a wake-up that starts nodes held {of_the_starts} locks"
    );
    assert_eq!(task_runs_of(&observer, run).await, i64::from(NODES));

    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    let of_the_cancel = most_locks_of_the_due_wake_ups(&h, &observer).await;
    assert!(
        of_the_cancel <= LOCKS_OF_A_WAKE_UP,
        "a wake-up that cancels task runs held {of_the_cancel} locks"
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    h.teardown().await;
}
