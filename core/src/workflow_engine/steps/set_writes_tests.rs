//! The build of a graph writes the initial rows of every node in one
//! statement: the build's statements do not grow with the nodes that it does
//! not start, and each row holds its node's kind, dependency count, static
//! input and signal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::execute_graph_wake_up;
use crate::broker::core_rows::StatementLog;
use crate::test_support::{CapturedEvent, LogCapture};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::port_tests::support::{
    plain_stored, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};

const GRAPH: &str = "wf.set_writes";
/// The same roots with [`WIDE_AFTER`] steps after them.
const WIDE_GRAPH: &str = "wf.set_writes_wide";
const APPROVAL: &str = "approval";
const APPROVAL_BUFFER: i32 = 8;
/// The root task nodes, each with a static input: steps 0 to 2.
const ROOT_TASKS: i32 = 3;
/// The signal wait root: step 3.
const SIGNAL_STEP: i32 = ROOT_TASKS;
/// The second layer: step 4 + k waits for root task k modulo the roots.
const LAYER_FIRST: i32 = ROOT_TASKS + 1;
/// The second layer of [`GRAPH`].
const NARROW_AFTER: i32 = ROOT_TASKS;
/// The second layer of [`WIDE_GRAPH`].
const WIDE_AFTER: i32 = 60;
/// The match key of the signal wait root.
const MATCH_KEY: Uuid = Uuid::from_u128(0x5e7_0001);
const INITIAL_INSERT: &str = "graph_steps_insert_initial_steps";

fn static_input(root: i32) -> Vec<u8> {
    plain_stored(format!("{{\"root\":{root}}}").as_bytes())
}

/// Three root tasks with static inputs, a signal wait root with a match key,
/// and `after` tasks, each after one root task.
fn blueprint(after: i32) -> GraphBlueprint {
    let mut nodes = Vec::new();
    for root in 0..ROOT_TASKS {
        let mut spec = GraphTaskNodeSpec::new("t.a");
        spec.static_input = Some(static_input(root));
        nodes.push(GraphNodeSpec::task(
            root,
            format!("root{root}"),
            spec,
            vec![],
        ));
    }
    let wait = GraphSignalWaitNodeSpec {
        signal_name: APPROVAL.to_owned(),
        match_key_digest: Some(MATCH_KEY),
        until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
        publish_as: None,
    };
    nodes.push(GraphNodeSpec::signal_wait(
        SIGNAL_STEP,
        "wait",
        wait,
        vec![],
    ));
    let mut end = vec![GraphEdge::ended(SIGNAL_STEP)];
    for index in 0..after {
        let step = LAYER_FIRST + index;
        let root = vec![GraphEdge::succeeded(index % ROOT_TASKS)];
        nodes.push(GraphNodeSpec::task(
            step,
            format!("after{index}"),
            GraphTaskNodeSpec::new("t.a"),
            root,
        ));
        end.push(GraphEdge::succeeded(step));
    }
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, end),
    }
}

async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_signal(APPROVAL, APPROVAL_BUFFER))
        .with_workflow(
            WorkflowSpecConfig::graph(WIDE_GRAPH).with_signal(APPROVAL, APPROVAL_BUFFER),
        );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, |_| Ok(blueprint(NARROW_AFTER)));
    h.register_builder(WIDE_GRAPH, 1, |_| Ok(blueprint(WIDE_AFTER)));
    h
}

/// Runs the next wake-up of `workflow` with the statement log on; answers
/// its statement events.
async fn logged_wake_up(h: &GraphTestHarness, workflow: &str) -> Vec<CapturedEvent> {
    let begun = h.begin_next_wake_up_of(workflow).await;
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let _outcome = execute_graph_wake_up(
            &h.pool,
            StatementLog::Info,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        )
        .await
        .expect("the graph wake-up");
    }
    capture.events()
}

fn runs_of(events: &[CapturedEvent], statement: &str) -> usize {
    events
        .iter()
        .filter(|event| event.field("statement") == Some(statement))
        .count()
}

/// The step rows of `run`: (step_seq, kind, state, remaining dependencies,
/// static input, signal name ids, match key digests).
type StepFacts = (
    i32,
    i16,
    i16,
    i16,
    Option<Vec<u8>>,
    Option<Vec<i32>>,
    Option<Vec<Uuid>>,
);

async fn step_facts(observer: &Client, run: Uuid) -> Vec<StepFacts> {
    observer
        .query(
            "SELECT step_seq, kind, state, remaining_dependencies, static_input, signal_name_ids, \
                    signal_match_key_digests \
             FROM horsies_workflow_run_steps WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the steps")
        .iter()
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
                row.get(6),
            )
        })
        .collect()
}

async fn approval_id(observer: &Client) -> i32 {
    observer
        .query_one(
            "SELECT s.signal_name_id FROM horsies_signal_names s \
             JOIN horsies_workflows w ON w.workflow_id = s.workflow_id \
             WHERE w.name = $1 AND s.name = $2",
            &[&GRAPH, &APPROVAL],
        )
        .await
        .expect("the signal name of the graph")
        .get(0)
}

#[tokio::test]
async fn a_graph_build_writes_the_rows_of_every_node_in_one_statement_with_their_inputs_and_signals(
) {
    let h = harness().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let narrow = logged_wake_up(&h, GRAPH).await;
    let _wide_run = h.start_graph(WIDE_GRAPH, 1, b"{}").await;
    let wide = logged_wake_up(&h, WIDE_GRAPH).await;
    assert_eq!(
        wide.len(),
        narrow.len(),
        "a build of {WIDE_AFTER} unstarted steps runs the statements of a build of {NARROW_AFTER}"
    );
    assert_eq!(
        runs_of(&narrow, INITIAL_INSERT),
        1,
        "one insert writes every node"
    );
    let observer = h.db.connect().await;
    let approval = approval_id(&observer).await;
    let kinds: Vec<i16> = blueprint(NARROW_AFTER)
        .nodes
        .iter()
        .map(|node| node.kind.step_kind_code())
        .collect();
    let facts = step_facts(&observer, run).await;
    assert_eq!(facts.len(), kinds.len());
    for (step, kind, state, remaining, input, signals, keys) in facts {
        let index = usize::try_from(step).expect("a step number");
        assert_eq!(kind, kinds[index], "step {step}");
        match step {
            root if root < ROOT_TASKS => {
                assert_eq!(
                    (remaining, input, signals, keys),
                    (0, Some(static_input(root)), None, None)
                );
                assert_ne!(state, 1, "the build started root task {root}");
            }
            SIGNAL_STEP => {
                assert_eq!((remaining, input), (0, None));
                assert_eq!(
                    (signals, keys),
                    (Some(vec![approval]), Some(vec![MATCH_KEY]))
                );
                assert_ne!(state, 1, "the build started the signal wait");
            }
            after => {
                assert_eq!(
                    (remaining, input, signals, keys),
                    (1, None, None, None),
                    "step {after}"
                );
                assert_eq!(state, 1, "step {after} waits for its root");
            }
        }
    }
    h.teardown().await;
}
