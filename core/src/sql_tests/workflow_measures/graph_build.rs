//! The build of a graph by its first wake-up: the shape, the steps of every
//! node, and the root task steps with their task runs and entries, in one
//! transaction, then the release of the wake-up.
//!
//! The graph has one root per ten nodes; every other node waits for the node
//! one layer above it, so the graph has ten layers. The window holds the
//! whole first wake-up after its begin: the builder call, the build
//! transaction and the release.
//!
//! Two start bounds: the default bound of starts per transaction (the build
//! starts that many root task steps and writes the other roots as ready
//! steps), and a bound of every root (the build starts every root task step,
//! the work of the reference build).
//!
//! The window runs with the statement log on, to count its statements: the
//! log adds client time to the wall time, not to the SQL time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Instant;

use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

use super::support::{
    close_setup_pool, counters_when_alone, install_window_reads, print_measure, statement_counts,
    wal_parts, wal_position, wal_work, HARNESS_KEPT_SESSIONS,
};
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOptions};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

/// The graph of one thousand nodes.
const THOUSAND_NODES: &str = "wf.measure.build_1000";
/// The graph of ten thousand nodes.
const TEN_THOUSAND_NODES: &str = "wf.measure.build_10000";
/// The nodes of a graph per root node: the graph has this many layers.
pub(super) const NODES_PER_ROOT: usize = 10;
/// The task of every node.
const NODE_TASK: &str = "t.a";
/// The characters of the wake-up outcome that a measure line keeps.
const OUTCOME_TEXT_CHARS: usize = 200;

fn step_seq(node: usize) -> i32 {
    i32::try_from(node + 1).expect("a node number fits a step number")
}

/// `nodes` task nodes in [`NODES_PER_ROOT`] layers; the end waits for every
/// node of the last layer.
pub(super) fn layered_graph(nodes: usize) -> GraphBlueprint {
    let roots = nodes / NODES_PER_ROOT;
    let node_specs = (0..nodes)
        .map(|node| {
            let dependencies = match node.checked_sub(roots) {
                Some(above) => vec![GraphEdge::succeeded(step_seq(above))],
                None => Vec::new(),
            };
            GraphNodeSpec::task(
                step_seq(node),
                format!("n{node}"),
                GraphTaskNodeSpec::new(NODE_TASK),
                dependencies,
            )
        })
        .collect();
    let last_layer = (nodes - roots..nodes)
        .map(|node| GraphEdge::succeeded(step_seq(node)))
        .collect();
    GraphBlueprint {
        nodes: node_specs,
        end: GraphEndRule::all_of(None, last_layer),
    }
}

/// How many root task steps the build transaction starts.
#[derive(Debug, Clone, Copy)]
enum BuildStarts {
    /// The default bound of starts per transaction.
    DefaultBound,
    /// Every root: the bound is the root count.
    EveryRoot,
}

impl BuildStarts {
    fn bound(self, roots: usize) -> usize {
        match self {
            Self::DefaultBound => GraphWakeUpOptions::default().max_starts_per_slice,
            Self::EveryRoot => roots,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::DefaultBound => "default bound",
            Self::EveryRoot => "every root",
        }
    }
}

async fn count_of(observer: &Client, sql: &str, run: Uuid) -> i64 {
    observer
        .query_one(sql, &[&run])
        .await
        .expect("count the rows of the run")
        .get(0)
}

/// Checks that the build wrote every node, started `started` root task steps
/// and wrote the other roots as ready steps.
async fn assert_built(observer: &Client, run: Uuid, nodes: usize, started: usize) {
    let as_count = |value: usize| i64::try_from(value).expect("a row count");
    let steps =
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";
    let entries =
        "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE workflow_run_id = $1";
    let ready =
        "SELECT count(*) FROM perennial.perennial_workflow_run_ready_steps WHERE workflow_run_id = $1";
    assert_eq!(count_of(observer, steps, run).await, as_count(nodes));
    assert_eq!(count_of(observer, entries, run).await, as_count(started));
    let roots = nodes / NODES_PER_ROOT;
    assert_eq!(
        count_of(observer, ready, run).await,
        as_count(roots - started)
    );
}

async fn measure_build(workflow: &'static str, nodes: usize, starts: BuildStarts) {
    let config = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph(workflow));
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(workflow, 1, move |_| Ok(layered_graph(nodes)));
    let roots = nodes / NODES_PER_ROOT;
    let bound = starts.bound(roots);
    h.wake_up_options.max_starts_per_slice = bound;
    let observer = h.db.connect().await;
    install_window_reads(&observer).await;
    let run = h.start_graph(workflow, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(workflow).await;
    close_setup_pool(&mut h);
    let before = counters_when_alone(h.db.url(), HARNESS_KEPT_SESSIONS).await;
    let pool = core_pool_for_test_url(h.db.url());
    let from = wal_position(&observer).await;
    let capture = LogCapture::new();
    let capturing = capture.set_default();
    let started_at = Instant::now();
    let outcome = execute_graph_wake_up(
        &pool,
        StatementLog::Info,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await
    .expect("the first wake-up builds the graph");
    let wall_ms = started_at.elapsed().as_secs_f64() * 1_000.0;
    drop(capturing);
    let to = wal_position(&observer).await;
    pool.close();
    drop(pool);
    let after = counters_when_alone(h.db.url(), HARNESS_KEPT_SESSIONS).await;
    let started = bound.min(roots);
    assert_built(&observer, run, nodes, started).await;
    print_measure(&json!({
        "measure": "first_wake_up_builds_a_graph",
        "side": "core",
        "nodes": nodes,
        "starts": starts.label(),
        "root_task_steps_started": started,
        "outcome": format!("{outcome:?}").chars().take(OUTCOME_TEXT_CHARS).collect::<String>(),
        "wall_ms": wall_ms,
        "window": before.until(&after),
        "wal": wal_work(&observer, &from, &to).await.per_unit(1.0),
        "wal_parts": wal_parts(&observer, &from, &to).await,
        "statements": statement_counts(&capture),
    }));
    h.teardown().await;
}

#[tokio::test]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn a_first_wake_up_builds_a_graph_of_one_thousand_nodes_in_ten_layers() {
    measure_build(THOUSAND_NODES, 1_000, BuildStarts::DefaultBound).await;
}

#[tokio::test]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn a_first_wake_up_builds_a_graph_of_ten_thousand_nodes_in_ten_layers() {
    measure_build(TEN_THOUSAND_NODES, 10_000, BuildStarts::DefaultBound).await;
}

#[tokio::test]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn a_first_wake_up_builds_a_graph_of_one_thousand_nodes_and_starts_every_root() {
    measure_build(THOUSAND_NODES, 1_000, BuildStarts::EveryRoot).await;
}

#[tokio::test]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn a_first_wake_up_builds_a_graph_of_ten_thousand_nodes_and_starts_every_root() {
    measure_build(TEN_THOUSAND_NODES, 10_000, BuildStarts::EveryRoot).await;
}
