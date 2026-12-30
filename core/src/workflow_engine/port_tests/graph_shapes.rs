//! The life of a graph shape: the runs of a graph share it, the recovery pass deletes
//! it when no run names it, and a build never takes a shape that is not its own.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::pools::open_pools_with_held_pump_for_test_url;
use crate::worker::recovery::{
    run_reaper_pass, ReaperPassContext, ReaperPassMemory, ReaperPassOptions, ReaperRelayInputs,
    TaskEndDeadWorkerReleaser,
};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::graph_shape_sweep::{
    sweep_graph_shapes, GraphShapeSweepPosition, SHAPES_PER_TRANSACTION,
};
use crate::workflow_engine::port_tests::gated_wake_ups::overtaken_before;
use crate::workflow_engine::port_tests::support::GraphTestHarness;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::defaults::LOCK_NS_SHAPE;

const GRAPH: &str = "wf.main";
const OTHER_GRAPH: &str = "wf.child";
/// The statement with which a build locks the shape that it found.
const LOCK_FOUND_SHAPE: &str = "graph_shapes_lock_shared";

/// A harness whose two graphs have one task each, in a node of another name.
async fn harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::default_harness().await;
    for (workflow, node) in [(GRAPH, "main"), (OTHER_GRAPH, "other")] {
        h.register_builder(workflow, 1, move |_| {
            let task = GraphTaskNodeSpec::new("t.a");
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(1, node, task, vec![])],
                end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            })
        });
    }
    h
}

/// Runs a run of `workflow` to its end; answers the run.
async fn completed_run_of(h: &GraphTestHarness, workflow: &str) -> Uuid {
    let run = h.start_graph(workflow, 1, b"{}").await;
    let _driven = h.drive_until_quiescent(None, 10).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    run
}

/// Deletes the row of `run`, as the end of its retention does.
async fn delete_run(h: &GraphTestHarness, run: Uuid) {
    let deleted =
        h.db.client()
            .execute(
                "DELETE FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("delete the run");
    assert_eq!(deleted, 1);
}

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

/// The shape that `run` names.
async fn shape_of_run(h: &GraphTestHarness, run: Uuid) -> i32 {
    h.db.client()
        .query_one(
            "SELECT shape_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run")
        .get(0)
}

/// Writes the shapes 1 to `count`, which no run names.
async fn write_unused_shapes(h: &GraphTestHarness, count: i32) {
    let _written =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_graph_shapes \
                 (shape_id, shape_digest, created_at, node_count, nodes, edges, policy) \
             SELECT g, gen_random_uuid(), perennial.perennial_now(), 1, ''::bytea, ''::bytea, ''::bytea \
             FROM generate_series(1, $1::integer) AS g",
                &[&count],
            )
            .await
            .expect("write the shapes");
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

/// The lock of a build lasts from the time that it finds its shape until the commit
/// that writes the shape into its run.
#[tokio::test]
async fn the_sweep_leaves_a_shape_that_a_build_holds() {
    let h = harness().await;
    write_unused_shapes(&h, 1).await;
    let build = h.db.connect().await;
    build.batch_execute("BEGIN").await.expect("begin a build");
    let _locked = build
        .query(
            "SELECT pg_advisory_xact_lock_shared($1, 1)",
            &[&LOCK_NS_SHAPE],
        )
        .await
        .expect("lock the shape");
    let mut position = GraphShapeSweepPosition::default();
    let held = sweep_graph_shapes(&h.pool, StatementLog::Off, &mut position, 1)
        .await
        .expect("the sweep");
    build.batch_execute("ROLLBACK").await.expect("roll back");
    let free = sweep_graph_shapes(&h.pool, StatementLog::Off, &mut position, 1)
        .await
        .expect("the sweep");
    assert_eq!((held, free), (0, 1));
    h.teardown().await;
}

/// A sweep looks at a bounded number of shapes. The next one goes on after them, so
/// shapes that stay do not hide the ones after them.
#[tokio::test]
async fn a_sweep_goes_on_after_the_shapes_of_the_sweep_before_it() {
    let h = harness().await;
    let page = i32::try_from(SHAPES_PER_TRANSACTION).expect("a page of shapes");
    write_unused_shapes(&h, page + 1).await;
    let builds = h.db.connect().await;
    builds.batch_execute("BEGIN").await.expect("begin");
    let _locked = builds
        .query(
            "SELECT pg_advisory_xact_lock_shared($1, g) FROM generate_series(1, $2::integer) AS g",
            &[&LOCK_NS_SHAPE, &page],
        )
        .await
        .expect("lock the shapes of the first page");
    let mut position = GraphShapeSweepPosition::default();
    let mut deleted = Vec::new();
    for _sweep in 0..2 {
        let swept = sweep_graph_shapes(&h.pool, StatementLog::Off, &mut position, 1);
        deleted.push(swept.await.expect("the sweep"));
    }
    assert_eq!(deleted, vec![0, 1], "the first page stays");
    assert_eq!(
        position,
        GraphShapeSweepPosition::default(),
        "the sweep after the last shape starts at the first one"
    );
    h.teardown().await;
}

/// The newest shape is deleted between the read of a build and its lock, and another
/// graph gets the free id. The build does not take that shape.
#[tokio::test]
async fn a_build_does_not_take_the_shape_of_another_graph_that_got_its_id() {
    let h = harness().await;
    let earlier = completed_run_of(&h, GRAPH).await;
    let found = shape_of_run(&h, earlier).await;
    delete_run(&h, earlier).await;

    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let build = h.pump_one_wake_up(None);
    let another_graph_gets_the_id = async {
        let _changed =
            h.db.client()
                .execute(
                    "UPDATE perennial.perennial_graph_shapes SET shape_digest = gen_random_uuid() \
                 WHERE shape_id = $1",
                    &[&found],
                )
                .await
                .expect("give the id to another graph");
    };
    let overtaken = overtaken_before(LOCK_FOUND_SHAPE, build, another_graph_gets_the_id);
    let _built = Box::pin(overtaken).await;
    assert_ne!(shape_of_run(&h, run).await, found);
    h.teardown().await;
}
