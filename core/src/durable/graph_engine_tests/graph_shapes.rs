//! The tests of `workflow_engine::port_tests::graph_shapes` that use the layer durable.

use crate::durable_test_support::gated_wake_ups::overtaken_before;
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::graph_shapes::{
    completed_run_of, delete_run, harness, shape_of_run, GRAPH,
};
use perennial_core_model::core::defaults::LOCK_NS_SHAPE;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_shape_sweep::{
    sweep_graph_shapes, GraphShapeSweepPosition, SHAPES_PER_TRANSACTION,
};

/// The statement with which a build locks the shape that it found.
const LOCK_FOUND_SHAPE: &str = "graph_shapes_lock_shared";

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
