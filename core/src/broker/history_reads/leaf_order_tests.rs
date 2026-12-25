//! Live PostgreSQL test of the order in which the end read of a task run
//! takes the leaves of its class, against the order in which the drop of an
//! id range takes them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

use super::read_task_run_end;
use crate::broker::core_rows::StatementLog;
use crate::broker::output_chunks::{read_output_chunks, ReadOutputChunksRequest};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};

/// The bound of the wait of the test for the lock wait of the read.
const SEEN_WITHIN: Duration = Duration::from_secs(10);

/// The leaf of `table` that holds the rows of the task run `run` of `class`.
async fn leaf_of(client: &Client, table: &str, class: i16, run: Uuid) -> String {
    client
        .query_one(
            "SELECT horsies.horsies_task_fact_leaf_name($1, $2, $3)",
            &[&table, &class, &run],
        )
        .await
        .expect("the name of the leaf")
        .get(0)
}

/// Waits until a session waits for a lock of the relation `leaf`.
async fn wait_for_a_lock_wait_on(client: &Client, leaf: &str) {
    let started = Instant::now();
    loop {
        let waits: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation \
                 WHERE c.relname = $1 AND NOT l.granted",
                &[&leaf],
            )
            .await
            .expect("read the locks")
            .get(0);
        if waits > 0 {
            return;
        }
        assert!(
            started.elapsed() < SEEN_WITHIN,
            "no session waited for a lock of {leaf}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The SQLSTATE and the message of a server error, or the text of another error.
fn database_error_text(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(server) => format!("{} {}", server.code().code(), server.message()),
        None => error.to_string(),
    }
}

/// A graph of one task step.
fn one_step() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

/// The end of a run of one task step, whose leaves are read: the task run and its class.
async fn ended_step_run(h: &mut GraphTestHarness) -> (Uuid, i16) {
    h.register_builder("wf.main", 1, |_| Ok(one_step()));
    let _run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let step = h.claim_and_begin_one_task().await.expect("the step");
    let done = TaskHandlerOutcome::ok_json(&json!({}));
    h.finish_running_attempt(&step, done, None).await;
    (step.claimed.task_run_id, step.claimed.retention_class_id)
}

/// The drop of an id range takes ACCESS EXCLUSIVE on the leaves of the range
/// in the order of the fact tables: the runs leaf, then the ends leaf
/// (`TASK_FACT_TABLES`, `drop_detached_leaves`). The test takes the same locks
/// in that order with `LOCK TABLE`. The end read of a run of the range starts
/// between the two. Each must end with no help.
#[tokio::test]
async fn the_end_read_takes_the_leaves_of_a_run_in_the_order_of_the_drop_of_their_range() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| Ok(one_step()));
    let _run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let step = h.claim_and_begin_one_task().await.expect("the step");
    // The read of a live run answers from its queue entry. Only a run with no
    // entry is read from its leaves, so the step ends first.
    let done = TaskHandlerOutcome::ok_json(&json!({}));
    h.finish_running_attempt(&step, done, None).await;
    let (task_run, class) = (step.claimed.task_run_id, step.claimed.retention_class_id);
    let watcher = h.db.connect().await;
    let runs_leaf = leaf_of(&watcher, "horsies_task_runs", class, task_run).await;
    let ends_leaf = leaf_of(&watcher, "horsies_task_run_ends", class, task_run).await;

    let dropper = h.db.connect().await;
    dropper
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE horsies.\"{runs_leaf}\" IN ACCESS EXCLUSIVE MODE"
        ))
        .await
        .expect("the drop holds the runs leaf");
    let read = read_task_run_end(
        &h.pool,
        StatementLog::Off,
        task_run,
        Some(class),
        None,
        None,
    );
    let lock_of_the_ends_leaf = async {
        wait_for_a_lock_wait_on(&watcher, &runs_leaf).await;
        dropper
            .batch_execute(&format!(
                "LOCK TABLE horsies.\"{ends_leaf}\" IN ACCESS EXCLUSIVE MODE"
            ))
            .await
    };
    let (read, locked) = tokio::join!(read, lock_of_the_ends_leaf);
    let _ended = dropper.batch_execute("ROLLBACK").await;

    let report = format!(
        "the end read: {:?}; the lock of the ends leaf after the runs leaf: {:?}",
        read.as_ref()
            .map(|_found| "read")
            .map_err(|error| format!("{error:?}")),
        locked.as_ref().map_err(database_error_text),
    );
    h.teardown().await;
    assert!(read.is_ok() && locked.is_ok(), "{report}");
}

/// The drop holds the ends leaf and goes on to the output leaf. The read of the output
/// chunks starts between the two, and takes the ends leaf first too.
#[tokio::test]
async fn the_output_read_takes_the_leaves_of_a_run_in_the_order_of_the_drop_of_their_range() {
    let mut h = GraphTestHarness::default_harness().await;
    let (task_run, class) = ended_step_run(&mut h).await;
    let watcher = h.db.connect().await;
    let ends_leaf = leaf_of(&watcher, "horsies_task_run_ends", class, task_run).await;
    let output_leaf = leaf_of(&watcher, "horsies_task_run_output", class, task_run).await;
    let dropper = h.db.connect().await;
    dropper
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE horsies.\"{ends_leaf}\" IN ACCESS EXCLUSIVE MODE"
        ))
        .await
        .expect("the drop holds the ends leaf");
    let request = ReadOutputChunksRequest::new(task_run, class, 1, 0);
    let read = read_output_chunks(&h.pool, StatementLog::Off, &request, None);
    let lock_of_the_output_leaf = async {
        wait_for_a_lock_wait_on(&watcher, &ends_leaf).await;
        dropper
            .batch_execute(&format!(
                "LOCK TABLE horsies.\"{output_leaf}\" IN ACCESS EXCLUSIVE MODE"
            ))
            .await
    };
    let (read, locked) = tokio::join!(read, lock_of_the_output_leaf);
    let _ended = dropper.batch_execute("ROLLBACK").await;
    let report = format!(
        "the output read: {:?}; the lock of the output leaf after the ends leaf: {:?}",
        read.as_ref()
            .map(|_found| "read")
            .map_err(|error| format!("{error:?}")),
        locked.as_ref().map_err(database_error_text),
    );
    h.teardown().await;
    assert!(read.is_ok() && locked.is_ok(), "{report}");
}
