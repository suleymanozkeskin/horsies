//! Retention with durable runs: the key of a run after the drop of its
//! fact leaf, the lifetime of the key, and the steps of the sealed segments
//! that live as long as their run. Each test drives the run through the
//! test runtime, moves the test clock past the period of the class, and
//! runs the close and the drop of the partition passes.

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

use serde_json::json;

use super::tests::{app_call, idle, runtime_on, workflow_state, SEGMENT_FLOW, TASK_FLOW};
use super::*;
use crate::client::operation_tests::wire_sends_test_support::{run_of, whole, workflow_item};
use crate::client::operation_tests::wire_support::answered;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::broker::partition_maintenance::{
    close_eligible_ranges, drop_expired_ranges,
};
use perennial_core_store::history::commands::{CloseOptions, DropOptions};
use perennial_core_store::history::outcomes::RangeDropOutcome;
use perennial_core_store::test_support::TestDatabase;

const DAY: Duration = Duration::from_secs(86_400);

/// Days after which the key of the keyed runs stops: longer than the period
/// of the class plus its leaf, so the leaf drops while the key lives.
const KEEP_DAYS: u64 = 20;

/// What a keyed start answered.
#[derive(Debug, Clone, PartialEq, Eq)]
enum KeyedStart {
    /// The call made a run.
    Started { run: Uuid },
    /// The key named a run that exists: its end (when it ended) and whether
    /// the key still has a kept-until time.
    Replayed { run: Uuid, ended: bool, kept: bool },
}

/// A start of `flow` with the key `key` kept for `keep_days` days.
async fn keyed_start(
    runtime: &TestRuntime,
    flow: &str,
    input: &[u8],
    key: &str,
    keep_days: u64,
) -> KeyedStart {
    let mut item = workflow_item(whole(input));
    item["key"] = json!({
        "key": key,
        "keep": { "kind": "window", "keep": keep_days * 86_400 * 1_000_000 },
    });
    let args = json!({ "workflow": { "name": flow, "version": 1, "form": { "kind": "graph" } }, "item": item });
    let (answer, _) = answered(app_call(runtime, "start_workflow", args, input).await);
    let item = &answer["answer"]["item"];
    let run = run_of(item);
    match item["kind"].as_str() {
        Some("started") => KeyedStart::Started { run },
        Some("replayed") => KeyedStart::Replayed {
            run,
            ended: !item["end"].is_null(),
            kept: !item["kept_until"].is_null(),
        },
        other => panic!("the keyed start answered the kind {other:?}"),
    }
}

fn started_id(outcome: &KeyedStart) -> Uuid {
    match outcome {
        KeyedStart::Started { run } => *run,
        other @ KeyedStart::Replayed { .. } => {
            panic!("the start did not make a run: {other:?}")
        }
    }
}

/// The close pass, a 15 day move and the drop pass: the fact leaves of a
/// period of 14 days are dropped. Returns whether a range was dropped.
async fn close_and_drop_the_leaves(runtime: &TestRuntime) -> bool {
    let pools = runtime.control_pools().expect("pools");
    let pool = pools.pools().main();
    runtime.clock().advance(2 * DAY).await.expect("advance");
    let closed = close_eligible_ranges(pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close pass");
    assert!(closed.closed_count() >= 1, "{closed:?}");
    runtime.clock().advance(15 * DAY).await.expect("advance");
    let dropped = drop_expired_ranges(pool, StatementLog::Off, &DropOptions::default())
        .await
        .expect("drop pass");
    dropped.fact_outcomes.iter().any(|outcome| {
        matches!(
            outcome,
            RangeDropOutcome::Dropped { .. } | RangeDropOutcome::FinalizedAndDropped { .. }
        )
    })
}

async fn rows_of(database: &TestDatabase, table: &str, run: Uuid) -> i64 {
    let column = match table {
        "perennial_workflow_runs" => "id",
        _ => "workflow_run_id",
    };
    database
        .client()
        .query_one(
            &format!("SELECT count(*) FROM perennial.{table} WHERE {column} = $1"),
            &[&run],
        )
        .await
        .expect("count the rows")
        .get(0)
}

/// The key of a durable run answers the replay of its start after the fact
/// leaves of the run dropped, inside the keep window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_after_fact_leaf_dropped() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = started_id(&keyed_start(&runtime, TASK_FLOW, b"{}", "order-1", KEEP_DAYS).await);
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );

    assert!(close_and_drop_the_leaves(&runtime).await, "a leaf dropped");
    assert_eq!(
        rows_of(&database, "perennial_workflow_runs", run).await,
        0,
        "the run row went with its leaf"
    );

    let replay = keyed_start(&runtime, TASK_FLOW, b"{}", "order-1", KEEP_DAYS).await;
    assert!(
        matches!(
            replay,
            KeyedStart::Replayed { run: replayed, ended: true, kept: true } if replayed == run
        ),
        "{replay:?}"
    );
    runtime.close().await.expect("close");
}

/// The key lives while the run is open and for the keep window after its
/// end, also after the leaf drop; past the window it moves to a new run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_key_lifetime_and_post_drop_replay() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = started_id(&keyed_start(&runtime, TASK_FLOW, b"{}", "order-2", KEEP_DAYS).await);

    let while_open = keyed_start(&runtime, TASK_FLOW, b"{}", "order-2", KEEP_DAYS).await;
    assert!(
        matches!(
            while_open,
            KeyedStart::Replayed { run: replayed, ended: false, .. } if replayed == run
        ),
        "an open run answers its key with no end: {while_open:?}"
    );

    idle(&runtime).await;
    let after_end = keyed_start(&runtime, TASK_FLOW, b"{}", "order-2", KEEP_DAYS).await;
    assert!(
        matches!(
            after_end,
            KeyedStart::Replayed { run: replayed, ended: true, .. } if replayed == run
        ),
        "an ended run answers its key inside the window: {after_end:?}"
    );

    assert!(close_and_drop_the_leaves(&runtime).await, "a leaf dropped");
    let after_drop = keyed_start(&runtime, TASK_FLOW, b"{}", "order-2", KEEP_DAYS).await;
    assert!(
        matches!(
            after_drop,
            KeyedStart::Replayed { run: replayed, ended: true, .. } if replayed == run
        ),
        "the key outlives the leaf: {after_drop:?}"
    );

    runtime.clock().advance(4 * DAY).await.expect("advance");
    let past_window = keyed_start(&runtime, TASK_FLOW, b"{}", "order-2", KEEP_DAYS).await;
    assert_ne!(
        started_id(&past_window),
        run,
        "past the keep window the key moves to a new run"
    );
    runtime.close().await.expect("close");
}

/// The steps of a sealed segment: read in full.
async fn sealed_segment_steps(database: &TestDatabase, run: Uuid) -> Vec<String> {
    database
        .client()
        .query(
            "SELECT (step_seq, kind, state, task_run_id, input_digest, ended_at, ended_rank)::text \
             FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND segment = 1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the sealed segment")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The steps of the sealed first segment stay as they were while the run
/// ends and its leaf lives, and go with the run when the leaf drops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_segments_immutable_and_retained_with_run() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let args = json!({
        "workflow": { "name": SEGMENT_FLOW, "version": 1, "form": { "kind": "durable_function" } },
        "item": workflow_item(whole(b"1")),
    });
    let (answer, _) = answered(app_call(&runtime, "start_workflow", args, b"1").await);
    let run = run_of(&answer["answer"]["item"]);
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );

    let sealed = sealed_segment_steps(&database, run).await;
    assert!(!sealed.is_empty(), "the first segment has its steps");
    let second: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND segment = 2",
            &[&run],
        )
        .await
        .expect("count")
        .get(0);
    assert!(second > 0, "the run went through a second segment");

    runtime.clock().advance(2 * DAY).await.expect("advance");
    assert_eq!(
        sealed_segment_steps(&database, run).await,
        sealed,
        "the ended run keeps its sealed segment as it was"
    );

    assert!(close_and_drop_the_leaves(&runtime).await, "a leaf dropped");
    assert!(sealed_segment_steps(&database, run).await.is_empty());
    assert_eq!(
        rows_of(&database, "perennial_workflow_run_steps", run).await,
        0
    );
    runtime.close().await.expect("close");
}
