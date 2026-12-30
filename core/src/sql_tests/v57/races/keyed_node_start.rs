//! A race of a graph node whose run limit key is in the value of the node
//! before it: the slices that start the node against a send of the same key
//! that holds the key's limit key lock. An arrival at a key runs under that
//! lock, so the slice waits for it before it writes a row of the key.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{in_flight_tables_written, wait_until_blocked_by, LockWait};
use super::support::{checkout_statement, pid_in};
use super::task_support::entry_state;
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::run_end::step_of;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{apply_send_items_on_tx, SendMode};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, PreparedTaskSend, TaskSendItem,
};
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

/// The run limit of the race: one place for each value of [`KEY_FIELD`], and a
/// full key waits.
const PER_TENANT: &str = "races.per_tenant";
const KEY_FIELD: &str = "tenant";
const KEYED_TASK: &str = "t.keyed";
/// A graph whose node 2 runs [`KEYED_TASK`] with the whole value of node 1, a
/// run of [`ORDER`].
const ORDERS: &str = "wf.orders";
/// A graph of the default configuration: its one task returns [`INPUT`].
const ORDER: &str = "wf.child";
const INPUT: &[u8] = br#"{"tenant":"acme"}"#;
const KEY_JSON: &[u8] = br#""acme""#;
/// The entry state of a run that waits in line for a place.
const WAITS_FOR_PLACE: i16 = 6;
/// More wake-ups than the start of node 2 takes after the end of node 1.
const TURNS_MAXIMUM: usize = 4;

async fn keyed_fixture() -> GraphTestHarness {
    let binding = RunLimitBinding {
        limit_name: PER_TENANT.to_owned(),
        scope: RunLimitScope::InputField,
    };
    let cfg = HarnessConfig::default()
        .with_task(KEYED_TASK, Some(binding))
        .with_run_limit(RunLimitDeclaration {
            name: PER_TENANT.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: Some(KEY_FIELD.to_owned()),
            scope: RunLimitScope::InputField,
        })
        .with_workflow(WorkflowSpecConfig::graph(ORDERS));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(ORDER, 1, |_| {
        let only = GraphNodeSpec::task(1, "only", GraphTaskNodeSpec::new("t.a"), vec![]);
        Ok(GraphBlueprint {
            nodes: vec![only],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder(ORDERS, 1, |_| {
        let order = GraphChildNodeSpec::new(ORDER);
        let mut keyed = GraphTaskNodeSpec::new(KEYED_TASK);
        keyed.run_limit_key_field = Some(KEY_FIELD.to_owned());
        keyed.input_bindings.push(NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "order", order, vec![]),
                GraphNodeSpec::task(2, "keyed", keyed, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    h
}

/// A run of [`ORDERS`] whose child ended: its next wake-up records that end.
async fn run_with_an_ended_child(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(ORDERS, 1, b"{}").await;
    for build in [ORDERS, ORDER] {
        let built = h.pump_one_wake_up(None).await;
        assert!(built.is_some(), "the build of {build}");
    }
    let only = h
        .claim_and_begin_one_task()
        .await
        .expect("the child's task");
    h.finish_running_attempt(&only, TaskHandlerOutcome::ok_bytes(INPUT), None)
        .await;
    let ended = h.pump_one_wake_up(None).await;
    assert!(
        matches!(ended, Some((_, GraphWakeUpOutcome::Completed { .. }))),
        "the end of the child: {ended:?}"
    );
    run
}

/// A send of [`KEYED_TASK`] with the key of [`INPUT`].
fn keyed_send(h: &GraphTestHarness) -> PreparedTaskSend {
    let mut item = TaskSendItem::new(KEYED_TASK, h.task_class_id, INPUT.to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
        PER_TENANT, KEY_FIELD, KEY_JSON,
    ));
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send")
}

/// Runs wake-ups of `run` until its node 2 has a task run, and gives that id;
/// or the failure of the wake-up that failed.
async fn start_node_2(h: &GraphTestHarness, run: Uuid) -> Result<Uuid, String> {
    for _turn in 0..TURNS_MAXIMUM {
        let begun = h.begin_next_wake_up_of(ORDERS).await;
        let turn = Box::pin(execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ));
        let _outcome = turn.await.map_err(|failure| failure.to_string())?;
        if let Some(task_run) = step_of(h, run, "keyed").await.task_run_id {
            return Ok(task_run);
        }
    }
    Err(format!("node 2 did not start in {TURNS_MAXIMUM} wake-ups"))
}

/// The lock that the blocked backend `pid` waits for, as `pg_stat_activity`
/// names it.
async fn lock_waited_for(observer: &Client, pid: i32) -> Option<String> {
    observer
        .query_one(
            "SELECT wait_event FROM pg_stat_activity WHERE pid = $1",
            &[&pid],
        )
        .await
        .expect("read the wait of a backend")
        .get(0)
}

#[tokio::test]
async fn a_node_keyed_by_the_value_of_an_ended_child_waits_for_the_key_lock_that_a_send_holds() {
    let h = keyed_fixture().await;
    let observer = h.db.connect().await;
    let run = run_with_an_ended_child(&h).await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let sender = pid_in(&mut tx, deadline).await;
    let _applied = apply_send_items_on_tx(
        &mut tx,
        StatementLog::Off,
        &[keyed_send(&h)],
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("a send that holds the lock and the first row of its key");

    let (started, (waited_for, written)) = tokio::join!(start_node_2(&h, run), async {
        let slice = wait_until_blocked_by(&observer, sender, LockWait::AnyLock).await;
        let waited_for = lock_waited_for(&observer, slice).await;
        let written = in_flight_tables_written(&observer, slice).await;
        tx.commit(deadline).await.expect("commit the send");
        (waited_for, written)
    });

    assert_eq!(
        waited_for.as_deref(),
        Some("advisory"),
        "the slice waits for the limit key lock; node 2: {started:?}"
    );
    assert_eq!(
        written,
        Vec::<String>::new(),
        "the slice waits before its first in-flight write"
    );
    let task_run = started.expect("node 2 starts after the send");
    assert_eq!(
        entry_state(&observer, task_run).await,
        Some(WAITS_FOR_PLACE),
        "the send holds the one place of the key"
    );
    h.teardown().await;
}
