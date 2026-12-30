//! One run limit key for every path that starts a run: a sent run, a durable task step, a durable child and a graph node that starts after the build of one key value take one key, share its places, and `limits.list_runs` by that key value finds every one of them (live PostgreSQL).

use crate::durable::frontier::{DurableChildRequest, DurableContext, DurableTaskRequest};
use crate::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskExecContext, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::{
    durable_spec, queue_entry_of, send_test_signal, step_of,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::codec::{MAX_INT_DIGITS, MAX_VALUE_JSON_DEPTH};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::ops::limits::{
    list_limit_runs, LimitKeyFilter, LimitKeyValue, LimitRunsRead, LimitRunsRequest, MemberStanding,
};
use perennial_core_store::broker::ops::list_runs::RunSubject;
use perennial_core_store::broker::workflow_reads::WorkflowStepState;
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use perennial_core_store::workflow_engine::args_merge::{
    encode_plain_json_bytes, NodeInputBinding,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

const LIMIT: &str = "lim.tenant";

const KEY_FIELD: &str = "tenant";

const KEYED_TASK: &str = "t.tenant";

const PLAIN_TASK: &str = "t.plain";

const GRAPH: &str = "g.tenant";

const DURABLE: &str = "dur.tenant";

const KEYED_CHILD: &str = "dur.tenant_child";

/// A graph whose keyed node 2 takes the whole value of node 1: a run of
/// [`ORDER_CHILD`], or a signal [`ORDER`].
const ORDERS: &str = "g.orders";

const ORDER: &str = "order";

/// A graph of the default configuration, with no limit.
const ORDER_CHILD: &str = "wf.child";

/// The input of every keyed run, and the plain canonical JSON of its key.
const INPUT: &[u8] = br#"{"tenant":"acme"}"#;

const KEY_JSON: &[u8] = br#""acme""#;

const OTHER_KEY_JSON: &[u8] = br#""globex""#;

/// The entry states of a run at its key: it holds a place, or it waits.
const HOLDS_PLACE: i16 = 1;

const WAITS_FOR_PLACE: i16 = 6;

fn binding() -> Option<RunLimitBinding> {
    Some(RunLimitBinding {
        limit_name: LIMIT.to_owned(),
        scope: RunLimitScope::InputField,
    })
}

/// A database with one WAIT limit of one place keyed by `tenant`, a task and
/// a durable child under it, a graph whose second node is the keyed task, and
/// a durable function that starts the keyed task and the keyed child.
async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: LIMIT.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: Some(KEY_FIELD.to_owned()),
            scope: RunLimitScope::InputField,
        })
        .with_task(KEYED_TASK, binding())
        .with_task(PLAIN_TASK, None)
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_step_definitions(vec![
            WaitTarget::Task(PLAIN_TASK.to_owned()),
            WaitTarget::Task(KEYED_TASK.to_owned()),
            WaitTarget::Workflow(KEYED_CHILD.to_owned()),
        ]))
        .with_workflow(
            WorkflowSpecConfig::graph(ORDERS)
                .with_signal(ORDER, 8)
                .with_step_definitions(vec![
                    WaitTarget::Workflow(ORDER_CHILD.to_owned()),
                    WaitTarget::Task(KEYED_TASK.to_owned()),
                ]),
        )
        .with_workflow(
            durable_spec(KEYED_CHILD)
                .with_run_limit(binding().expect("binding"))
                .with_step_definitions(vec![]),
        )
        .with_workflow(durable_spec(DURABLE).with_step_definitions(vec![
            WaitTarget::Task(KEYED_TASK.to_owned()),
            WaitTarget::Workflow(KEYED_CHILD.to_owned()),
        ]));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, |_ctx| Ok(plain_then_keyed()));
    h
}

/// Node 1 runs the unlimited task; node 2, the keyed task, starts after node
/// 1 has ended: in a slice after the build.
fn plain_then_keyed() -> GraphBlueprint {
    let mut keyed = GraphTaskNodeSpec::new(KEYED_TASK);
    keyed.static_input = Some(encode_plain_json_bytes(
        std::str::from_utf8(INPUT).expect("UTF-8"),
    ));
    keyed.run_limit_key_field = Some(KEY_FIELD.to_owned());
    keyed.limit_key_json = Some(KEY_JSON.to_vec());
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "plain", GraphTaskNodeSpec::new(PLAIN_TASK), vec![]),
            GraphNodeSpec::task(2, "keyed", keyed, vec![GraphEdge::succeeded(1)]),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    }
}

/// A whole-value node of a keyed task takes the key of its real upstream
/// value: the graph build stores no key and the node start hashes the
/// top-level key field of the upstream output, not a build-time stand-in.
#[tokio::test]
async fn a_whole_value_keyed_node_takes_the_key_of_the_real_upstream_value() {
    let mut h = harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let mut consumer = GraphTaskNodeSpec::new(KEYED_TASK);
        consumer.run_limit_key_field = Some(KEY_FIELD.to_owned());
        consumer.input_bindings.push(NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "plain", GraphTaskNodeSpec::new(PLAIN_TASK), vec![]),
                GraphNodeSpec::task(2, "keyed", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    h.on_task(PLAIN_TASK, |_| {
        TaskHandlerOutcome::ok_bytes(br#"{"tenant":"globex"}"#.to_vec())
    });
    h.on_task(KEYED_TASK, |ctx: &TaskExecContext| {
        TaskHandlerOutcome::ok_bytes(ctx.raw_input.clone())
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 50).await;
    let detail = h.read_run(run, None).await;
    assert_eq!(
        detail.run.state,
        perennial_core_model::catalog::WorkflowRunState::Completed
    );
    let keyed = step_task_run(&h, run, 2).await;
    assert_eq!(
        stored_key(&h, RunSubject::TaskRun(keyed)).await,
        DeclaredRunLimitBinding::input_field(LIMIT, KEY_FIELD, br#""globex""#).limit_key_digest
    );
    h.teardown().await;
}

/// A whole-value node whose upstream JSON is not an object quarantines with
/// `INPUT_REFUSED` (not `RUN_LIMIT_KEY_MISSING`, which is for an object that
/// lacks the key field).
#[tokio::test]
async fn a_whole_value_keyed_node_with_a_non_object_upstream_quarantines_input_refused() {
    let mut h = harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let mut consumer = GraphTaskNodeSpec::new(KEYED_TASK);
        consumer.run_limit_key_field = Some(KEY_FIELD.to_owned());
        consumer.input_bindings.push(NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "plain", GraphTaskNodeSpec::new(PLAIN_TASK), vec![]),
                GraphNodeSpec::task(2, "keyed", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    h.on_task(PLAIN_TASK, |_| TaskHandlerOutcome::ok_bytes(b"42".to_vec()));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 50).await;
    let detail = h.read_run(run, None).await;
    assert_eq!(
        detail.run.state,
        perennial_core_model::catalog::WorkflowRunState::Quarantined
    );
    let text = quarantine_detail_of(&h, run).await;
    assert!(
        text.contains("INPUT_REFUSED"),
        "expected INPUT_REFUSED for non-object upstream, got {text}"
    );
    assert!(
        !text.contains("RUN_LIMIT_KEY_MISSING"),
        "non-object upstream must not report RUN_LIMIT_KEY_MISSING: {text}"
    );
    h.teardown().await;
}

/// A whole-value node whose upstream JSON object lacks the key field
/// quarantines with `RUN_LIMIT_KEY_MISSING`.
#[tokio::test]
async fn a_whole_value_keyed_node_with_a_missing_field_quarantines_key_missing() {
    let mut h = harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let mut consumer = GraphTaskNodeSpec::new(KEYED_TASK);
        consumer.run_limit_key_field = Some(KEY_FIELD.to_owned());
        consumer.input_bindings.push(NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "plain", GraphTaskNodeSpec::new(PLAIN_TASK), vec![]),
                GraphNodeSpec::task(2, "keyed", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    h.on_task(PLAIN_TASK, |_| {
        TaskHandlerOutcome::ok_bytes(br#"{"other":"globex"}"#.to_vec())
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 50).await;
    let detail = h.read_run(run, None).await;
    assert_eq!(
        detail.run.state,
        perennial_core_model::catalog::WorkflowRunState::Quarantined
    );
    let text = quarantine_detail_of(&h, run).await;
    assert!(
        text.contains("RUN_LIMIT_KEY_MISSING"),
        "expected RUN_LIMIT_KEY_MISSING for object missing field, got {text}"
    );
    h.teardown().await;
}

/// A whole-value child workflow node takes its run limit key from the real
/// upstream value.
#[tokio::test]
async fn a_whole_value_keyed_child_workflow_takes_the_key_of_the_real_upstream_value() {
    let mut h = harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let mut child =
            perennial_core_store::workflow_engine::graph_runtime::GraphChildNodeSpec::new(
                KEYED_CHILD,
            );
        child.version = Some(1);
        child.run_limit_key_field = Some(KEY_FIELD.to_owned());
        child.input_bindings.push(NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "plain", GraphTaskNodeSpec::new(PLAIN_TASK), vec![]),
                GraphNodeSpec::child(2, "keyed_child", child, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _ = h.pump_one_wake_up(None).await.expect("the build");
    let plain = h.claim_and_begin_one_task().await.expect("node 1 starts");
    h.finish_running_attempt(
        &plain,
        TaskHandlerOutcome::ok_bytes(br#"{"tenant":"initech"}"#.to_vec()),
        None,
    )
    .await;
    let _ = h
        .pump_one_wake_up(None)
        .await
        .expect("the slice after node 1 starts the child");
    let child_id = step_child_workflow_run(&h, run, 2).await;
    assert_eq!(
        stored_key(&h, RunSubject::WorkflowRun(child_id)).await,
        DeclaredRunLimitBinding::input_field(LIMIT, KEY_FIELD, br#""initech""#).limit_key_digest
    );
    h.teardown().await;
}

/// A run of the keyed task with the whole value of the node `source`, step 1.
fn keyed_by_the_value_of(source: GraphNodeSpec) -> GraphBlueprint {
    let mut keyed = GraphTaskNodeSpec::new(KEYED_TASK);
    keyed.run_limit_key_field = Some(KEY_FIELD.to_owned());
    keyed.input_bindings.push(NodeInputBinding::NodeValue {
        field: String::new(),
        source_step_seq: 1,
    });
    GraphBlueprint {
        nodes: vec![
            source,
            GraphNodeSpec::task(2, "keyed", keyed, vec![GraphEdge::succeeded(1)]),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    }
}

/// Every value that a step can store gives its key: the value with the most
/// levels of arrays and objects, and the value with the longest integer.
#[tokio::test]
async fn a_node_keyed_by_a_value_at_the_bounds_of_a_stored_value_takes_its_key() {
    let mut h = harness().await;
    h.register_builder(GRAPH, 1, |ctx| {
        // A task with no handler returns its input.
        let mut source = GraphTaskNodeSpec::new(PLAIN_TASK);
        source.static_input = Some(ctx.stored_input.clone());
        let order = GraphNodeSpec::task(1, "order", source, vec![]);
        Ok(keyed_by_the_value_of(order))
    });
    // The object of the value is its first level.
    let arrays = MAX_VALUE_JSON_DEPTH - 1;
    let deepest = "[".repeat(arrays) + &"]".repeat(arrays);
    let longest = "9".repeat(MAX_INT_DIGITS);
    let mut runs = Vec::new();
    let mut states = Vec::new();
    for note in [deepest, longest] {
        let value = format!(r#"{{"note":{note},"tenant":"acme"}}"#);
        let run = h.start_graph(GRAPH, 1, value.as_bytes()).await;
        let _ = h.drive_until_quiescent(None, 50).await;
        states.push(h.read_run(run, None).await.run.state);
        runs.push(run);
    }

    assert_eq!(
        states,
        [WorkflowRunState::Completed; 2],
        "the deepest value, the longest integer"
    );
    for run in runs {
        let keyed = step_task_run(&h, run, 2).await;
        assert_eq!(
            stored_key(&h, RunSubject::TaskRun(keyed)).await,
            DeclaredRunLimitBinding::input_field(LIMIT, KEY_FIELD, KEY_JSON).limit_key_digest
        );
    }
    h.teardown().await;
}

/// Runs the wake-up of `run` that ends node 1, then the next one: the first
/// learns the key of node 2 after it took its limit key locks, so node 2 stays
/// ready; the second locks the key and starts node 2 under it.
async fn node_2_starts_in_the_slice_that_locks_its_key(h: &GraphTestHarness, run: Uuid) {
    let turn = h.pump_one_wake_up(None).await;
    let order = step_of(h, run, "order").await;
    assert_eq!(order.state, WorkflowStepState::Succeeded, "{turn:?}");
    let keyed = step_of(h, run, "keyed").await;
    assert_eq!(keyed.state, WorkflowStepState::Ready, "{turn:?}");

    let turn = h.pump_one_wake_up(None).await;
    let keyed = step_of(h, run, "keyed").await;
    assert_eq!(keyed.state, WorkflowStepState::Started, "{turn:?}");
    let task_run = step_task_run(h, run, 2).await;
    assert_eq!(
        stored_key(h, RunSubject::TaskRun(task_run)).await,
        DeclaredRunLimitBinding::input_field(LIMIT, KEY_FIELD, KEY_JSON).limit_key_digest
    );
    assert_eq!(entry_state(h, task_run).await, HOLDS_PLACE);
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
}

/// The key of a node that takes the value of a child is known when the end of
/// the child is recorded.
#[tokio::test]
async fn a_node_keyed_by_the_value_of_a_child_starts_in_the_slice_that_locks_its_key() {
    let mut h = harness().await;
    h.register_builder(ORDER_CHILD, 1, |_| {
        let only = GraphNodeSpec::task(1, "only", GraphTaskNodeSpec::new(PLAIN_TASK), vec![]);
        Ok(GraphBlueprint {
            nodes: vec![only],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder(ORDERS, 1, |_| {
        let child = GraphChildNodeSpec::new(ORDER_CHILD);
        let order = GraphNodeSpec::child(1, "order", child, vec![]);
        Ok(keyed_by_the_value_of(order))
    });
    let run = h.start_graph(ORDERS, 1, b"{}").await;
    for build in ["the graph", "the child graph"] {
        let built = h.pump_one_wake_up(None).await;
        assert!(built.is_some(), "the build of {build}");
    }
    let only = h
        .claim_and_begin_one_task()
        .await
        .expect("the task of the child");
    h.finish_running_attempt(&only, TaskHandlerOutcome::ok_bytes(INPUT), None)
        .await;
    let ended = h.pump_one_wake_up(None).await;
    assert!(ended.is_some(), "the wake-up that ends the child run");

    node_2_starts_in_the_slice_that_locks_its_key(&h, run).await;
    h.teardown().await;
}

/// The key of a node that takes the payload of a signal is known when the
/// signal is consumed: here in the build, from the buffer of the run.
#[tokio::test]
async fn a_node_keyed_by_the_value_of_a_signal_starts_in_the_slice_that_locks_its_key() {
    let mut h = harness().await;
    h.register_builder(ORDERS, 1, |_| {
        let wait = GraphSignalWaitNodeSpec {
            signal_name: ORDER.to_owned(),
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
            until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
            publish_as: None,
        };
        let order = GraphNodeSpec::signal_wait(1, "order", wait, vec![]);
        Ok(keyed_by_the_value_of(order))
    });
    let run = h.start_graph(ORDERS, 1, b"{}").await;
    let _buffered = send_test_signal(&h, run, ORDERS, ORDER, INPUT)
        .await
        .expect("the signal is buffered before the build");

    node_2_starts_in_the_slice_that_locks_its_key(&h, run).await;
    h.teardown().await;
}

async fn quarantine_detail_of(h: &GraphTestHarness, run: Uuid) -> String {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let stored: Vec<u8> = client
        .query_one(
            "SELECT quarantine_detail FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read quarantine_detail")
        .get(0);
    let detail =
        perennial_core_store::workflow_engine::quarantine::QuarantineDetail::decode(&stored)
            .expect("decode");
    perennial_core_store::workflow_engine::quarantine::render_quarantine_detail(&detail)
}

async fn step_child_workflow_run(h: &GraphTestHarness, run: Uuid, step_seq: i32) -> Uuid {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT child_workflow_run_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = $2",
            &[&run, &step_seq],
        )
        .await
        .expect("read the step")
        .get::<_, Option<Uuid>>(0)
        .expect("the step started its child workflow run")
}

/// Sends the keyed task with the run limit as a client declares it.
async fn send_keyed(h: &GraphTestHarness) -> Uuid {
    let mut item = TaskSendItem::new(KEYED_TASK, h.task_class_id, INPUT.to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
        LIMIT, KEY_FIELD, KEY_JSON,
    ));
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let answer = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// The task run of step `step_seq` of the graph run `run`.
async fn step_task_run(h: &GraphTestHarness, run: Uuid, step_seq: i32) -> Uuid {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT task_run_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = $2",
            &[&run, &step_seq],
        )
        .await
        .expect("read the step")
        .get::<_, Option<Uuid>>(0)
        .expect("the step started its task run")
}

/// The limit key that a task run or a workflow run stores.
async fn stored_key(h: &GraphTestHarness, subject: RunSubject) -> Uuid {
    let (table, id) = match subject {
        RunSubject::TaskRun(id) => ("perennial_task_runs", id),
        RunSubject::WorkflowRun(id) => ("perennial_workflow_runs", id),
    };
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            &format!("SELECT limit_key_digest FROM perennial.{table} WHERE id = $1"),
            &[&id],
        )
        .await
        .expect("read the run")
        .get::<_, Option<Uuid>>(0)
        .expect("a limited run stores its key")
}

async fn entry_state(h: &GraphTestHarness, task_run_id: Uuid) -> i16 {
    queue_entry_of(h, task_run_id)
        .await
        .expect("the run has its queue entry")
        .state
}

/// The holders and the waiters of the key whose value is `value`, in list
/// order, with their standing.
async fn listed(h: &GraphTestHarness, value: &str) -> Vec<(RunSubject, bool)> {
    let request = LimitRunsRequest::new(
        LIMIT,
        LimitKeyFilter::InputValue(LimitKeyValue::Text(value.to_owned())),
        None,
        10,
        None,
    )
    .expect("a valid request");
    let read = list_limit_runs(&h.pool, StatementLog::Off, &request)
        .await
        .expect("list the limit runs");
    let LimitRunsRead::Page(page) = read else {
        panic!("expected a page, got {read:?}");
    };
    page.runs
        .into_iter()
        .map(|run| {
            let holds = matches!(run.standing, MemberStanding::HoldsPlace { .. });
            (run.summary.subject, holds)
        })
        .collect()
}

type Started = Arc<Mutex<Vec<(Option<Uuid>, Option<Uuid>)>>>;

/// Starts the keyed task with the key of `INPUT`, the keyed task with another
/// key, and the keyed child with the key of `INPUT`, then waits for them.
async fn starts_keyed_steps(
    ctx: &mut DurableContext,
    started: Started,
) -> Result<DurableBodyResult, DurableBodyError> {
    let same_key = ctx
        .start_task(DurableTaskRequest {
            limit_key_json: Some(
                perennial_core_model::core::keys::key_text::canonical_key_text(KEY_JSON)
                    .expect("canonical key"),
            ),
            ..DurableTaskRequest::new(KEYED_TASK, INPUT.to_vec())
        })
        .await?;
    let other_key = ctx
        .start_task(DurableTaskRequest {
            limit_key_json: Some(
                perennial_core_model::core::keys::key_text::canonical_key_text(OTHER_KEY_JSON)
                    .expect("canonical key"),
            ),
            ..DurableTaskRequest::new(KEYED_TASK, br#"{"tenant":"globex"}"#.to_vec())
        })
        .await?;
    let child = ctx
        .start_child(DurableChildRequest {
            version: Some(1),
            limit_key_json: Some(
                perennial_core_model::core::keys::key_text::canonical_key_text(KEY_JSON)
                    .expect("canonical key"),
            ),
            ..DurableChildRequest::new(KEYED_CHILD, INPUT.to_vec())
        })
        .await?;
    {
        let mut recorded = started.lock().expect("started");
        if recorded.is_empty() {
            recorded.extend([
                (same_key.task_run_id, None),
                (other_key.task_run_id, None),
                (None, child.child_workflow_run_id),
            ]);
        }
    }
    for handle in [same_key, other_key, child] {
        ctx.await_step(handle)?;
    }
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// A sent run holds the one place of the key `"acme"`. A graph node of the
/// same key that starts after the build, a durable task step and a durable
/// child of the same key wait for that place; a durable step of another key
/// holds its own place. Every run of the key stores one key digest, the one
/// that `limits.list_runs` makes from the key value, and the list finds them
/// all. Before, the durable paths hashed the literal field "key" and the text
/// of the key (their own place set, unseen by the list), and the graph node
/// after the build had no key and quarantined its run.
#[tokio::test]
async fn a_sent_run_a_graph_node_after_the_build_and_durable_steps_of_one_key_share_its_place() {
    let h = harness().await;
    let graph_run = h.start_graph(GRAPH, 1, b"{}").await;
    let _ = h.pump_one_wake_up(None).await.expect("the build");
    let plain = h.claim_and_begin_one_task().await.expect("node 1 starts");
    h.finish_running_attempt(
        &plain,
        TaskHandlerOutcome::ok_json(&serde_json::json!(1)),
        None,
    )
    .await;

    let sent = send_keyed(&h).await;
    assert_eq!(entry_state(&h, sent).await, HOLDS_PLACE);

    let _ = h
        .pump_one_wake_up(None)
        .await
        .expect("the slice after node 1");
    let graph_node = step_task_run(&h, graph_run, 2).await;
    assert_eq!(entry_state(&h, graph_node).await, WAITS_FOR_PLACE);

    let _ = h.start_graph(DURABLE, 1, b"{}").await;
    let started: Started = Arc::new(Mutex::new(Vec::new()));
    let body_started = Arc::clone(&started);
    let turn = h
        .durable_turn_of(DURABLE, move |ctx| {
            Box::pin(starts_keyed_steps(ctx, body_started))
        })
        .await;
    assert!(matches!(turn.outcome, DurableTurnOutcome::Suspend { .. }));
    let recorded = started.lock().expect("started").clone();
    let durable_step = recorded[0].0.expect("the step of the same key");
    let other_step = recorded[1].0.expect("the step of another key");
    let durable_child = recorded[2].1.expect("the child of the same key");
    assert_eq!(entry_state(&h, durable_step).await, WAITS_FOR_PLACE);
    assert_eq!(entry_state(&h, other_step).await, HOLDS_PLACE);

    let send_key =
        DeclaredRunLimitBinding::input_field(LIMIT, KEY_FIELD, KEY_JSON).limit_key_digest;
    let same_key_runs = [
        RunSubject::TaskRun(sent),
        RunSubject::TaskRun(graph_node),
        RunSubject::TaskRun(durable_step),
        RunSubject::WorkflowRun(durable_child),
    ];
    for subject in same_key_runs {
        assert_eq!(stored_key(&h, subject).await, send_key, "{subject:?}");
    }
    assert_eq!(
        listed(&h, "acme").await,
        vec![
            (RunSubject::TaskRun(sent), true),
            (RunSubject::TaskRun(graph_node), false),
            (RunSubject::TaskRun(durable_step), false),
            (RunSubject::WorkflowRun(durable_child), false),
        ],
        "the holder, then the waiters in arrival order"
    );
    assert_eq!(
        listed(&h, "globex").await,
        vec![(RunSubject::TaskRun(other_step), true)]
    );
    h.teardown().await;
}
