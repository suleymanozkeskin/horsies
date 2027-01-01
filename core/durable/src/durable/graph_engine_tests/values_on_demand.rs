//! A wake-up of a graph run reads the stored values that it uses, and no others: a stored value can be large, and a run can have many.

use crate::durable::graph_steps::execute_graph_wake_up;
use crate::durable_test_support::graph_harness::{
    plain_stored, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::limit_key_locks::{
    config_with_a_keyed_task, KEYED_TASK, KEY_FIELD,
};
use crate::durable_test_support::run_end::send_test_signal;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::{CapturedEvent, LogCapture};
use perennial_core_store::workflow_engine::args_merge::{
    decode_step_error_envelope, NodeInputBinding,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use serde_json::json;
use std::time::Duration;

const GRAPH: &str = "wf.main";

const CONSUMER: &str = "t.b";

/// The graph whose consumer takes the payloads of its signal waits, and its signal.
const SIGNALLED_GRAPH: &str = "wf.signalled";

const GO: &str = "go";

const SIGNAL_WAITS: usize = 40;

/// How often a wake-up read stored values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ValueReads {
    outcomes: usize,
    static_inputs: usize,
}

/// Runs the next wake-up of the graph `workflow`, and gives its statements.
async fn statements_of_the_next_wake_up(
    h: &GraphTestHarness,
    workflow: &str,
) -> Vec<CapturedEvent> {
    let begun = h.begin_next_wake_up_of(workflow).await;
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let _outcome = Box::pin(execute_graph_wake_up(
            &h.pool,
            StatementLog::Info,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ))
        .await
        .expect("the graph wake-up");
    }
    capture.events()
}

/// Runs the next wake-up of the graph, and counts its reads of stored values.
async fn reads_of_the_next_wake_up(h: &GraphTestHarness) -> ValueReads {
    let events = statements_of_the_next_wake_up(h, GRAPH).await;
    let runs_of = |statement: &str| {
        let sent = events
            .iter()
            .filter(|event| event.field("statement") == Some(statement));
        sent.count()
    };
    ValueReads {
        outcomes: runs_of("graph_steps_load_step_values"),
        static_inputs: runs_of("graph_steps_read_static_inputs"),
    }
}

/// Two roots, and a task after both that has a static input and takes the value of the
/// first one.
fn two_roots_and_a_consumer() -> GraphBlueprint {
    let root = || GraphTaskNodeSpec::new("t.a");
    let mut consumer = GraphTaskNodeSpec::new(CONSUMER);
    consumer.static_input = Some(plain_stored(br#"{"note":"kept"}"#));
    consumer.input_bindings.push(NodeInputBinding::NodeValue {
        field: "first".to_owned(),
        source_step_seq: 1,
    });
    let after_both = vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)];
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", root(), vec![]),
            GraphNodeSpec::task(2, "second", root(), vec![]),
            GraphNodeSpec::task(3, "consumer", consumer, after_both),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(3)]),
    }
}

#[tokio::test]
async fn a_wake_up_that_starts_no_node_reads_no_stored_value() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder(GRAPH, 1, |_| Ok(two_roots_and_a_consumer()));
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let mut roots = Vec::new();
    while let Some(root) = h.claim_and_begin_one_task().await {
        roots.push(root);
    }
    let mut reads = Vec::new();
    for root in &roots {
        h.finish_running_attempt(root, TaskHandlerOutcome::ok_json(&json!(5)), None)
            .await;
        reads.push(reads_of_the_next_wake_up(&h).await);
    }
    let none = ValueReads {
        outcomes: 0,
        static_inputs: 0,
    };
    let for_the_consumer = ValueReads {
        outcomes: 1,
        static_inputs: 1,
    };
    assert_eq!(
        reads,
        vec![none, for_the_consumer],
        "the end of one root starts nothing, and the end of the other one starts the consumer"
    );
    let consumer = h.claim_and_begin_one_task().await.expect("the consumer");
    assert_eq!(
        consumer.ctx.plain_json(),
        json!({"note": "kept", "first": 5})
    );
    h.teardown().await;
}

/// Three roots, and a task with a run limit after the first and the last of them. It takes
/// the whole value of the first one, which holds the key of its limit.
fn a_keyed_consumer_behind_a_gate() -> GraphBlueprint {
    let mut consumer = GraphTaskNodeSpec::new(KEYED_TASK);
    consumer.run_limit_key_field = Some(KEY_FIELD.to_owned());
    consumer.input_bindings.push(NodeInputBinding::NodeValue {
        field: String::new(),
        source_step_seq: 1,
    });
    let after_source_and_gate = vec![GraphEdge::succeeded(1), GraphEdge::succeeded(3)];
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "source", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "other", GraphTaskNodeSpec::new("t.b"), vec![]),
            GraphNodeSpec::task(3, "gate", GraphTaskNodeSpec::new("t.c"), vec![]),
            GraphNodeSpec::task(4, "consumer", consumer, after_source_and_gate),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2), GraphEdge::succeeded(4)]),
    }
}

/// The value of the source is read when the source ends, and when the gate lets the
/// consumer start. The end of another step between the two reads nothing.
#[tokio::test]
async fn a_node_that_waits_for_another_step_costs_no_read_of_the_value_with_its_key() {
    let mut h = GraphTestHarness::new(config_with_a_keyed_task()).await;
    h.register_builder(GRAPH, 1, |_| Ok(a_keyed_consumer_behind_a_gate()));
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let mut roots = Vec::new();
    while let Some(root) = h.claim_and_begin_one_task().await {
        roots.push(root);
    }
    // The names of the tasks give the order: the source, the other step, the gate.
    roots.sort_by_key(|root| root.ctx.task_name.clone());
    let mut reads_of_outcomes = Vec::new();
    for root in &roots {
        let value = TaskHandlerOutcome::ok_json(&json!({ "tenant": "acme" }));
        h.finish_running_attempt(root, value, None).await;
        reads_of_outcomes.push(reads_of_the_next_wake_up(&h).await.outcomes);
    }
    assert_eq!(reads_of_outcomes, vec![1, 0, 1]);
    h.teardown().await;
}

/// The step `step`, which waits for one [`GO`] signal.
fn a_signal_wait(step: i32) -> GraphNodeSpec {
    let spec = GraphSignalWaitNodeSpec {
        signal_name: GO.to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
        until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
        publish_as: None,
    };
    GraphNodeSpec::signal_wait(step, format!("wait{step}"), spec, vec![])
}

/// [`SIGNAL_WAITS`] signal waits, and a task after them that takes their payloads.
fn a_consumer_of_the_payloads_of_signals() -> GraphBlueprint {
    let consumer_step = i32::try_from(SIGNAL_WAITS).expect("a step number") + 1;
    let waits = 1..consumer_step;
    let mut nodes: Vec<GraphNodeSpec> = waits.clone().map(a_signal_wait).collect();
    let mut consumer = GraphTaskNodeSpec::new(CONSUMER);
    consumer.input_bindings.push(NodeInputBinding::ValuesOf {
        field: "payloads".to_owned(),
        source_step_seqs: waits.clone().collect(),
    });
    let after_every_wait = waits.map(GraphEdge::succeeded).collect();
    nodes.push(GraphNodeSpec::task(
        consumer_step,
        "consumer",
        consumer,
        after_every_wait,
    ));
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(consumer_step)]),
    }
}

/// One statement for each payload would keep a node with many signal waits from its
/// start for good: the start is one piece of a slice.
#[tokio::test]
async fn a_node_reads_the_payloads_of_all_its_signal_waits_in_one_statement() {
    let graph = WorkflowSpecConfig::graph(SIGNALLED_GRAPH).with_signal(GO, 64);
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_workflow(graph)).await;
    h.register_builder(SIGNALLED_GRAPH, 1, |_| {
        Ok(a_consumer_of_the_payloads_of_signals())
    });
    let run = h.start_graph(SIGNALLED_GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let payloads: Vec<usize> = (0..SIGNAL_WAITS).collect();
    for payload in &payloads {
        let payload = payload.to_string();
        let sent = send_test_signal(&h, run, SIGNALLED_GRAPH, GO, payload.as_bytes()).await;
        let _accepted = sent.expect("the signal is accepted");
    }
    let statements = statements_of_the_next_wake_up(&h, SIGNALLED_GRAPH).await;
    let reads = statements
        .iter()
        .filter_map(|event| event.field("statement"))
        .filter(|name| name.starts_with("graph_steps_load_signal_payload"))
        .count();
    assert_eq!(reads, 1, "one read for {SIGNAL_WAITS} signal waits");
    let consumer = h.claim_and_begin_one_task().await.expect("the consumer");
    assert_eq!(consumer.ctx.plain_json(), json!({ "payloads": payloads }));
    h.teardown().await;
}

/// The steps before the consumer of the tests below.
const LARGE_SOURCES: usize = 4;

/// The characters of the value of each of them. Two values fit in one statement of 8 MiB,
/// and three do not.
const LARGE_CHARACTERS: usize = 3 << 20;

/// The plain bytes of the input `{"values":[..]}` of the consumer: each value has two
/// quotes, and three commas separate the four values.
const LARGE_INPUT_BYTES: usize =
    LARGE_SOURCES * (LARGE_CHARACTERS + 2) + 3 + r#"{"values":[]}"#.len();

/// [`LARGE_SOURCES`] steps, and a consumer that takes the values of all of them.
fn a_consumer_of_large_values(source: impl Fn(i32) -> GraphNodeSpec) -> GraphBlueprint {
    let consumer_step = i32::try_from(LARGE_SOURCES).expect("a step number") + 1;
    let mut nodes: Vec<GraphNodeSpec> = (1..consumer_step).map(source).collect();
    let mut consumer = GraphTaskNodeSpec::new(CONSUMER);
    consumer.input_bindings.push(NodeInputBinding::ValuesOf {
        field: "values".to_owned(),
        source_step_seqs: (1..consumer_step).collect(),
    });
    let after_every_source = (1..consumer_step).map(GraphEdge::succeeded).collect();
    nodes.push(GraphNodeSpec::task(
        consumer_step,
        "consumer",
        consumer,
        after_every_source,
    ));
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, vec![GraphEdge::ended(consumer_step)]),
    }
}

async fn set_the_stored_value_limit(h: &GraphTestHarness, mebibytes: i64) {
    let bytes = mebibytes << 20;
    let set =
        format!("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = {bytes}");
    h.db.client().batch_execute(&set).await.expect("the limit");
}

fn count_of(statements: &[CapturedEvent], name: &str) -> usize {
    let sent = statements
        .iter()
        .filter(|event| event.field("statement") == Some(name));
    sent.count()
}

/// The statements of the wake-up that starts the consumer after its large sources ended.
/// Each source ends with the values of [`LARGE_CHARACTERS`] characters.
async fn statements_of_the_start_after_large_values(
    h: &mut GraphTestHarness,
    limit_mebibytes: i64,
) -> (uuid::Uuid, Vec<CapturedEvent>) {
    set_the_stored_value_limit(h, limit_mebibytes).await;
    h.register_builder(GRAPH, 1, |_| {
        Ok(a_consumer_of_large_values(|step| {
            let task = GraphTaskNodeSpec::new("t.a");
            GraphNodeSpec::task(step, format!("source{step}"), task, vec![])
        }))
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let value = json!("x".repeat(LARGE_CHARACTERS));
    let mut ended = 0;
    while let Some(source) = h.claim_and_begin_one_task().await {
        h.finish_running_attempt(&source, TaskHandlerOutcome::ok_json(&value), None)
            .await;
        ended += 1;
    }
    assert_eq!(ended, LARGE_SOURCES);
    (run, statements_of_the_next_wake_up(h, GRAPH).await)
}

/// Two values come with the sizes, and the other two in one statement more.
#[tokio::test]
async fn the_large_values_of_one_node_come_in_parts() {
    let mut h = GraphTestHarness::default_harness().await;
    let (_run, statements) = statements_of_the_start_after_large_values(&mut h, 32).await;
    assert_eq!(count_of(&statements, "graph_steps_load_step_values"), 2);
    let consumer = h.claim_and_begin_one_task().await.expect("the consumer");
    let value = json!("x".repeat(LARGE_CHARACTERS));
    let input = consumer.ctx.plain_json();
    assert!(
        input == json!({ "values": vec![value; LARGE_SOURCES] }),
        "another input"
    );
    h.teardown().await;
}

/// The sizes of the values say that the input is above the limit, so no statement reads
/// the values that did not come with the sizes. The error names the exact size.
#[tokio::test]
async fn an_input_above_the_limit_is_refused_without_a_read_of_its_values() {
    let mut h = GraphTestHarness::default_harness().await;
    let (run, statements) = statements_of_the_start_after_large_values(&mut h, 8).await;
    assert_eq!(count_of(&statements, "graph_steps_load_step_values"), 1);
    assert!(
        h.claim_and_begin_one_task().await.is_none(),
        "no consumer starts"
    );
    let row =
        h.db.client()
            .query_one(
                "SELECT s.state, s.envelope \
             FROM perennial.perennial_workflow_run_steps s \
             WHERE s.workflow_run_id = $1 AND s.step_seq = $2",
                &[
                    &run,
                    &i32::try_from(LARGE_SOURCES + 1).expect("a step number"),
                ],
            )
            .await
            .expect("the step of the consumer");
    let (state, packed): (i16, Vec<u8>) = (row.get(0), row.get(1));
    let error = decode_step_error_envelope(&packed).expect("the error of the step");
    assert_eq!(state, 5, "the consumer failed");
    let message = format!(
        "the step input of {} bytes is above the limit of {} bytes",
        LARGE_INPUT_BYTES + 1,
        8 << 20
    );
    assert_eq!(
        (error.code.as_str(), error.message),
        ("STEP_INPUT_REFUSED", Some(message))
    );
    h.teardown().await;
}

/// The payloads of signals come in parts too.
#[tokio::test]
async fn the_large_payloads_of_the_signals_of_one_node_come_in_parts() {
    let graph = WorkflowSpecConfig::graph(SIGNALLED_GRAPH).with_signal(GO, 64);
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_workflow(graph)).await;
    set_the_stored_value_limit(&h, 32).await;
    h.register_builder(SIGNALLED_GRAPH, 1, |_| {
        Ok(a_consumer_of_large_values(a_signal_wait))
    });
    let run = h.start_graph(SIGNALLED_GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let payload = json!("x".repeat(LARGE_CHARACTERS));
    let bytes = serde_json::to_vec(&payload).expect("the payload");
    for _ in 0..LARGE_SOURCES {
        let sent = send_test_signal(&h, run, SIGNALLED_GRAPH, GO, &bytes).await;
        let _accepted = sent.expect("the signal is accepted");
    }
    let statements = statements_of_the_next_wake_up(&h, SIGNALLED_GRAPH).await;
    assert_eq!(count_of(&statements, "graph_steps_load_signal_payloads"), 2);
    let consumer = h.claim_and_begin_one_task().await.expect("the consumer");
    let input = consumer.ctx.plain_json();
    assert!(
        input == json!({ "values": vec![payload; LARGE_SOURCES] }),
        "another input"
    );
    h.teardown().await;
}

/// The nodes of the test below that take one value each, as many as one slice starts.
const LARGE_CONSUMERS: i32 = 64;

/// The nodes that one wake-up starts with an input of 1 MiB and a few bytes: the eighth one
/// takes the finished inputs above 8 MiB.
const CONSUMERS_OF_ONE_WAKE_UP: i64 = 8;

/// The finished inputs of a pass wait in memory for its write. A pass that holds more than
/// 8 MiB of them starts no further node: it writes them, and the next wake-up goes on.
#[tokio::test]
async fn a_wake_up_holds_the_finished_inputs_of_a_few_large_nodes_and_not_of_sixty_four() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let mut nodes = vec![GraphNodeSpec::task(
            1,
            "source",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )];
        nodes.extend((2..LARGE_CONSUMERS + 2).map(|step| {
            let mut consumer = GraphTaskNodeSpec::new(CONSUMER);
            consumer.input_bindings.push(NodeInputBinding::NodeValue {
                field: "value".to_owned(),
                source_step_seq: 1,
            });
            let after_the_source = vec![GraphEdge::succeeded(1)];
            GraphNodeSpec::task(step, format!("consumer{step}"), consumer, after_the_source)
        }));
        let ends = (2..LARGE_CONSUMERS + 2).map(GraphEdge::succeeded).collect();
        Ok(GraphBlueprint {
            nodes,
            end: GraphEndRule::all_of(None, ends),
        })
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let source = h.claim_and_begin_one_task().await.expect("the source");
    let value = TaskHandlerOutcome::ok_json(&json!("x".repeat(1 << 20)));
    h.finish_running_attempt(&source, value, None).await;

    let (mut started, mut starts_of_wake_ups) = (0_i64, Vec::new());
    while started < i64::from(LARGE_CONSUMERS) {
        let _outcome = h.pump_one_wake_up(None).await.expect("a wake-up is due");
        let now: i64 =
            h.db.client()
                .query_one(
                    "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq > 1 AND state = 3",
                    &[&run],
                )
                .await
                .expect("the started nodes")
                .get(0);
        assert!(now > started, "a wake-up starts at least one node");
        starts_of_wake_ups.push(now - started);
        started = now;
    }
    assert_eq!(starts_of_wake_ups, vec![CONSUMERS_OF_ONE_WAKE_UP; 8]);
    h.teardown().await;
}
