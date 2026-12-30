//! Live PostgreSQL tests of the stored values of a graph run: the input of a
//! node under a value codec and above the stored value limit, and the result of
//! a run whose output node waits for a signal.
//!
//! The codec of these tests ([`SealingCodec`]) opens a value only under the
//! role and the root that sealed it, so each value that reads back was stored
//! for its own role in its own tree.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::{read_workflow_run, WorkflowReadOutcome, WorkflowRunLocation};
use crate::durable::graph_steps::GraphWakeUpOutcome;
use crate::history::identity::uuid7::mint_workflow_id;
use crate::history::reads::DecodedValue;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildUserError, GraphChildNodeSpec, GraphEdge,
    GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::port_tests::run_end_support::{failed_code, step_of};
use crate::workflow_engine::port_tests::support::{
    plain_stored, GraphTestHarness, HarnessConfig, SealingCodec, TaskExecContext,
    TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_model::catalog::{BuiltInCode, QuarantineReason, WorkflowRunState};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecOperation, CodecRole, CodecRoot, ValueCodec,
    CODEC_HEADER_CUSTOM,
};

const GRAPH: &str = "wf.values";
const CHILD: &str = "wf.child";
const APPROVAL: &str = "wf.approval";
const GO: &str = "go";

/// The input that the claim of each task gives to its body, by task name; the
/// text of the refusal when the claim cannot read it.
type ClaimedInputs = Arc<Mutex<BTreeMap<String, Result<String, String>>>>;

/// Notes the claimed input of the attempt `ctx`.
fn note_input(claimed: &ClaimedInputs, ctx: &TaskExecContext) {
    let input = ctx
        .claimed_text(&SealingCodec)
        .map_err(|refused| refused.to_string());
    let _earlier = claimed
        .lock()
        .expect("the claimed inputs")
        .insert(ctx.task_name.clone(), input);
}

fn input_of(claimed: &ClaimedInputs, task: &str) -> Option<Result<String, String>> {
    claimed
        .lock()
        .expect("the claimed inputs")
        .get(task)
        .cloned()
}

/// A harness with the graphs [`GRAPH`] and [`APPROVAL`], each with the signal
/// [`GO`]; the tasks `t.b`, `t.c` and `t.d` note their claimed input and return
/// `null`.
async fn harness() -> (GraphTestHarness, ClaimedInputs) {
    let config = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_signal(GO, 8))
        .with_workflow(WorkflowSpecConfig::graph(APPROVAL).with_signal(GO, 8));
    let mut h = GraphTestHarness::new(config).await;
    let claimed = ClaimedInputs::default();
    for task in ["t.b", "t.c", "t.d"] {
        let noted = Arc::clone(&claimed);
        h.on_task(task, move |ctx: &TaskExecContext| {
            note_input(&noted, ctx);
            TaskHandlerOutcome::ok_json(&Value::Null)
        });
    }
    (h, claimed)
}

fn value_of(field: &str, source_step_seq: i32) -> NodeInputBinding {
    NodeInputBinding::NodeValue {
        field: field.to_owned(),
        source_step_seq,
    }
}

fn outcomes_of(field: &str, source_step_seqs: Vec<i32>) -> NodeInputBinding {
    NodeInputBinding::OutcomesOf {
        field: field.to_owned(),
        source_step_seqs,
    }
}

fn task_of(name: &str, bindings: Vec<NodeInputBinding>) -> GraphTaskNodeSpec {
    GraphTaskNodeSpec {
        input_bindings: bindings,
        ..GraphTaskNodeSpec::new(name)
    }
}

fn child_of(name: &str, bindings: Vec<NodeInputBinding>) -> GraphChildNodeSpec {
    GraphChildNodeSpec {
        input_bindings: bindings,
        ..GraphChildNodeSpec::new(name)
    }
}

/// The node `step_seq` that waits for the signal [`GO`].
fn wait_for_go(step_seq: i32) -> GraphNodeSpec {
    GraphNodeSpec::signal_wait(
        step_seq,
        "go",
        GraphSignalWaitNodeSpec {
            signal_name: GO.to_owned(),
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
            until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
            publish_as: None,
        },
        vec![],
    )
}

/// A graph of one task `t.c` whose input is the input of the run.
fn hands_its_input_on(ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    let plain = ctx
        .plain_input
        .as_deref()
        .ok_or_else(|| GraphBuildUserError::new("the run has no readable input"))?;
    let mut task = GraphTaskNodeSpec::new("t.c");
    task.static_input = Some(plain_stored(plain));
    Ok(GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(1, "only", task, vec![])],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    })
}

/// Sends the signal [`GO`] with `payload` to `run` of `workflow`, sealed.
async fn send_go(h: &GraphTestHarness, workflow: &str, run: Uuid, payload: &[u8]) {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            workflow.to_owned(),
        ),
        signal_name: GO.to_owned(),
        payload: payload.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    let _accepted = send_signal(
        &h.pool,
        StatementLog::Off,
        None,
        Some(&SealingCodec),
        &prepared,
    )
    .await
    .expect("the signal is accepted");
}

/// The run that `parent` started for its one child node.
async fn child_run_of(h: &GraphTestHarness, parent: Uuid) -> Uuid {
    h.db.client()
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
            &[&parent],
        )
        .await
        .expect("one child run")
        .get(0)
}

/// A task that takes a static input, the output of a task, the payload of a
/// signal and the outcomes of a failed task and of the signal wait; and a child
/// graph that takes the output of the task.
fn graph_of_every_part() -> GraphBlueprint {
    let bindings = vec![
        value_of("charge", 1),
        value_of("go", 3),
        outcomes_of("ends", vec![2, 3]),
    ];
    let mut consumer = task_of("t.b", bindings);
    consumer.static_input = Some(plain_stored(br#"{"note":"kept"}"#));
    let child = child_of(CHILD, vec![value_of("charge", 1)]);
    let after_all = vec![
        GraphEdge::succeeded(1),
        GraphEdge::ended(2),
        GraphEdge::succeeded(3),
    ];
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "charge", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "decline", GraphTaskNodeSpec::new("t.fail"), vec![]),
            wait_for_go(3),
            GraphNodeSpec::task(4, "consumer", consumer, after_all),
            GraphNodeSpec::child(5, "child", child, vec![GraphEdge::succeeded(1)]),
        ],
        end: GraphEndRule::all_of(
            Some(4),
            vec![GraphEdge::succeeded(4), GraphEdge::succeeded(5)],
        ),
    }
}

/// Every kind of part reaches the body of a node: the static input, the output
/// of a task, the payload of a signal and the data of an error. A child graph
/// reads its bound input at its build.
#[tokio::test]
async fn every_part_of_a_node_input_reaches_the_node_under_a_codec() {
    let (mut h, claimed) = harness().await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&json!({"amount": 5}))
    });
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail_with_data("USER_ERR", "declined", br#"{"decline":"05"}"#.to_vec())
    });
    h.register_builder(CHILD, 1, hands_its_input_on);
    h.register_builder(GRAPH, 1, |_| Ok(graph_of_every_part()));
    let run = h
        .start_graph_with_codec(GRAPH, 1, b"{}", Some(&SealingCodec))
        .await;
    let _ = h.drive_until_quiescent(Some(&SealingCodec), 40).await;
    send_go(&h, GRAPH, run, br#"{"by":"alice"}"#).await;
    let _ = h.drive_until_quiescent(Some(&SealingCodec), 40).await;

    let consumed = input_of(&claimed, "t.b").expect("the consumer was claimed");
    let consumed = consumed.map(|text| {
        let mut input: Value = serde_json::from_str(&text).expect("the input is JSON");
        // The end time of the failed node is the time of this run.
        let _ended_at = input["ends"][0]["ended_at"].take();
        input
    });
    assert_eq!(
        consumed,
        Ok(json!({
            "note": "kept",
            "charge": {"amount": 5},
            "go": {"by": "alice"},
            "ends": [
                {
                    "kind": "err", "code": "USER_ERR", "message": "declined",
                    "data": {"decline": "05"}, "ended_at": null, "cancel_cause": null,
                    "deadline_cause": null,
                },
                {"kind": "ok", "value": {"by": "alice"}},
            ],
        }))
    );
    assert_eq!(
        input_of(&claimed, "t.c"),
        Some(Ok(r#"{"charge":{"amount":5}}"#.to_owned())),
        "the child graph read its input and handed it on"
    );
    let ended = h.read_run(run, Some(&SealingCodec)).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    h.teardown().await;
}

/// Every input that `run` and its nodes store, with the column that holds it.
async fn stored_inputs_of(h: &GraphTestHarness, run: Uuid) -> Vec<(String, Vec<u8>)> {
    h.db.client()
        .query(
            "SELECT 'step ' || step_seq, static_input FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND static_input IS NOT NULL \
             UNION ALL \
             SELECT 'task run of step ' || step_seq, input FROM perennial.perennial_task_runs \
             WHERE workflow_run_id = $1 \
             UNION ALL \
             SELECT 'run', input FROM perennial.perennial_workflow_runs \
             WHERE id = $1 OR parent_workflow_run_id = $1 \
             ORDER BY 1",
            &[&run],
        )
        .await
        .expect("read the stored inputs")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// A task with no input, a task and a child with a static input, and a task
/// with a static input and a bound field.
fn graph_of_written_inputs() -> GraphBlueprint {
    let card = Some(plain_stored(br#"{"card":"4111"}"#));
    let mut root = GraphTaskNodeSpec::new("t.b");
    root.static_input.clone_from(&card);
    let mut child = GraphChildNodeSpec::new(CHILD);
    child.static_input.clone_from(&card);
    let mut bound = task_of("t.d", vec![value_of("first", 1)]);
    bound.static_input = card;
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "no_input", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "root", root, vec![]),
            GraphNodeSpec::child(3, "child", child, vec![]),
            GraphNodeSpec::task(4, "bound", bound, vec![GraphEdge::succeeded(1)]),
        ],
        end: GraphEndRule::all_of(
            None,
            vec![
                GraphEdge::succeeded(2),
                GraphEdge::succeeded(3),
                GraphEdge::succeeded(4),
            ],
        ),
    }
}

/// The input that a builder writes for a node is a user value: the step row,
/// the task run and the child run store it through the codec, and so does a
/// node with no input at all.
#[tokio::test]
async fn an_input_that_a_builder_writes_is_stored_through_the_codec() {
    let (mut h, claimed) = harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    h.register_builder(CHILD, 1, hands_its_input_on);
    h.register_builder(GRAPH, 1, |_| Ok(graph_of_written_inputs()));
    let run = h
        .start_graph_with_codec(GRAPH, 1, b"{}", Some(&SealingCodec))
        .await;
    let _ = h.drive_until_quiescent(Some(&SealingCodec), 40).await;

    let stored = stored_inputs_of(&h, run).await;
    assert_eq!(
        stored.len(),
        8,
        "3 step rows, 3 task runs, 2 runs: {stored:?}"
    );
    let outside_the_codec: Vec<&str> = stored
        .iter()
        .filter(|(_, bytes)| bytes.first() != Some(&CODEC_HEADER_CUSTOM))
        .map(|(column, _)| column.as_str())
        .collect();
    assert_eq!(outside_the_codec, Vec::<&str>::new());
    let context = CodecContext::new(CodecRole::Input, CodecRoot::workflow_run(run));
    for (column, bytes) in &stored {
        let plain = decode_stored_bytes(Some(&SealingCodec), bytes, &context);
        assert!(plain.is_ok(), "{column}: {plain:?}");
    }
    let card = || Some(Ok(r#"{"card":"4111"}"#.to_owned()));
    assert_eq!(input_of(&claimed, "t.b"), card());
    assert_eq!(input_of(&claimed, "t.c"), card());
    assert_eq!(
        input_of(&claimed, "t.d"),
        Some(Ok(r#"{"card":"4111","first":1}"#.to_owned()))
    );
    let ended = h.read_run(run, Some(&SealingCodec)).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    h.teardown().await;
}

/// [`SealingCodec`] whose key service is down for one operation on the values of
/// one role.
struct KeyServiceDown {
    operation: CodecOperation,
    role: CodecRole,
    is_down: AtomicBool,
}

impl KeyServiceDown {
    fn ask(&self, operation: CodecOperation, context: &CodecContext) {
        let refuses = operation == self.operation && context.role == self.role;
        assert!(
            !(refuses && self.is_down.load(Ordering::SeqCst)),
            "the key service is down"
        );
    }
}

impl ValueCodec for KeyServiceDown {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        self.ask(CodecOperation::Encode, context);
        SealingCodec.encode(data, context)
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        self.ask(CodecOperation::Decode, context);
        SealingCodec.decode(data, context)
    }
}

/// A codec that fails on the input of the run, on the static input of a node at
/// the build, or on the value that a node binds makes the run due again after a
/// delay, also while a ready step or an inbox item waits. It quarantines nothing,
/// and the run completes when the codec works.
#[tokio::test]
async fn a_codec_that_fails_on_a_value_of_a_graph_makes_the_run_due_again() {
    for (operation, role) in [
        (CodecOperation::Decode, CodecRole::Input),
        (CodecOperation::Encode, CodecRole::Input),
        (CodecOperation::Decode, CodecRole::Output),
    ] {
        let (mut h, claimed) = harness().await;
        h.install_test_clock().await;
        h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
        h.register_builder(CHILD, 1, hands_its_input_on);
        h.register_builder(GRAPH, 1, |_| Ok(graph_of_written_inputs()));
        let run = h
            .start_graph_with_codec(GRAPH, 1, b"{}", Some(&SealingCodec))
            .await;
        let codec = KeyServiceDown {
            operation,
            role,
            is_down: AtomicBool::new(true),
        };

        // An inbox item that came before the build of the graph.
        send_go(&h, GRAPH, run, b"{}").await;

        let failing = h.drive_until_quiescent(Some(&codec), 40).await;
        assert!(
            failing.wake_ups_executed <= 6,
            "{operation:?} {role:?}: the run waits for the delay: {failing:?}"
        );
        let waits = h.read_run(run, Some(&SealingCodec)).await;
        assert_eq!(
            waits.run.state,
            WorkflowRunState::Active,
            "{operation:?} {role:?}"
        );
        assert!(waits.run.quarantine.is_none(), "{operation:?} {role:?}");
        assert_eq!(input_of(&claimed, "t.d"), None, "the bound node waits");

        codec.is_down.store(false, Ordering::SeqCst);
        h.advance_clock(6).await;
        let _ = h.drive_until_quiescent(Some(&codec), 40).await;
        let ended = h.read_run(run, Some(&SealingCodec)).await;
        assert_eq!(
            ended.run.state,
            WorkflowRunState::Completed,
            "{operation:?} {role:?}"
        );
        h.teardown().await;
    }
}

/// A codec that raises when it encodes a value that holds `refuse`.
struct RefusingCodec;

impl ValueCodec for RefusingCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        assert!(
            !data.windows(6).any(|window| window == b"refuse"),
            "the codec refuses the value"
        );
        SealingCodec.encode(data, context)
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        SealingCodec.decode(data, context)
    }
}

/// A static input that the codec does not encode stops the build before it
/// writes a step: the run is due again after the delay, and the next build runs
/// when the codec takes the value.
#[tokio::test]
async fn a_static_input_that_the_codec_does_not_encode_writes_no_step() {
    let (mut h, claimed) = harness().await;
    h.install_test_clock().await;
    h.register_builder(GRAPH, 1, |_| {
        let mut root = GraphTaskNodeSpec::new("t.b");
        root.static_input = Some(plain_stored(br#"{"text":"refuse"}"#));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "root", root, vec![])],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h
        .start_graph_with_codec(GRAPH, 1, b"{}", Some(&RefusingCodec))
        .await;
    let refused = h.pump_one_wake_up(Some(&RefusingCodec)).await;
    assert!(
        matches!(refused, Some((_, GraphWakeUpOutcome::ReArmed { .. }))),
        "{refused:?}"
    );
    assert_eq!(stored_inputs_of(&h, run).await.len(), 1, "no step, one run");

    h.advance_clock(6).await;
    let _ = h.drive_until_quiescent(Some(&SealingCodec), 20).await;
    assert_eq!(
        input_of(&claimed, "t.b"),
        Some(Ok(r#"{"text":"refuse"}"#.to_owned()))
    );
    let ended = h.read_run(run, Some(&SealingCodec)).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    h.teardown().await;
}

/// A stored part that no codec can read quarantines the run at the start of the
/// node that takes it: no node runs without its input.
#[tokio::test]
async fn a_part_with_an_unknown_header_quarantines_the_run() {
    let (mut h, claimed) = harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let consumer = task_of("t.b", vec![value_of("earlier", 1)]);
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "producer", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "consumer", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2)]),
        })
    });
    let run = h
        .start_graph_with_codec(GRAPH, 1, b"{}", Some(&SealingCodec))
        .await;
    let _ = h.pump_one_wake_up(Some(&SealingCodec)).await;
    let producer = h.claim_and_begin_one_task().await.expect("the producer");
    let output = TaskHandlerOutcome::ok_json(&json!(1));
    h.finish_running_attempt(&producer, output, Some(&SealingCodec))
        .await;
    let broken =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_run_step_outcomes \
                 SET envelope = set_byte(envelope, 0, 9) WHERE step_seq = 1",
                &[],
            )
            .await
            .expect("break the stored output");
    assert_eq!(broken, 1);

    let quarantined = h.pump_one_wake_up(Some(&SealingCodec)).await;
    assert!(
        matches!(
            quarantined,
            Some((
                _,
                GraphWakeUpOutcome::Quarantined {
                    reason: QuarantineReason::RecordUnreadable,
                    ..
                }
            ))
        ),
        "{quarantined:?}"
    );
    let stopped = h.read_run(run, Some(&SealingCodec)).await;
    assert_eq!(stopped.run.state, WorkflowRunState::Quarantined);
    assert_eq!(input_of(&claimed, "t.b"), None);
    h.teardown().await;
}

/// A task and a child that take two outputs of 602 bytes, a root with a static
/// input above 1,100 bytes, and a last task that takes the outcomes of the three.
fn nodes_above_the_limit() -> GraphBlueprint {
    let both = || NodeInputBinding::ValuesOf {
        field: "both".to_owned(),
        source_step_seqs: vec![1, 2],
    };
    let after_both = || vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)];
    let mut wide = GraphTaskNodeSpec::new("t.c");
    let text = format!(r#"{{"text":"{}"}}"#, "x".repeat(1_100));
    wide.static_input = Some(plain_stored(text.as_bytes()));
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "second", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(3, "task", task_of("t.b", vec![both()]), after_both()),
            GraphNodeSpec::child(4, "child", child_of(CHILD, vec![both()]), after_both()),
            GraphNodeSpec::task(5, "root", wide, vec![]),
            GraphNodeSpec::task(
                6,
                "last",
                task_of("t.d", vec![outcomes_of("ends", vec![3, 4, 5])]),
                vec![
                    GraphEdge::ended(3),
                    GraphEdge::ended(4),
                    GraphEdge::ended(5),
                ],
            ),
        ],
        end: GraphEndRule::all_of(Some(6), vec![GraphEdge::succeeded(6)]),
    }
}

/// A node whose input is above the stored value limit fails with
/// `STEP_INPUT_REFUSED`, before any work of it exists: a task, a child, and a
/// root of the build. The nodes that wait for its end run, and the end join
/// decides the end of the run.
#[tokio::test]
async fn an_input_above_the_stored_value_limit_fails_its_node_and_the_run_goes_on() {
    let (mut h, claimed) = harness().await;
    h.db.client()
        .batch_execute("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .await
        .expect("lower the stored value limit");
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&json!("x".repeat(600)))
    });
    h.register_builder(CHILD, 1, hands_its_input_on);
    h.register_builder(GRAPH, 1, |_| Ok(nodes_above_the_limit()));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 40).await;

    let ended = h.read_run(run, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    let refused = BuiltInCode::StepInputRefused.as_str();
    for node in ["task", "child", "root"] {
        let step = step_of(&h, run, node).await;
        assert_eq!(failed_code(&step), Some(refused), "{node}: {step:?}");
        assert_eq!(step.task_run_id, None, "{node} has no task run");
        assert_eq!(step.child_workflow_run_id, None, "{node} has no child run");
    }
    let last = input_of(&claimed, "t.d")
        .expect("the last node was claimed")
        .expect("its input reads");
    let last: Value = serde_json::from_str(&last).expect("the input is JSON");
    let codes: Vec<&Value> = (0..3_usize).map(|end| &last["ends"][end]["code"]).collect();
    assert_eq!(codes, vec![&json!(refused); 3]);
    h.teardown().await;
}

/// The result of `run` as a client with the codec reads it, or the text of the
/// refusal of the read.
async fn result_of(h: &GraphTestHarness, run: Uuid) -> Result<Option<DecodedValue>, String> {
    let class = Some(h.workflow_class_id);
    let codec: &dyn ValueCodec = &SealingCodec;
    match read_workflow_run(&h.pool, StatementLog::Off, run, class, Some(codec)).await {
        Ok(WorkflowReadOutcome::Found(detail)) => Ok(detail.result_or_error),
        Ok(WorkflowReadOutcome::Absent(reason)) => panic!("run {run} is absent: {reason:?}"),
        Err(refused) => Err(refused.to_string()),
    }
}

/// The result of a run whose output node waits for a signal is an output: a
/// client reads it, and a parent that ran the graph as a child gives it to its
/// next node.
#[tokio::test]
async fn the_payload_of_a_signal_as_the_output_of_a_run_is_stored_as_an_output() {
    let (mut h, claimed) = harness().await;
    h.register_builder(APPROVAL, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![wait_for_go(1)],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder(GRAPH, 1, |_| {
        let approval = GraphChildNodeSpec::new(APPROVAL);
        let consumer = task_of("t.b", vec![value_of("approval", 1)]);
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "approval", approval, vec![]),
                GraphNodeSpec::task(2, "consumer", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(
                Some(1),
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            ),
        })
    });
    let parent = h
        .start_graph_with_codec(GRAPH, 1, b"{}", Some(&SealingCodec))
        .await;
    let _ = h.drive_until_quiescent(Some(&SealingCodec), 20).await;
    let child = child_run_of(&h, parent).await;
    let payload = br#"{"by":"alice"}"#;
    send_go(&h, APPROVAL, child, payload).await;
    let _ = h.drive_until_quiescent(Some(&SealingCodec), 40).await;

    let output = Ok(Some(DecodedValue::Decoded(payload.to_vec())));
    assert_eq!(result_of(&h, child).await, output, "the child run");
    assert_eq!(
        input_of(&claimed, "t.b"),
        Some(Ok(r#"{"approval":{"by":"alice"}}"#.to_owned()))
    );
    assert_eq!(result_of(&h, parent).await, output, "the parent run");
    h.teardown().await;
}
