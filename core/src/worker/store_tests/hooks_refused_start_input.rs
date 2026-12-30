//! Live PostgreSQL tests of the input that the code of an end hook receives for a step whose start was refused: the input that the step had and the code of its refusal.

use crate::worker_test_support::hook_attempts::begin_hook_attempts;
use perennial_core_durable::durable::frontier::{
    DurableChildRequest, DurableRunOptions, DurableTaskRequest,
};
use perennial_core_durable::durable::DurableBodyResult;
use perennial_core_durable::durable_test_support::graph_harness::{
    plain_stored, GraphTestHarness, SealingCodec, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::hooks::{
    harness, harness_config, hook_task_runs, one_task_graph, task_target, workflow_target,
};
use perennial_core_durable::durable_test_support::hooks_host_input::{
    complete_recording, parsed, Inputs,
};
use perennial_core_durable::durable_test_support::hooks_refused_start::{
    hold_the_place, late_task, run_begun_with, run_of,
};
use perennial_core_model::core::declarations::{RunLimitBinding, RunLimitScope, WaitTarget};
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// The input text of each due run of `t.hook`, by the step whose end it gives.
async fn hook_texts(h: &GraphTestHarness, codec: Option<&dyn ValueCodec>) -> BTreeMap<i64, Value> {
    begin_hook_attempts(h, codec)
        .await
        .iter()
        .map(|begun| parsed(&begun.input))
        .map(|text| (text["step_seq"].as_i64().expect("a step"), text))
        .collect()
}

/// Checks the members of the text of the refused step `step_seq` of `run`, but for
/// its input.
fn assert_refused_step(text: &Value, run: Uuid, step_seq: i64, code: &str) {
    assert_eq!(text["end_hook_input"], 2, "{text}");
    assert_eq!(text["subject"], "STEP_END", "{text}");
    assert_eq!(text["run_id"], run.to_string(), "{text}");
    assert_eq!(text["step_seq"], step_seq, "{text}");
    assert_eq!(text["step_state"], "FAILED", "{text}");
    assert_eq!(text["work"], json!({"kind": "NO_RUN"}), "{text}");
    assert_eq!(text["outcome"]["kind"], "ERROR", "{text}");
    assert_eq!(text["outcome"]["code"], code, "{text}");
    let cause = match code {
        "DEADLINE_PASSED_BEFORE_ATTEMPT" => json!({"kind": "DEADLINE", "code": code}),
        _ => json!({"kind": "STORED_ERROR"}),
    };
    assert_eq!(text["end_cause"], cause, "{text}");
    assert!(text["ended_at"].is_string(), "{text}");
}

/// The steps 1 and 2 of one durable run: a task with a passed deadline, and a child
/// past the tree depth.
#[tokio::test]
async fn the_hooks_of_a_late_task_and_of_a_child_past_the_depth_receive_the_input_and_the_code() {
    let h = harness().await;
    let run = run_of(&h, 32, |ctx| {
        Box::pin(async move {
            let _late = ctx.run_task(late_task(br#"{"n":1}"#, "t.hook")).await?;
            let mut deep = DurableChildRequest::new("wf.plain", br#"{"n":2}"#.to_vec());
            deep.end_hooks = vec![task_target("t.hook", None)];
            let _deep = ctx.run_child(deep).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    let texts = hook_texts(&h, None).await;
    assert_eq!(texts.len(), 2, "{texts:?}");
    assert_refused_step(&texts[&1], run, 1, "DEADLINE_PASSED_BEFORE_ATTEMPT");
    assert_eq!(texts[&1]["input"], json!({"n": 1}));
    assert_refused_step(&texts[&2], run, 2, "CHILD_DEPTH_LIMIT_REACHED");
    assert_eq!(texts[&2]["input"], json!({"n": 2}));
    h.teardown().await;
}

/// The one place of the limit is taken: the task (step 1) and the child (step 2) of
/// the run are refused.
#[tokio::test]
async fn the_hooks_of_a_task_and_a_child_that_a_full_limit_refuses_receive_the_input_and_the_code()
{
    let limit = RunLimitBinding {
        limit_name: "hooks.refuse".to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    // Its graph starts no work of the same limit: a registration refuses such a cycle.
    let limited = WorkflowSpecConfig::graph("wf.refused")
        .with_run_limit(limit)
        .with_step_definitions(vec![WaitTarget::Task("t.hook".to_owned())]);
    let config = harness_config().with_workflow(limited);
    let h = GraphTestHarness::new(config.observing_all_definitions()).await;
    hold_the_place(&h).await;
    let run = run_of(&h, 0, |ctx| {
        Box::pin(async move {
            let mut task = DurableTaskRequest::new("t.refused", br#"{"n":1}"#.to_vec());
            task.end_hooks = vec![task_target("t.hook", None)];
            let _refused = ctx.run_task(task).await?;
            let mut child = DurableChildRequest::new("wf.refused", br#"{"n":2}"#.to_vec());
            child.end_hooks = vec![task_target("t.hook", None)];
            let _refused = ctx.run_child(child).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    let texts = hook_texts(&h, None).await;
    assert_eq!(texts.len(), 2, "{texts:?}");
    for step_seq in [1, 2] {
        let text = &texts[&step_seq];
        assert_refused_step(text, run, step_seq, "RUN_LIMIT_FULL");
        assert_eq!(text["input"], json!({"n": step_seq}));
    }
    h.teardown().await;
}

fn hooked_task(task: &str, input: &[u8]) -> GraphTaskNodeSpec {
    let mut node = GraphTaskNodeSpec::new(task);
    node.static_input = Some(plain_stored(input));
    node.end_hooks = vec![task_target("t.hook", None)];
    node
}

/// Node 1 takes the one place of the limit. The start of each other node is refused:
/// the limit, a passed deadline, the tree depth, and an input above the limit of 1,024
/// bytes.
fn refused_nodes() -> GraphBlueprint {
    let mut late = hooked_task("t.a", br#"{"n":3}"#);
    late.deadline = late_task(b"1", "t.hook").deadline;
    let mut deep = GraphChildNodeSpec::new("wf.hooked");
    deep.static_input = Some(plain_stored(br#"{"n":4}"#));
    deep.end_hooks = vec![task_target("t.hook", None)];
    let wide = format!(r#"{{"text":"{}"}}"#, "x".repeat(1_100));
    let limited = hooked_task("t.refused", br#"{"n":2}"#);
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "holder", GraphTaskNodeSpec::new("t.refused"), vec![]),
            GraphNodeSpec::task(2, "limited", limited, vec![GraphEdge::ended(3)]),
            GraphNodeSpec::task(3, "late", late, vec![]),
            GraphNodeSpec::child(4, "deep", deep, vec![]),
            GraphNodeSpec::task(5, "wide", hooked_task("t.a", wide.as_bytes()), vec![]),
        ],
        end: GraphEndRule::all_of(None, (1..=5).map(GraphEdge::ended).collect()),
    }
}

/// The input of the node 5 is above the stored value limit, so no row holds it. Its
/// hook still starts, and its text has the end of the step and no input.
#[tokio::test]
async fn the_hooks_of_refused_graph_nodes_receive_the_code_and_each_input_that_a_row_may_hold() {
    let mut h = harness().await;
    h.db.client()
        .batch_execute("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .await
        .expect("lower the stored value limit");
    h.register_builder("wf.plain", 1, |_| Ok(refused_nodes()));
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    perennial_core_store::test_support::set_run_depth(h.db.client(), run, 32).await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let texts = hook_texts(&h, None).await;
    assert_eq!(texts.len(), 4, "{texts:?}");
    for (step_seq, code) in [
        (2, "RUN_LIMIT_FULL"),
        (3, "DEADLINE_PASSED_BEFORE_ATTEMPT"),
        (4, "CHILD_DEPTH_LIMIT_REACHED"),
    ] {
        assert_refused_step(&texts[&step_seq], run, step_seq, code);
        assert_eq!(texts[&step_seq]["input"], json!({"n": step_seq}));
    }
    assert_refused_step(&texts[&5], run, 5, "STEP_INPUT_REFUSED");
    assert_eq!(texts[&5].get("input"), None);
    h.teardown().await;
}

/// The hook is a workflow of each form. The durable hook run has an end hook of its
/// own, which gets the text of the refused step as the input of that run.
#[tokio::test]
async fn a_workflow_that_is_the_hook_of_a_refused_start_receives_the_same_text() {
    let mut h = harness().await;
    let built: Inputs = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&built);
    h.register_builder("wf.hooked", 1, move |ctx| {
        let plain = ctx.plain_input.clone().expect("a readable input");
        sink.lock().expect("inputs").push(plain);
        Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
    });
    let run = run_of(&h, 0, |ctx| {
        Box::pin(async move {
            let mut late = late_task(br#"{"n":1}"#, "t.hook");
            late.end_hooks = vec![workflow_target("wf.hooked")];
            let _late = ctx.run_task(late).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    let _built = h
        .pump_one_wake_up(None)
        .await
        .expect("the build of the hook");
    let text = parsed(&built.lock().expect("inputs")[0]);
    assert_refused_step(&text, run, 1, "DEADLINE_PASSED_BEFORE_ATTEMPT");
    assert_eq!(text["input"], json!({"n": 1}));

    let run = run_of(&h, 0, |ctx| {
        Box::pin(async move {
            let mut late = late_task(br#"{"n":2}"#, "t.hook");
            late.end_hooks = vec![workflow_target("dur.with_hooks")];
            let _late = ctx.run_task(late).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    let received: Inputs = Arc::default();
    let hook_run = complete_recording(&h, &received, b"7").await;
    let text = parsed(&received.lock().expect("inputs")[0]);
    assert_refused_step(&text, run, 1, "DEADLINE_PASSED_BEFORE_ATTEMPT");
    assert_eq!(text["input"], json!({"n": 2}));
    let begun = begin_hook_attempts(&h, None).await;
    assert_eq!(begun.len(), 1, "{begun:?}");
    let of_the_hook_run = parsed(&begun[0].input);
    assert_eq!(of_the_hook_run["subject"], "RUN_END");
    assert_eq!(of_the_hook_run["run_id"], hook_run.to_string());
    assert_eq!(of_the_hook_run["input"], text);
    h.teardown().await;
}

/// The hook run stores the input as the codec encoded it, and its begin decodes it.
#[tokio::test]
async fn the_input_of_a_refused_start_is_stored_for_its_hook_under_the_value_codec() {
    let h = harness().await;
    let options = DurableRunOptions {
        codec: Arc::new(SealingCodec),
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let start = h.start_graph_with_codec("dur.main", 1, b"{}", Some(&SealingCodec));
    let run = start.await;
    run_begun_with(&h, &options, |ctx| {
        Box::pin(async move {
            let _late = ctx
                .run_task(late_task(br#"{"secret":1}"#, "t.hook"))
                .await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    let stored = hook_task_runs(&h, run).await;
    assert_eq!(stored.len(), 1, "{stored:?}");
    let shows_it = stored[0].4.windows(6).any(|window| window == b"secret");
    assert!(!shows_it, "the hook run stores the plain input");
    let texts = hook_texts(&h, Some(&SealingCodec)).await;
    assert_eq!(texts[&1]["input"], json!({"secret": 1}));
    h.teardown().await;
}

/// A codec that raises when it encodes a value that holds the static input and the
/// bound value of the child node.
struct RefusesTheMergedInput;

impl ValueCodec for RefusesTheMergedInput {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let holds = |part: &[u8]| data.windows(part.len()).any(|window| window == part);
        assert!(!(holds(b"left") && holds(b"right")), "the codec refuses it");
        SealingCodec.encode(data, context)
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        SealingCodec.decode(data, context)
    }
}

/// The codec does not encode the input of a child node past the tree depth. The
/// refusal of the step stays, and the text of its hook has the end and no input.
#[tokio::test]
async fn an_input_that_the_codec_refuses_does_not_lose_the_refusal_of_a_child_past_the_depth() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut deep = GraphChildNodeSpec::new("wf.hooked");
        deep.static_input = Some(plain_stored(br#"{"text":"left"}"#));
        deep.input_bindings = vec![NodeInputBinding::NodeValue {
            field: "earlier".to_owned(),
            source_step_seq: 1,
        }];
        deep.end_hooks = vec![task_target("t.hook", None)];
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "earlier", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::child(2, "deep", deep, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(2)]),
        })
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    perennial_core_store::test_support::set_run_depth(h.db.client(), run, 32).await;
    let codec = Some(&RefusesTheMergedInput as &dyn ValueCodec);
    let _built = h.pump_one_wake_up(codec).await.expect("the build");
    let earlier = h.claim_and_begin_one_task().await.expect("the first node");
    let right = TaskHandlerOutcome::Completed(br#""right""#.to_vec());
    h.finish_running_attempt(&earlier, right, None).await;
    let _refused = h.pump_one_wake_up(codec).await.expect("the refused start");
    let texts = hook_texts(&h, codec).await;
    assert_eq!(texts.len(), 1, "{texts:?}");
    assert_refused_step(&texts[&2], run, 2, "CHILD_DEPTH_LIMIT_REACHED");
    assert_eq!(texts[&2].get("input"), None);
    h.teardown().await;
}
