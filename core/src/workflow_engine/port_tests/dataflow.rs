//! Live PostgreSQL tests for graph dataflow: `node.value()`, `values_of()`,
//! `node.outcome()`, `outcomes_of()`, `NodeSkipped` inspection without
//! downstream skipping, arbitrary-precision JSON byte preservation, opaque
//! custom-`ValueCodec` byte copying without decoding, and atomic `publish_as`.

use std::sync::{Arc, Mutex};

use serde_json::json;

use crate::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome, WorkflowStepState};
use crate::catalog::{QuarantineReason, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::core::value_codec::{
    CodecContext, CodecRole, CodecRoot, ValueCodec, CODEC_HEADER_CUSTOM,
};
use crate::workflow_engine::args_merge::{NodeInputBinding, UpstreamStepOutcome};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    plain_stored, GraphTestHarness, HarnessConfig, TaskExecContext, TaskHandlerOutcome,
    WorkflowSpecConfig, XorCodec,
};
use crate::workflow_engine::quarantine::{render_quarantine_detail, QuarantineDetail};

#[tokio::test]
async fn outcome_inspector_receives_node_skipped_without_skipping() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("USER_ERR", "root failure")
    });
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("never_runs")));
    h.on_task("t.b", |ctx: &TaskExecContext| {
        let j = ctx.plain_json();
        TaskHandlerOutcome::ok_json(&j)
    });

    h.register_builder("wf.main", 1, |_| {
        let mut inspector = GraphTaskNodeSpec::new("t.b");
        inspector
            .input_bindings
            .push(NodeInputBinding::NodeOutcome {
                field: "fail_out".to_owned(),
                source_step_seq: 1,
            });
        inspector
            .input_bindings
            .push(NodeInputBinding::NodeOutcome {
                field: "skip_out".to_owned(),
                source_step_seq: 2,
            });
        inspector.input_bindings.push(NodeInputBinding::OutcomesOf {
            field: "all_outs".to_owned(),
            source_step_seqs: vec![1, 2],
        });

        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "failing", GraphTaskNodeSpec::new("t.fail"), vec![]),
                // Requires failing to succeed -> SKIPPED!
                GraphNodeSpec::task(
                    2,
                    "skipped_mid",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
                // Uses .ended() on both -> runs and inspects err + skipped!
                GraphNodeSpec::task(
                    3,
                    "inspector",
                    inspector,
                    vec![GraphEdge::ended(1), GraphEdge::ended(2)],
                ),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    let DecodedValue::Decoded(raw) = detail.result_or_error.expect("output present") else {
        panic!("expected decoded output");
    };
    let parsed: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(parsed["fail_out"]["kind"], "err");
    assert_eq!(parsed["fail_out"]["code"], "USER_ERR");
    assert_eq!(parsed["skip_out"]["kind"], "skipped");
    assert_eq!(parsed["all_outs"][0]["kind"], "err");
    assert_eq!(parsed["all_outs"][1]["kind"], "skipped");

    let skipped_step = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("skipped_mid".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found skipped_mid, got {other:?}"),
    };
    assert_eq!(skipped_step.state, WorkflowStepState::Skipped);

    h.teardown().await;
}

#[tokio::test]
async fn plain_json_dataflow_preserves_arbitrary_precision_number_bytes_verbatim() {
    let mut h = GraphTestHarness::default_harness().await;
    let high_precision = br#"{"amount":123456789012345678901234567890.000000100}"#;
    let observed_text = Arc::new(Mutex::new(String::new()));
    let obs_clone = Arc::clone(&observed_text);

    h.on_task("t.a", move |_| TaskHandlerOutcome::ok_bytes(high_precision));
    h.on_task("t.b", move |ctx: &TaskExecContext| {
        let text = ctx.plain_text();
        *obs_clone.lock().unwrap() = text.clone();
        TaskHandlerOutcome::ok_bytes(text.into_bytes())
    });

    h.register_builder("wf.main", 1, |_| {
        let mut consumer = GraphTaskNodeSpec::new("t.b");
        consumer.static_input = Some(plain_stored(br#"{"tag":"keep"}"#));
        consumer.input_bindings.push(NodeInputBinding::NodeValue {
            field: "upstream".to_owned(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "producer", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "consumer", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let captured = observed_text.lock().unwrap().clone();
    assert!(
        captured.contains("123456789012345678901234567890.000000100"),
        "expected raw JSON digits preserved byte-for-byte, got: {captured}"
    );
    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);

    h.teardown().await;
}

/// A codec that frames each value with its role: a whole-value binding must
/// decode the upstream result for the `Output` role and encode the node input
/// again for the `Input` role, never copy the output bytes across roles.
#[derive(Clone, Copy)]
struct RoleFramedCodec;

impl ValueCodec for RoleFramedCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let mut framed = format!("{}:", context.role.as_str()).into_bytes();
        framed.extend_from_slice(data);
        framed
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        let prefix = format!("{}:", context.role.as_str());
        data.strip_prefix(prefix.as_bytes()).map(<[u8]>::to_vec)
    }
}

#[tokio::test]
async fn a_whole_value_binding_reencodes_its_plain_value_for_the_input_role() {
    let mut h = GraphTestHarness::default_harness().await;
    let codec = RoleFramedCodec;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_bytes(br#"{"n":7}"#.to_vec())
    });
    h.on_task("t.b", move |ctx: &TaskExecContext| {
        assert_eq!(ctx.raw_input.first().copied(), Some(CODEC_HEADER_CUSTOM));
        let plain = codec
            .decode(
                &ctx.raw_input[1..],
                &CodecContext::new(CodecRole::Input, ctx.tree_root),
            )
            .expect("the node input is encoded for the Input role");
        assert_eq!(plain, br#"{"n":7}"#);
        TaskHandlerOutcome::ok_bytes(b"null".to_vec())
    });
    h.register_builder("wf.main", 1, |_| {
        let mut consumer = GraphTaskNodeSpec::new("t.b");
        consumer.input_bindings.push(NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "producer", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "consumer", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    let run_id = h
        .start_graph_with_codec("wf.main", 1, b"{\"seed\":1}", Some(&codec))
        .await;
    let _ = h.drive_until_quiescent(Some(&codec), 50).await;
    let detail = h.read_run(run_id, Some(&codec)).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    h.teardown().await;
}

#[tokio::test]
async fn custom_value_codec_bytes_are_copied_opaquely_without_engine_decoding() {
    let mut h = GraphTestHarness::default_harness().await;
    let codec = XorCodec::new(0x5A);
    let secret_payload = br#"{"secret":"do_not_decode_in_engine","n":999}"#;

    let observed_bag_bytes: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
    let obs_clone = Arc::clone(&observed_bag_bytes);

    h.on_task("t.a", move |_| TaskHandlerOutcome::ok_bytes(secret_payload));
    h.on_task("t.b", move |ctx: &TaskExecContext| {
        // Downstream receives an opaque HGI1 input bag containing the EXACT 0x01 ciphertext bytes!
        let bag = ctx.opaque_bag();
        let field_entry = bag
            .fields
            .iter()
            .find(|f| f.field == "upstream")
            .expect("upstream field in HGI1 bag");
        let copied_bytes = match field_entry.entries.first().expect("one upstream entry") {
            UpstreamStepOutcome::Succeeded { stored_value, .. } => stored_value.clone(),
            other => panic!("expected Succeeded opaque entry, got {other:?}"),
        };
        *obs_clone.lock().unwrap() = Some(copied_bytes.clone());

        // Consumer decrypts with its own codec and emits a new secret value.
        assert_eq!(copied_bytes[0], CODEC_HEADER_CUSTOM);
        let decoded = codec
            .decode(
                &copied_bytes[1..],
                &CodecContext::new(CodecRole::Output, ctx.tree_root),
            )
            .unwrap();
        assert_eq!(decoded, secret_payload);
        TaskHandlerOutcome::ok_bytes(br#"{"final":"encrypted_ok"}"#)
    });

    h.register_builder("wf.main", 1, |_| {
        let mut consumer = GraphTaskNodeSpec::new("t.b");
        consumer.input_bindings.push(NodeInputBinding::NodeValue {
            field: "upstream".to_owned(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "producer", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "consumer", consumer, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run_id = h
        .start_graph_with_codec("wf.main", 1, br#"{"seed":1}"#, Some(&codec))
        .await;
    // Notice: drive wake-ups with `codec = Some(&codec)` for root input decode during build,
    // while downstream step assembly NEVER decodes producer's 0x01 output bytes!
    let _ = h.drive_until_quiescent(Some(&codec), 50).await;

    let copied = observed_bag_bytes
        .lock()
        .unwrap()
        .clone()
        .expect("consumer observed opaque bytes");
    let expected_cipher = codec.encode(
        secret_payload,
        &CodecContext::new(CodecRole::Output, CodecRoot::workflow_run(run_id)),
    );
    assert_eq!(copied[0], CODEC_HEADER_CUSTOM);
    assert_eq!(&copied[1..], expected_cipher.as_slice());

    let detail = h.read_run(run_id, Some(&codec)).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(
            br#"{"final":"encrypted_ok"}"#.to_vec()
        ))
    );

    h.teardown().await;
}

/// A node that publishes its output under a name that its workflow does not
/// declare is a build problem: the first wake-up quarantines the run with
/// `GRAPH_BUILD_REFUSED`, whose detail names `PUBLISHED_VALUE_NOT_DECLARED`,
/// and writes no step. The value is never dropped in silence.
#[tokio::test]
async fn a_node_that_publishes_under_an_undeclared_name_refuses_the_build() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.pub").with_published_value("stage_result"));
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&json!({"progress": 50}))
    });
    h.register_builder("wf.pub", 1, |_| {
        let mut step_a = GraphTaskNodeSpec::new("t.a");
        step_a.publish_as = Some("not_declared".to_owned());
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "a", step_a, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run_id = h.start_graph("wf.pub", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Quarantined);
    assert_eq!(
        detail.run.quarantine_reason,
        Some(QuarantineReason::GraphBuildRefused)
    );
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT quarantine_detail, \
                    (SELECT count(*) FROM horsies.horsies_workflow_run_steps WHERE workflow_run_id = $1) \
             FROM horsies.horsies_workflow_runs WHERE id = $1",
            &[&run_id],
        )
        .await
        .expect("read the run");
    let stored: Vec<u8> = row.get(0);
    let refusal = QuarantineDetail::decode(&stored).expect("the detail reads");
    assert!(
        render_quarantine_detail(&refusal).contains("PUBLISHED_VALUE_NOT_DECLARED"),
        "{refusal:?}"
    );
    assert_eq!(row.get::<_, i64>(1), 0, "the refused build wrote no step");

    h.teardown().await;
}

#[tokio::test]
async fn publish_as_records_published_value_atomically_on_step_success() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.pub").with_published_value("stage_result"));
    let mut h = GraphTestHarness::new(cfg).await;

    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&json!({"progress": 50}))
    });
    h.on_task("t.b", |_| {
        TaskHandlerOutcome::ok_json(&json!({"done": true}))
    });

    h.register_builder("wf.pub", 1, |_| {
        let mut step_a = GraphTaskNodeSpec::new("t.a");
        step_a.publish_as = Some("stage_result".to_owned());
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", step_a, vec![]),
                GraphNodeSpec::task(
                    2,
                    "b",
                    GraphTaskNodeSpec::new("t.b"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run_id = h.start_graph("wf.pub", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);

    // Verify published value row points to step_seq = 1!
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT p.step_seq, vn.name \
             FROM horsies.horsies_workflow_run_published_values p \
             JOIN horsies.horsies_value_names vn ON vn.value_name_id = p.value_name_id \
             WHERE p.workflow_run_id = $1",
            &[&run_id],
        )
        .await
        .expect("published value row missing");
    let step_seq: i32 = row.get("step_seq");
    let val_name: String = row.get("name");
    assert_eq!(step_seq, 1);
    assert_eq!(val_name, "stage_result");

    h.teardown().await;
}
