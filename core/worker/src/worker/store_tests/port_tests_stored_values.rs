//! The tests of `workflow_engine::port_tests::stored_values` that use the layer worker.

use perennial_core_durable::durable::graph_steps::GraphWakeUpOutcome;
use perennial_core_durable::durable_test_support::graph_harness::{plain_stored, SealingCodec};
use perennial_core_durable::durable_test_support::stored_values::{
    harness, input_of, stored_inputs_of, GRAPH,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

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
