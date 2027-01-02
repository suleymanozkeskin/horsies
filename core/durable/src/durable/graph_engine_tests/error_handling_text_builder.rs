//! The tests of `workflow_engine::port_tests::error_handling::text_builder` that use the layer durable.

use crate::durable::graph_steps::GraphWakeUpOutcome;
use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use perennial_core_model::catalog::{GraphBuildStage, QuarantineReason, WorkflowRunState};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::workflow_engine::graph_blueprint_data::{
    GraphTextBuilder, GraphTextFailure, GraphTextFuture, TextGraphBuilder,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBuildContext, GraphInputUnreadable,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::quarantine::detail::QuarantineDetail;
use serde_json::json;
use std::sync::Arc;

struct FixedText(String);

impl GraphTextBuilder for FixedText {
    fn build_text<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
        Box::pin(std::future::ready(Ok(self.0.clone())))
    }
}

/// A builder whose declared input type does not read the stored input.
struct OtherInputType;

impl GraphTextBuilder for OtherInputType {
    fn build_text<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
        Box::pin(std::future::ready(Err(GraphTextFailure::InputUnreadable(
            GraphInputUnreadable {
                declared_type: "Month".to_owned(),
                cause: "expected int, got str".to_owned(),
            },
        ))))
    }
}

fn one_task_text(extra_field: bool) -> String {
    let mut body = json!({
        "task_name": "t.a",
        "queue_override": null,
        "priority_override": null,
        "static_input_json": null,
        "input_bindings": [],
        "publish_as": null,
        "end_hooks": [],
        "run_limit_key_field": null,
        "limit_key_json": null,
        "deadline": null,
        "among": null,
    });
    if extra_field {
        body["max_atempts"] = json!(2);
    }
    let body = json!({"TASK": body});
    json!({
        "data_version": perennial_core_store::workflow_engine::graph_blueprint_data::GRAPH_BLUEPRINT_DATA_VERSION,
        "nodes": [{
            "step_seq": 1,
            "node_id": "only",
            "waits_for": null,
            "body": body,
        }],
        "end": {
            "output_step_seq": 1,
            "completes_when": {
                "rule": "ALL_OF",
                "members": [{"STEP": {"from_step_seq": 1, "allow_failure": false}}],
            },
        },
    })
    .to_string()
}

#[tokio::test]
async fn an_input_that_the_declared_type_does_not_read_is_an_unreadable_record() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("built")));
    h.builders
        .register("wf.main", 1, Arc::new(TextGraphBuilder(OtherInputType)));
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let (_, outcome) = h.pump_one_wake_up(None).await.expect("the build wake-up");
    assert!(
        matches!(
            outcome,
            GraphWakeUpOutcome::Quarantined {
                reason: QuarantineReason::RecordUnreadable,
                ..
            }
        ),
        "{outcome:?}"
    );
    let read = h.read_run(run, None).await.run;
    assert_eq!(read.build_stage, Some(GraphBuildStage::AwaitingBuild));
    h.teardown().await;
}

#[tokio::test]
async fn refused_data_quarantines_with_the_field_path_and_valid_data_builds() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("built")));
    h.builders.register(
        "wf.main",
        1,
        Arc::new(TextGraphBuilder(FixedText(one_task_text(true)))),
    );
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let (_, outcome) = h.pump_one_wake_up(None).await.expect("the build wake-up");
    assert!(matches!(
        outcome,
        GraphWakeUpOutcome::Quarantined {
            reason: QuarantineReason::GraphBuildRefused,
            ..
        }
    ));
    let read = h.read_run(run, None).await.run;
    assert_eq!(read.build_stage, Some(GraphBuildStage::AwaitingBuild));
    assert_eq!(read.shape_id, None, "a refused build writes no shape");

    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let steps: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the step rows")
        .get(0);
    assert_eq!(steps, 0, "a refused build writes no step");
    let stored: Vec<u8> = client
        .query_one(
            "SELECT quarantine_detail FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the stored detail")
        .get(0);
    let QuarantineDetail::GraphBuildRefused {
        problem_count,
        problems,
    } = QuarantineDetail::decode(&stored).expect("a typed detail")
    else {
        panic!("expected a refused build");
    };
    assert_eq!(problem_count, 1);
    assert_eq!(problems[0].code.as_str(), "GRAPH_BLUEPRINT_DATA_REFUSED");
    assert!(
        problems[0]
            .text
            .as_str()
            .contains("nodes[0].body.TASK.max_atempts"),
        "{}",
        problems[0].text.as_str()
    );

    h.builders.register(
        "wf.main",
        1,
        Arc::new(TextGraphBuilder(FixedText(one_task_text(false)))),
    );
    h.command_applies(
        run,
        WorkflowRunCommandAction::Unblock {
            quarantine: QuarantineId::from_event_seq(
                read.quarantine_event_seq.expect("quarantine id"),
            ),
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 40).await;
    let done = h.read_run(run, None).await.run;
    assert_eq!(done.state, WorkflowRunState::Completed);
    assert_eq!(done.build_stage, Some(GraphBuildStage::Built));
}
