//! The tests of `workflow_engine::hooks::host_input_tests` that use the layer worker.

use crate::worker_test_support::hook_attempts::begin_hook_attempts;
use perennial_core_durable::durable::frontier::{
    run_durable_wake_up, DurableContext, DurableRunOptions,
};
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::hooks::{
    begin_durable, durable_body, harness, harness_config, one_task_graph, task_target,
    workflow_target, BodyFuture,
};
use perennial_core_durable::durable_test_support::hooks_host_input::{
    complete_recording, parsed, Inputs,
};
use perennial_core_model::core::declarations::{HookTargetSpec, WorkflowForm};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::GraphTaskNodeSpec;
use std::sync::Arc;
use uuid::Uuid;

/// The plain JSON of the stored input of task run `id`.
async fn task_input(h: &GraphTestHarness, id: Uuid) -> serde_json::Value {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let stored: Vec<u8> = client
        .query_one(
            "SELECT input FROM perennial.perennial_task_runs WHERE id = $1",
            &[&id],
        )
        .await
        .expect("task run")
        .get(0);
    parsed(&stored[1..])
}

#[tokio::test]
async fn the_begin_of_a_run_hook_task_run_gives_its_host_the_run_end_as_the_end_hook_input_text() {
    let h = harness().await;
    let run = h.start_graph("dur.with_hooks", 1, br#"{"n":1}"#).await;
    let begun = begin_durable(&h).await;
    let body = durable_body(|_ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"42".to_vec())) })
    });
    let _ended = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("wake-up");
    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    assert_eq!(begun_attempts[0].attempt.origin, 6);
    let text = parsed(&begun_attempts[0].input);
    assert_eq!(text["end_hook_input"], 2);
    assert_eq!(text["subject"], "RUN_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["workflow_name"], "dur.with_hooks");
    assert_eq!(text["workflow_version"], 1);
    assert_eq!(text["input"], serde_json::json!({"n": 1}));
    assert_eq!(text["end_kind"], "COMPLETED");
    assert_eq!(text["end_cause"], serde_json::json!({"kind": "NONE"}));
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 42})
    );
    assert_eq!(
        text["end_request"],
        serde_json::json!({"kind": "NOT_REQUESTED"})
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_begin_of_a_step_hook_task_run_gives_its_host_the_step_end_as_the_end_hook_input_text()
{
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![task_target("t.hook", None)];
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"5".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");
    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    assert_eq!(begun_attempts[0].attempt.origin, 5);
    let step_task = running.claimed.task_run_id;
    let text = parsed(&begun_attempts[0].input);
    assert_eq!(text["subject"], "STEP_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["step_seq"], 1);
    assert_eq!(text["step_state"], "SUCCEEDED");
    assert_eq!(text["end_cause"], serde_json::json!({"kind": "NONE"}));
    assert_eq!(
        text["work"],
        serde_json::json!({
            "kind": "TASK_RUN", "id": step_task.to_string(), "superseded_attempts": 0
        })
    );
    assert_eq!(text["input"], task_input(&h, step_task).await);
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 5})
    );
    assert!(text["ended_at"].is_string(), "the step's end time");
    h.teardown().await;
}

/// A durable function `name` with the run hooks `hooks`.
fn durable_with_run_hooks(name: &str, hooks: Vec<HookTargetSpec>) -> WorkflowSpecConfig {
    let mut spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    };
    for hook in hooks {
        spec = spec.with_run_hook(hook);
    }
    spec
}

/// Runs the next due wake-up with a code that starts a new segment with
/// `carry`: the run's id.
async fn start_new_segment(h: &GraphTestHarness, carry: &'static [u8]) -> Uuid {
    let begun = begin_durable(h).await;
    let body = durable_body(|ctx| {
        Box::pin(async move { ctx.new_segment(carry.to_vec(), None) }) as BodyFuture<'_>
    });
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("wake-up");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::NewSegment { new_segment: 2, .. }
        ),
        "{report:?}"
    );
    begun.workflow_run_id
}

/// The second segment of a hook workflow run gets the carry that the first
/// one returned. A task hook of that run gets the same carry as the input of
/// its subject: a worker that cannot read it stops its claim loop.
#[tokio::test]
async fn a_new_segment_of_a_hook_workflow_run_gives_its_carry_to_the_body_and_to_the_hooks_of_the_run(
) {
    let cfg = harness_config()
        .with_workflow(durable_with_run_hooks(
            "dur.watched",
            vec![workflow_target("dur.audit")],
        ))
        .with_workflow(durable_with_run_hooks(
            "dur.audit",
            vec![task_target("t.hook", None)],
        ));
    let h = GraphTestHarness::new(cfg).await;
    let _watched = h.start_graph("dur.watched", 1, br#"{"n":1}"#).await;
    let inputs: Inputs = Arc::default();
    let _watched = complete_recording(&h, &inputs, b"7").await;

    let audit = start_new_segment(&h, br#"{"round":2}"#).await;
    let second = complete_recording(&h, &inputs, b"8").await;
    assert_eq!(second, audit, "the hook run goes on in its second segment");
    assert_eq!(
        parsed(&inputs.lock().expect("inputs")[1]),
        serde_json::json!({"round": 2}),
        "the body of the second segment gets the carry"
    );

    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    let task_text = parsed(&begun_attempts[0].input);
    assert_eq!(task_text["run_id"], audit.to_string());
    assert_eq!(task_text["input"], serde_json::json!({"round": 2}));
    h.teardown().await;
}

#[tokio::test]
async fn a_run_hook_of_a_hook_run_gives_its_task_and_workflow_targets_the_hook_runs_own_input_text_as_the_subjects_input(
) {
    let cfg = harness_config()
        .with_workflow(durable_with_run_hooks(
            "dur.chain_first",
            vec![workflow_target("dur.chain_middle")],
        ))
        .with_workflow(durable_with_run_hooks(
            "dur.chain_middle",
            vec![
                task_target("t.hook", None),
                workflow_target("dur.chain_last"),
            ],
        ))
        .with_workflow(durable_with_run_hooks("dur.chain_last", vec![]));
    let h = GraphTestHarness::new(cfg).await;
    let first = h.start_graph("dur.chain_first", 1, br#"{"n":1}"#).await;
    let inputs: Inputs = Arc::default();
    let _first = complete_recording(&h, &inputs, b"7").await;
    let middle = complete_recording(&h, &inputs, b"8").await;
    let middle_input = parsed(&inputs.lock().expect("inputs")[1]);
    assert_eq!(middle_input["run_id"], first.to_string());
    assert_eq!(middle_input["input"], serde_json::json!({"n": 1}));

    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    let task_text = parsed(&begun_attempts[0].input);
    assert_eq!(task_text["subject"], "RUN_END");
    assert_eq!(task_text["run_id"], middle.to_string());
    assert_eq!(task_text["workflow_name"], "dur.chain_middle");
    assert_eq!(
        task_text["input"], middle_input,
        "the subject's input is the hook run's own input text"
    );
    assert_eq!(
        task_text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 8})
    );

    let _last = complete_recording(&h, &inputs, b"9").await;
    let last_input = parsed(&inputs.lock().expect("inputs")[2]);
    assert_eq!(
        last_input, task_text,
        "the workflow target receives the same text"
    );
    h.teardown().await;
}
