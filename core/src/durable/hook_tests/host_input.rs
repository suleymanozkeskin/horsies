//! The tests of `workflow_engine::hooks::host_input_tests` that use the layer durable.

use crate::durable::frontier::{
    run_durable_wake_up, DurableContext, DurableRunOptions, DurableTaskRequest,
};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::hooks::{
    begin_durable, harness, harness_config, hooked_step_body, one_task_graph, run_one_task_graph,
    run_state_and_reason, step_count, task_target, workflow_target, BodyFuture,
};
use crate::durable_test_support::hooks_host_input::{parsed, Inputs};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::registries::RegistrationError;
use perennial_core_store::workflow_engine::graph_runtime::GraphTaskNodeSpec;
use perennial_core_store::workflow_engine::hooks::target_ids::{
    resolve_end_hook_targets, EndHookDeclarationRefusal, HookTargetCache, ResolveEndHooksError,
    HOOK_TARGET_ROWS_MAXIMUM,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

fn recording_body(sink: Inputs) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            sink.lock().expect("inputs").push(ctx.input().to_vec());
            let _value = ctx
                .run_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"0".to_vec()))
        })
    }
}

#[tokio::test]
async fn the_build_of_a_run_hook_workflow_run_gives_its_builder_the_run_end_as_the_end_hook_input_text(
) {
    let mut h = harness().await;
    let inputs: Inputs = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&inputs);
    h.register_builder("wf.hooked", 1, move |ctx| {
        let plain = ctx.plain_input.clone().expect("a readable input");
        sink.lock().expect("inputs").push(plain);
        Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
    });
    let run = h.start_graph("wf.with_hooks", 1, br#"{"order":3}"#).await;
    run_one_task_graph(&h).await;
    let _built = h.pump_one_wake_up(None).await.expect("hook build wake-up");
    let seen = inputs.lock().expect("inputs").clone();
    assert_eq!(seen.len(), 1, "one build");
    let text = parsed(&seen[0]);
    assert_eq!(text["subject"], "RUN_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["workflow_name"], "wf.with_hooks");
    assert_eq!(text["input"], serde_json::json!({"order": 3}));
    assert_eq!(text["end_kind"], "COMPLETED");
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 7}),
        "the graph run's output, the value of its output node"
    );
    h.teardown().await;
}

#[tokio::test]
async fn each_wake_up_of_a_step_hook_workflow_run_gives_its_body_the_step_end_as_the_end_hook_input_text(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![workflow_target("dur.main")];
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"8".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");
    let inputs: Inputs = Arc::new(Mutex::new(Vec::new()));
    let options = DurableRunOptions::for_test_url(h.db.url());
    let first = begin_durable(&h).await;
    let body = recording_body(Arc::clone(&inputs));
    let _suspended = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &first,
        &options,
        body,
    )
    .await
    .expect("first wake-up");
    let hook_step = h
        .claim_and_begin_one_task()
        .await
        .expect("the hook run's step");
    h.finish_running_attempt(
        &hook_step,
        TaskHandlerOutcome::Completed(b"1".to_vec()),
        None,
    )
    .await;
    let second = begin_durable(&h).await;
    let body = recording_body(Arc::clone(&inputs));
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &second,
        &options,
        body,
    )
    .await
    .expect("second wake-up");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{report:?}"
    );
    let seen = inputs.lock().expect("inputs").clone();
    assert_eq!(seen.len(), 2, "one input per wake-up");
    assert_eq!(seen[0], seen[1], "each wake-up resolves the same end");
    let text = parsed(&seen[0]);
    assert_eq!(text["subject"], "STEP_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["step_state"], "SUCCEEDED");
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 8})
    );
    h.teardown().await;
}

/// Fills `perennial_hook_targets` to [`HOOK_TARGET_ROWS_MAXIMUM`] rows: task
/// targets of `t.hook` with deadlines of 1, 2, ... microseconds.
async fn fill_hook_targets_to_the_maximum(h: &GraphTestHarness) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let task_name_id = h.ids.task_names["t.hook"];
    let _filled = client
        .execute(
            "INSERT INTO perennial.perennial_hook_targets ( \
                 hook_target_id, task_name_id, workflow_version_id, deadline_length, kind, \
                 deadline_kind \
             ) \
             SELECT nextval('perennial.perennial_hook_target_id'), $1, NULL, g * interval '1 microsecond', \
                    1, 1 \
             FROM generate_series(1, $2::int8 - (SELECT count(*) FROM perennial.perennial_hook_targets)) g",
            &[&task_name_id, &HOOK_TARGET_ROWS_MAXIMUM],
        )
        .await
        .expect("fill the hook targets");
}

async fn hook_target_count(h: &GraphTestHarness) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one("SELECT count(*) FROM perennial.perennial_hook_targets", &[])
        .await
        .expect("count")
        .get(0)
}

async fn quarantine_detail(h: &GraphTestHarness, run: Uuid) -> Vec<u8> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT quarantine_detail FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run")
        .get(0)
}

fn holds(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

#[tokio::test]
async fn a_new_step_hook_target_past_the_maximum_quarantines_the_run_with_the_deploy_cause_and_writes_no_step(
) {
    let h = harness().await;
    fill_hook_targets_to_the_maximum(&h).await;
    assert_eq!(hook_target_count(&h).await, HOOK_TARGET_ROWS_MAXIMUM);
    let known = task_target("t.hook", Some(Duration::from_micros(1)));
    let deadline = h.pool.caller_work_deadline();
    let found = resolve_end_hook_targets(
        &h.pool,
        &HookTargetCache::new(),
        StatementLog::Off,
        std::slice::from_ref(&known),
        deadline,
    )
    .await;
    assert!(
        found.is_ok(),
        "a target that has its row resolves: {found:?}"
    );
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let begun = begin_durable(&h).await;
    let new_target = task_target("t.hook", Some(Duration::from_secs(7 * 3600)));
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        hooked_step_body(vec![new_target]),
    )
    .await
    .expect("wake-up");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::StepStartDeploymentProblem,
                ..
            }
        ),
        "{report:?}"
    );
    assert_eq!(run_state_and_reason(&h, run).await, (3, Some(14)));
    assert!(holds(
        &quarantine_detail(&h, run).await,
        "END_HOOK_TARGET_MAXIMUM_REACHED"
    ));
    assert_eq!(step_count(&h, run).await, 0, "no step is written");
    assert_eq!(hook_target_count(&h).await, HOOK_TARGET_ROWS_MAXIMUM);
    h.teardown().await;
}

#[tokio::test]
async fn a_registration_whose_run_hook_target_would_pass_the_maximum_is_refused_with_its_check_problem_name(
) {
    let h = harness().await;
    fill_hook_targets_to_the_maximum(&h).await;
    let late = WorkflowSpecConfig::graph("wf.late")
        .with_run_hook(task_target("t.hook", Some(Duration::from_secs(5 * 3600))));
    let refused = h.register(harness_config().with_workflow(late)).await;
    let Err(error) = refused else {
        panic!("the registration is refused");
    };
    assert!(
        matches!(
            error,
            RegistrationError::EndHookTargetMaximumReached { rows }
                if rows == HOOK_TARGET_ROWS_MAXIMUM + 1
        ),
        "{error:?}"
    );
    assert!(error
        .to_string()
        .starts_with("END_HOOK_TARGET_MAXIMUM_REACHED"));
    assert_eq!(hook_target_count(&h).await, HOOK_TARGET_ROWS_MAXIMUM);
    h.teardown().await;
}

#[tokio::test]
async fn a_hook_target_whose_run_limit_is_keyed_by_an_input_field_is_refused_at_first_use_and_at_registration(
) {
    let h = harness().await;
    let deadline = h.pool.caller_work_deadline();
    let keyed = task_target("t.keyed", None);
    let first_use = resolve_end_hook_targets(
        &h.pool,
        &HookTargetCache::new(),
        StatementLog::Off,
        std::slice::from_ref(&keyed),
        deadline,
    )
    .await;
    assert!(
        matches!(
            first_use,
            Err(ResolveEndHooksError::Refused(
                EndHookDeclarationRefusal::TargetRunLimitKeyedByInputField { hook_index: 1, .. }
            ))
        ),
        "{first_use:?}"
    );
    let hooked = WorkflowSpecConfig::graph("wf.keyed_hook").with_run_hook(keyed);
    let registered = h.register(harness_config().with_workflow(hooked)).await;
    assert!(
        matches!(
            registered,
            Err(RegistrationError::EndHookTargetRunLimitKeyedByInputField { .. })
        ),
        "{registered:?}"
    );
    h.teardown().await;
}
