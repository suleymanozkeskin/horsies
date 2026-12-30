//! Live PostgreSQL tests of the end cause, the step end time and the superseded attempt count in the end hook input text: each end of a run and of a step, given to a task target and to a workflow target.

use crate::durable::frontier::{DurableChildRequest, DurableContext, DurableTaskRequest};
use crate::durable::DurableBodyResult;
use crate::durable_test_support::graph_harness::{
    retrying_task_options, GraphTestHarness, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::hooks::{
    harness_config, one_task_graph, run_state_and_reason, task_target, workflow_target, BodyFuture,
};
use crate::durable_test_support::hooks_end_promise::{begin_at_crash_limit, durable_turn};
use chrono::{DateTime, SecondsFormat, Utc};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState, WorkflowStateChangeCause};
use perennial_core_model::core::declarations::{HookTargetSpec, WorkflowForm};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::expiry_and_orphans::run_deadline_pass;
use perennial_core_store::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::hooks::model::HookRun;
use perennial_core_store::workflow_engine::hooks::resolve::{
    resolve_end_hook_input_text, StoredHookInput,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use serde_json::{json, Value};
use std::time::Duration;
use uuid::Uuid;

/// The hooks of every subject in these tests: one task target and one
/// workflow target.
fn both_targets() -> Vec<HookTargetSpec> {
    vec![task_target("t.hook", None), workflow_target("wf.hooked")]
}

/// The definitions of the hook tests, with `dur.both_hooks`: a durable
/// function whose run hooks are both targets. Every graph builds one `t.a`
/// node.
async fn harness() -> GraphTestHarness {
    let both = WorkflowSpecConfig::graph("dur.both_hooks");
    let both = both_targets()
        .into_iter()
        .fold(both, WorkflowSpecConfig::with_run_hook);
    let config = harness_config()
        .with_task_options("t.a", retrying_task_options(2, &["BOOM"]))
        .with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..both
        });
    let mut h = GraphTestHarness::new(config).await;
    for name in ["wf.plain", "wf.timed", "wf.hooked"] {
        h.register_builder(name, 1, |_| {
            Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
        });
    }
    h
}

/// Resolves the stored input of one hook run with the function that the
/// begin of a hook attempt and each wake-up of a hook workflow run call.
async fn text_of(h: &GraphTestHarness, stored: &[u8]) -> Value {
    // The text does not depend on the hook run: only a refusal names it.
    let stored = StoredHookInput {
        hook_run: HookRun::Task(Uuid::nil()),
        stored,
    };
    let text = resolve_end_hook_input_text(&h.pool, StatementLog::Off, stored, None)
        .await
        .expect("statements")
        .expect("a readable end");
    serde_json::from_slice(&text).expect("one JSON text")
}

/// The input text that the hooks of `owner` receive: the hook task run's and
/// the hook workflow run's are the same text.
async fn hook_text(h: &GraphTestHarness, owner: Uuid) -> Value {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let task_inputs = client
        .query(
            "SELECT input FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND origin IN (5, 6)",
            &[&owner],
        )
        .await
        .expect("hook task runs");
    let workflow_inputs = client
        .query(
            "SELECT input FROM perennial.perennial_workflow_runs \
             WHERE hook_of_workflow_run_id = $1 AND origin = 6",
            &[&owner],
        )
        .await
        .expect("hook workflow runs");
    assert_eq!(
        (task_inputs.len(), workflow_inputs.len()),
        (1, 1),
        "one hook run of each target kind"
    );
    let task_text = text_of(h, &task_inputs[0].get::<_, Vec<u8>>(0)).await;
    let workflow_text = text_of(h, &workflow_inputs[0].get::<_, Vec<u8>>(0)).await;
    assert_eq!(
        task_text, workflow_text,
        "a task target and a workflow target"
    );
    assert_eq!(task_text["end_hook_input"], 2);
    task_text
}

fn instant(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

async fn step_ended_at(h: &GraphTestHarness, run: Uuid, step_seq: i32) -> String {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let at: DateTime<Utc> = client
        .query_one(
            "SELECT ended_at FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = $2",
            &[&run, &step_seq],
        )
        .await
        .expect("step row")
        .get(0);
    instant(at)
}

async fn execute(h: &GraphTestHarness, sql: &str, run: Uuid) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let changed = client.execute(sql, &[&run]).await.expect("statement");
    assert_eq!(changed, 1, "{sql}");
}

fn returns(
    result: DurableBodyResult,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |_ctx: &mut DurableContext| -> BodyFuture<'_> { Box::pin(async move { Ok(result) }) }
}

const INCLUDE_RUNNING: EndingTaskPolicy = EndingTaskPolicy::IncludeRunning;

#[tokio::test]
async fn a_run_that_completes_gives_both_hook_targets_no_cause_and_its_value() {
    let h = harness().await;
    let run = h.start_graph("dur.both_hooks", 1, b"{}").await;
    durable_turn(&h, returns(DurableBodyResult::Completed(b"42".to_vec()))).await;
    assert_eq!(run_state_and_reason(&h, run).await, (7, None));
    let text = hook_text(&h, run).await;
    assert_eq!(text["end_kind"], "COMPLETED");
    assert_eq!(text["end_cause"], json!({"kind": "NONE"}));
    assert_eq!(text["outcome"], json!({"kind": "VALUE", "value": 42}));
    h.teardown().await;
}

#[tokio::test]
async fn a_run_that_returns_its_error_gives_both_hook_targets_the_stored_error_cause() {
    let h = harness().await;
    let run = h.start_graph("dur.both_hooks", 1, b"{}").await;
    let failed = DurableBodyResult::Failed {
        error_code: "BOOM".to_owned(),
        error_message: Some("it broke".to_owned()),
        error_data: None,
    };
    durable_turn(&h, returns(failed)).await;
    assert_eq!(run_state_and_reason(&h, run).await, (8, None));
    let text = hook_text(&h, run).await;
    assert_eq!(text["end_kind"], "FAILED");
    assert_eq!(text["end_cause"], json!({"kind": "STORED_ERROR"}));
    assert_eq!(
        text["outcome"],
        json!({"kind": "ERROR", "code": "BOOM", "message": "it broke"})
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_that_an_operator_cancels_gives_both_hook_targets_the_operators_cancel_cause() {
    let h = harness().await;
    let run = h.start_graph("dur.both_hooks", 1, b"{}").await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: INCLUDE_RUNNING,
    };
    h.command_applies(run, cancel).await;
    durable_turn(&h, returns(DurableBodyResult::Completed(b"0".to_vec()))).await;
    assert_eq!(run_state_and_reason(&h, run).await, (9, None));
    let text = hook_text(&h, run).await;
    assert_eq!(text["end_kind"], "CANCELLED");
    assert_eq!(
        text["end_cause"],
        json!({"kind": "CANCEL", "code": "CANCELLED_BY_OPERATOR"})
    );
    assert_eq!(text["outcome"], json!({"kind": "NONE"}));
    h.teardown().await;
}

/// Quarantines the new run `run` at the wake-up crash limit, before its
/// first wake-up runs its body.
async fn quarantine_at_the_crash_limit(h: &GraphTestHarness, run: Uuid) {
    execute(
        h,
        "UPDATE perennial.perennial_workflow_runs SET wake_up_crash_count = 3, wake_up_placement = 2 \
         WHERE id = $1",
        run,
    )
    .await;
    begin_at_crash_limit(h, run, 3).await;
    assert_eq!(run_state_and_reason(h, run).await, (3, Some(4)));
}

#[tokio::test]
async fn a_run_that_an_operator_fails_gives_both_hook_targets_the_fail_command_and_its_reason() {
    let h = harness().await;
    let run = h.start_graph("dur.both_hooks", 1, b"{}").await;
    quarantine_at_the_crash_limit(&h, run).await;
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: INCLUDE_RUNNING,
    };
    h.command_applies(run, fail).await;
    durable_turn(&h, returns(DurableBodyResult::Completed(b"0".to_vec()))).await;
    assert_eq!(run_state_and_reason(&h, run).await, (8, None));
    let text = hook_text(&h, run).await;
    assert_eq!(text["end_kind"], "FAILED");
    assert_eq!(
        text["end_cause"],
        json!({"kind": "WORKFLOW_FAILURE", "code": "FAILED_BY_OPERATOR", "reason": "operator test"})
    );
    assert_eq!(
        text["outcome"],
        json!({"kind": "ERROR", "code": "FAILED_BY_OPERATOR", "message": "operator test"})
    );
    h.teardown().await;
}

/// The wake-ups that a one-node graph's ending takes at most.
const ENDING_WAKE_UPS: usize = 4;

#[tokio::test]
async fn a_graph_run_that_an_operator_fails_gives_both_hook_targets_the_fail_cause_as_cause_and_outcome(
) {
    let mut h = harness().await;
    h.register_builder("wf.with_hooks", 1, |_| {
        Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
    });
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, fail).await;
    for _ in 0..ENDING_WAKE_UPS {
        if h.read_run(run, None).await.run.state == WorkflowRunState::Failed {
            break;
        }
        let _woken = h.pump_one_wake_up(None).await.expect("the ending wake-up");
    }
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Failed
    );
    let text = hook_text(&h, run).await;
    assert_eq!(text["end_kind"], "FAILED");
    assert_eq!(
        text["end_cause"],
        json!({"kind": "WORKFLOW_FAILURE", "code": "FAILED_BY_OPERATOR", "reason": "operator test"})
    );
    assert_eq!(
        text["outcome"],
        json!({"kind": "ERROR", "code": "FAILED_BY_OPERATOR", "message": "operator test"}),
        "the stored error of the run states the fail, never END_JOIN_NOT_MET"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_whose_deadline_passes_while_quarantined_gives_both_hook_targets_the_deadline_cause()
{
    let h = harness().await;
    let run = h.start_graph("dur.both_hooks", 1, b"{}").await;
    execute(
        &h,
        "UPDATE perennial.perennial_workflow_runs SET deadline = due_at + interval '1 millisecond' \
         WHERE id = $1",
        run,
    )
    .await;
    quarantine_at_the_crash_limit(&h, run).await;
    durable_turn(&h, returns(DurableBodyResult::Completed(b"0".to_vec()))).await;
    assert_eq!(run_state_and_reason(&h, run).await, (10, None));
    let text = hook_text(&h, run).await;
    assert_eq!(text["end_kind"], "DEADLINE_PASSED");
    assert_eq!(
        text["end_cause"],
        json!({"kind": "DEADLINE", "code": "WORKFLOW_RUN_DEADLINE_PASSED"})
    );
    let codes = state_change_codes(&h, run).await;
    let expected = [
        WorkflowStateChangeCause::EndingByDeadline.to_db_code(),
        WorkflowStateChangeCause::Ended.to_db_code(),
    ];
    assert!(
        codes.ends_with(&expected),
        "the ending event names the cause and the end event is 'ended': {codes:?}"
    );
    h.teardown().await;
}

/// The codes of the state change events of `run`, oldest first.
async fn state_change_codes(h: &GraphTestHarness, run: Uuid) -> Vec<i16> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT code FROM perennial.perennial_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = 1 ORDER BY seq",
            &[&run],
        )
        .await
        .expect("events")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A graph of one `t.a` node with both hook targets.
fn hooked_node_graph() -> GraphBlueprint {
    let mut node = GraphTaskNodeSpec::new("t.a");
    node.end_hooks = both_targets();
    one_task_graph(node)
}

#[tokio::test]
async fn a_task_step_that_fails_after_a_retry_gives_both_hook_targets_its_stored_error_one_superseded_attempt_and_its_end_time(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| Ok(hooked_node_graph()));
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let first = h.claim_and_begin_one_task().await.expect("attempt 1");
    let retry = TaskHandlerOutcome::fail_retry("BOOM", "try again", Duration::ZERO);
    h.finish_running_attempt(&first, retry, None).await;
    let second = h.claim_and_begin_one_task().await.expect("attempt 2");
    assert_eq!(second.claimed.attempt, 2);
    h.finish_running_attempt(&second, TaskHandlerOutcome::fail("BOOM", "again"), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");
    let text = hook_text(&h, run).await;
    assert_eq!(text["subject"], "STEP_END");
    assert_eq!(text["step_state"], "FAILED");
    assert_eq!(text["end_cause"], json!({"kind": "STORED_ERROR"}));
    let task = first.claimed.task_run_id.to_string();
    assert_eq!(
        text["work"],
        json!({"kind": "TASK_RUN", "id": task, "superseded_attempts": 1})
    );
    assert_eq!(
        text["outcome"],
        json!({"kind": "ERROR", "code": "BOOM", "message": "again"})
    );
    assert_eq!(text["ended_at"], step_ended_at(&h, run, 1).await);
    h.teardown().await;
}

#[tokio::test]
async fn a_task_step_that_the_runs_ending_cancels_gives_both_hook_targets_the_ending_cancel_cause()
{
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| Ok(hooked_node_graph()));
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: INCLUDE_RUNNING,
    };
    h.command_applies(run, cancel).await;
    let _ending = h.pump_one_wake_up(None).await.expect("ending wake-up");
    let text = hook_text(&h, run).await;
    assert_eq!(text["step_state"], "CANCELLED");
    assert_eq!(
        text["end_cause"],
        json!({"kind": "CANCEL", "code": "CANCELLED_BY_WORKFLOW_ENDING"})
    );
    assert_eq!(text["work"]["superseded_attempts"], 0);
    assert_eq!(text["outcome"], json!({"kind": "NONE"}));
    assert_eq!(text["ended_at"], step_ended_at(&h, run, 1).await);
    h.teardown().await;
}

#[tokio::test]
async fn a_task_step_whose_deadline_passes_before_its_attempt_gives_both_hook_targets_where_it_waited(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| Ok(hooked_node_graph()));
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    execute(
        &h,
        "UPDATE perennial.perennial_attempt_queue SET deadline = perennial.perennial_now() - interval '1 second' \
         WHERE workflow_run_id = $1",
        run,
    )
    .await;
    let report = run_deadline_pass(
        &h.pool,
        StatementLog::Off,
        perennial_core_model::core::config::bounded::PassBatchSize::from_constant(16),
    )
    .await
    .expect("deadline pass");
    assert_eq!(report.expired_before_attempt, 1, "{report:?}");
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");
    let text = hook_text(&h, run).await;
    assert_eq!(
        text["end_cause"],
        json!({"kind": "DEADLINE", "code": "DEADLINE_PASSED_BEFORE_ATTEMPT"})
    );
    assert_eq!(text["work"]["superseded_attempts"], 0);
    h.teardown().await;
}

fn hooked_task_request() -> DurableTaskRequest {
    let mut request = DurableTaskRequest::new("t.a", b"3".to_vec());
    request.end_hooks = both_targets();
    request
}

#[tokio::test]
async fn a_durable_task_step_that_stop_steps_stops_gives_both_hook_targets_the_code_stop_cause() {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    durable_turn(&h, |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let step = ctx.start_task(hooked_task_request()).await?;
            ctx.stop_steps(&[step]).await?;
            let _outcome = ctx.await_step(step)?;
            Ok(DurableBodyResult::Completed(b"\"stopped\"".to_vec()))
        })
    })
    .await;
    let text = hook_text(&h, run).await;
    assert_eq!(text["step_seq"], 1);
    assert_eq!(text["step_state"], "CANCELLED");
    assert_eq!(
        text["end_cause"],
        json!({"kind": "CANCEL", "code": "STOPPED_BY_WORKFLOW_CODE"})
    );
    assert_eq!(text["ended_at"], step_ended_at(&h, run, 1).await);
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_child_step_kept_running_at_the_run_end_gives_both_hook_targets_the_release() {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    durable_turn(&h, |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let mut child = DurableChildRequest::new("wf.plain", b"{}".to_vec());
            child.when_parent_ends = ChildAtParentEnd::KeepRunning;
            child.end_hooks = both_targets();
            let _open = ctx.start_child(child).await?;
            Ok(DurableBodyResult::Completed(b"\"released\"".to_vec()))
        })
    })
    .await;
    let text = hook_text(&h, run).await;
    assert_eq!(text["step_state"], "KEPT_RUNNING");
    assert_eq!(text["end_cause"], json!({"kind": "CHILD_KEPT_RUNNING"}));
    assert_eq!(text["work"]["kind"], "CHILD_RUN");
    assert_eq!(text["outcome"], json!({"kind": "NONE"}));
    assert_eq!(text["ended_at"], step_ended_at(&h, run, 1).await);
    h.teardown().await;
}

/// A graph of one child node of `wf.timed` with both hook targets.
fn hooked_child_graph() -> GraphBlueprint {
    let mut child = GraphChildNodeSpec::new("wf.timed");
    child.end_hooks = both_targets();
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::child(1, "kid", child, vec![])],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

#[tokio::test]
async fn a_child_step_whose_child_run_an_operator_cancels_gives_both_hook_targets_the_child_runs_cause(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| Ok(hooked_child_graph()));
    h.on_task("t.a", |_| TaskHandlerOutcome::LeaveRunning);
    let parent = h.start_graph("wf.plain", 1, b"{}").await;
    let first = h.drive_until_quiescent(None, 20).await;
    assert_eq!(first.running_attempts.len(), 1, "the child's task runs");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let child: Uuid = client
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
            &[&parent],
        )
        .await
        .expect("child run")
        .get(0);
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: INCLUDE_RUNNING,
    };
    h.command_applies(child, cancel).await;
    let _stopping = h.drive_until_quiescent(None, 20).await;
    let stopped = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&first.running_attempts[0], stopped, None)
        .await;
    let _ended = h.drive_until_quiescent(None, 40).await;
    assert_eq!(run_state_and_reason(&h, child).await, (9, None));
    let text = hook_text(&h, parent).await;
    assert_eq!(
        text["end_cause"],
        json!({"kind": "CANCEL", "code": "CANCELLED_BY_OPERATOR"})
    );
    assert_eq!(
        text["work"],
        json!({"kind": "CHILD_RUN", "id": child.to_string()})
    );
    h.teardown().await;
}
