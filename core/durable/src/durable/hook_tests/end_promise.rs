//! The tests of `workflow_engine::hooks::end_promise_tests` that use the layer durable.

use crate::durable::frontier::{DurableChildRequest, DurableContext, DurableTaskRequest};
use crate::durable::DurableBodyResult;
use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use crate::durable_test_support::hooks::{
    harness, hook_task_runs, hook_workflow_runs, hooked_step_body, read, run_one_task_graph,
    run_state_and_reason, task_target, BodyFuture,
};
use crate::durable_test_support::hooks_end_promise::{
    begin_at_crash_limit, durable_turn, one_id, scalar,
};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::SendMode;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelTaskRunCause, CancelTaskRunOutcome,
};
use perennial_core_store::history::enqueue::PrepareSendConfig;
use perennial_core_store::history::rerun::operations::{rerun_task, TaskRerunAnswer};
use perennial_core_store::history::rerun::steps::TaskRerunRequest;
use perennial_core_store::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::hooks::read::{EndHooksRead, EndHooksSubject};
use perennial_core_store::workflow_engine::hooks::reference::EndHookReference;
use perennial_core_store::workflow_engine::hooks::resolve::{
    resolve_end_hook_input, ResolvedEndHookInput, ResolvedStepState,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use uuid::Uuid;

/// The step state that the reference of the step hook task run of `owner`
/// resolves to.
async fn step_hook_end_state(h: &GraphTestHarness, owner: Uuid) -> ResolvedStepState {
    let tasks = hook_task_runs(h, owner).await;
    assert_eq!(tasks.len(), 1, "one step hook task run: {tasks:?}");
    assert_eq!(tasks[0].0, 5, "a step hook task run");
    let reference = EndHookReference::decode(&tasks[0].4).expect("reference");
    match resolve_end_hook_input(&h.pool, StatementLog::Off, reference)
        .await
        .expect("resolve")
    {
        ResolvedEndHookInput::Step(end) => end.step_state,
        other @ (ResolvedEndHookInput::Run(_) | ResolvedEndHookInput::RefusedStep(_)) => {
            panic!("a step hook names the end of a step that ran, got {other:?}")
        }
    }
}

fn hooked_task(name: &str) -> DurableTaskRequest {
    let mut request = DurableTaskRequest::new(name, b"3".to_vec());
    request.end_hooks = vec![task_target("t.hook", None)];
    request
}

const RUN_HOOK_TASK: &str =
    "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND origin = 6";

#[tokio::test]
async fn a_durable_step_cancelled_by_the_ending_drain_starts_its_step_hooks_with_a_cancelled_end() {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    durable_turn(&h, |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let _open = ctx.start_task(hooked_task("t.a")).await?;
            Ok(DurableBodyResult::Completed(b"\"left open\"".to_vec()))
        })
    })
    .await;
    assert_eq!(
        step_hook_end_state(&h, run).await,
        ResolvedStepState::Cancelled
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_child_step_kept_running_at_the_parent_end_starts_its_step_hooks_with_a_released_end(
) {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    durable_turn(&h, |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let mut child = DurableChildRequest::new("wf.plain", b"{}".to_vec());
            child.when_parent_ends = ChildAtParentEnd::KeepRunning;
            child.end_hooks = vec![task_target("t.hook", None)];
            let _open = ctx.start_child(child).await?;
            Ok(DurableBodyResult::Completed(b"\"released\"".to_vec()))
        })
    })
    .await;
    assert_eq!(
        step_hook_end_state(&h, run).await,
        ResolvedStepState::KeptRunning
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_step_stopped_by_stop_steps_starts_its_step_hooks_with_a_cancelled_end() {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    durable_turn(&h, |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let step = ctx.start_task(hooked_task("t.a")).await?;
            ctx.stop_steps(&[step]).await?;
            let _outcome = ctx.await_step(step)?;
            Ok(DurableBodyResult::Completed(b"\"stopped\"".to_vec()))
        })
    })
    .await;
    assert_eq!(
        step_hook_end_state(&h, run).await,
        ResolvedStepState::Cancelled
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_child_run_starts_its_own_run_hooks_at_its_end_and_none_of_them_belongs_to_its_parent() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "kid",
                GraphChildNodeSpec::new("wf.with_hooks"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let parent = h.start_graph("wf.plain", 1, b"{}").await;
    let _parent_built = h.pump_one_wake_up(None).await.expect("parent build");
    let child = one_id(
        &h,
        "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
        parent,
    )
    .await;
    run_one_task_graph(&h).await;
    assert_eq!(hook_task_runs(&h, child).await.len(), 1);
    assert_eq!(
        hook_workflow_runs(&h, child).await,
        vec![(2, parent, None, 2)],
        "the child's hook workflow run is one level below the child in the tree"
    );
    assert!(hook_task_runs(&h, parent).await.is_empty());
    assert!(hook_workflow_runs(&h, parent).await.is_empty());
    let EndHooksRead::Started(runs) = read(&h, child, EndHooksSubject::Run).await else {
        panic!("the child ended");
    };
    assert_eq!(runs.len(), 2);
    h.teardown().await;
}

/// Runs `wf.with_hooks` to its end and fails its hook task run with no retry.
async fn failed_run_hook(h: &GraphTestHarness) -> (Uuid, Uuid) {
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    run_one_task_graph(h).await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the hook task run");
    assert_eq!(running.claimed.origin, 6);
    let failure = TaskHandlerOutcome::Failed {
        code: "BOOM".to_owned(),
        message: None,
        data: None,
        retry_delay: None,
    };
    h.finish_running_attempt(&running, failure, None).await;
    (run, running.claimed.task_run_id)
}

#[tokio::test]
async fn a_failed_hook_task_run_ends_by_its_own_retry_policy_alone_and_leaves_its_subject_run_as_it_ended(
) {
    let h = harness().await;
    let (run, hook) = failed_run_hook(&h).await;
    let declared = "SELECT max_attempts::int8 FROM perennial.perennial_task_runs WHERE id = $1";
    assert_eq!(scalar(&h, declared, hook).await, 1, "the task's own policy");
    let ended =
        "SELECT outcome::int8 FROM perennial.perennial_task_run_ends WHERE task_run_id = $1";
    assert_eq!(scalar(&h, ended, hook).await, 2, "failed");
    let entries = "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1";
    assert_eq!(scalar(&h, entries, hook).await, 0, "no hidden retry");
    assert_eq!(run_state_and_reason(&h, run).await, (7, None));
    let quarantines = "SELECT count(*) FROM perennial.perennial_workflow_run_events \
                       WHERE workflow_run_id = $1 AND kind = 2";
    assert_eq!(
        scalar(&h, quarantines, run).await,
        0,
        "the subject is never blocked"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_failed_hook_task_run_is_rerun_as_a_plain_task_run_with_its_resolved_input() {
    let h = harness().await;
    let (run, hook) = failed_run_hook(&h).await;
    let request = TaskRerunRequest::new(hook, h.task_class_id, "rerun the hook");
    let answer = rerun_task(
        &h.pool,
        StatementLog::Off,
        None,
        &request,
        &PrepareSendConfig::default(),
        SendMode::Fresh,
    )
    .await
    .expect("rerun");
    let TaskRerunAnswer::Enqueued {
        new_task_run_id, ..
    } = answer
    else {
        panic!("expected a new task run, got {answer:?}");
    };
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT origin, rerun_of_task_run_id, input FROM perennial.perennial_task_runs WHERE id = $1",
            &[&new_task_run_id],
        )
        .await
        .expect("rerun row");
    assert_eq!(row.get::<_, i16>(0), 3);
    assert_eq!(row.get::<_, Option<Uuid>>(1), Some(hook));
    let stored: Vec<u8> = row.get(2);
    assert_eq!(stored[0], 0, "a plain stored value");
    let text: serde_json::Value = serde_json::from_slice(&stored[1..]).expect("JSON");
    assert_eq!(text["subject"], "RUN_END");
    assert_eq!(text["run_id"], run.to_string());
    h.teardown().await;
}

#[tokio::test]
async fn a_hook_task_run_is_cancelled_by_a_task_cancel_as_a_plain_task_run() {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    run_one_task_graph(&h).await;
    let hook = one_id(&h, RUN_HOOK_TASK, run).await;
    let cancelled = cancel_task_run(
        &h.pool,
        StatementLog::Off,
        &perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of(
            hook,
            Some(h.workflow_class_id),
            CancelTaskRunCause::Operator,
            perennial_core_store::broker::task_run_cancel::CancelScope::StopIfRunning,
        ),
        None,
    )
    .await
    .expect("cancel");
    assert!(
        matches!(cancelled, CancelTaskRunOutcome::Cancelled { .. }),
        "{cancelled:?}"
    );
    let ended =
        "SELECT outcome::int8 FROM perennial.perennial_task_run_ends WHERE task_run_id = $1";
    assert_eq!(scalar(&h, ended, hook).await, 3, "cancelled");
    assert_eq!(run_state_and_reason(&h, run).await, (7, None));
    h.teardown().await;
}

#[tokio::test]
async fn a_task_cancel_of_a_step_task_run_is_refused_with_its_workflow_run_and_changes_nothing() {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let step: Uuid = client
        .query_one(
            "SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE workflow_run_id = $1 AND origin = 4",
            &[&run],
        )
        .await
        .expect("the step task run")
        .get(0);
    let refused = cancel_task_run(
        &h.pool,
        StatementLog::Off,
        &perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of(
            step,
            Some(h.workflow_class_id),
            CancelTaskRunCause::Operator,
            perennial_core_store::broker::task_run_cancel::CancelScope::StopIfRunning,
        ),
        None,
    )
    .await
    .expect("cancel");
    assert_eq!(
        refused,
        CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun {
            workflow_run_id: run
        }
    );
    let entry = "SELECT state::int8 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1";
    assert_eq!(
        scalar(&h, entry, step).await,
        1,
        "the step entry still waits"
    );
    let ends = "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1";
    assert_eq!(scalar(&h, ends, step).await, 0, "no task run end");
    assert_eq!(run_state_and_reason(&h, run).await, (1, None));
    h.teardown().await;
}

#[tokio::test]
async fn a_run_quarantined_while_ending_starts_its_run_hooks_only_at_its_final_end() {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    let _ending = h.pump_one_wake_up(None).await.expect("ending wake-up");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _crashed = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET wake_up_crash_count = 3, wake_up_placement = 2 \
             WHERE id = $1",
            &[&run],
        )
        .await
        .expect("crash count");
    begin_at_crash_limit(&h, run, 3).await;
    assert_eq!(run_state_and_reason(&h, run).await, (5, Some(4)));
    assert!(
        hook_task_runs(&h, run).await.is_empty(),
        "no run hook before the end"
    );
    assert!(hook_workflow_runs(&h, run).await.is_empty());
    let seq: i64 = client
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("quarantine")
        .get(0);
    let unblock = WorkflowRunCommandAction::Unblock {
        quarantine: QuarantineId::from_event_seq(seq),
    };
    h.command_applies(run, unblock).await;
    let _ended = h.pump_one_wake_up(None).await.expect("end wake-up");
    assert_eq!(run_state_and_reason(&h, run).await, (9, None));
    assert_eq!(hook_task_runs(&h, run).await.len(), 1);
    assert_eq!(hook_workflow_runs(&h, run).await.len(), 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_cancel_that_lets_a_running_step_finish_starts_the_run_hooks_at_the_final_cancelled_end(
) {
    let h = harness().await;
    let run = h.start_graph("dur.with_hooks", 1, b"{}").await;
    durable_turn(&h, hooked_step_body(Vec::new())).await;
    let running = h.claim_and_begin_one_task().await.expect("step task");
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    durable_turn(&h, hooked_step_body(Vec::new())).await;
    assert_eq!(run_state_and_reason(&h, run).await.0, 4, "ending");
    assert!(
        hook_task_runs(&h, run).await.is_empty(),
        "no run hook while ending"
    );
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"3".to_vec()), None)
        .await;
    durable_turn(&h, hooked_step_body(Vec::new())).await;
    assert_eq!(run_state_and_reason(&h, run).await, (9, None));
    let tasks = hook_task_runs(&h, run).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!((tasks[0].0, tasks[0].1), (6, None), "a run hook task run");
    h.teardown().await;
}

#[tokio::test]
async fn a_paused_run_records_a_step_end_and_starts_its_step_hooks_and_starts_no_new_step() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut first = GraphTaskNodeSpec::new("t.a");
        first.end_hooks = vec![task_target("t.hook", None)];
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "first", first, vec![]),
                GraphNodeSpec::task(
                    2,
                    "second",
                    GraphTaskNodeSpec::new("t.b"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("first step");
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let _paused = h.pump_one_wake_up(None).await.expect("paused wake-up");
    assert_eq!(run_state_and_reason(&h, run).await.0, 2, "still paused");
    let tasks = hook_task_runs(&h, run).await;
    assert_eq!(tasks.len(), 1, "the step hook started: {tasks:?}");
    assert_eq!((tasks[0].0, tasks[0].1), (5, Some(1)));
    let steps =
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND origin = 4";
    assert_eq!(scalar(&h, steps, run).await, 1, "no new step starts");
    h.teardown().await;
}
