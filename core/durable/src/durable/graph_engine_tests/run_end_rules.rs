//! Tests of the end rules of a graph run: skip chains, the cancel and the pause of a run, a child's failure in its parent step, cancels at any depth, joins over child nodes, and limits at a child node.

use crate::durable::graph_steps::execute_graph_wake_up;
use crate::durable::wake_up::{rearm_wake_up, RearmWakeUpRequest};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    retrying_task_options, GraphTestHarness, HarnessConfig, TaskExecContext, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::{
    begin_claimed, claim_without_begin, durable_spec, failed_code, pump_graph_of,
    pump_graph_until_idle, queue_entry_of, refuse_end_writes, send_test_signal, step_of,
};
use chrono::{TimeDelta, Utc};
use perennial_core_model::catalog::{EndingTaskPolicy, LimitPlace, WorkflowRunState};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_store::broker::claims::BeginAttemptOutcome;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowStepState;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphJoinRule, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::unbegun_wake_up::WakeUpReleaseOutcome;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

const INCLUDE_RUNNING: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::IncludeRunning,
};

#[tokio::test]
async fn a_skipped_node_skips_its_own_dependent_and_an_ended_edge_still_runs() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("USER_ERR", "boom"));
    h.on_task("t.c", |_| {
        TaskHandlerOutcome::ok_json(&json!("tolerant_ran"))
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "bad", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "skipped_first",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
                GraphNodeSpec::task(
                    3,
                    "skipped_second",
                    GraphTaskNodeSpec::new("t.b"),
                    vec![GraphEdge::succeeded(2)],
                ),
                GraphNodeSpec::task(
                    4,
                    "tolerant",
                    GraphTaskNodeSpec::new("t.c"),
                    vec![GraphEdge::ended(2)],
                ),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(3), GraphEdge::succeeded(4)]),
        })
    });

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    for skipped in ["skipped_first", "skipped_second"] {
        let step = step_of(&h, run, skipped).await;
        assert_eq!(step.state, WorkflowStepState::Skipped, "{skipped}");
        assert!(step.task_run_id.is_none(), "{skipped} starts no task run");
    }
    let tolerant = step_of(&h, run, "tolerant").await;
    assert_eq!(tolerant.state, WorkflowStepState::Succeeded);
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_skips_the_unstarted_nodes_and_sets_the_end_time_of_the_run() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "running", GraphTaskNodeSpec::new("t.slow"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "unstarted",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::ended(2)]),
        })
    });

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 20).await;
    assert_eq!(report.running_attempts.len(), 1);

    h.command_applies(run, INCLUDE_RUNNING).await;
    let _ = pump_graph_until_idle(&h, "wf.main").await;
    let ending = h.read_run(run, None).await;
    assert_eq!(ending.run.state, WorkflowRunState::Ending);
    assert!(
        ending.run.ended_at.is_none(),
        "an ending run has no end time"
    );
    let unstarted = step_of(&h, run, "unstarted").await;
    assert_eq!(unstarted.state, WorkflowStepState::Skipped);

    let outcome = TaskHandlerOutcome::ok_json(&json!("late"));
    h.finish_running_attempt(&report.running_attempts[0], outcome, None)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let ended = h.read_run(run, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Cancelled);
    let ended_at = ended.run.ended_at.expect("the end time of the run");
    let ending_started_at = ended
        .run
        .ending_started_at
        .expect("the start of the ending");
    assert!(ending_started_at <= ended_at && ended.run.started_at <= ending_started_at);
    h.teardown().await;
}

/// A run of `wf.main` whose one node `only` runs the task `t.a`, after its
/// build wake-up. The task retries `TEMP_ERR`.
async fn run_with_one_retrying_step() -> (GraphTestHarness, uuid::Uuid) {
    let options = retrying_task_options(3, &["TEMP_ERR"]);
    let config = HarnessConfig::default().with_task_options("t.a", options);
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _built = pump_graph_until_idle(&h, "wf.main").await;
    (h, run)
}

/// A cancel that lets the running steps go on does not start them again: a
/// step that fails in the ending of its run ends failed, although its retry
/// policy admits a retry of its code, and the next wake-up ends the run.
#[tokio::test]
async fn a_step_that_fails_in_the_ending_of_its_run_gets_no_retry() {
    let (h, run) = run_with_one_retrying_step().await;
    let running = h.claim_and_begin_one_task().await.expect("the step runs");
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    let _ending = pump_graph_until_idle(&h, "wf.main").await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Ending,
        "the running step goes on"
    );

    let failure = TaskHandlerOutcome::fail_retry("TEMP_ERR", "no", Duration::from_secs(3_600));
    h.finish_running_attempt(&running, failure, None).await;

    assert_eq!(
        queue_entry_of(&h, running.claimed.task_run_id).await,
        None,
        "the ending run plans another attempt"
    );
    let _ended = pump_graph_until_idle(&h, "wf.main").await;
    let step = step_of(&h, run, "only").await;
    assert_eq!(step.state, WorkflowStepState::Failed);
    assert_eq!(failed_code(&step), Some("TEMP_ERR"));
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    h.teardown().await;
}

/// The entry that a failed step leaves for its next attempt names the step, as the entry of its first
/// attempt did.
#[tokio::test]
async fn the_entry_of_a_retry_names_the_step_of_its_task_run() {
    let (h, _run) = run_with_one_retrying_step().await;
    let running = h.claim_and_begin_one_task().await.expect("the step runs");
    let failure = TaskHandlerOutcome::fail_retry("TEMP_ERR", "no", Duration::from_secs(3_600));
    h.finish_running_attempt(&running, failure, None).await;

    let entry =
        h.db.client()
            .query_one(
                "SELECT q.attempt, q.step_seq, t.step_seq \
             FROM perennial.perennial_attempt_queue q \
             JOIN perennial.perennial_task_runs t ON t.id = q.task_run_id \
             WHERE q.task_run_id = $1",
                &[&running.claimed.task_run_id],
            )
            .await
            .expect("the entry of the retry");
    let attempt: i16 = entry.get(0);
    let of_the_entry: Option<i32> = entry.get(1);
    let of_the_task_run: Option<i32> = entry.get(2);
    assert_eq!(attempt, 2);
    assert_eq!(of_the_entry, Some(1));
    assert_eq!(of_the_entry, of_the_task_run);
    h.teardown().await;
}

/// The end statement of a cancelled step that the server refuses as the loser
/// of a deadlock ends the wake-up with that cause: an error that may clear,
/// after which the wake-up runs again.
#[tokio::test]
async fn a_refused_cancel_of_a_step_of_an_ending_graph_may_clear() {
    let (h, run) = run_with_one_retrying_step().await;
    h.command_applies(run, INCLUDE_RUNNING).await;
    refuse_end_writes(h.db.client()).await;
    let begun = h.begin_next_wake_up_of("wf.main").await;

    let ended = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await;

    assert!(
        matches!(&ended, Err(error) if error.is_retryable()),
        "the refused end lost its cause: {ended:?}"
    );
    h.teardown().await;
}

fn sleep_then_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::sleep(
                1,
                "nap",
                GraphTimerTarget::after_duration(Duration::from_secs(60)),
                vec![],
            ),
            GraphNodeSpec::task(
                2,
                "after_nap",
                GraphTaskNodeSpec::new("t.a"),
                vec![GraphEdge::succeeded(1)],
            ),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    }
}

#[tokio::test]
async fn a_sleep_that_comes_due_while_the_run_is_paused_resolves_and_starts_no_step() {
    let mut h = GraphTestHarness::default_harness().await;
    h.install_test_clock().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.main", 1, |_| Ok(sleep_then_task_graph()));

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    h.advance_clock(61).await;
    let _ = h.drive_until_quiescent(None, 20).await;

    let nap = step_of(&h, run, "nap").await;
    assert_eq!(
        nap.state,
        WorkflowStepState::Succeeded,
        "the sleep resolves"
    );
    let after = step_of(&h, run, "after_nap").await;
    assert!(after.task_run_id.is_none(), "a paused run starts no step");
    assert_ne!(after.state, WorkflowStepState::Started);
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Paused
    );

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// Promise R34p: the timers of a paused run resolve. The wake-up that applies
/// the pause ends before the sleep is due, so its release must keep the time
/// of the open sleep.
#[tokio::test]
async fn a_sleep_that_comes_due_after_the_pause_was_applied_resolves_while_the_run_is_paused() {
    let mut h = GraphTestHarness::default_harness().await;
    h.install_test_clock().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.main", 1, |_| Ok(sleep_then_task_graph()));

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let nap_before = step_of(&h, run, "nap").await;
    assert_eq!(nap_before.state, WorkflowStepState::Started);

    h.advance_clock(61).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let nap = step_of(&h, run, "nap").await;
    assert_eq!(
        nap.state,
        WorkflowStepState::Succeeded,
        "the sleep resolves while the run is paused"
    );
    let after = step_of(&h, run, "after_nap").await;
    assert!(after.task_run_id.is_none(), "a paused run starts no step");
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Paused
    );

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// The state changes of a run and the end of its wake-up are two
/// transactions. A command can come between them, also when the wake-up ends
/// with a timer that is due much later. The next wake-up takes the command at
/// once.
#[tokio::test]
async fn a_resume_that_comes_while_a_wake_up_with_a_timer_ends_is_taken_at_once() {
    let mut h = GraphTestHarness::default_harness().await;
    h.install_test_clock().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.main", 1, |_| Ok(sleep_then_task_graph()));

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let begun = h.begin_next_wake_up_of("wf.main").await;
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let released = rearm_wake_up(
        &h.pool,
        StatementLog::Off,
        &RearmWakeUpRequest {
            workflow_run_id: run,
            retention_class_id: begun.retention_class_id,
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
            steps_recorded: 0,
            next_due_at: Utc::now() + TimeDelta::days(1),
            owed_work:
                perennial_core_store::workflow_engine::unbegun_wake_up::OwedWork::MakesTheRunDueNow,
            next_route_id: None,
        },
    )
    .await
    .expect("the release of the wake-up");
    assert_eq!(released, WakeUpReleaseOutcome::Released);

    let wait_seconds: f64 =
        h.db.client()
            .query_one(
                "SELECT extract(epoch FROM due_at - perennial.perennial_now())::float8 \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("the wake-up entry of the run")
            .get(0);
    assert!(
        wait_seconds <= 0.0,
        "the resumed run waits {wait_seconds} s for its next wake-up"
    );
    h.teardown().await;
}

/// Promise R34p, for the time limit of a signal wait: it passes while the run
/// is paused, and the node ends `SIGNAL_WAIT_TIMED_OUT` then.
#[tokio::test]
async fn a_signal_wait_that_times_out_after_the_pause_was_applied_ends_while_the_run_is_paused() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 4));
    let mut h = GraphTestHarness::new(cfg).await;
    h.install_test_clock().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::signal_wait(1, "approval", approval_wait(60), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_approval",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::ended(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run = h.start_graph("wf.sig", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.advance_clock(61).await;
    let _ = h.drive_until_quiescent(None, 20).await;

    let wait = step_of(&h, run, "approval").await;
    assert_eq!(
        wait.state,
        WorkflowStepState::Failed,
        "the wait times out while the run is paused"
    );
    let after = step_of(&h, run, "after_approval").await;
    assert!(after.task_run_id.is_none(), "a paused run starts no step");

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_wait_resolves_while_the_run_is_paused() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 4));
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::signal_wait(1, "approval", approval_wait(3600), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_approval",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run = h.start_graph("wf.sig", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    send_test_signal(&h, run, "wf.sig", "approval", br#"{"ok":true}"#)
        .await
        .expect("a paused run accepts the signal");
    let _ = h.drive_until_quiescent(None, 20).await;

    let wait = step_of(&h, run, "approval").await;
    assert_eq!(
        wait.state,
        WorkflowStepState::Succeeded,
        "the wait resolves"
    );
    let after = step_of(&h, run, "after_approval").await;
    assert!(after.task_run_id.is_none(), "a paused run starts no step");

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// How many wake-ups of `h` run before none is due; stops at `limit`.
async fn wake_ups_until_idle(h: &GraphTestHarness, limit: usize) -> usize {
    let mut wake_ups = 0;
    while wake_ups < limit && h.pump_one_wake_up(None).await.is_some() {
        wake_ups += 1;
    }
    wake_ups
}

/// Promise R37p: a paused run accepts a signal. A run that was paused before
/// its build has no wait for it: the signal stays buffered, and the run sleeps
/// until its resume. The first signal reaches the run with its pause, the
/// second one after the pause was applied. The build gives the first signal to
/// the wait.
#[tokio::test]
async fn a_signal_to_a_run_that_was_paused_before_its_build_does_not_wake_it_up_again_and_again() {
    const WAKE_UPS_TRIED: usize = 10;
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 4));
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::signal_wait(1, "approval", approval_wait(3600), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_approval",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run = h.start_graph("wf.sig", 1, br#"{}"#).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    for when in ["with its pause", "after its pause was applied"] {
        send_test_signal(&h, run, "wf.sig", "approval", br#"{"ok":true}"#)
            .await
            .expect("a paused run accepts the signal");
        let wake_ups = wake_ups_until_idle(&h, WAKE_UPS_TRIED).await;
        assert!(
            wake_ups < WAKE_UPS_TRIED,
            "a run that got a signal {when} is due again after each of {wake_ups} wake-ups"
        );
        assert_eq!(
            h.read_run(run, None).await.run.state,
            WorkflowRunState::Paused
        );
    }

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let wait = step_of(&h, run, "approval").await;
    assert_eq!(
        wait.state,
        WorkflowStepState::Succeeded,
        "the wait takes a signal that was sent during the pause"
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// The build gives a signal that came before it to the wait, so its wake-up is the
/// only one that the signal needs. A signal that no wait takes stays buffered and
/// makes no wake-up due either.
#[tokio::test]
async fn a_signal_before_the_build_of_a_run_makes_no_wake_up_due_after_the_build() {
    const WAKE_UPS_TRIED: usize = 10;
    let cfg = HarnessConfig::default().with_workflow(
        WorkflowSpecConfig::graph("wf.sig")
            .with_signal("approval", 4)
            .with_signal("note", 4),
    );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::signal_wait(1, "approval", approval_wait(3600), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_approval",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run = h.start_graph("wf.sig", 1, br#"{}"#).await;
    for name in ["approval", "note"] {
        send_test_signal(&h, run, "wf.sig", name, br#"{"ok":true}"#)
            .await
            .expect("a run accepts a signal before its build");
    }

    assert_eq!(wake_ups_until_idle(&h, WAKE_UPS_TRIED).await, 1);
    assert_eq!(
        step_of(&h, run, "approval").await.state,
        WorkflowStepState::Succeeded,
        "the build gives the signal to the wait"
    );
    h.teardown().await;
}

fn approval_wait(seconds: u64) -> GraphSignalWaitNodeSpec {
    GraphSignalWaitNodeSpec {
        signal_name: "approval".to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
        until: GraphTimerTarget::after_duration(Duration::from_secs(seconds)),
        publish_as: None,
    }
}

#[tokio::test]
async fn a_node_after_a_timed_out_signal_wait_reads_signal_wait_timed_out() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 4));
    let mut h = GraphTestHarness::new(cfg).await;
    h.install_test_clock().await;
    h.on_task("t.b", |ctx: &TaskExecContext| {
        TaskHandlerOutcome::ok_json(&ctx.plain_json())
    });
    h.register_builder("wf.sig", 1, |_| {
        let mut inspector = GraphTaskNodeSpec::new("t.b");
        inspector
            .input_bindings
            .push(NodeInputBinding::NodeOutcome {
                field: "wait".to_owned(),
                source_step_seq: 1,
            });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::signal_wait(1, "approval", approval_wait(60), vec![]),
                GraphNodeSpec::task(2, "inspector", inspector, vec![GraphEdge::ended(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run = h.start_graph("wf.sig", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.advance_clock(61).await;
    let _ = h.drive_until_quiescent(None, 30).await;

    let ended = h.read_run(run, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    let Some(DecodedValue::Decoded(raw)) = ended.result_or_error else {
        panic!("the inspector output is decoded");
    };
    let parsed: serde_json::Value = serde_json::from_slice(&raw).expect("JSON output");
    assert_eq!(parsed["wait"]["kind"], "err");
    assert_eq!(parsed["wait"]["code"], "SIGNAL_WAIT_TIMED_OUT");
    h.teardown().await;
}

#[tokio::test]
async fn a_step_parked_at_its_begin_returns_unchanged_at_the_resume() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("ran")));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = pump_graph_of(&h, "wf.main")
        .await
        .expect("the build wake-up");
    let claimed = claim_without_begin(&h).await;
    let before = queue_entry_of(&h, claimed.task_run_id)
        .await
        .expect("entry");
    assert_eq!(before.state, 2, "claimed");

    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let begin = begin_claimed(&h, &claimed).await;
    assert_eq!(begin, BeginAttemptOutcome::RunPaused);
    let parked = queue_entry_of(&h, claimed.task_run_id)
        .await
        .expect("entry");
    assert_eq!(parked.state, 4, "parked");

    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let _ = pump_graph_until_idle(&h, "wf.main").await;
    let back = queue_entry_of(&h, claimed.task_run_id)
        .await
        .expect("entry");
    assert_eq!(back.state, 1, "waiting again");
    assert_eq!(back.due_at, before.due_at, "the due time is unchanged");
    assert_eq!(back.claims, before.claims, "the claim count is unchanged");

    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

fn parent_of_one_child(child: &'static str) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::child(
            1,
            "child_call",
            GraphChildNodeSpec::new(child),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

async fn durable_child_harness(child: &str) -> GraphTestHarness {
    let mut cfg = HarnessConfig::default().with_workflow(durable_spec(child));
    cfg.error_codes.push("APP_DECLARED_ERR".to_owned());
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder("wf.main", 1, |_| Ok(parent_of_one_child("wf.dchild")));
    h
}

#[tokio::test]
async fn a_durable_childs_declared_error_reaches_the_graph_parent_step() {
    let h = durable_child_harness("wf.dchild").await;
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = pump_graph_of(&h, "wf.main")
        .await
        .expect("the build wake-up");

    let child_turn = h
        .durable_turn_of("wf.dchild", |_ctx| {
            Box::pin(async move {
                Ok(DurableBodyResult::Failed {
                    error_code: "APP_DECLARED_ERR".to_owned(),
                    error_message: Some("declared by the child".to_owned()),
                    error_data: None,
                })
            })
        })
        .await;
    assert!(matches!(
        child_turn.outcome,
        DurableTurnOutcome::Failed { .. }
    ));
    let _ = pump_graph_until_idle(&h, "wf.main").await;

    let step = step_of(&h, run, "child_call").await;
    assert_eq!(step.state, WorkflowStepState::Failed);
    assert_eq!(failed_code(&step), Some("APP_DECLARED_ERR"));
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Failed
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_system_failure_of_a_child_reaches_the_graph_parent_step() {
    let h = durable_child_harness("wf.dchild").await;
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = pump_graph_of(&h, "wf.main")
        .await
        .expect("the build wake-up");
    let child = step_of(&h, run, "child_call")
        .await
        .child_workflow_run_id
        .expect("the child run");

    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(child, fail).await;
    let child_turn = h
        .durable_turn_of("wf.dchild", |_ctx| {
            Box::pin(async move { unreachable!("an ending run never replays its body") })
        })
        .await;
    assert!(matches!(
        child_turn.outcome,
        DurableTurnOutcome::Failed { .. }
    ));
    let _ = pump_graph_until_idle(&h, "wf.main").await;

    let step = step_of(&h, run, "child_call").await;
    assert_eq!(step.state, WorkflowStepState::Failed);
    assert_eq!(failed_code(&step), Some("FAILED_BY_OPERATOR"));
    h.teardown().await;
}

#[tokio::test]
async fn a_parent_cancel_reaches_a_grandchild_and_every_level_ends_cancelled() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.grandchild", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "slow",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.child", 1, |_| Ok(parent_of_one_child("wf.grandchild")));
    h.register_builder("wf.main", 1, |_| Ok(parent_of_one_child("wf.child")));

    let root = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 60).await;
    assert_eq!(report.running_attempts.len(), 1, "the grandchild task runs");
    let child = step_of(&h, root, "child_call").await.child_workflow_run_id;
    let child = child.expect("the child run");
    let grandchild = step_of(&h, child, "child_call").await.child_workflow_run_id;
    let grandchild = grandchild.expect("the grandchild run");

    h.command_applies(root, INCLUDE_RUNNING).await;
    let _ = h.drive_until_quiescent(None, 60).await;
    let outcome = TaskHandlerOutcome::ok_json(&json!("late"));
    h.finish_running_attempt(&report.running_attempts[0], outcome, None)
        .await;
    let _ = h.drive_until_quiescent(None, 60).await;

    for level in [root, child, grandchild] {
        let run = h.read_run(level, None).await;
        assert_eq!(run.run.state, WorkflowRunState::Cancelled, "{level}");
    }
    h.teardown().await;
}

#[tokio::test]
async fn an_any_of_join_over_child_nodes_completes_at_the_first_success() {
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.child_slow"));
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("fast")));
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!("after_any")));
    h.register_builder("wf.child", 1, |_| Ok(task_graph("t.a")));
    h.register_builder("wf.child_slow", 1, |_| Ok(task_graph("t.slow")));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "fast", GraphChildNodeSpec::new("wf.child"), vec![]),
                GraphNodeSpec::child(2, "slow", GraphChildNodeSpec::new("wf.child_slow"), vec![]),
                GraphNodeSpec::task(
                    3,
                    "after_any",
                    GraphTaskNodeSpec::new("t.b"),
                    vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
                )
                .with_join_rule(GraphJoinRule::AnyOf),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 80).await;
    assert_eq!(
        report.running_attempts.len(),
        1,
        "the slow child still runs"
    );
    let after = step_of(&h, run, "after_any").await;
    assert_eq!(
        after.state,
        WorkflowStepState::Succeeded,
        "AnyOf fired at the first success"
    );
    assert_eq!(
        step_of(&h, run, "slow").await.state,
        WorkflowStepState::Started
    );

    let outcome = TaskHandlerOutcome::ok_json(&json!("slow_done"));
    h.finish_running_attempt(&report.running_attempts[0], outcome, None)
        .await;
    let _ = h.drive_until_quiescent(None, 60).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

fn task_graph(task: &'static str) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "work",
            GraphTaskNodeSpec::new(task),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

#[tokio::test]
async fn a_child_node_at_a_full_wait_limit_waits_in_line_and_starts_when_a_place_frees() {
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "lim.child_wait".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(
            WorkflowSpecConfig::graph("wf.lim_child").with_run_limit(RunLimitBinding {
                limit_name: "lim.child_wait".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        );
    let mut h = GraphTestHarness::new(cfg).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    h.on_task("t.slow", move |_| {
        match seen.fetch_add(1, Ordering::SeqCst) {
            0 => TaskHandlerOutcome::LeaveRunning,
            _ => TaskHandlerOutcome::ok_json(&json!("second_done")),
        }
    });
    h.register_builder("wf.lim_child", 1, |_| Ok(task_graph("t.slow")));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "first", GraphChildNodeSpec::new("wf.lim_child"), vec![]),
                GraphNodeSpec::child(2, "second", GraphChildNodeSpec::new("wf.lim_child"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 60).await;
    assert_eq!(
        report.running_attempts.len(),
        1,
        "only the first child runs"
    );
    let first = step_of(&h, run, "first").await;
    let second = step_of(&h, run, "second").await;
    let first_run = h
        .read_run(first.child_workflow_run_id.expect("first child"), None)
        .await;
    let second_run = h
        .read_run(second.child_workflow_run_id.expect("second child"), None)
        .await;
    assert_eq!(first_run.run.limit_place, LimitPlace::HoldsPlace);
    assert_eq!(second_run.run.limit_place, LimitPlace::WaitsForPlace);
    assert_eq!(
        second.state,
        WorkflowStepState::Started,
        "the step waits in line"
    );

    let outcome = TaskHandlerOutcome::ok_json(&json!("first_done"));
    h.finish_running_attempt(&report.running_attempts[0], outcome, None)
        .await;
    let _ = h.drive_until_quiescent(None, 80).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_paused_graph_run_whose_deadline_passes_ends_expired() {
    let mut h = GraphTestHarness::default_harness().await;
    h.install_test_clock().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.main", 1, |_| Ok(sleep_then_task_graph()));
    let mut item = perennial_core_store::workflow_engine::start::WorkflowStartItem::new(
        "wf.main",
        Some(1),
        h.workflow_class_id,
        b"{}".to_vec(),
    );
    item.deadline = perennial_core_store::workflow_engine::start::WorkflowStartDeadline::AfterDue(
        Duration::from_secs(30),
    );
    let prepared = perennial_core_store::workflow_engine::start::prepare_workflow_start(
        &item,
        &perennial_core_store::workflow_engine::start::PrepareWorkflowStartConfig::default(),
    )
    .expect("a valid start");
    let started = perennial_core_store::workflow_engine::start_statement::start_workflow(
        &h.pool,
        perennial_core_store::broker::core_rows::StatementLog::Off,
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &prepared,
        perennial_core_store::workflow_engine::start_statement::StartMode::Fresh,
    )
    .await
    .expect("the start");
    let perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome::Started {
        workflow_run_id: run,
        ..
    } = started.item
    else {
        panic!("expected a started run");
    };
    let _ = h.drive_until_quiescent(None, 20).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Paused
    );

    h.advance_clock(31).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let ended = h.read_run(run, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Expired);
    assert!(ended.run.ended_at.is_some());
    h.teardown().await;
}

/// A run that is ending by its deadline, with a running task, has no wake-up
/// due: the deadline is spent, so a release does not set its next due time to
/// the deadline in the past.
#[tokio::test]
async fn a_run_ending_by_its_deadline_has_no_wake_up_due() {
    let mut h = GraphTestHarness::default_harness().await;
    h.install_test_clock().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "running",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1)]),
        })
    });
    let mut item = perennial_core_store::workflow_engine::start::WorkflowStartItem::new(
        "wf.main",
        Some(1),
        h.workflow_class_id,
        b"{}".to_vec(),
    );
    item.deadline = perennial_core_store::workflow_engine::start::WorkflowStartDeadline::AfterDue(
        Duration::from_secs(30),
    );
    let prepared = perennial_core_store::workflow_engine::start::prepare_workflow_start(
        &item,
        &perennial_core_store::workflow_engine::start::PrepareWorkflowStartConfig::default(),
    )
    .expect("a valid start");
    let started = perennial_core_store::workflow_engine::start_statement::start_workflow(
        &h.pool,
        perennial_core_store::broker::core_rows::StatementLog::Off,
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &prepared,
        perennial_core_store::workflow_engine::start_statement::StartMode::Fresh,
    )
    .await
    .expect("the start");
    let perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome::Started {
        workflow_run_id: run,
        ..
    } = started.item
    else {
        panic!("expected a started run");
    };
    let report = h.drive_until_quiescent(None, 20).await;
    assert_eq!(report.running_attempts.len(), 1);

    h.advance_clock(31).await;
    let _ = h.drive_until_quiescent(None, 20).await;

    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Ending
    );
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let due: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1 AND due_at <= perennial.perennial_now()",
            &[&run],
        )
        .await
        .expect("count the due wake-ups")
        .get(0);
    assert_eq!(due, 0, "no wake-up of an ending run is due");
    h.teardown().await;
}

/// Nobody asked for the stop of a step of a graph that fails by its end rule: the
/// attempt that runs finishes and keeps its result.
#[tokio::test]
async fn a_graph_that_fails_by_its_end_rule_lets_its_running_attempts_finish() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.b"), vec![]),
                GraphNodeSpec::task(3, "c", GraphTaskNodeSpec::new("t.c"), vec![]),
            ],
            end: GraphEndRule::all_of(
                None,
                vec![
                    GraphEdge::succeeded(1),
                    GraphEdge::succeeded(2),
                    GraphEdge::succeeded(3),
                ],
            ),
        })
    });

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = pump_graph_of(&h, "wf.main")
        .await
        .expect("the build wake-up");
    // Two of the three steps begin. The claim order decides which one waits.
    let failing = h.claim_and_begin_one_task().await.expect("the first step");
    let running = h.claim_and_begin_one_task().await.expect("the second step");
    let node_of = |task_name: &str| {
        task_name
            .strip_prefix("t.")
            .expect("a task of this test")
            .to_owned()
    };
    let begun = [
        node_of(&failing.ctx.task_name),
        node_of(&running.ctx.task_name),
    ];
    let waiting = ["a", "b", "c"]
        .into_iter()
        .find(|node| !begun.iter().any(|begun_node| begun_node == node))
        .expect("one step waits");

    h.finish_running_attempt(&failing, TaskHandlerOutcome::fail("USER_ERR", "boom"), None)
        .await;
    let _ = pump_graph_until_idle(&h, "wf.main").await;

    let ending = h.read_run(run, None).await;
    assert_eq!(ending.run.state, WorkflowRunState::Ending);
    let entry = queue_entry_of(&h, running.claimed.task_run_id)
        .await
        .expect("the entry of the running attempt");
    assert_eq!(
        entry.state, 3,
        "the attempt runs and nobody asks it to stop"
    );
    assert_eq!(
        step_of(&h, run, waiting).await.state,
        WorkflowStepState::Cancelled
    );

    h.finish_running_attempt(
        &running,
        TaskHandlerOutcome::ok_json(&json!("finished")),
        None,
    )
    .await;
    let _ = pump_graph_until_idle(&h, "wf.main").await;
    assert_eq!(
        step_of(&h, run, &begun[1]).await.state,
        WorkflowStepState::Succeeded
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Failed
    );
    h.teardown().await;
}
