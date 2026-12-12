//! Tests of the cause that the end event of a workflow run carries, read back
//! from the feed: a run that goes through its ending (an operator command,
//! the deadline, a durable return with open steps) and a graph run that fails
//! by its end join.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableSleepRequest, DurableTaskRequest,
    DurableTurnOutcome,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::WaitTarget;
use crate::broker::workflow_start::{
    prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
    StartWorkflowItemOutcome, WorkflowStartDeadline, WorkflowStartItem,
};
use crate::catalog::{
    BuiltInCode, EndingTaskPolicy, RunEndKind, WorkflowFailureCause, WorkflowRunState,
    WorkflowStateChangeCause,
};
use crate::feed::event::{DeclaredErrorCode, FeedEvent, WorkflowRunEndCause, WorkflowRunEvent};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::run_end_support::{durable_spec, try_begin_wake_up_of};
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
};

const MAIN: &str = "dur.main";
/// A result over the stored value limit.
const TOO_LARGE_RESULT_BYTES: usize = 9_000_000;
/// The deadline of the run that the deadline test starts.
const DEADLINE_SECONDS: u64 = 60;
/// A clock step that passes the deadline and the sleep of the body.
const PAST_THE_SLEEP_SECONDS: i64 = 61;
/// The most wake-ups that one drain runs.
const DRAIN_BOUND: usize = 8;

async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default().with_workflow(
        durable_spec(MAIN).with_step_definitions(vec![WaitTarget::Task("t.slow".to_owned())]),
    );
    GraphTestHarness::new(cfg).await
}

/// How a body ends after it started one step of `t.slow` and slept.
#[derive(Clone, Copy)]
enum BodyEnd {
    ReturnsTooLargeResult,
    ReturnsDeclaredError,
    SleepsOn,
}

async fn starts_a_step_sleeps_and_ends(
    ctx: &mut DurableContext,
    end: BodyEnd,
) -> Result<DurableBodyResult, DurableBodyError> {
    let _step = ctx
        .start_task(DurableTaskRequest::new("t.slow", b"1".to_vec()))
        .await?;
    ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
        .await?;
    Ok(match end {
        BodyEnd::ReturnsTooLargeResult => {
            DurableBodyResult::Completed(vec![b'y'; TOO_LARGE_RESULT_BYTES])
        }
        BodyEnd::ReturnsDeclaredError => DurableBodyResult::Failed {
            error_code: "USER_ERR".to_owned(),
            error_message: None,
            error_data: None,
        },
        BodyEnd::SleepsOn => DurableBodyResult::Completed(b"null".to_vec()),
    })
}

fn body_ending(
    end: BodyEnd,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| Box::pin(starts_a_step_sleeps_and_ends(ctx, end))
}

/// Starts a run of `MAIN`, runs its first turn (one step started, one sleep)
/// and begins the step. The run waits for the clock.
async fn run_with_a_running_step(
    h: &GraphTestHarness,
    deadline: Option<u64>,
    first_turn: BodyEnd,
) -> (Uuid, RunningTestAttempt) {
    let mut item = WorkflowStartItem::new(MAIN, Some(1), h.workflow_class_id, b"{}".to_vec());
    if let Some(seconds) = deadline {
        item.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(seconds));
    }
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    let started = start_workflow(
        &h.pool,
        StatementLog::Off,
        crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("the start")
    .item;
    let StartWorkflowItemOutcome::Started {
        workflow_run_id, ..
    } = started
    else {
        panic!("expected a started run, got {started:?}");
    };
    let parked = h.durable_turn_of(MAIN, body_ending(first_turn)).await;
    assert!(
        matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        parked.outcome
    );
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the step is claimable");
    (workflow_run_id, running)
}

/// Runs every due wake-up of `MAIN` as a drain: the body never replays.
async fn drain(h: &GraphTestHarness) {
    for _round in 0..DRAIN_BOUND {
        let Some(begun) = try_begin_wake_up_of(h, MAIN).await else {
            return;
        };
        let _report = super::run_durable_wake_up(
            std::sync::Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &super::DurableRunOptions::for_test_url(h.db.url()),
            |_ctx| Box::pin(async move { unreachable!("an ending run never replays its body") }),
        )
        .await
        .expect("durable wake-up");
    }
}

async fn finish_late(h: &GraphTestHarness, running: &RunningTestAttempt) {
    h.finish_running_attempt(running, TaskHandlerOutcome::ok_json(&json!("late")), None)
        .await;
}

/// The end of `run` as the feed holds it: every pending event decodes (a
/// terminal event that holds the cause `ENDED` fails the decode).
async fn end_in_the_feed(h: &GraphTestHarness, run: Uuid) -> (RunEndKind, WorkflowRunEndCause) {
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    let ends: Vec<(RunEndKind, WorkflowRunEndCause)> = events
        .iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
                run: ended,
                end,
                cause,
                ..
            }) if *ended == run => Some((*end, cause.clone())),
            FeedEvent::WorkflowRun(_)
            | FeedEvent::TaskRun(_)
            | FeedEvent::ChildProcessIncident(_)
            | FeedEvent::ScheduleFireRefused(_) => None,
        })
        .collect();
    assert_eq!(ends.len(), 1, "one end event of the run: {events:?}");
    ends[0].clone()
}

async fn state_of(h: &GraphTestHarness, run: Uuid) -> WorkflowRunState {
    h.read_run(run, None).await.run.state
}

#[tokio::test]
async fn a_run_failed_by_an_operator_with_open_steps_ends_with_the_failure_cause_failed_by_operator(
) {
    let h = harness().await;
    let (run, running) = run_with_a_running_step(&h, None, BodyEnd::SleepsOn).await;
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, fail).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Ending);
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Failed);
    assert_eq!(
        end_in_the_feed(&h, run).await,
        (
            RunEndKind::Failed,
            WorkflowRunEndCause::WorkflowFailure(WorkflowFailureCause::FailedByOperator)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_cancelled_by_an_operator_with_open_steps_ends_with_the_cancel_cause_of_the_command()
{
    let h = harness().await;
    let (run, running) = run_with_a_running_step(&h, None, BodyEnd::SleepsOn).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Ending);
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Cancelled);
    assert_eq!(
        end_in_the_feed(&h, run).await,
        (
            RunEndKind::Cancelled,
            WorkflowRunEndCause::Stored(WorkflowStateChangeCause::EndingByOperatorCancel)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_whose_deadline_passes_with_open_steps_ends_with_the_deadline_cause() {
    let h = harness().await;
    h.install_test_clock().await;
    let (run, running) =
        run_with_a_running_step(&h, Some(DEADLINE_SECONDS), BodyEnd::SleepsOn).await;
    h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
    drain(&h).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Ending);
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Expired);
    assert_eq!(
        end_in_the_feed(&h, run).await,
        (
            RunEndKind::DeadlinePassed,
            WorkflowRunEndCause::Stored(WorkflowStateChangeCause::EndingByDeadline)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_return_of_a_declared_error_with_open_steps_ends_with_its_error_code() {
    let h = harness().await;
    h.install_test_clock().await;
    let (run, running) = run_with_a_running_step(&h, None, BodyEnd::ReturnsDeclaredError).await;
    h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
    let returned = h
        .durable_turn_of(MAIN, body_ending(BodyEnd::ReturnsDeclaredError))
        .await;
    assert!(
        matches!(
            returned.outcome,
            DurableTurnOutcome::Ending {
                open_steps_remaining: 1,
                ..
            }
        ),
        "{:?}",
        returned.outcome
    );
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Failed);
    assert_eq!(
        end_in_the_feed(&h, run).await,
        (
            RunEndKind::Failed,
            WorkflowRunEndCause::DeclaredError(DeclaredErrorCode {
                code: "USER_ERR".to_owned()
            })
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_return_of_a_result_that_is_too_large_with_open_steps_ends_with_result_too_large()
{
    let h = harness().await;
    h.install_test_clock().await;
    let (run, running) = run_with_a_running_step(&h, None, BodyEnd::ReturnsTooLargeResult).await;
    h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
    let returned = h
        .durable_turn_of(MAIN, body_ending(BodyEnd::ReturnsTooLargeResult))
        .await;
    assert!(
        matches!(
            returned.outcome,
            DurableTurnOutcome::Ending {
                open_steps_remaining: 1,
                ..
            }
        ),
        "{:?}",
        returned.outcome
    );
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Failed);
    assert_eq!(
        end_in_the_feed(&h, run).await,
        (
            RunEndKind::Failed,
            WorkflowRunEndCause::BuiltIn(BuiltInCode::ResultTooLarge)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_run_that_fails_by_its_end_join_ends_with_the_failure_cause_end_join_not_met() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("BOOM", "required node failed")
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "req_fail",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _report = h.drive_until_quiescent(None, 30).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Failed);
    assert_eq!(
        end_in_the_feed(&h, run).await,
        (
            RunEndKind::Failed,
            WorkflowRunEndCause::WorkflowFailure(WorkflowFailureCause::EndJoinNotMet)
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_run_that_completes_with_no_ending_ends_with_no_cause() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("done")));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _report = h.drive_until_quiescent(None, 30).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    assert_eq!(
        end_in_the_feed(&h, run).await,
        (RunEndKind::Completed, WorkflowRunEndCause::NoCause)
    );
    h.teardown().await;
}
