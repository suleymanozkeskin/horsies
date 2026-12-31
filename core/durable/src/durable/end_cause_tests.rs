//! Tests of the cause that the end event of a workflow run carries, read back
//! from the feed: a run that goes through its ending (an operator command,
//! the deadline, a durable return with open steps) and a graph run that fails
//! by its end join. The same file holds the tests of the ending cause that
//! the run row stores: every writer that enters an ending stores the cause
//! of the state change event it writes, and the database refuses a pair of
//! ending facts that do not belong together.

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
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
};
use crate::durable_test_support::run_end::{durable_spec, try_begin_wake_up_of};
use perennial_core_db::db::{CheckoutClass, IsolationLevel};
use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, DeadlineCause, EndingTaskPolicy, QuarantineReason, RunEndKind,
    WorkflowFailureCause, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_model::core::declarations::WaitTarget;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::feed::event::{
    DeclaredErrorCode, FeedEvent, WorkflowRunEndCause, WorkflowRunEvent,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::hooks::run_end::{
    end_workflow_run_in, EndLimitLocks, EndingWakeUp, WorkflowRunEnd, WorkflowRunEndWrite,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartDeadline, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};

const MAIN: &str = "dur.main";
/// A result over the stored value limit.
const TOO_LARGE_RESULT_BYTES: usize = 9_000_000;
/// The deadline of the run that the deadline test starts.
const DEADLINE_SECONDS: u64 = 60;
/// A clock step that passes the deadline and the sleep of the body.
const PAST_THE_SLEEP_SECONDS: i64 = 61;
/// A declared error code one byte over the bound of an error code text.
const OVER_BOUND_DECLARED_CODE_BYTES: usize = 65;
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
    ReturnsDeclaredErrorOverTheBound,
    ReturnsDeclaredErrorOutsideTheCharacterSet,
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
        BodyEnd::ReturnsDeclaredErrorOverTheBound => DurableBodyResult::Failed {
            error_code: "L".repeat(OVER_BOUND_DECLARED_CODE_BYTES),
            error_message: None,
            error_data: None,
        },
        BodyEnd::ReturnsDeclaredErrorOutsideTheCharacterSet => DurableBodyResult::Failed {
            error_code: "user_err".to_owned(),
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
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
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
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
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
            | FeedEvent::ScheduleFireRefused(_)
            | FeedEvent::TaskPlacementChanged(_)
            | FeedEvent::HeldCallRefused(_) => None,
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
            WorkflowRunEndCause::Cancel(CancelCause::CancelledByOperator)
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
            WorkflowRunEndCause::Deadline(DeadlineCause::WorkflowRunDeadlinePassed)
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
            WorkflowRunEndCause::DeclaredError(DeclaredErrorCode::of("USER_ERR"))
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
                1,
                "req_fail",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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

/// The `ending_cause` and `ending_started_at` of the run row, as the row
/// holds them.
async fn ending_facts_of(
    h: &GraphTestHarness,
    run: Uuid,
) -> (Option<i16>, Option<chrono::DateTime<chrono::Utc>>) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT ending_cause, ending_started_at FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the ending facts");
    (row.get(0), row.get(1))
}

/// The cause code that the row of `run` stores; the run must have an ending.
async fn stored_ending_cause(h: &GraphTestHarness, run: Uuid) -> i16 {
    let (cause, started) = ending_facts_of(h, run).await;
    assert!(started.is_some(), "run {run} has no ending");
    cause.expect("a run with an ending stores the cause that entered it")
}

/// An operator command on a run with an open step: the run row holds the
/// cause of the command while it is in its ending, and keeps it after the end.
async fn operator_command_stores_its_cause(action: WorkflowRunCommandAction, cause: i16) {
    let h = harness().await;
    let (run, running) = run_with_a_running_step(&h, None, BodyEnd::SleepsOn).await;
    h.command_applies(run, action).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Ending);
    assert_eq!(stored_ending_cause(&h, run).await, cause);
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_ne!(state_of(&h, run).await, WorkflowRunState::Ending);
    assert_eq!(stored_ending_cause(&h, run).await, cause);
    h.teardown().await;
}

#[tokio::test]
async fn an_operator_fail_stores_its_cause_on_the_run_row() {
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    operator_command_stores_its_cause(
        fail,
        WorkflowStateChangeCause::EndingByOperatorFail.to_db_code(),
    )
    .await;
}

#[tokio::test]
async fn an_operator_cancel_stores_its_cause_on_the_run_row() {
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    operator_command_stores_its_cause(
        cancel,
        WorkflowStateChangeCause::EndingByOperatorCancel.to_db_code(),
    )
    .await;
}

#[tokio::test]
async fn a_deadline_that_passes_with_open_steps_stores_the_deadline_cause_on_the_run_row() {
    let h = harness().await;
    h.install_test_clock().await;
    let (run, running) =
        run_with_a_running_step(&h, Some(DEADLINE_SECONDS), BodyEnd::SleepsOn).await;
    h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
    drain(&h).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Ending);
    let deadline = WorkflowStateChangeCause::EndingByDeadline.to_db_code();
    assert_eq!(stored_ending_cause(&h, run).await, deadline);
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_eq!(stored_ending_cause(&h, run).await, deadline);
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_return_with_open_steps_stores_the_return_cause_on_the_run_row() {
    let h = harness().await;
    h.install_test_clock().await;
    let (run, running) = run_with_a_running_step(&h, None, BodyEnd::ReturnsDeclaredError).await;
    h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
    let returned = h
        .durable_turn_of(MAIN, body_ending(BodyEnd::ReturnsDeclaredError))
        .await;
    assert!(
        matches!(returned.outcome, DurableTurnOutcome::Ending { .. }),
        "{:?}",
        returned.outcome
    );
    let by_return = WorkflowStateChangeCause::EndingByReturn.to_db_code();
    assert_eq!(stored_ending_cause(&h, run).await, by_return);
    finish_late(&h, &running).await;
    drain(&h).await;
    assert_eq!(stored_ending_cause(&h, run).await, by_return);
    h.teardown().await;
}

/// A harness with one graph workflow whose runs are started and never
/// woken, so a test ends or changes them by SQL.
async fn graph_harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::default_harness().await;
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
    h
}

/// Ends `run` through `perennial_end_workflow_run` with the given end state,
/// task policy and ending cause (`None`: the function's default).
async fn end_by_sql(
    h: &GraphTestHarness,
    run: Uuid,
    end_state: i16,
    policy: Option<i16>,
    cause: Option<i16>,
) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run( \
                 p_workflow_run_id => $1, p_retention_class_id => $2, p_end_state => $3, \
                 p_ending_task_policy => $4, p_ending_cause => coalesce($5, 18::smallint))",
            &[&run, &h.workflow_class_id, &end_state, &policy, &cause],
        )
        .await
        .expect("end the run");
    let status: String = row.get(0);
    assert_eq!(status, "ENDED", "the end of run {run}");
}

#[tokio::test]
async fn an_end_that_creates_its_ending_stores_the_cause_of_the_end_and_an_end_with_no_ending_stores_none(
) {
    let h = graph_harness().await;
    let waiting_for_a_place =
        WorkflowStateChangeCause::EndingByEndWindowWaitingForLimitPlace.to_db_code();
    let refused_at_arrival = WorkflowStateChangeCause::RefusedByRunLimit.to_db_code();

    let plain_cancel = h.start_graph("wf.main", 1, br#"{}"#).await;
    end_by_sql(&h, plain_cancel, 9, None, Some(waiting_for_a_place)).await;
    assert_eq!(
        stored_ending_cause(&h, plain_cancel).await,
        waiting_for_a_place
    );

    let refused = h.start_graph("wf.main", 1, br#"{}"#).await;
    end_by_sql(&h, refused, 9, Some(2), Some(refused_at_arrival)).await;
    assert_eq!(stored_ending_cause(&h, refused).await, refused_at_arrival);

    let completed = h.start_graph("wf.main", 1, br#"{}"#).await;
    end_by_sql(&h, completed, 7, None, None).await;
    assert_eq!(ending_facts_of(&h, completed).await, (None, None));
    h.teardown().await;
}

/// The constraint that refused `outcome`, or its text when none did.
fn refusing_constraint(outcome: Result<u64, tokio_postgres::Error>) -> String {
    let error = outcome.expect_err("the database refuses the row");
    error
        .as_db_error()
        .and_then(|db_error| db_error.constraint().map(str::to_owned))
        .unwrap_or_else(|| format!("{error:?}"))
}

/// Moves the started `run` into its ending with the SQL text `cause` as the
/// ending cause.
async fn enter_with_cause(
    client: &tokio_postgres::Client,
    run: Uuid,
    cause: &str,
) -> Result<u64, tokio_postgres::Error> {
    client
        .execute(
            &format!(
                "UPDATE perennial.perennial_workflow_runs SET state = 4, intended_end = 9, \
                 ending_started_at = perennial.perennial_now(), ending_task_policy = 2, \
                 ending_cause = {cause} WHERE id = $1"
            ),
            &[&run],
        )
        .await
}

#[tokio::test]
async fn the_database_refuses_an_ending_cause_that_does_not_belong_with_the_ending_facts() {
    const CHECK: &str = "perennial_workflow_runs_ending_cause_shape";
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let set_cause_only = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET ending_cause = 8 WHERE id = $1",
            &[&run],
        )
        .await;
    assert_eq!(
        refusing_constraint(set_cause_only),
        CHECK,
        "a cause with no ending"
    );
    assert_eq!(
        refusing_constraint(enter_with_cause(&client, run, "NULL").await),
        CHECK,
        "an ending with no cause"
    );
    let pause = WorkflowStateChangeCause::PausedByOperator
        .to_db_code()
        .to_string();
    assert_eq!(
        refusing_constraint(enter_with_cause(&client, run, &pause).await),
        CHECK,
        "a pause cause"
    );
    let ended = WorkflowStateChangeCause::Ended.to_db_code().to_string();
    assert_eq!(
        refusing_constraint(enter_with_cause(&client, run, &ended).await),
        CHECK,
        "the cause ended"
    );
    let deadline = WorkflowStateChangeCause::EndingByDeadline
        .to_db_code()
        .to_string();
    assert_eq!(
        refusing_constraint(enter_with_cause(&client, run, &deadline).await),
        CHECK,
        "a deadline cause on an ending toward cancelled"
    );
    let cancel = WorkflowStateChangeCause::EndingByOperatorCancel
        .to_db_code()
        .to_string();
    assert_eq!(
        enter_with_cause(&client, run, &cancel)
            .await
            .expect("a fitting ending"),
        1
    );
    h.teardown().await;
}

/// Ends `run` through `end_workflow_run_in` with the default cause 18 and no
/// wake-up, in a transaction that commits when the end is written.
async fn end_with_the_default_cause(
    h: &GraphTestHarness,
    run: Uuid,
    end_state: WorkflowRunState,
    policy: Option<i16>,
) -> Result<WorkflowRunEndWrite, BrokerError> {
    let end = WorkflowRunEnd {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        end_state,
        wake_up: EndingWakeUp::NoWakeUp,
        steps_recorded: 0,
        result_or_error: None,
        ending_task_policy: policy,
        ending_cause: WorkflowStateChangeCause::Ended.to_db_code(),
        operator_reason: None,
        event_data: None,
        limit_locks: EndLimitLocks::TakenByTheEnd,
    };
    let deadline = h.pool.caller_work_deadline();
    let mut conn = h
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let written = end_workflow_run_in(&mut tx, StatementLog::Off, &end, deadline).await?;
    tx.commit(deadline).await.expect("commit");
    Ok(written)
}

#[tokio::test]
async fn an_end_to_cancelled_or_expired_with_the_default_cause_on_a_run_that_is_not_ending_is_refused_by_name(
) {
    for end_state in [WorkflowRunState::Cancelled, WorkflowRunState::Expired] {
        let h = graph_harness().await;
        let run = h.start_graph("wf.main", 1, br#"{}"#).await;
        let outcome = end_with_the_default_cause(&h, run, end_state, Some(2)).await;
        match outcome {
            Err(BrokerError::EndingCauseMissing {
                workflow_run_id,
                end_state: refused_state,
            }) => {
                assert_eq!(workflow_run_id, run);
                assert_eq!(refused_state, end_state);
            }
            other => panic!("expected EndingCauseMissing for {end_state:?}, got {other:?}"),
        }
        assert_eq!(state_of(&h, run).await, WorkflowRunState::Active);
        assert_eq!(ending_facts_of(&h, run).await, (None, None));
        h.teardown().await;
    }
}

#[tokio::test]
async fn the_end_function_refuses_that_end_with_its_own_sqlstate_and_writes_nothing() {
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let refused = client
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run( \
                 p_workflow_run_id => $1, p_retention_class_id => $2, p_end_state => 9::smallint, \
                 p_ending_task_policy => 2::smallint)",
            &[&run, &h.workflow_class_id],
        )
        .await
        .expect_err("the function refuses the call");
    let code = refused.code().map(|state| state.code().to_owned());
    assert_eq!(code.as_deref(), Some("22H01"));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Active);
    assert_eq!(ending_facts_of(&h, run).await, (None, None));
    h.teardown().await;
}

#[tokio::test]
async fn an_end_to_cancelled_with_the_default_cause_on_a_run_that_is_ending_keeps_the_cause_that_entered_it(
) {
    let h = harness().await;
    let (run, _running) = run_with_a_running_step(&h, None, BodyEnd::SleepsOn).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    let written = end_with_the_default_cause(&h, run, WorkflowRunState::Cancelled, Some(2)).await;
    assert!(
        matches!(written, Ok(WorkflowRunEndWrite::Ended { .. })),
        "{written:?}"
    );
    assert_eq!(
        stored_ending_cause(&h, run).await,
        WorkflowStateChangeCause::EndingByOperatorCancel.to_db_code()
    );
    h.teardown().await;
}

/// Ends the body of a run with `first_turn`, turns the run once, and returns
/// the outcome and the codes of `perennial_error_codes` that no engine catalog
/// names.
async fn turn_that_ends_with(first_turn: BodyEnd) -> (DurableTurnOutcome, WorkflowRunState, i64) {
    let h = harness().await;
    h.install_test_clock().await;
    let (run, _running) = run_with_a_running_step(&h, None, first_turn).await;
    h.advance_clock(PAST_THE_SLEEP_SECONDS).await;
    let returned = h.durable_turn_of(MAIN, body_ending(first_turn)).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let unknown_codes: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_error_codes \
             WHERE code = ANY($1::text[])",
            &[&vec![
                "L".repeat(OVER_BOUND_DECLARED_CODE_BYTES),
                "user_err".to_owned(),
            ]],
        )
        .await
        .expect("the count reads")
        .get(0);
    let state = state_of(&h, run).await;
    h.teardown().await;
    (returned.outcome, state, unknown_codes)
}

#[tokio::test]
async fn a_durable_body_that_fails_with_a_code_over_the_bound_is_quarantined_and_registers_no_code()
{
    let (outcome, state, registered) =
        turn_that_ends_with(BodyEnd::ReturnsDeclaredErrorOverTheBound).await;
    assert!(
        matches!(
            outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(state, WorkflowRunState::Quarantined);
    assert_eq!(registered, 0);
}

#[tokio::test]
async fn a_durable_body_that_fails_with_a_code_outside_the_character_set_is_quarantined_and_registers_no_code(
) {
    let (outcome, state, registered) =
        turn_that_ends_with(BodyEnd::ReturnsDeclaredErrorOutsideTheCharacterSet).await;
    assert!(
        matches!(
            outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(state, WorkflowRunState::Quarantined);
    assert_eq!(registered, 0);
}
