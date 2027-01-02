//! Tests of the timers of a durable function run whose due wake-up waits on a
//! paused queue: the end window enters its ending with the cause of a paused
//! queue (2), the workflow run deadline with its sibling (17). The same runs on
//! a queue that is not paused enter ending with the plain causes (19 and 13).
//! Each run is read to its end in the feed. The deadline also ends a run that
//! stopped at its crash limit, on a paused queue and on one that is not.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::{DateTime, Duration, TimeZone, Utc};
use uuid::Uuid;

use super::{run_durable_wake_up, DurableRunOptions};
use crate::durable::wake_up::BeginWakeUpOutcome;
use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::lifecycle::{stop_at_the_crash_limit, CRASH_LIMIT};
use crate::durable_test_support::run_end::{durable_spec, try_begin_wake_up_of};
use perennial_core_model::catalog::{CancelCause, DeadlineCause, RunEndKind, WorkflowRunState};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::expiry_and_orphans::run_wake_up_deadline_pass;
use perennial_core_store::broker::paused_queue_timers::{
    run_paused_queue_timer_pass, PausedQueueTimerReport,
};
use perennial_core_store::broker::queue_pauses::{
    pause_queue, resume_queue, QueuePauseRequest, QueueResumeRequest,
};
use perennial_core_store::feed::event::{FeedEvent, WorkflowRunEndCause, WorkflowRunEvent};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    release_wake_up_unhosted, BegunWakeUp, WakeUpReleaseOutcome,
};

const MAIN: &str = "dur.main";
/// The queue of the wake-ups of `MAIN`.
const WAKE_UP_QUEUE: &str = "default";
/// The seconds after the start at which the timer under test passes.
const TIMER_AFTER_SECONDS: f64 = 10.0;
/// A clock step that passes the timer.
const PAST_THE_TIMER_SECONDS: i64 = 30;
/// The most wake-ups that one drain runs.
const DRAIN_BOUND: usize = 4;
/// The batch of the passes under test.
const PASS_BATCH: i32 = 16;

/// The timer of the run under test.
#[derive(Clone, Copy)]
enum Timer {
    EndWindow,
    Deadline,
}

/// Whether the wake-up queue is paused while the timer passes.
#[derive(Clone, Copy)]
enum WakeUpQueue {
    Paused,
    NotPaused,
}

async fn harness() -> GraphTestHarness {
    GraphTestHarness::new(HarnessConfig::default().with_workflow(durable_spec(MAIN))).await
}

/// Starts a run of `MAIN` whose due wake-up waits, and sets `timer` to pass
/// `TIMER_AFTER_SECONDS` after now.
async fn start_run_with_timer(h: &GraphTestHarness, timer: Timer) -> Uuid {
    let run = h.start_graph(MAIN, 1, b"{}").await;
    let column = match timer {
        Timer::EndWindow => "end_window_ends_at",
        Timer::Deadline => "deadline",
    };
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let sql = format!(
        "UPDATE perennial.perennial_workflow_runs \
         SET {column} = perennial.perennial_now() + $2::float8 * interval '1 second' \
         WHERE id = $1"
    );
    client
        .execute(&sql, &[&run, &TIMER_AFTER_SECONDS])
        .await
        .expect("set the timer of the run");
    run
}

async fn pause_wake_up_queue(h: &GraphTestHarness) {
    let request = QueuePauseRequest {
        queue_name: WAKE_UP_QUEUE.to_owned(),
        command_id: mint_task_id().expect("a command id"),
        operator_reason: "hold the wake-ups".to_owned(),
    };
    pause_queue(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("pause the wake-up queue");
}

async fn resume_wake_up_queue(h: &GraphTestHarness) {
    let request = QueueResumeRequest {
        queue_name: WAKE_UP_QUEUE.to_owned(),
        command_id: mint_task_id().expect("a command id"),
        operator_reason: "release the wake-ups".to_owned(),
    };
    resume_queue(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("resume the wake-up queue");
}

/// Runs every due wake-up of `MAIN`; an ending run drains in its wake-up.
async fn drain(h: &GraphTestHarness) {
    for _round in 0..DRAIN_BOUND {
        let Some(begun) = try_begin_wake_up_of(h, MAIN).await else {
            return;
        };
        run_ending_wake_up(h, &begun).await;
    }
}

/// Runs the begun wake-up `begun` of a run that is ending.
async fn run_ending_wake_up(h: &GraphTestHarness, begun: &BegunWakeUp) {
    let _report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        |_ctx| Box::pin(async move { unreachable!("an ending run never replays its body") }),
    )
    .await
    .expect("durable wake-up");
}

/// The ending cause that the run row stores, and the state of the run.
async fn ending_cause_and_state(h: &GraphTestHarness, run: Uuid) -> (Option<i16>, i16) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT ending_cause, state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the ending facts");
    (row.get(0), row.get(1))
}

/// The one end event of `run` in the feed, read back through the decoder.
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

/// Passes the timer under the given state of the queue, lets the pass and
/// the wake-ups run, and returns the end of the run as the feed holds it,
/// with the cause that the run row stored when the run entered ending.
async fn run_to_its_end(
    timer: Timer,
    queue: WakeUpQueue,
) -> (RunEndKind, WorkflowRunEndCause, i16) {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_run_with_timer(&h, timer).await;
    match queue {
        WakeUpQueue::Paused => pause_wake_up_queue(&h).await,
        WakeUpQueue::NotPaused => {}
    }
    h.advance_clock(PAST_THE_TIMER_SECONDS).await;
    let report = run_wake_up_deadline_pass(&h.pool, StatementLog::Off, PASS_BATCH)
        .await
        .expect("the wake-up deadline pass");
    let entered_by_pass = report.paused_queue.entered_ending_by_end_window
        + report.paused_queue.entered_ending_by_deadline;
    match queue {
        WakeUpQueue::Paused => {
            assert_eq!(entered_by_pass, 1, "the pass enters the run: {report:?}");
            let (cause, state) = ending_cause_and_state(&h, run).await;
            assert_eq!(state, WorkflowRunState::Ending.to_db_code());
            assert!(cause.is_some(), "the run row stores the cause");
            resume_wake_up_queue(&h).await;
        }
        WakeUpQueue::NotPaused => {
            assert_eq!(entered_by_pass, 0, "no paused queue, no entry: {report:?}");
        }
    }
    drain(&h).await;
    let (cause, state) = ending_cause_and_state(&h, run).await;
    assert!(
        matches!(
            WorkflowRunState::from_db_code(state),
            Some(WorkflowRunState::Cancelled | WorkflowRunState::Expired)
        ),
        "the run ended: state {state}"
    );
    let (end, end_cause) = end_in_the_feed(&h, run).await;
    h.teardown().await;
    (
        end,
        end_cause,
        cause.expect("an ended run keeps its ending cause"),
    )
}

#[tokio::test]
async fn an_end_window_that_passes_while_the_wake_up_queue_is_paused_ends_the_run_with_cause_2() {
    let (end, cause, stored) = run_to_its_end(Timer::EndWindow, WakeUpQueue::Paused).await;
    assert_eq!(end, RunEndKind::Cancelled);
    assert_eq!(
        cause,
        WorkflowRunEndCause::Cancel(CancelCause::EndWindowPassedWhileQueuePaused)
    );
    assert_eq!(stored, 2);
}

#[tokio::test]
async fn a_deadline_that_passes_while_the_wake_up_queue_is_paused_ends_the_run_with_cause_17() {
    let (end, cause, stored) = run_to_its_end(Timer::Deadline, WakeUpQueue::Paused).await;
    assert_eq!(end, RunEndKind::DeadlinePassed);
    assert_eq!(
        cause,
        WorkflowRunEndCause::Deadline(DeadlineCause::WorkflowRunDeadlinePassedWhileQueuePaused)
    );
    assert_eq!(stored, 17);
}

#[tokio::test]
async fn an_end_window_that_passes_on_a_queue_that_is_not_paused_ends_the_run_with_cause_19() {
    let (end, cause, stored) = run_to_its_end(Timer::EndWindow, WakeUpQueue::NotPaused).await;
    assert_eq!(end, RunEndKind::Cancelled);
    assert_eq!(
        cause,
        WorkflowRunEndCause::Cancel(CancelCause::EndWindowPassed)
    );
    assert_eq!(stored, 19);
}

#[tokio::test]
async fn a_deadline_that_passes_on_a_queue_that_is_not_paused_ends_the_run_with_cause_13() {
    let (end, cause, stored) = run_to_its_end(Timer::Deadline, WakeUpQueue::NotPaused).await;
    assert_eq!(end, RunEndKind::DeadlinePassed);
    assert_eq!(
        cause,
        WorkflowRunEndCause::Deadline(DeadlineCause::WorkflowRunDeadlinePassed)
    );
    assert_eq!(stored, 13);
}

#[tokio::test]
async fn a_paused_queue_with_no_timer_passed_leaves_the_run_and_its_wake_up_alone() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_run_with_timer(&h, Timer::EndWindow).await;
    pause_wake_up_queue(&h).await;
    let report = run_paused_queue_timer_pass(&h.pool, StatementLog::Off, PASS_BATCH)
        .await
        .expect("the pass");
    assert_eq!(report, PausedQueueTimerReport::default());
    let (cause, state) = ending_cause_and_state(&h, run).await;
    assert_eq!(
        (cause, state),
        (None, WorkflowRunState::Active.to_db_code())
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_that_entered_ending_on_a_paused_queue_is_not_entered_again_by_the_next_pass() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_run_with_timer(&h, Timer::Deadline).await;
    pause_wake_up_queue(&h).await;
    h.advance_clock(PAST_THE_TIMER_SECONDS).await;
    let first = run_paused_queue_timer_pass(&h.pool, StatementLog::Off, PASS_BATCH)
        .await
        .expect("the first pass");
    assert_eq!(first.entered_ending_by_deadline, 1);
    let second = run_paused_queue_timer_pass(&h.pool, StatementLog::Off, PASS_BATCH)
        .await
        .expect("the second pass");
    assert_eq!(second, PausedQueueTimerReport::default());
    let (cause, _state) = ending_cause_and_state(&h, run).await;
    assert_eq!(cause, Some(17));
    h.teardown().await;
}

/// Two runs whose partition is missing, in batches of one: the pass reads both and enters
/// none, and it enters both after the partition is there.
#[tokio::test]
async fn runs_with_a_missing_partition_wait_for_it_and_then_enter_their_ending() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_run_with_timer(&h, Timer::Deadline).await;
    let _second_run = start_run_with_timer(&h, Timer::Deadline).await;
    pause_wake_up_queue(&h).await;
    h.advance_clock(PAST_THE_TIMER_SECONDS).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let partition: String = client
        .query_one(
            "SELECT c.relname::text FROM perennial.perennial_workflow_runs r \
             JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("the partition of the runs")
        .get(0);
    let take = format!("ALTER TABLE perennial.{partition} RENAME TO partition_set_aside");
    client
        .batch_execute(&take)
        .await
        .expect("take the partition away");

    let without = run_paused_queue_timer_pass(&h.pool, StatementLog::Off, 1)
        .await
        .expect("a missing partition is no failure of the pass");
    let expected = PausedQueueTimerReport {
        not_entered_partition_missing: 2,
        ..PausedQueueTimerReport::default()
    };
    assert_eq!(without, expected);

    let give_back = format!("ALTER TABLE perennial.partition_set_aside RENAME TO {partition}");
    client
        .batch_execute(&give_back)
        .await
        .expect("give the partition back");
    let with = run_paused_queue_timer_pass(&h.pool, StatementLog::Off, PASS_BATCH)
        .await
        .expect("the pass after the partition is there");
    assert_eq!(with.entered_ending_by_deadline, 2);
    h.teardown().await;
}

/// Begins the due wake-up of a run that its deadline ends, under the crash
/// limit; panics when the begin does not begin it.
async fn begin_the_ending(h: &GraphTestHarness) -> BegunWakeUp {
    match h.claim_and_begin_wake_up(Some(CRASH_LIMIT)).await {
        Some(BeginWakeUpOutcome::Begun(begun)) => begun,
        other => panic!("the deadline ends the run: its ending begins, got {other:?}"),
    }
}

#[tokio::test]
async fn a_run_stopped_at_the_crash_limit_expires_at_a_deadline_that_passes_on_a_paused_queue() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_run_with_timer(&h, Timer::Deadline).await;
    stop_at_the_crash_limit(&h, run).await;
    pause_wake_up_queue(&h).await;
    h.advance_clock(PAST_THE_TIMER_SECONDS).await;
    let report = run_paused_queue_timer_pass(&h.pool, StatementLog::Off, PASS_BATCH)
        .await
        .expect("the pass");
    assert_eq!(report.entered_ending_by_deadline, 1);
    resume_wake_up_queue(&h).await;
    let ending = begin_the_ending(&h).await;
    run_ending_wake_up(&h, &ending).await;
    let (_cause, state) = ending_cause_and_state(&h, run).await;
    assert_eq!(state, WorkflowRunState::Expired.to_db_code());
    h.teardown().await;
}

/// The worker of the first wake-up of the ending is lost. That is no crash of
/// the ending, and the crashes of the run's code count no more.
#[tokio::test]
async fn a_run_stopped_at_the_crash_limit_expires_at_its_deadline_after_the_loss_of_a_worker() {
    let h = harness().await;
    h.install_test_clock().await;
    let run = start_run_with_timer(&h, Timer::Deadline).await;
    stop_at_the_crash_limit(&h, run).await;
    h.advance_clock(PAST_THE_TIMER_SECONDS).await;
    let lost = begin_the_ending(&h).await;
    let released = release_wake_up_unhosted(
        &h.pool,
        StatementLog::Off,
        run,
        lost.retention_class_id,
        lost.worker_id,
        lost.claim_generation,
        None,
        None,
    )
    .await
    .expect("the release of the lost wake-up");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
    let ending = begin_the_ending(&h).await;
    run_ending_wake_up(&h, &ending).await;
    let (_cause, state) = ending_cause_and_state(&h, run).await;
    assert_eq!(state, WorkflowRunState::Expired.to_db_code());
    h.teardown().await;
}

#[tokio::test]
async fn a_batch_of_zero_runs_nothing() {
    let h = harness().await;
    let report = run_paused_queue_timer_pass(&h.pool, StatementLog::Off, 0)
        .await
        .expect("the pass");
    assert_eq!(report, PausedQueueTimerReport::default());
    h.teardown().await;
}

fn at(seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_700_000_000, 0)
        .single()
        .expect("a time")
        + Duration::seconds(seconds)
}

#[test]
fn the_earlier_timer_decides_and_the_end_window_wins_a_tie() {
    use perennial_core_store::broker::paused_queue_timers::PassedTimer;
    assert_eq!(PassedTimer::earlier_of(None, None), None);
    assert_eq!(
        PassedTimer::earlier_of(Some(at(5)), None),
        Some(PassedTimer::Deadline)
    );
    assert_eq!(
        PassedTimer::earlier_of(None, Some(at(5))),
        Some(PassedTimer::EndWindow)
    );
    assert_eq!(
        PassedTimer::earlier_of(Some(at(5)), Some(at(9))),
        Some(PassedTimer::Deadline)
    );
    assert_eq!(
        PassedTimer::earlier_of(Some(at(9)), Some(at(5))),
        Some(PassedTimer::EndWindow)
    );
    assert_eq!(
        PassedTimer::earlier_of(Some(at(5)), Some(at(5))),
        Some(PassedTimer::EndWindow)
    );
}
