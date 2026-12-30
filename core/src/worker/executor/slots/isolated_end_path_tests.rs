//! The deadline of an isolated run that latched: the child sends
//! `isolated_end_path` at its latch, the deadline stops, and a progress bound
//! of one margin takes its place.
//!
//! The clock rules are pure tests of [`RunClock`]. The runs use scripted
//! children and the real clock: the margin is 10 s, so the two tests that
//! wait for it take that long.

use std::time::{Duration, Instant as StdInstant};

use tokio::time::Instant;

use super::dispatch::CancelledEnd;
use super::isolated::{AtBound, HostSeatOutOfTurn, ProgressNotGrowing, RunClock};
use super::scripted::{
    answer_of, boot, claimed_at, exit_of, isolated_config, isolated_init, own_seat_end, read_frame,
    reported, result_frame, run_cancelled, send, shell, start_isolated, start_isolated_with_live,
    started_at, submit_isolated, task, timeout_micros, until, SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::seat_runs::SHARED_BACKSTOP_MARGIN;
use super::*;
use crate::worker::cancel_router::{AttemptFenceKey, LiveDispatches, StopCause, StopRouting};
use crate::worker::executor::protocol::{
    CancelGraceMicros, CancelledBody, CancelledLoop, ChildFrame, IsolatedEndPathFrame, NoLeftWork,
    TaskTimeoutMicros,
};
use crate::worker::executor::supervisor::Spawner;
use crate::worker::probation::AttemptStuck;
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::host_seat::{
    HostSeatReport, HOST_SEAT_START_BOUND,
};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::events::{AttemptStart, OperatorCancelEnd};

fn end_path_frame(task: &ClaimedTask, work: u64) -> ChildFrame {
    ChildFrame::IsolatedEndPath(IsolatedEndPathFrame {
        task_id: task.task_id,
        work: EndWork::new(work).unwrap(),
    })
}

fn frame_of(work: u64) -> IsolatedEndPathFrame {
    IsolatedEndPathFrame {
        task_id: uuid::Uuid::from_u128(1),
        work: EndWork::new(work).unwrap(),
    }
}

async fn stop_pool(pool: IsolatedPool, spawner: Spawner) {
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// The slot sends the run frame; the script reads it.
fn after_run_frame() -> String {
    format!("{}{}", boot(&isolated_init()), read_frame())
}

// ---------------------------------------------------------------------------
// The clock (pure)
// ---------------------------------------------------------------------------

/// The latch takes the later of the deadline and one margin after the frame.
#[test]
fn the_latch_moves_the_bound_to_the_later_of_the_deadline_and_one_margin() {
    let now = Instant::now();
    let near = now + Duration::from_secs(1);
    let far = now + SHARED_BACKSTOP_MARGIN * 3;
    let clock = |until| RunClock::Deadline { until: Some(until) };

    let from_near = clock(near).after(&frame_of(0), now).unwrap();
    let from_far = clock(far).after(&frame_of(0), now).unwrap();

    assert_eq!(from_near.until(), Some(now + SHARED_BACKSTOP_MARGIN));
    assert_eq!(from_far.until(), Some(far));
}

/// A run with no deadline has no bound after its latch either.
#[test]
fn a_run_with_no_deadline_has_no_bound_after_its_latch() {
    let clock = RunClock::Deadline { until: None };

    let latched = clock.after(&frame_of(0), Instant::now()).unwrap();

    assert_eq!(latched.until(), None);
}

/// A frame with a larger count moves the bound to one margin after it, and
/// never earlier.
#[test]
fn a_larger_count_moves_the_bound_and_never_earlier() {
    let start = Instant::now();
    let latched = RunClock::Deadline {
        until: Some(start + Duration::from_secs(1)),
    }
    .after(&frame_of(0), start)
    .unwrap();

    let later = start + Duration::from_secs(6);
    let moved = latched.after(&frame_of(5), later).unwrap();
    assert_eq!(moved.until(), Some(later + SHARED_BACKSTOP_MARGIN));

    let early = start + Duration::from_secs(2);
    let kept = moved.after(&frame_of(6), early).unwrap();
    assert_eq!(kept.until(), Some(later + SHARED_BACKSTOP_MARGIN));
}

/// A count that is not larger than the last one is refused; the first frame
/// may carry any count.
#[test]
fn a_count_that_is_not_larger_is_refused() {
    let now = Instant::now();
    let latched = RunClock::Deadline { until: None }
        .after(&frame_of(7), now)
        .unwrap();

    assert_eq!(latched.after(&frame_of(7), now), Err(ProgressNotGrowing));
    assert_eq!(latched.after(&frame_of(3), now), Err(ProgressNotGrowing));
    assert!(latched.after(&frame_of(8), now).is_ok());
}

/// The start of a seat has its own bound, and the timeout counts from the word
/// that the seat is ready.
#[test]
fn the_start_of_a_host_seat_stops_the_clock_of_the_timeout() {
    let begin = Instant::now();
    let timeout = TaskTimeoutMicros::new(1_000_000);
    let deadline = RunClock::Deadline {
        until: Some(begin + Duration::from_secs(1)),
    };
    let grace = CancelGraceMicros::new(500_000).unwrap();

    let starting = deadline
        .after_host_seat(HostSeatReport::Starting, timeout, begin)
        .unwrap();
    let bound = begin + HOST_SEAT_START_BOUND + SHARED_BACKSTOP_MARGIN;
    assert_eq!(starting.until(), Some(bound));
    assert_eq!(starting.at_bound(bound, grace), AtBound::GiveUpTheChild);

    let ready_at = begin + Duration::from_secs(20);
    let ready = starting
        .after_host_seat(HostSeatReport::Ready, timeout, ready_at)
        .unwrap();
    assert_eq!(ready.until(), Some(ready_at + Duration::from_secs(1)));

    let again = starting.after_host_seat(HostSeatReport::Starting, timeout, begin);
    assert_eq!(again, Err(HostSeatOutOfTurn));
    let ready_first = deadline.after_host_seat(HostSeatReport::Ready, timeout, begin);
    assert_eq!(ready_first, Err(HostSeatOutOfTurn));
    assert_eq!(starting.after(&frame_of(0), begin), Err(ProgressNotGrowing));
}

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

/// The body returned and the child latched before the deadline: a result
/// that comes after the deadline is the end of the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_after_the_latch_keeps_the_result() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}sleep 1.5; {}exit 0",
        after_run_frame(),
        send(&[end_path_frame(&first, 0)]),
        send(&[result_frame(&first, 7)]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));
    let started = StdInstant::now();

    let answer = answer_of(submit_isolated(
        &pool,
        &first,
        IsolatedDeadline::After(timeout_micros(1_000_000)),
    ))
    .await;

    assert!(started.elapsed() >= Duration::from_millis(1_500));
    assert_eq!(answer, reported(7));
    stop_pool(pool, spawner).await;
}

/// A child that latched and then reports no work for one margin is killed, and
/// its run is stuck after the return of its body. Its timeout did not end it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frozen_end_path_past_the_progress_bound_is_stuck_after_the_return() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}sleep 60",
        after_run_frame(),
        send(&[end_path_frame(&first, 0)]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));
    let started = StdInstant::now();

    let answer = answer_of(submit_isolated(
        &pool,
        &first,
        IsolatedDeadline::After(timeout_micros(1_000_000)),
    ))
    .await;

    assert!(started.elapsed() >= SHARED_BACKSTOP_MARGIN);
    assert_eq!(own_seat_end(&answer), SeatEndCode::StuckChildKilled);
    let (_exit, occupant) = exit_of(&answer, &first);
    assert_eq!(occupant.stuck, AttemptStuck::AfterReturn);
    stop_pool(pool, spawner).await;
}

/// A frame with a larger count moves the bound: the run lives past one
/// margin after its latch, and its result is the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moving_end_path_lives_past_one_margin_after_its_latch() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}sleep 6; {}sleep 6; {}exit 0",
        after_run_frame(),
        send(&[end_path_frame(&first, 0)]),
        send(&[end_path_frame(&first, 9)]),
        send(&[result_frame(&first, 7)]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));
    let started = StdInstant::now();

    let answer = answer_of(submit_isolated(
        &pool,
        &first,
        IsolatedDeadline::After(timeout_micros(1_000_000)),
    ))
    .await;

    assert!(started.elapsed() > SHARED_BACKSTOP_MARGIN);
    assert_eq!(answer, reported(7));
    stop_pool(pool, spawner).await;
}

/// A count that does not grow is a frame out of turn: the child is
/// discarded and the run takes the crash path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_that_does_not_grow_takes_the_crash_path() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}{}sleep 60",
        after_run_frame(),
        send(&[end_path_frame(&first, 4)]),
        send(&[end_path_frame(&first, 4)]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));

    let answer = answer_of(submit_isolated(
        &pool,
        &first,
        IsolatedDeadline::After(timeout_micros(30_000_000)),
    ))
    .await;

    assert!(matches!(answer, AttemptEnd::LostWithChild(_)), "{answer:?}");
    stop_pool(pool, spawner).await;
}

fn cancelled_after_signal() -> AttemptEnd {
    AttemptEnd::Cancelled(CancelledEnd::ReportedByChild {
        end: OperatorCancelEnd::ReturnedAfterSignal,
        start: AttemptStart::Reported {
            started_at: started_at(),
        },
    })
}

/// The deadline of the run in the cancel test: far past the test.
const CANCEL_TEST_DEADLINE_MICROS: u64 = 30_000_000;

/// Route the operator cancel of `task` once `run_one` moved the run clock of
/// the run to the end-path state (it read the latch frame): order, not time.
/// `clock_moved` is the observation installed before the run was submitted.
async fn route_cancel_after_the_latch(
    live: &LiveDispatches,
    task: &ClaimedTask,
    clock_moved: &super::end_path_clock_seen::ClockSeen,
) {
    until("the run of the task is held", STATE_WAIT, &[], || {
        live.held_task_ids().contains(&task.task_id)
    })
    .await;
    if tokio::time::timeout(STATE_WAIT, clock_moved.moved())
        .await
        .is_err()
    {
        panic!(
            "run_one of task {} did not move its run clock to the end path within {STATE_WAIT:?}: the latch frame was not read",
            task.task_id
        );
    }
    assert_eq!(
        live.request_stop(
            AttemptFenceKey::new(task.task_id, task.claim_generation),
            StopCause::OperatorCancel,
        ),
        StopRouting::Routed
    );
}

/// An operator cancel while the end path works: the child reads the stop at
/// its next slice and reports `run_cancelled`; the end is `Cancelled`. A
/// progress frame that the child sent before it read the stop is not out of
/// turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_cancel_during_the_end_path_ends_the_run_cancelled() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}{}case $meta in *cancel_run*) {}{};; *) exit 3;; esac; {}exit 3",
        after_run_frame(),
        send(&[end_path_frame(&first, 0)]),
        read_frame(),
        send(&[end_path_frame(&first, 3)]),
        send(&[run_cancelled(
            &first,
            CancelledBody::Ran,
            CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop),
        )]),
        read_frame(),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let clock_moved = super::end_path_clock_seen::install(first.task_id);
    let receiver = submit_isolated(
        &pool,
        &first,
        IsolatedDeadline::After(timeout_micros(CANCEL_TEST_DEADLINE_MICROS)),
    );
    route_cancel_after_the_latch(&live, &first, &clock_moved).await;

    assert_eq!(answer_of(receiver).await, cancelled_after_signal());
    stop_pool(pool, spawner).await;
}
