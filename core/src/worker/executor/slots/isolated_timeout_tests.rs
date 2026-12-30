//! The timeout of an isolated run: its child gets the stop of the timeout, the
//! body has the cancel grace of the task to stop, and the kill of the child is
//! the last step.
//!
//! The clock rules are pure tests of [`RunClock`]. The children are scripts that
//! read the frames of their slot and answer as a child of the core does. A child
//! that got the stop of the timeout leaves a file, so a test knows that it is in
//! the grace.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use super::dispatch::{CancelEnd, CancelledEnd, TimeoutCancel, TimeoutSeen};
use super::isolated::{cancel_grace_of, AtBound, RunClock};
use super::route::IsolatedCancelStop;
use super::scripted::{
    answer_of, boot, isolated_config, isolated_init, process_ended, read_frame, reported,
    result_frame, run_cancelled, send, serving, serving_pid, shell, start_isolated_with_live,
    started_at, submit_isolated, submit_isolated_with_cancel_stop, task, timeout_micros, until,
    SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::seat_runs::SHARED_BACKSTOP_MARGIN;
use super::*;
use crate::worker::cancel_router::{AttemptFenceKey, LiveDispatches, StopCause, StopRouting};
use crate::worker::executor::protocol::{
    CancelGraceMicros, CancelledBody, CancelledLoop, ChildFrame, IsolatedEndPathFrame, NoLeftWork,
};
use crate::worker::executor::supervisor::Spawner;
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_model::core::reported_work::{LeftoverName, LoopHoldsTasks};
use perennial_core_model::core::task::retry::MIN_TASK_TIMEOUT_MICROS;
use perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS;
use perennial_core_model::events::{AttemptStart, LostClaimEnd, OperatorCancelEnd};
use perennial_core_model::model_test_support::test_dir::TestDir;

/// The timeout of the runs that must reach it: the shortest one of a task.
const TIMEOUT_MICROS: u64 = MIN_TASK_TIMEOUT_MICROS;
/// A grace that no child of these tests uses up.
const LONG_GRACE_MICROS: u64 = 30_000_000;

// ---------------------------------------------------------------------------
// The clock (pure)
// ---------------------------------------------------------------------------

fn grace(micros: u64) -> CancelGraceMicros {
    CancelGraceMicros::new(micros).expect("a grace inside the bounds")
}

fn end_path(task_id: uuid::Uuid) -> IsolatedEndPathFrame {
    IsolatedEndPathFrame {
        task_id,
        work: EndWork::new(0).expect("no work yet"),
    }
}

/// The clock of a run whose child latched at `now`, after `clock`.
fn latched(clock: RunClock, now: tokio::time::Instant) -> RunClock {
    clock
        .after(&end_path(uuid::Uuid::from_u128(1)), now)
        .expect("the first count of an end path")
}

/// The deadline gives the body its grace. The end of the grace, and the progress
/// bound of an end path, kill the child.
#[test]
fn a_deadline_stops_the_body_and_the_end_of_its_grace_kills_the_child() {
    let now = tokio::time::Instant::now();
    let deadline = RunClock::Deadline { until: Some(now) };
    let end_of_grace = now + Duration::from_millis(300);

    assert_eq!(
        deadline.at_bound(now, grace(300_000)),
        AtBound::StopTheBody {
            until: end_of_grace
        }
    );
    for clock in [
        RunClock::GraceAfterDeadline {
            until: end_of_grace,
        },
        latched(deadline, now),
    ] {
        assert_eq!(
            clock.at_bound(now, grace(300_000)),
            AtBound::KillTheChild,
            "{clock:?}"
        );
    }
}

/// A run that got another stop is killed at the end of the grace after its
/// deadline at the latest. That grace is not counted twice.
#[test]
fn the_last_bound_of_a_run_is_the_end_of_the_grace_after_its_deadline() {
    let now = tokio::time::Instant::now();
    let deadline = RunClock::Deadline { until: Some(now) };
    let end_of_grace = now + Duration::from_millis(300);
    for (clock, last) in [
        (RunClock::Deadline { until: None }, None),
        (deadline, Some(end_of_grace)),
        (
            RunClock::GraceAfterDeadline {
                until: end_of_grace,
            },
            Some(end_of_grace),
        ),
        (latched(deadline, now), Some(now + SHARED_BACKSTOP_MARGIN)),
    ] {
        assert_eq!(clock.last_bound(grace(300_000)), last, "{clock:?}");
    }
}

/// A child that latches in the grace had a body that returned before it read the
/// stop: the progress bound takes the place of the grace, as after a deadline.
#[test]
fn a_latch_in_the_grace_gives_the_progress_bound() {
    let now = tokio::time::Instant::now();
    let in_grace = RunClock::GraceAfterDeadline {
        until: now + Duration::from_millis(300),
    };

    assert_eq!(
        latched(in_grace, now).until(),
        Some(now + SHARED_BACKSTOP_MARGIN)
    );
}

/// A task that leaves a stop request to its body stores no grace. After its
/// timeout it has the default one of a task.
#[test]
fn a_task_with_no_stored_grace_has_the_default_grace_after_its_timeout() {
    let declared = grace(700_000);
    assert_eq!(
        cancel_grace_of(IsolatedCancelStop::KillAfterGrace(declared)),
        declared
    );
    assert_eq!(
        cancel_grace_of(IsolatedCancelStop::CooperativeOnly).get(),
        DEFAULT_CANCEL_GRACE_MICROS
    );
}

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

/// The end of a run whose timeout of [`TIMEOUT_MICROS`] passed.
fn timed_out(cancel: TimeoutCancel, seen: TimeoutSeen) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: timeout_micros(TIMEOUT_MICROS),
        retry: RetryPlacement::SameClass,
        cancel,
        seen,
    }
}

/// The end of a run whose child reported that the body stopped after its
/// timeout.
fn stopped_after_its_timeout() -> AttemptEnd {
    timed_out(
        TimeoutCancel::Ended(CancelEnd::ReturnedAfterSignal),
        TimeoutSeen::ReportedByChild {
            start: AttemptStart::Reported {
                started_at: started_at(),
            },
        },
    )
}

/// The end of a run whose child was killed after the timeout.
fn killed_after_its_timeout() -> AttemptEnd {
    timed_out(TimeoutCancel::NoSignal, TimeoutSeen::AtKill)
}

/// The report that the body of `task` stopped and left no work.
fn stopped(task: &ClaimedTask) -> ChildFrame {
    run_cancelled(
        task,
        CancelledBody::Ran,
        CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop),
    )
}

/// A child that boots, reads one run frame, and then the stop of that run for
/// `cause`. It leaves the file `told` in `dir` and does `after_stop`. Another
/// frame than that stop ends it with exit code 3.
fn child_that_reads_a_stop(dir: &TestDir, cause: &str, after_stop: &str) -> String {
    format!(
        r#"{boot}{run}{stop}case $meta in *cancel_run*{cause}*) touch "{told}";; *) exit 3;; esac; {after_stop}"#,
        boot = boot(&isolated_init()),
        run = read_frame(),
        stop = read_frame(),
        told = dir.file("told"),
    )
}

/// Waits until the child of [`child_that_reads_a_stop`] read the stop.
async fn until_told(dir: &TestDir) {
    until(
        "the child reads the stop of its run",
        STATE_WAIT,
        &[],
        || dir.path().join("told").exists(),
    )
    .await;
}

/// A pool of one slot for one test.
struct OneSlot {
    spawner: Spawner,
    pool: IsolatedPool,
    board: Arc<PoolBoard>,
    live: LiveDispatches,
}

impl OneSlot {
    fn start(script: &str) -> Self {
        let spawner = Spawner::start().expect("the spawner starts");
        let live = LiveDispatches::default();
        let (pool, board) =
            start_isolated_with_live(&spawner, 1, isolated_config(shell(script)), live.clone());
        Self {
            spawner,
            pool,
            board,
            live,
        }
    }

    /// Sends `task` with the timeout `timeout` and the stop `cancel_stop`.
    fn submit(
        &self,
        task: &ClaimedTask,
        timeout: u64,
        cancel_stop: IsolatedCancelStop,
    ) -> oneshot::Receiver<AttemptEnd> {
        let deadline = IsolatedDeadline::After(timeout_micros(timeout));
        submit_isolated_with_cancel_stop(&self.pool, task, deadline, cancel_stop)
    }

    /// Routes a stop of the run of `task` for `cause`, once the run is held.
    async fn route_stop(&self, task: &ClaimedTask, cause: StopCause) {
        until("the run of the task is held", STATE_WAIT, &[], || {
            self.live.held_task_ids().contains(&task.task_id)
        })
        .await;
        let key = AttemptFenceKey::new(task.task_id, task.claim_generation);
        assert_eq!(self.live.request_stop(key, cause), StopRouting::Routed);
    }

    async fn stop(self) {
        let _report = self.pool.stop(Duration::from_secs(5)).await;
        let _reaped = self.spawner.stop(SPAWNER_STOP_WAIT);
    }
}

const fn kill_after(grace: CancelGraceMicros) -> IsolatedCancelStop {
    IsolatedCancelStop::KillAfterGrace(grace)
}

/// The body stops at the request of its timeout: the run ends as a timeout, and
/// the same child serves the next task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_stops_at_its_timeout_ends_its_run_and_keeps_its_child() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let second = task(2, ExecutionMode::Isolated);
    let next_run = format!(
        "{}{}{}{}exit 3",
        send(&[stopped(&first)]),
        read_frame(),
        send(&[result_frame(&second, 2)]),
        read_frame(),
    );
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "timeout", &next_run));
    let child = serving(&slot.board, 0).await;

    let end = slot.submit(&first, TIMEOUT_MICROS, kill_after(grace(LONG_GRACE_MICROS)));

    assert_eq!(answer_of(end).await, stopped_after_its_timeout());
    let next = submit_isolated(&slot.pool, &second, IsolatedDeadline::NoDeadline);
    assert_eq!(answer_of(next).await, reported(2));
    assert_eq!(
        serving_pid(&slot.board, 0),
        Some(child),
        "one child ran both"
    );
    slot.stop().await;
}

/// The body goes on: its child got the stop, and is killed at the end of the
/// grace and not before. The end comes after the exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_goes_on_after_its_timeout_is_killed_at_the_end_of_its_grace() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "timeout", "exec sleep 60"));
    let child = serving(&slot.board, 0).await;
    let sent_at = Instant::now();

    let end = answer_of(slot.submit(&first, TIMEOUT_MICROS, kill_after(grace(1_000_000)))).await;

    let took = sent_at.elapsed();
    assert_eq!(end, killed_after_its_timeout());
    assert!(
        dir.path().join("told").exists(),
        "the body was asked to stop"
    );
    assert!(
        took >= Duration::from_micros(TIMEOUT_MICROS + 1_000_000),
        "the kill came in the grace, {took:?} after the start"
    );
    assert!(process_ended(child.as_pid_t()));
    slot.stop().await;
}

/// A stop request that comes before the timeout keeps its whole grace: the
/// timeout passes in it, and the body still ends by itself, as cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_request_before_the_timeout_keeps_its_whole_grace() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    // The child reads the stop after its run began, and answers 3.5 s later, so
    // the timeout of 3 s passes before the answer.
    let answers_late = format!(
        "sleep 3.5; {}{}exit 3",
        send(&[stopped(&first)]),
        read_frame()
    );
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "operator", &answers_late));

    let end = slot.submit(&first, 3_000_000, kill_after(grace(LONG_GRACE_MICROS)));
    slot.route_stop(&first, StopCause::OperatorCancel).await;

    assert_eq!(
        answer_of(end).await,
        AttemptEnd::Cancelled(CancelledEnd::ReportedByChild {
            end: OperatorCancelEnd::ReturnedAfterSignal,
            start: AttemptStart::Reported {
                started_at: started_at()
            },
        })
    );
    slot.stop().await;
}

/// The body returned before its child read the stop: its result is the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_that_crosses_the_stop_of_the_timeout_is_the_end() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let crosses = format!("{}{}exit 3", send(&[result_frame(&first, 7)]), read_frame());
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "timeout", &crosses));

    let end = slot.submit(&first, TIMEOUT_MICROS, kill_after(grace(LONG_GRACE_MICROS)));

    assert_eq!(answer_of(end).await, reported(7));
    slot.stop().await;
}

/// The body returned before its child read the stop, and its end path takes
/// longer than the grace: the progress bound holds, and the result is the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_end_path_that_began_before_the_stop_was_read_keeps_its_result() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let works_on = format!(
        "{}sleep 3; {}{}exit 3",
        send(&[ChildFrame::IsolatedEndPath(end_path(first.task_id))]),
        send(&[result_frame(&first, 7)]),
        read_frame(),
    );
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "timeout", &works_on));

    let end = slot.submit(&first, TIMEOUT_MICROS, kill_after(grace(2_000_000)));

    assert_eq!(answer_of(end).await, reported(7));
    slot.stop().await;
}

/// Work that the stopped body left and that did not stop: the child is killed
/// first, and the timeout is recorded after its exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_stops_at_its_timeout_and_leaves_work_ends_after_the_exit_of_its_child() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let left = LoopHoldsTasks::new(
        std::num::NonZeroU64::MIN,
        vec![LeftoverName::cut("_write_after")],
    )
    .expect("one name for one piece");
    let report = run_cancelled(&first, CancelledBody::Ran, CancelledLoop::WorkLeft(left));
    let lives_on = format!("{}exec sleep 60", send(&[report]));
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "timeout", &lives_on));
    let child = serving(&slot.board, 0).await;

    let end = slot.submit(&first, TIMEOUT_MICROS, kill_after(grace(LONG_GRACE_MICROS)));

    assert_eq!(answer_of(end).await, stopped_after_its_timeout());
    assert!(process_ended(child.as_pid_t()));
    slot.stop().await;
}

/// The worker stops, and its drain deadline comes in the grace. The timeout
/// passed first, so the run ends by it and not as lost with its worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_deadline_in_the_grace_ends_the_run_by_its_timeout() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "timeout", "exec sleep 60"));
    let end = slot.submit(&first, TIMEOUT_MICROS, kill_after(grace(LONG_GRACE_MICROS)));
    until_told(&dir).await;

    let report = slot.pool.stop(Duration::from_millis(100)).await;

    assert_eq!(
        report,
        PoolStopReport::KilledAtDrainDeadline {
            killed: vec![first.task_id]
        }
    );
    assert_eq!(answer_of(end).await, killed_after_its_timeout());
    let _reaped = slot.spawner.stop(SPAWNER_STOP_WAIT);
}

/// The claim is lost in the grace. Another attempt may run the task, so a task
/// with no declared grace is killed at once, and nothing is written for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_that_is_lost_in_the_grace_ends_the_run_as_a_lost_claim() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let slot = OneSlot::start(&child_that_reads_a_stop(&dir, "timeout", "exec sleep 60"));
    let end = slot.submit(&first, TIMEOUT_MICROS, IsolatedCancelStop::CooperativeOnly);
    until_told(&dir).await;

    slot.route_stop(&first, StopCause::ClaimLost).await;

    assert_eq!(
        answer_of(end).await,
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
    slot.stop().await;
}
