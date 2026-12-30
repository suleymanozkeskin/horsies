//! The latch of the end path, the stop rule, the work count and the progress
//! reports of a run in a Rust child. No test here needs a database: the
//! latch and the stop are atomic steps of the cancel signal (async runs,
//! isolated runs, test runs) and of the gate of a seat (thread runs), and
//! the reports run on a paused clock.

use std::time::Duration;

use tokio::time::timeout;
use uuid::Uuid;

use super::end_path::{
    report_until_stopped, AsyncProgress, ProgressReport, ProgressSender, ProgressTicker,
};
use super::frame_writer::ProgressSet;
use super::run::RunLog;
use super::run_work::{CancelCause, Fire, RunCancelSignal, SignalState};
use super::seats::{BodyStart, DeadlineFire, GateCancel, GateEnd, RunGate};
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    CancelRunCause, ChildFrame, EndProgressFrame, RunRef, SeatEnd, SharedResultFrame,
    END_PROGRESS_INTERVAL,
};
use perennial_core_durable::host::running_body::end_path::{EndPathEntry, EndPathStep};
use perennial_core_durable::host::running_body::end_path::{EndWork, END_WORK_BOUND};
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::events::AttemptNumber;

/// The lanes of the writers of these tests hold this many frames.
const LANES_BOUND: usize = 8;
/// How many runs the random test makes, and the most intervals of one run.
const RANDOM_RUNS: u64 = 1_000;
const MOST_INTERVALS: u64 = 6;
/// The seed of the random test: the same runs in every run of the test.
const SEED: u64 = 0x9E37_79B9_7F4A_7C15;
/// Turns that a task spawned on the test runtime gets to run, with the clock
/// paused.
const TURNS_FOR_A_TASK: usize = 8;
/// A short step of the paused clock, below one interval.
const SHORT_OF_THE_INTERVAL: Duration = Duration::from_millis(1);

fn run(number: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(number).expect("a dispatch number"),
        task_id: Uuid::from_u128(u128::from(number)),
    }
}

/// The log fields of the run `run(number)`: a first attempt, no step.
fn log_of(number: u64) -> RunLog {
    RunLog {
        task_id: run(number).task_id,
        attempt: AttemptNumber::SMALLEST,
        step: LoggedStep::NotAStep,
    }
}

fn work(count: u64) -> EndWork {
    EndWork::new(count).expect("a count within the bound")
}

fn progress_frame(number: u64, count: u64) -> ChildFrame {
    ChildFrame::EndProgress(EndProgressFrame {
        run: run(number),
        work: work(count),
    })
}

fn gate_in_body() -> RunGate {
    let gate = RunGate::new();
    assert_eq!(gate.begin_body(), BodyStart::Start);
    gate
}

// ---------------------------------------------------------------------------
// The latch of a signal
// ---------------------------------------------------------------------------

/// The body returned first: the latch answers `Latched`, the signal has not
/// fired, and the deadline then fires nothing.
#[test]
fn the_latch_of_a_signal_answers_latched_and_the_deadline_fires_nothing() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.state(), SignalState::EndPath);
    assert!(!signal.is_cancelled());
    assert_eq!(signal.fire(CancelCause::Deadline), Fire::EndPath);
    assert_eq!(signal.state(), SignalState::EndPath);
    assert!(!signal.is_cancelled());
}

/// A second entry of the same end path answers `Latched` again.
#[test]
fn a_second_entry_of_the_end_path_answers_latched_again() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
}

/// An operator cancel fires the signal of a run in its end path.
#[test]
fn an_operator_cancel_fires_the_signal_of_a_run_in_its_end_path() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
    assert_eq!(
        signal.state(),
        SignalState::Fired {
            cause: CancelCause::Operator
        }
    );
    assert!(signal.is_cancelled());
}

/// The stop of a lost claim fires the signal of a run in its end path.
#[test]
fn a_lost_claim_fires_the_signal_of_a_run_in_its_end_path() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.fire(CancelCause::ClaimLost), Fire::Won);
    assert_eq!(
        signal.state(),
        SignalState::Fired {
            cause: CancelCause::ClaimLost
        }
    );
}

/// The deadline fired before the body returned: the latch answers
/// `AlreadyStopped` with the deadline.
#[test]
fn the_latch_of_a_signal_that_the_deadline_fired_answers_already_stopped() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.fire(CancelCause::Deadline), Fire::Won);
    assert_eq!(
        signal.enter_end_path(),
        EndPathEntry::AlreadyStopped {
            cause: CancelCause::Deadline
        }
    );
    assert_eq!(
        signal.state(),
        SignalState::Fired {
            cause: CancelCause::Deadline
        }
    );
}

/// An operator cancel came before the body returned: `AlreadyStopped`.
#[test]
fn the_latch_of_a_signal_that_an_operator_cancel_fired_answers_already_stopped() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
    assert_eq!(
        signal.enter_end_path(),
        EndPathEntry::AlreadyStopped {
            cause: CancelCause::Operator
        }
    );
}

/// The stop of a lost claim came before the body returned: `AlreadyStopped`.
#[test]
fn the_latch_of_a_signal_that_a_lost_claim_fired_answers_already_stopped() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.fire(CancelCause::ClaimLost), Fire::Won);
    assert_eq!(
        signal.enter_end_path(),
        EndPathEntry::AlreadyStopped {
            cause: CancelCause::ClaimLost
        }
    );
}

/// The entry into the end path wakes a wait for it, and a signal that fired
/// wakes it too.
#[tokio::test]
async fn the_entry_into_the_end_path_wakes_its_wait() {
    let signal = RunCancelSignal::new();
    let waiting = {
        let signal = signal.clone();
        tokio::spawn(async move { signal.end_path_entered_or_fired().await })
    };
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    timeout(Duration::from_secs(20), waiting)
        .await
        .expect("the wait ends within the bound")
        .expect("the waiting task ends");
}

// ---------------------------------------------------------------------------
// The work count and the stop check
// ---------------------------------------------------------------------------

/// A step adds its work and reads no stop.
#[test]
fn a_step_adds_its_work_and_continues_while_no_stop_came() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.end_path_step(5), EndPathStep::Continue);
    assert_eq!(signal.end_path_step(7), EndPathStep::Continue);
    assert_eq!(signal.end_work(), work(12));
}

/// A step that finds a stop gives its cause, and still adds its work.
#[test]
fn a_step_that_finds_a_stop_gives_its_cause() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.fire(CancelCause::ClaimLost), Fire::Won);
    assert_eq!(
        signal.end_path_step(3),
        EndPathStep::Stopped {
            cause: CancelCause::ClaimLost
        }
    );
    assert_eq!(signal.end_work(), work(3));
}

/// The signal of a thread run does not latch its end path, so it keeps the
/// advice of a draining worker. That is no stop: what the body returned is kept.
#[test]
fn a_step_in_a_draining_worker_continues() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.fire(CancelCause::WorkerDraining), Fire::Won);
    assert_eq!(signal.end_path_step(3), EndPathStep::Continue);
    assert_eq!(signal.end_work(), work(3));
}

/// The count stays at the bound of the protocol.
#[test]
fn the_work_count_stays_at_the_bound() {
    let signal = RunCancelSignal::new();
    assert_eq!(signal.end_path_step(u64::MAX), EndPathStep::Continue);
    assert_eq!(signal.end_work(), work(END_WORK_BOUND));
    assert_eq!(signal.end_path_step(1), EndPathStep::Continue);
    assert_eq!(signal.end_work(), work(END_WORK_BOUND));
}

// ---------------------------------------------------------------------------
// The latch of a thread seat: its gate
// ---------------------------------------------------------------------------

/// The body returned first: `Latched`; the deadline then loses its step, and
/// the return of the body is the return.
#[test]
fn the_gate_latches_the_end_path_and_the_deadline_loses() {
    let gate = gate_in_body();
    assert_eq!(gate.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(gate.fire_deadline(), DeadlineFire::Lost);
    assert_eq!(gate.finish(), GateEnd::Returned);
}

/// The run recorded the return before the latch was asked, as it can when a
/// host asks from another thread: the body returned first.
#[test]
fn the_latch_of_a_gate_that_recorded_the_return_answers_latched() {
    let gate = gate_in_body();
    assert_eq!(gate.finish(), GateEnd::Returned);
    assert_eq!(gate.enter_end_path(), EndPathEntry::Latched);
}

/// An operator cancel in the end path moves the gate to an end-path stop; the
/// serve loop sends no frame for it, and the return of the body gives the
/// stop with its cause.
#[test]
fn an_operator_cancel_stops_the_end_path_at_the_gate() {
    let gate = gate_in_body();
    assert_eq!(gate.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::EndPath);
    assert_eq!(
        gate.finish(),
        GateEnd::EndPathStopped {
            cause: CancelRunCause::Operator
        }
    );
}

/// The stop of a lost claim in the end path keeps its cause at the gate.
#[test]
fn a_lost_claim_stops_the_end_path_at_the_gate_with_its_cause() {
    let gate = gate_in_body();
    assert_eq!(gate.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(gate.cancel(CancelRunCause::ClaimLost), GateCancel::EndPath);
    assert_eq!(
        gate.finish(),
        GateEnd::EndPathStopped {
            cause: CancelRunCause::ClaimLost
        }
    );
}

/// A second stop after the first one does nothing, and the first cause stays.
#[test]
fn a_second_stop_in_the_end_path_changes_nothing() {
    let gate = gate_in_body();
    assert_eq!(gate.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::EndPath);
    assert_eq!(gate.cancel(CancelRunCause::ClaimLost), GateCancel::RunEnded);
    assert_eq!(
        gate.enter_end_path(),
        EndPathEntry::AlreadyStopped {
            cause: CancelCause::Operator
        }
    );
}

/// The deadline fired first: `AlreadyStopped` with the deadline.
#[test]
fn the_latch_of_a_gate_that_the_deadline_won_answers_already_stopped() {
    let gate = gate_in_body();
    assert_eq!(gate.fire_deadline(), DeadlineFire::Won);
    assert_eq!(
        gate.enter_end_path(),
        EndPathEntry::AlreadyStopped {
            cause: CancelCause::Deadline
        }
    );
    assert_eq!(gate.finish(), GateEnd::DeadlineFired);
}

/// An operator cancel came first, while the body ran: `AlreadyStopped`.
#[test]
fn the_latch_of_a_gate_that_an_operator_cancel_won_answers_already_stopped() {
    let gate = gate_in_body();
    assert_eq!(
        gate.cancel(CancelRunCause::Operator),
        GateCancel::BodyRunning
    );
    assert_eq!(
        gate.enter_end_path(),
        EndPathEntry::AlreadyStopped {
            cause: CancelCause::Operator
        }
    );
}

/// The stop of a lost claim came first, while the body ran: `AlreadyStopped`.
#[test]
fn the_latch_of_a_gate_that_a_lost_claim_won_answers_already_stopped() {
    let gate = gate_in_body();
    assert_eq!(
        gate.cancel(CancelRunCause::ClaimLost),
        GateCancel::BodyRunning
    );
    assert_eq!(
        gate.enter_end_path(),
        EndPathEntry::AlreadyStopped {
            cause: CancelCause::ClaimLost
        }
    );
}

/// A stop after the body returned changes nothing.
#[test]
fn a_stop_after_the_return_of_a_thread_body_changes_nothing() {
    let gate = gate_in_body();
    assert_eq!(gate.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(gate.finish(), GateEnd::Returned);
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::RunEnded);
}

// ---------------------------------------------------------------------------
// The progress reports
// ---------------------------------------------------------------------------

fn seat_result(number: u64) -> ChildFrame {
    ChildFrame::SharedResult(SharedResultFrame {
        run: run(number),
        end: SeatEnd::TimedOut,
        started_at: perennial_core_model::events::AttemptStart::NotReported,
        rss: perennial_core_model::core::reported_work::RssReading::Unreadable,
        child:
            perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame::ServesOn,
    })
}

/// An end path shorter than one interval sets no entry: the first tick is one
/// interval after the entry.
#[tokio::test(start_paused = true)]
async fn an_end_path_shorter_than_one_interval_sets_no_progress_entry() {
    let signal = RunCancelSignal::new();
    let mut progress = AsyncProgress::new(run(1), log_of(1), signal.clone());
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    let before_the_tick = END_PROGRESS_INTERVAL - SHORT_OF_THE_INTERVAL;
    assert!(timeout(before_the_tick, progress.next_tick())
        .await
        .is_err());
}

/// The first entry comes one interval after the entry into the end path and
/// carries any count: it tells the parent that the body returned.
#[tokio::test(start_paused = true)]
async fn the_first_progress_entry_comes_after_one_interval_with_any_count() {
    let (writer, mut queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let mut progress = AsyncProgress::new(run(1), log_of(1), signal.clone());
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    timeout(END_PROGRESS_INTERVAL, progress.next_tick())
        .await
        .expect("a tick one interval after the entry");
    assert_eq!(progress.report(&writer), ProgressReport::Set);
    assert_eq!(queued.take().await, progress_frame(1, 0));
}

/// One entry per interval while the count grows, and none for a count that
/// did not grow.
#[tokio::test(start_paused = true)]
async fn one_progress_entry_per_interval_while_the_work_grows() {
    let (writer, mut queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let mut progress = AsyncProgress::new(run(1), log_of(1), signal.clone());
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.end_path_step(4), EndPathStep::Continue);
    timeout(END_PROGRESS_INTERVAL, progress.next_tick())
        .await
        .expect("the first tick");
    assert_eq!(progress.report(&writer), ProgressReport::Set);
    assert_eq!(queued.take().await, progress_frame(1, 4));
    timeout(END_PROGRESS_INTERVAL, progress.next_tick())
        .await
        .expect("the second tick");
    assert_eq!(progress.report(&writer), ProgressReport::NotLarger);
    assert_eq!(queued.count(), 0);
    assert_eq!(signal.end_path_step(1), EndPathStep::Continue);
    timeout(END_PROGRESS_INTERVAL, progress.next_tick())
        .await
        .expect("the third tick");
    assert_eq!(progress.report(&writer), ProgressReport::Set);
    assert_eq!(queued.take().await, progress_frame(1, 5));
}

/// A stop ends the reports: the tick after it sets no entry.
#[tokio::test(start_paused = true)]
async fn no_progress_entry_is_set_after_a_stop() {
    let (writer, queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let mut progress = AsyncProgress::new(run(1), log_of(1), signal.clone());
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    assert_eq!(signal.end_path_step(4), EndPathStep::Continue);
    assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
    timeout(END_PROGRESS_INTERVAL, progress.next_tick())
        .await
        .expect("a tick");
    assert_eq!(progress.report(&writer), ProgressReport::NotInEndPath);
    assert_eq!(queued.count(), 0);
}

/// Before the latch the run is not in its end path: the tick sets nothing.
#[tokio::test(start_paused = true)]
async fn no_progress_entry_is_set_before_the_latch() {
    let (writer, queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let mut progress = AsyncProgress::new(run(1), log_of(1), signal);
    assert_eq!(progress.report(&writer), ProgressReport::NotInEndPath);
    assert_eq!(queued.count(), 0);
}

/// A frame of the run that follows its entries leaves no entry behind.
#[tokio::test(start_paused = true)]
async fn no_progress_entry_follows_a_later_frame_of_its_run() {
    let (writer, mut queued) = FrameWriter::without_thread(LANES_BOUND);
    let mut sender = ProgressSender::new(run(1), log_of(1));
    assert_eq!(sender.report(&writer, work(3)), ProgressReport::Set);
    writer.send(seat_result(1)).await;
    assert_eq!(queued.take().await, seat_result(1));
    assert_eq!(queued.count(), 0);
}

/// A sender sets an entry only with a larger count than its last entry.
#[test]
fn a_sender_sets_an_entry_only_with_a_larger_count() {
    let (writer, queued) = FrameWriter::without_thread(LANES_BOUND);
    let mut sender = ProgressSender::new(run(1), log_of(1));
    assert_eq!(sender.report(&writer, work(3)), ProgressReport::Set);
    assert_eq!(sender.report(&writer, work(3)), ProgressReport::NotLarger);
    assert_eq!(sender.report(&writer, work(2)), ProgressReport::NotLarger);
    assert_eq!(sender.report(&writer, work(4)), ProgressReport::Set);
    assert_eq!(queued.count(), 1);
}

/// A sender whose slot is full sets nothing and says so.
#[test]
fn a_sender_reports_a_full_slot() {
    let (writer, queued) = FrameWriter::without_thread(1);
    assert_eq!(
        writer.set_progress(EndProgressFrame {
            run: run(2),
            work: work(1)
        }),
        ProgressSet::Set
    );
    let mut sender = ProgressSender::new(run(1), log_of(1));
    assert_eq!(sender.report(&writer, work(3)), ProgressReport::SlotsFull);
    assert_eq!(queued.count(), 1);
}

/// What one random run does: the intervals of its end path, whether the
/// count grows in each, and the interval after which a stop comes.
struct RandomRun {
    intervals: u64,
    grows: Vec<bool>,
    stop_after: Option<u64>,
}

/// A small generator with a fixed seed.
struct Sequence(u64);

impl Sequence {
    fn draw(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn run(&mut self) -> RandomRun {
        let intervals = self.draw() % (MOST_INTERVALS + 1);
        let grows = (0..intervals)
            .map(|_| !self.draw().is_multiple_of(3))
            .collect();
        let stop_after = match self.draw() % 3 {
            0 => Some(self.draw() % (intervals + 1)),
            _ => None,
        };
        RandomRun {
            intervals,
            grows,
            stop_after,
        }
    }
}

/// Runs the model of one random run and checks, interval by interval, what
/// the reports must be: none before the first interval, one per interval at
/// most and only for a larger count, none after a stop, and none after a
/// later frame of the run.
async fn check_one_random_run(number: u64, random: RandomRun) {
    let (writer, mut queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let mut progress = AsyncProgress::new(run(number), log_of(number), signal.clone());
    assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
    let mut last_set: Option<u64> = None;
    let mut stopped = random.stop_after == Some(0);
    if stopped {
        assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
    }
    for interval in 1..=random.intervals {
        let grew = random.grows[usize::try_from(interval - 1).expect("a small index")];
        if grew && !stopped {
            let _step = signal.end_path_step(1);
        }
        timeout(END_PROGRESS_INTERVAL, progress.next_tick())
            .await
            .expect("one tick for each interval");
        let count = signal.end_work().get();
        let expected = match (stopped, last_set) {
            (true, _) => ProgressReport::NotInEndPath,
            (false, Some(last)) if count <= last => ProgressReport::NotLarger,
            (false, Some(_) | None) => ProgressReport::Set,
        };
        assert_eq!(
            progress.report(&writer),
            expected,
            "run {number}, interval {interval}"
        );
        match expected {
            ProgressReport::Set => {
                last_set = Some(count);
                assert_eq!(queued.take().await, progress_frame(number, count));
            }
            ProgressReport::NotLarger | ProgressReport::NotInEndPath => {
                assert_eq!(queued.count(), 0, "run {number}, interval {interval}");
            }
            ProgressReport::SlotsFull => panic!("the slot of one run is never full"),
            ProgressReport::WriterGone => panic!("the writer of the test does not end"),
        }
        if random.stop_after == Some(interval) {
            assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
            stopped = true;
        }
    }
    // A later frame of the run leaves no entry behind.
    let mut sender = ProgressSender::new(run(number), log_of(number));
    let _set = sender.report(&writer, signal.end_work());
    writer.send(seat_result(number)).await;
    assert_eq!(queued.take().await, seat_result(number));
    assert_eq!(queued.count(), 0);
}

/// 1,000 runs with random end-path lengths and random stops: no report before
/// one interval, at most one per interval and only for a larger count, none
/// after a stop, none after a later frame of the run.
#[tokio::test(start_paused = true)]
async fn progress_follows_its_rules_for_a_thousand_random_runs() {
    let mut sequence = Sequence(SEED);
    for number in 1..=RANDOM_RUNS {
        let random = sequence.run();
        check_one_random_run(number, random).await;
    }
}

/// The ticker of a thread run sets its entries once the latch started it,
/// and stops before a later frame of the run: after the stop returns, no
/// entry is set.
#[tokio::test(start_paused = true)]
async fn the_ticker_of_a_thread_run_sets_entries_until_it_is_stopped() {
    let (writer, mut queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let ticker = std::sync::Arc::new(ProgressTicker::new(
        tokio::runtime::Handle::current(),
        writer.clone(),
        run(1),
        log_of(1),
        signal.clone(),
    ));
    assert_eq!(signal.end_path_step(2), EndPathStep::Continue);
    ticker.start();
    tokio::task::yield_now().await;
    tokio::time::advance(END_PROGRESS_INTERVAL).await;
    tokio::task::yield_now().await;
    assert_eq!(queued.take().await, progress_frame(1, 2));
    let stopping = {
        let ticker = std::sync::Arc::clone(&ticker);
        tokio::task::spawn_blocking(move || ticker.stop_and_wait())
    };
    stopping.await.expect("the stop returns");
    assert_eq!(signal.end_path_step(3), EndPathStep::Continue);
    tokio::time::advance(END_PROGRESS_INTERVAL * 3).await;
    tokio::task::yield_now().await;
    assert_eq!(queued.count(), 0);
}

/// A stop that reaches the end path of a thread run ends the ticker at once:
/// no entry is set at a later tick, although the seat thread did not stop
/// the ticker yet.
#[tokio::test(start_paused = true)]
async fn the_ticker_of_a_thread_run_sets_no_entry_after_a_stop_reached_the_end_path() {
    let (writer, queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let ticker = std::sync::Arc::new(ProgressTicker::new(
        tokio::runtime::Handle::current(),
        writer.clone(),
        run(1),
        log_of(1),
        signal.clone(),
    ));
    assert_eq!(signal.end_path_step(2), EndPathStep::Continue);
    ticker.start();
    tokio::task::yield_now().await;
    assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
    tokio::task::yield_now().await;
    assert_eq!(
        signal.end_path_step(3),
        EndPathStep::Stopped {
            cause: CancelCause::Operator
        }
    );

    tokio::time::advance(END_PROGRESS_INTERVAL * 3).await;
    tokio::task::yield_now().await;

    assert_eq!(queued.count(), 0);
}

/// The advice of a draining worker does not end the ticker: the worker waits for
/// the result of a body that returned, and without progress it would kill the
/// child at the backstop of the run.
#[tokio::test(start_paused = true)]
async fn the_ticker_of_a_thread_run_goes_on_in_a_draining_worker() {
    let (writer, mut queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let ticker = std::sync::Arc::new(ProgressTicker::new(
        tokio::runtime::Handle::current(),
        writer.clone(),
        run(1),
        log_of(1),
        signal.clone(),
    ));
    let _step = signal.end_path_step(2);
    ticker.start();
    tokio::task::yield_now().await;
    assert_eq!(signal.fire(CancelCause::WorkerDraining), Fire::Won);
    for _turn in 0..TURNS_FOR_A_TASK {
        tokio::task::yield_now().await;
    }

    tokio::time::advance(END_PROGRESS_INTERVAL).await;
    for _turn in 0..TURNS_FOR_A_TASK {
        tokio::task::yield_now().await;
    }

    assert_eq!(
        queued.count(),
        1,
        "the worker reads the progress of the run"
    );
    assert_eq!(queued.take().await, progress_frame(1, 2));
}

/// A stop ends the ticker at once: the clock is paused and never advances, so
/// the next interval does not come, and the task ends after the fire. The
/// yields give the task its turns; no time passes.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_ticker_without_the_next_interval() {
    let (writer, queued) = FrameWriter::without_thread(LANES_BOUND);
    let signal = RunCancelSignal::new();
    let (_stop, stopped) = tokio::sync::oneshot::channel();
    let ticker = tokio::spawn(report_until_stopped(
        writer,
        run(1),
        log_of(1),
        signal.clone(),
        stopped,
    ));
    for _turn in 0..TURNS_FOR_A_TASK {
        tokio::task::yield_now().await;
    }
    assert!(!ticker.is_finished(), "the ticker ended before any stop");

    assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
    for _turn in 0..TURNS_FOR_A_TASK {
        tokio::task::yield_now().await;
    }

    assert!(
        ticker.is_finished(),
        "the ticker waits for the next interval after a stop"
    );
    assert_eq!(queued.count(), 0);
}

/// A stop wakes the wait for the end path or a stop: a fire from the not
/// fired state completes it.
#[tokio::test]
async fn a_stop_that_fires_a_signal_not_yet_in_its_end_path_wakes_the_wait_for_the_entry() {
    let signal = RunCancelSignal::new();
    let waiting = {
        let signal = signal.clone();
        tokio::spawn(async move { signal.end_path_entered_or_fired().await })
    };
    tokio::task::yield_now().await;

    assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);

    timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the wait ends after the fire")
        .expect("the waiting task ends");
}
