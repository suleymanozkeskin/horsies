//! Tests of the slot glue of the end path: the call of `on_end_progress` for
//! an `end_progress` frame, the call of `run_backstops` when the wait for a
//! frame expires, the hold of a due backstop for a frame in reception, and
//! the re-arm of a backstop by a cancel.
//!
//! Each test drives `serve_step`, the step of the real slot loop, on a
//! generation whose child is a process that writes back every byte that the
//! test sends. The test sends child frames with `send_raw`, so a frame is
//! in the inbox of the channel when the test says. Time is the paused tokio
//! clock: a test moves it with `advance`, and waits for the reader with
//! yields only, so the clock never moves on its own while a frame is on its
//! way. The clock is resumed before a step that kills the child, because the
//! exit of a real process takes real time.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    lose_child, run_backstops, serve_step, Backstop, Beats, ChildLost, Flow, Generation,
    KillReason, KillSent, RunHold, RunRef, RunStopReport, RunWork, SeatRun, SeatRuns,
};
use crate::broker::attempt_writes::RetryPlacement;
use crate::worker::executor::protocol::{
    encode_child_frame, CancelGraceMs, ChildAfterFrame, ChildFrame, DispatchNumber,
    EndProgressFrame, EndWork, TaskTimeoutMs,
};
use crate::worker::executor::slots::board::PoolBoard;
use crate::worker::executor::slots::dispatch::{
    AttemptEnd, AttemptLog, CancelEnd, TimeoutCancel, TimeoutSeen,
};
use crate::worker::executor::slots::pool::Answer;
use crate::worker::executor::slots::reception_hold::{ReceptionHold, RECEPTION_STALL};
use crate::worker::executor::slots::scripted::{
    claimed_at, layout, shared_async_init, shared_config,
};
use crate::worker::executor::slots::seat_runs::SHARED_BACKSTOP_MARGIN;
use crate::worker::executor::slots::shared::SharedPoolShared;
use crate::worker::executor::slots::shared_stop::ChildKill;
use crate::worker::executor::supervisor::{
    ChildChannel, ChildCommand, ChildSource, LossCause, MailboxBound, ReceptionState, Spawner,
    SpawnerStopReport, CHILD_KILL_WAIT,
};
use crate::worker::runner_beats::{HeldChild, LiveDispatches, StopCause, StopRouting};

const TIMEOUT_MS: u64 = 1_000;
const GRACE_MS: u64 = 500;
/// The longest real wait of a test for a step, a stop of the spawner or the
/// reader.
const REAL_WAIT: Duration = Duration::from_secs(10);
/// The most steps that a test takes while it waits for the loss of a child.
const MOST_STEPS: usize = 8;
/// A run that no backstop of a test reaches.
const FAR_LATER: Duration = Duration::from_secs(100);

fn ms(milliseconds: u64) -> Duration {
    Duration::from_millis(milliseconds)
}

fn run_ref(dispatch: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(dispatch).unwrap(),
        task_id: Uuid::from_u128(u128::from(dispatch)),
    }
}

fn async_work() -> RunWork {
    RunWork::AsyncTask {
        timeout: TaskTimeoutMs::new(TIMEOUT_MS).unwrap(),
        grace: CancelGraceMs::new(GRACE_MS).unwrap(),
    }
}

/// The end-path window of an async run: its cancel grace and the margin.
fn window() -> Duration {
    ms(GRACE_MS) + SHARED_BACKSTOP_MARGIN
}

fn progress(dispatch: u64, work: u64) -> ChildFrame {
    ChildFrame::EndProgress(EndProgressFrame {
        run: run_ref(dispatch),
        work: EndWork::new(work).unwrap(),
    })
}

/// A bash child that writes back every byte that the parent sends.
fn echo_command() -> ChildCommand {
    ChildCommand {
        program: crate::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), r#"exec cat <&"$0" >&"$0""#.into()],
    }
}

/// The count of the last `end_progress` frame that the slot applied.
fn end_work(report: &RunStopReport) -> Option<u64> {
    match report {
        RunStopReport::EndPathReported { work } => Some(work.get()),
        _ => None,
    }
}

fn timed_out_isolated() -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: TaskTimeoutMs::new(TIMEOUT_MS).unwrap(),
        retry: RetryPlacement::Isolated,
        cancel: TimeoutCancel::Ended(CancelEnd::KilledWithChild),
        seen: TimeoutSeen::AtKill,
    }
}

/// One shared async slot with its generation, its pool state and its spawner.
struct Slot {
    spawner: Spawner,
    pool: Arc<SharedPoolShared>,
    generation: Generation,
}

impl Slot {
    /// A generation of `seats` seats on an echo child, with no run.
    async fn start(seats: u64) -> Self {
        let spawner = Spawner::start().unwrap();
        let board = Arc::new(PoolBoard::new(layout(0, 1, 0)));
        let source: Arc<dyn ChildSource> = Arc::new(spawner.handle());
        let pool = SharedPoolShared::build(
            shared_config(echo_command(), shared_async_init(seats)),
            board,
            spawner.handle(),
            source,
            LiveDispatches::default(),
        );
        let spawned = spawner.handle().spawn(echo_command()).await.unwrap();
        let channel = ChildChannel::attach(
            spawned,
            spawner.handle(),
            MailboxBound::for_seats(pool.seats),
            CHILD_KILL_WAIT,
        )
        .unwrap();
        let generation = Generation {
            channel,
            cancel_bell: crate::worker::runner_beats::CancelBell::default(),
            runs: SeatRuns::new(pool.seats),
            service: super::ChildService::Open,
            child_after: ChildAfterFrame::ServesOn,
            kill: KillSent::NotSent,
            tasks_done: 0,
            defect: None,
            ready: super::ReadyNotice::Pending,
        };
        Self {
            spawner,
            pool,
            generation,
        }
    }

    /// Add the async run `dispatch`, sent `sent_after` from now, with its
    /// runner beats ended: the run takes no stop.
    fn add_run(&mut self, dispatch: u64, sent_after: Duration) -> oneshot::Receiver<AttemptEnd> {
        let (sender, receiver) = oneshot::channel();
        let sent_at = Instant::now() + sent_after;
        self.generation.runs.add(SeatRun {
            run: run_ref(dispatch),
            work: async_work(),
            sent_at,
            report: RunStopReport::NotReported,
            attached: RunHold {
                answer: Answer::new(sender),
                beats: Beats::Ended,
                backstop: Backstop::after_send(async_work(), sent_at),
                log: AttemptLog::FIRST_UNTRACED,
            },
        });
        receiver
    }

    /// Add the async run `dispatch`, sent now, as the slot holds it: its
    /// runner beats are held in the registry of the pool, so an operator
    /// cancel can be routed to it.
    fn add_held_run(&mut self, dispatch: u64) -> oneshot::Receiver<AttemptEnd> {
        let run = run_ref(dispatch);
        let channel = &self.generation.channel;
        let child = HeldChild {
            id: channel.id(),
            pid: channel.pid(),
            spawner: self.pool.spawner.clone(),
            kill_mark: channel.kill_mark(),
            cancel_bell: self.generation.cancel_bell.clone(),
            run_lease_line: channel.run_lease_line(),
        };
        let held = self
            .pool
            .live
            .hold(run.task_id, claimed_at(), AttemptLog::FIRST_UNTRACED, child)
            .expect("the registry is open");
        let (sender, receiver) = oneshot::channel();
        let sent_at = Instant::now();
        self.generation.runs.add(SeatRun {
            run,
            work: async_work(),
            sent_at,
            report: RunStopReport::NotReported,
            attached: RunHold {
                answer: Answer::new(sender),
                beats: Beats::Held { dispatch: held },
                backstop: Backstop::after_send(async_work(), sent_at),
                log: AttemptLog::FIRST_UNTRACED,
            },
        });
        receiver
    }

    /// The bytes of `frames` go to the reader of the channel, and the call
    /// returns when it has counted `frames.len()` more complete frames.
    async fn send_frames(&mut self, frames: &[ChildFrame]) {
        let counted = self.generation.channel.reception().frames_done;
        for frame in frames {
            let bytes = encode_child_frame(frame).unwrap().to_bytes();
            self.generation.channel.send_raw(&bytes).await.unwrap();
        }
        let wanted = counted + u64::try_from(frames.len()).unwrap();
        self.wait_for_reader(|slot| slot.generation.channel.reception().frames_done >= wanted)
            .await;
    }

    /// Send the first half of `frame`, and return when the reader is in
    /// reception of it.
    async fn send_half_of(&mut self, frame: &ChildFrame) {
        let bytes = encode_child_frame(frame).unwrap().to_bytes();
        let (first, _second) = bytes.split_at(bytes.len() / 2);
        self.generation.channel.send_raw(first).await.unwrap();
        self.wait_for_reader(|slot| {
            matches!(
                slot.generation.channel.reception().state,
                ReceptionState::InFrame { .. }
            )
        })
        .await;
    }

    /// Yield, with no sleep, until `ready` holds. The clock does not move
    /// while the test yields.
    async fn wait_for_reader(&self, ready: impl Fn(&Self) -> bool) {
        let bound = std::time::Instant::now() + REAL_WAIT;
        while !ready(self) {
            assert!(
                std::time::Instant::now() < bound,
                "the reader did not take the bytes in {REAL_WAIT:?}"
            );
            tokio::task::yield_now().await;
        }
    }

    /// One step of the slot loop of the generation.
    async fn step(&mut self) -> Flow {
        serve_step(&self.pool, 0, &mut self.generation).await
    }

    /// One step that must go on: no loss, no end of the generation.
    async fn step_on(&mut self) {
        match self.step().await {
            Flow::Continue => {}
            _ => panic!("the step ended the generation"),
        }
    }

    /// Steps until the child is lost, at most [`MOST_STEPS`], each bound by
    /// the real wait.
    async fn until_lost(&mut self) -> ChildLost {
        for _ in 0..MOST_STEPS {
            let step = tokio::time::timeout(REAL_WAIT, self.step())
                .await
                .expect("the step ends in the real wait");
            match step {
                Flow::Lost(lost) => return lost,
                Flow::Continue => {}
                _ => panic!("the generation ended with no loss"),
            }
        }
        panic!("the child was not lost in {MOST_STEPS} steps")
    }

    /// The due time of the backstop of run `dispatch`.
    fn due_of(&self, dispatch: u64) -> Instant {
        self.generation
            .runs
            .get(DispatchNumber::new(dispatch).unwrap())
            .expect("the run is in flight")
            .attached
            .backstop
            .due_at()
            .expect("the backstop is armed")
    }

    fn backstop_of(&self, dispatch: u64) -> Backstop {
        self.generation
            .runs
            .get(DispatchNumber::new(dispatch).unwrap())
            .expect("the run is in flight")
            .attached
            .backstop
    }

    fn report_of(&self, dispatch: u64) -> RunStopReport {
        self.generation
            .runs
            .get(DispatchNumber::new(dispatch).unwrap())
            .expect("the run is in flight")
            .report
            .clone()
    }

    /// End every run of a lost child, as the slot does, and stop the spawner.
    async fn end_and_stop(self, lost: ChildLost) {
        lose_child(&self.pool, self.generation, lost).await;
        assert_eq!(self.spawner.stop(REAL_WAIT), SpawnerStopReport::AllReaped);
    }

    /// Kill the child that the test did not lose, and stop the spawner.
    async fn dispose_and_stop(self) {
        let _ = self.generation.channel.dispose_lost().await;
        assert_eq!(self.spawner.stop(REAL_WAIT), SpawnerStopReport::AllReaped);
    }
}

/// Move the paused clock to `at`.
async fn advance_to(at: Instant) {
    tokio::time::advance(at.saturating_duration_since(Instant::now())).await;
}

/// The run `1` reports a growing end path, and keeps its seat past its first
/// backstop (each frame moves the backstop of the slot). When the count stops
/// growing, the backstop kills the child, and the run ends `TASK_TIMEOUT`,
/// retried isolated.
#[tokio::test]
async fn an_end_path_whose_work_grows_keeps_its_seat_and_a_stopped_end_path_is_killed() {
    let mut slot = Slot::start(1).await;
    let mut answer = slot.add_run(1, Duration::ZERO);
    let first = slot.due_of(1);
    tokio::time::pause();

    // Each frame comes 1 ms before the due time of the backstop.
    for count in [10, 20, 30] {
        advance_to(slot.due_of(1) - ms(1)).await;
        slot.send_frames(&[progress(1, count)]).await;
        slot.step_on().await;
        assert_eq!(end_work(&slot.report_of(1)), Some(count));
        assert_eq!(slot.due_of(1), Instant::now() + window());
    }
    assert!(Instant::now() > first + window(), "past the first backstop");
    assert!(slot.generation.kill == KillSent::NotSent);
    assert_eq!(slot.generation.runs.count(), 1);
    assert!(answer.try_recv().is_err(), "the run has no end");

    // No frame: the backstop is due, the child is frozen, and it is killed.
    advance_to(slot.due_of(1) + ms(1)).await;
    tokio::time::resume();
    let lost = slot.until_lost().await;
    assert_eq!(
        slot.generation.kill,
        KillSent::Sent(KillReason::Backstop { run: run_ref(1) })
    );
    assert_eq!(
        slot.generation.runs.kill(),
        &ChildKill::OwnBackstop { run: run_ref(1) }
    );
    assert_eq!(lost.cause, LossCause::KilledByParent);
    slot.end_and_stop(lost).await;
    assert_eq!(answer.try_recv().unwrap(), timed_out_isolated());
}

/// A frame of another seat is in reception when the backstop of the run `1`
/// is due: the backstop waits, and the child is not killed. The bytes of the
/// frame stop for `RECEPTION_STALL`: the hold ends, and the child is killed.
#[tokio::test]
async fn a_frame_of_another_seat_in_reception_holds_a_due_backstop_until_it_stalls() {
    let mut slot = Slot::start(2).await;
    let _first = slot.add_run(1, Duration::ZERO);
    let _second = slot.add_run(2, FAR_LATER);
    tokio::time::pause();
    advance_to(slot.due_of(1)).await;
    slot.send_half_of(&progress(2, 7)).await;

    slot.step_on().await;
    assert!(
        slot.generation.kill == KillSent::NotSent,
        "the hold delays the kill"
    );
    assert!(
        matches!(
            slot.backstop_of(1),
            Backstop::First {
                hold: ReceptionHold::HeldForFrame { .. },
                ..
            }
        ),
        "{:?}",
        slot.backstop_of(1)
    );
    assert!(slot.due_of(1) > Instant::now());

    advance_to(Instant::now() + RECEPTION_STALL + ms(1)).await;
    tokio::time::resume();
    let lost = slot.until_lost().await;
    assert_eq!(
        slot.generation.kill,
        KillSent::Sent(KillReason::Backstop { run: run_ref(1) })
    );
    slot.end_and_stop(lost).await;
}

/// 16 seats; the run `1` is in its end path with its first backstop about to
/// come due, and an operator cancel reaches the slot. The slot sends the
/// cancel, gives the child its window to report from now, and does not kill
/// the child when the old backstop time passes.
#[tokio::test]
async fn a_cancel_during_the_end_path_with_16_seats_does_not_kill_the_child_at_once() {
    let mut slot = Slot::start(16).await;
    let _held = slot.add_held_run(1);
    let _others: Vec<_> = (2..=16)
        .map(|dispatch| slot.add_run(dispatch, FAR_LATER))
        .collect();
    assert_eq!(slot.generation.runs.count(), 16);
    let old_due = slot.due_of(1);
    tokio::time::pause();

    // The frame comes early: its window ends before the first backstop.
    slot.send_frames(&[progress(1, 50)]).await;
    slot.step_on().await;
    assert_eq!(end_work(&slot.report_of(1)), Some(50));
    assert_eq!(slot.due_of(1), old_due, "the frame moves nothing so early");

    advance_to(old_due - ms(200)).await;

    let cancelled_at = Instant::now();
    assert!(matches!(
        slot.pool
            .live
            .request_stop(run_ref(1).task_id, claimed_at(), StopCause::OperatorCancel),
        StopRouting::Routed { .. }
    ));
    slot.step_on().await;
    assert!(slot.generation.kill == KillSent::NotSent);
    assert!(matches!(
        slot.report_of(1),
        RunStopReport::CancelRequested { .. }
    ));
    assert_eq!(slot.due_of(1), cancelled_at + window());

    advance_to(old_due + ms(1)).await;
    run_backstops(&mut slot.generation).await;
    assert!(
        slot.generation.kill == KillSent::NotSent,
        "the old backstop time passed"
    );
    assert_eq!(slot.generation.runs.count(), 16);

    tokio::time::resume();
    slot.dispose_and_stop().await;
}

/// A progress frame whose count does not grow reaches the slot after one
/// that did: the first is applied to its run, and the second ends the
/// channel, so the child is lost as a protocol violation. No time passes in
/// the test, so the clock is not paused.
#[tokio::test]
async fn a_progress_count_that_does_not_grow_ends_the_child_as_a_violation() {
    let mut slot = Slot::start(1).await;
    let _answer = slot.add_run(1, Duration::ZERO);
    slot.send_frames(&[progress(1, 10), progress(1, 10)]).await;

    slot.step_on().await;
    assert_eq!(end_work(&slot.report_of(1)), Some(10));
    let lost = slot.until_lost().await;
    assert_eq!(lost.cause, LossCause::ProtocolViolation);
    slot.end_and_stop(lost).await;
}
