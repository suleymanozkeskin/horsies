//! Tests of the slot glue of the end path: the call of `on_end_progress` for
//! an `end_progress` frame, the call of `run_backstops` when the wait for a
//! frame expires, the hold of a due backstop for a frame in reception, and
//! the re-arm of a backstop by a cancel. Then the same step at a report that
//! is read after a kill, at a pause of the worker, and at the stop of the
//! pools.
//!
//! Each test drives `serve_step`, the step of the real slot loop, on a
//! generation whose child is a process that writes back every byte that the
//! test sends. The test sends child frames with `send_raw`, so a frame is
//! in the inbox of the channel when the test says. Time is the paused tokio
//! clock: a test moves it with `advance`, and waits for the reader with
//! yields only, so the clock never moves on its own while a frame is on its
//! way. The clock is resumed before a step that kills the child, because the
//! exit of a real process takes real time.

use crate::worker::executor::slots::scripted::own_seat_end;
use perennial_core_model::catalog::SeatEndCode;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    lose_child, run_backstops, serve_step, Backstop, Beats, BodyClock, ChildLost, FirstBound, Flow,
    Generation, GenerationExit, GenerationRole, HoldRecord, KillReason, KillSent, RunHold, RunRef,
    RunStopReport, RunWork, SeatRun, SeatRuns,
};
use crate::worker::cancel_router::{
    AttemptFenceKey, CancelBell, LiveDispatches, StopCause, StopRouting,
};
use crate::worker::executor::protocol::{
    encode_child_frame, encode_parent_frame, CancelGraceMicros, CancelRunCause, CancelTarget,
    ChildFrame, EndProgressFrame, LoopCulprit, ParentFrame, TaskTimeoutMicros,
};
use crate::worker::executor::slots::board::PoolBoard;
use crate::worker::executor::slots::dispatch::{
    AttemptEnd, AttemptLog, CancelEnd, RetryPlacement, TimeoutCancel, TimeoutSeen,
};
use crate::worker::executor::slots::pool::{Answer, SlotHeldChild};
use crate::worker::executor::slots::reception_hold::{
    ReceptionHold, RECEPTION_GAP, RECEPTION_STALL,
};
use crate::worker::executor::slots::scripted::{
    fill_socket, layout, loop_blocked, shared_async_init, shared_config, shell,
};
use crate::worker::executor::slots::seat_runs::{reads_of_runs, SHARED_BACKSTOP_MARGIN};
use crate::worker::executor::slots::shared::SharedPoolShared;
use crate::worker::executor::supervisor::{
    ChildChannel, ChildSource, LossCause, MailboxBound, ReceptionState, Spawner, SpawnerStopReport,
    CHILD_KILL_WAIT, FRAME_WRITE_BOUND,
};
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::reported_work::DispatchNumber;

const TIMEOUT_MICROS: u64 = 1_000_000;
const GRACE_MICROS: u64 = 500_000;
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
        timeout: TaskTimeoutMicros::new(TIMEOUT_MICROS).unwrap(),
        grace: CancelGraceMicros::new(GRACE_MICROS).unwrap(),
    }
}

/// The end-path window of an async run: its cancel grace and the margin.
fn window() -> Duration {
    Duration::from_micros(GRACE_MICROS) + SHARED_BACKSTOP_MARGIN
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
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), r#"exec cat <&"$0" >&"$0""#.into()],
    }
}

/// A bash child for the cancel of a run in its end path. It writes back the
/// first `echoed` bytes that the parent sends (the progress frame), reads
/// and drops the next `dropped` bytes (the `cancel_run` frame), writes
/// `answer` (the `cancel_fired` frame), and then writes back every byte.
/// `dd` with a block of one byte reads exactly the count it is given from a
/// socket.
fn answering_command(echoed: usize, dropped: usize, answer: &[u8]) -> ChildCommand {
    let octal: String = answer.iter().map(|byte| format!("\\{byte:03o}")).collect();
    let script = format!(
        r#"dd bs=1 count={echoed} <&"$0" >&"$0" 2>/dev/null; dd bs=1 count={dropped} <&"$0" >/dev/null 2>&1; printf '{octal}' >&"$0"; exec cat <&"$0" >&"$0""#
    );
    ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), script.into()],
    }
}

/// The count of the last `end_progress` frame that the slot applied.
fn end_work(report: &RunStopReport) -> Option<u64> {
    match report {
        RunStopReport::EndPathReported { work } => Some(work.get()),
        _ => None,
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
        Self::start_on(seats, echo_command()).await
    }

    /// A generation of `seats` seats on the child that `command` starts,
    /// with no run.
    async fn start_on(seats: u64, command: ChildCommand) -> Self {
        let spawner = Spawner::start().unwrap();
        let board = Arc::new(PoolBoard::new(layout(0, 1, 0)));
        let source: Arc<dyn ChildSource> = Arc::new(spawner.handle());
        let pool = SharedPoolShared::build(
            shared_config(command.clone(), shared_async_init(seats)),
            board,
            spawner.handle(),
            source,
            LiveDispatches::default(),
        );
        let spawned = spawner.handle().spawn(command).await.unwrap();
        let channel = ChildChannel::attach(
            spawned,
            spawner.handle(),
            MailboxBound::for_seats(pool.seats),
            CHILD_KILL_WAIT,
        )
        .unwrap();
        let generation = Generation {
            channel,
            cancel_bell: CancelBell::default(),
            runs: SeatRuns::new(pool.seats),
            first_backstop: FirstBound::NotKnown,
            wake_ups: super::SeatWakeUps::new(),
            service: super::ChildService::Open,
            child_after: ChildAfterFrame::ServesOn,
            kill: KillSent::NotSent,
            tasks_done: 0,
            defect: None,
            ready: super::ReadyNotice::Pending,
            stop_notice: super::StopNotice::NotSent,
            drain: super::DrainClock::NotDraining,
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
        self.generation.add_run(SeatRun {
            run: run_ref(dispatch),
            work: async_work(),
            clock: BodyClock::From(sent_at),
            report: RunStopReport::NotReported,
            attached: RunHold {
                answer: Answer::new(sender),
                beats: Beats::Ended,
                backstop: Backstop::after_send(async_work(), sent_at),
                hold_record: HoldRecord::NotHeld,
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
        let child = SlotHeldChild::of(channel, &self.pool.spawner);
        let held = self
            .pool
            .live
            .hold(
                AttemptFenceKey::new(run.task_id, 1),
                self.generation.cancel_bell.clone(),
                Some(child),
            )
            .expect("the registry is open");
        let (sender, receiver) = oneshot::channel();
        let sent_at = Instant::now();
        self.generation.add_run(SeatRun {
            run,
            work: async_work(),
            clock: BodyClock::From(sent_at),
            report: RunStopReport::NotReported,
            attached: RunHold {
                answer: Answer::new(sender),
                beats: Beats::Held { dispatch: held },
                backstop: Backstop::after_send(async_work(), sent_at),
                hold_record: HoldRecord::NotHeld,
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

    /// Send the second half of `frame`, whose first half `send_half_of` sent,
    /// and return when the reader has counted the frame.
    async fn send_rest_of(&mut self, frame: &ChildFrame) {
        let bytes = encode_child_frame(frame).unwrap().to_bytes();
        let (_first, second) = bytes.split_at(bytes.len() / 2);
        let wanted = self.generation.channel.reception().frames_done + 1;
        self.generation.channel.send_raw(second).await.unwrap();
        self.wait_for_reader(|slot| slot.generation.channel.reception().frames_done >= wanted)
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
        let role = GenerationRole::Serving;
        serve_step(&self.pool, 0, &role, &mut self.generation).await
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
                Flow::End(GenerationExit::Lost(lost)) => return lost,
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

    /// Why the slot killed its child.
    fn kill_reason(&self) -> &KillReason {
        match &self.generation.kill {
            KillSent::Sent { reason, .. } => reason,
            KillSent::NotSent => panic!("the slot sent no kill"),
        }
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
/// growing, the backstop kills the child, and the run ends
/// `TASK_STUCK_AFTER_RETURN`.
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
        slot.kill_reason(),
        &KillReason::Backstop { run: run_ref(1) }
    );
    assert_eq!(lost.cause, LossCause::KilledByParent);
    slot.end_and_stop(lost).await;
    assert_eq!(
        own_seat_end(&answer.try_recv().unwrap()),
        SeatEndCode::StuckChildKilled
    );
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
        slot.kill_reason(),
        &KillReason::Backstop { run: run_ref(1) }
    );
    slot.end_and_stop(lost).await;
}

/// The run `2` holds the event loop, and the report of the child waits unread
/// while the backstop of the run `1` kills the child. The slot reads the
/// report after its kill: the run `2` is the culprit, and the run `1` is its
/// neighbour, not the stuck run of the kill. The child did not report that the
/// timeout of the run `1` passed, and its body can have waited for the loop.
#[tokio::test]
async fn a_blocked_loop_report_that_is_read_after_a_backstop_kill_names_the_culprit() {
    let mut slot = Slot::start(2).await;
    let mut late = slot.add_run(1, Duration::ZERO);
    let mut holder = slot.add_run(2, FAR_LATER);
    tokio::time::pause();
    advance_to(slot.due_of(1)).await;
    slot.send_frames(&[loop_blocked(LoopCulprit::Run(run_ref(2)))])
        .await;

    // The frame that just came holds the due backstop for one gap.
    run_backstops(&mut slot.generation).await;
    assert!(slot.generation.kill == KillSent::NotSent);
    advance_to(slot.due_of(1)).await;
    tokio::time::resume();
    run_backstops(&mut slot.generation).await;
    assert_eq!(
        slot.kill_reason(),
        &KillReason::Backstop { run: run_ref(1) }
    );

    let lost = slot.until_lost().await;
    slot.end_and_stop(lost).await;
    assert_eq!(
        own_seat_end(&holder.try_recv().unwrap()),
        SeatEndCode::BlockedSharedEventLoop,
        "the report names the run that held the loop"
    );
    assert_eq!(
        own_seat_end(&late.try_recv().unwrap()),
        SeatEndCode::KilledAsNeighbourOfBlockedLoop
    );
}

/// A frame of one run costs the slot no look at the runs beside it. The first
/// step looks at each backstop, and each later one at one of them.
#[tokio::test]
async fn a_frame_of_one_run_reads_one_run_of_a_child_of_any_size() {
    for seats in [10, 1_000] {
        let mut slot = Slot::start(seats).await;
        let _answers: Vec<_> = (1..=seats)
            .map(|dispatch| slot.add_run(dispatch, Duration::ZERO))
            .collect();
        slot.send_frames(&[progress(1, 1)]).await;
        slot.step_on().await;
        for work in 2..5 {
            slot.send_frames(&[progress(1, work)]).await;
            let before = reads_of_runs::so_far();
            slot.step_on().await;
            assert_eq!(reads_of_runs::so_far() - before, 1, "{seats} seats");
        }
    }
}

/// The slot looked at the backstops, and then a run came that is due before each
/// of them. The wait for a frame ends at the time of that run.
#[tokio::test]
async fn a_wait_ends_at_the_backstop_of_a_run_that_came_after_the_last_look() {
    let mut slot = Slot::start(2).await;
    let _first = slot.add_run(1, FAR_LATER);
    slot.send_frames(&[progress(1, 1)]).await;
    slot.step_on().await;
    let _second = slot.add_run(2, Duration::ZERO);
    let due = slot.due_of(2);
    assert!(due < slot.due_of(1));
    tokio::time::pause();
    advance_to(due - Duration::from_millis(100)).await;
    let _flow = slot.step().await;
    let late = Instant::now().saturating_duration_since(due);
    assert!(
        late < Duration::from_millis(10),
        "the wait ended {late:?} late"
    );
}

/// The worker and its child stand still (their container is paused) past the
/// backstop of the run `1`. The slot does not kill the child, which could not
/// report the stop of the run: the run has its whole window after the pause.
#[tokio::test]
async fn a_pause_of_the_worker_past_a_backstop_does_not_kill_the_child() {
    let mut slot = Slot::start(1).await;
    let _answer = slot.add_run(1, Duration::ZERO);
    let past_due = slot.due_of(1) + Duration::from_secs(20);
    tokio::time::pause();
    let pause = past_due.saturating_duration_since(Instant::now());

    tokio::join!(slot.step_on(), tokio::time::advance(pause));

    assert!(
        slot.generation.kill == KillSent::NotSent,
        "the child stood still with its worker"
    );
    assert_eq!(slot.due_of(1), Instant::now() + window());

    tokio::time::resume();
    slot.dispose_and_stop().await;
}

/// The pools stop while the slot handles a frame of an open child: the slot
/// sees the stop at its next step, not in its wait. It still tells the run
/// that its worker drains. The child of the test answers the notice.
#[tokio::test]
async fn a_stop_that_comes_while_the_slot_is_busy_reaches_the_run() {
    let notice_len = encode_parent_frame(&ParentFrame::CancelRun {
        target: CancelTarget::Shared(run_ref(1)),
        cause: CancelRunCause::WorkerDraining,
    })
    .unwrap()
    .to_bytes()
    .len();
    let answer = encode_child_frame(&progress(1, 7)).unwrap().to_bytes();
    let mut slot = Slot::start_on(1, answering_command(0, notice_len, &answer)).await;
    let _run = slot.add_run(1, FAR_LATER);

    slot.pool.board.begin_stop();
    let answered = tokio::time::timeout(REAL_WAIT, async {
        while end_work(&slot.report_of(1)).is_none() {
            slot.step_on().await;
        }
    })
    .await;

    assert!(answered.is_ok(), "the child got no notice for its run");
    slot.dispose_and_stop().await;
}

/// The child reads nothing and its socket is full when the pools stop. The
/// first notice stalls, and a part of it can be on the socket: the slot sends
/// no other frame, kills the child, and the runs end with the exit of the
/// child.
#[tokio::test]
async fn a_child_that_does_not_take_the_notice_of_a_drain_is_killed() {
    let mut slot = Slot::start_on(2, shell("exec sleep 60")).await;
    let mut first = slot.add_run(1, FAR_LATER);
    let _second = slot.add_run(2, FAR_LATER);
    fill_socket(&mut slot.generation.channel).await;
    slot.pool.board.begin_stop();
    tokio::time::pause();
    let began = Instant::now();

    super::tell_runs_of_stop(&slot.pool, &mut slot.generation).await;

    assert_eq!(slot.kill_reason(), &KillReason::SendFailed);
    assert!(
        began.elapsed() < FRAME_WRITE_BOUND * 2,
        "one stalled notice, not one for each run: {:?}",
        began.elapsed()
    );
    tokio::time::resume();
    let lost = slot.until_lost().await;
    slot.end_and_stop(lost).await;
    assert_eq!(
        own_seat_end(&first.try_recv().unwrap()),
        SeatEndCode::LostWithSharedChildProcess
    );
}

/// A child reports its blocked event loop two times, and the second report
/// names no run: the first one keeps the cause of the kill and its culprit.
#[tokio::test]
async fn a_second_report_of_a_blocked_loop_does_not_change_the_culprit() {
    let mut slot = Slot::start(1).await;
    let mut holder = slot.add_run(1, Duration::ZERO);
    slot.send_frames(&[
        loop_blocked(LoopCulprit::Run(run_ref(1))),
        loop_blocked(LoopCulprit::Unknown),
    ])
    .await;

    let lost = slot.until_lost().await;
    slot.end_and_stop(lost).await;
    assert_eq!(
        own_seat_end(&holder.try_recv().unwrap()),
        SeatEndCode::BlockedSharedEventLoop
    );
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
        slot.pool.live.request_stop(
            AttemptFenceKey::new(run_ref(1).task_id, 1),
            StopCause::OperatorCancel
        ),
        StopRouting::Routed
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

/// The run `1` is in its end path with a cancel sent, and the child answers
/// the cancel with `cancel_fired`. The frame goes through `serve_step`: the
/// first backstop moves to the window from the time of the frame, later than
/// the window from the cancel, and the child is not killed at the old due
/// time.
#[tokio::test]
async fn a_cancel_fired_frame_after_a_cancel_in_the_end_path_moves_the_backstop_again() {
    let progress_len = encode_child_frame(&progress(1, 50))
        .unwrap()
        .to_bytes()
        .len();
    let cancel_len = encode_parent_frame(&ParentFrame::CancelRun {
        target: CancelTarget::Shared(run_ref(1)),
        cause: CancelRunCause::Operator,
    })
    .unwrap()
    .to_bytes()
    .len();
    let fired = encode_child_frame(&ChildFrame::CancelFired(run_ref(1)))
        .unwrap()
        .to_bytes();
    let mut slot = Slot::start_on(1, answering_command(progress_len, cancel_len, &fired)).await;
    let _held = slot.add_held_run(1);
    let old_due = slot.due_of(1);
    tokio::time::pause();

    slot.send_frames(&[progress(1, 50)]).await;
    slot.step_on().await;
    assert_eq!(end_work(&slot.report_of(1)), Some(50));
    advance_to(old_due - ms(200)).await;

    let cancelled_at = Instant::now();
    assert!(matches!(
        slot.pool.live.request_stop(
            AttemptFenceKey::new(run_ref(1).task_id, 1),
            StopCause::OperatorCancel
        ),
        StopRouting::Routed
    ));
    slot.step_on().await;
    assert!(matches!(
        slot.report_of(1),
        RunStopReport::CancelRequested { .. }
    ));
    assert_eq!(slot.due_of(1), cancelled_at + window());

    // The child answers the cancel. The frame reaches the step of the slot.
    slot.wait_for_reader(|slot| slot.generation.channel.reception().frames_done >= 2)
        .await;
    tokio::time::advance(ms(300)).await;
    let fired_at = Instant::now();
    slot.step_on().await;
    assert!(matches!(
        slot.report_of(1),
        RunStopReport::CancelReported { .. }
    ));
    assert_eq!(slot.due_of(1), fired_at + window());

    advance_to(old_due + ms(1)).await;
    run_backstops(&mut slot.generation).await;
    assert!(
        slot.generation.kill == KillSent::NotSent,
        "the old backstop time passed"
    );

    tokio::time::resume();
    slot.dispose_and_stop().await;
}

/// A count that does not grow arrives after the frame that set the count
/// was applied, so the inbox holds no frame to merge it with: the slot
/// refuses it as out of turn, and the child is lost as a protocol
/// violation.
#[tokio::test]
async fn a_progress_count_that_does_not_grow_is_refused_by_the_slot_as_out_of_turn() {
    let mut slot = Slot::start(1).await;
    let _answer = slot.add_run(1, Duration::ZERO);
    slot.send_frames(&[progress(1, 10)]).await;
    slot.step_on().await;
    assert_eq!(end_work(&slot.report_of(1)), Some(10));

    slot.send_frames(&[progress(1, 10)]).await;
    let Flow::End(GenerationExit::Lost(lost)) = slot.step().await else {
        panic!("the slot did not refuse the frame")
    };
    assert_eq!(lost.cause, LossCause::ProtocolViolation);
    assert_eq!(end_work(&slot.report_of(1)), Some(10));
    slot.end_and_stop(lost).await;
}

/// A progress frame names a run that is not in flight: the slot refuses it
/// as out of turn, and the child is lost as a protocol violation.
#[tokio::test]
async fn a_progress_frame_of_a_run_that_is_not_in_flight_is_refused_by_the_slot() {
    let mut slot = Slot::start(1).await;
    let _answer = slot.add_run(1, Duration::ZERO);
    slot.send_frames(&[progress(2, 10)]).await;
    let Flow::End(GenerationExit::Lost(lost)) = slot.step().await else {
        panic!("the slot did not refuse the frame")
    };
    assert_eq!(lost.cause, LossCause::ProtocolViolation);
    assert_eq!(slot.report_of(1), RunStopReport::NotReported);
    slot.end_and_stop(lost).await;
}

/// The run `1` has a due backstop and a frame of the run `2` is half read.
/// The first check holds the backstop for the frame (H1). The rest of the
/// frame arrives, and the next check, at the next check time of the hold,
/// starts the gap (H6). Return the slot and the end of the gap.
async fn slot_in_the_gap_after_a_frame() -> (Slot, Instant) {
    let mut slot = Slot::start(2).await;
    let _first = slot.add_run(1, Duration::ZERO);
    let _second = slot.add_run(2, FAR_LATER);
    tokio::time::pause();
    advance_to(slot.due_of(1)).await;
    let frame = progress(2, 7);
    slot.send_half_of(&frame).await;
    slot.step_on().await;
    let next_check = match slot.backstop_of(1) {
        Backstop::First {
            hold: ReceptionHold::HeldForFrame { next_check, .. },
            ..
        } => next_check,
        other => panic!("the backstop is not held for the frame: {other:?}"),
    };
    assert_eq!(next_check, Instant::now() + RECEPTION_GAP);

    slot.send_rest_of(&frame).await;
    slot.step_on().await;
    assert_eq!(end_work(&slot.report_of(2)), Some(7));
    advance_to(next_check).await;
    slot.step_on().await;
    let until = Instant::now() + RECEPTION_GAP;
    (slot, until)
}

/// H6: the frame that held the backstop is complete. The backstop gets one
/// gap from now, and the child is not killed.
#[tokio::test]
async fn the_end_of_the_held_frame_gives_a_due_backstop_one_gap() {
    let (slot, until) = slot_in_the_gap_after_a_frame().await;
    assert!(
        matches!(
            slot.backstop_of(1),
            Backstop::First {
                hold: ReceptionHold::HeldForGap { until: held_until },
                ..
            } if held_until == until
        ),
        "{:?}",
        slot.backstop_of(1)
    );
    assert_eq!(slot.due_of(1), until);
    assert!(slot.generation.kill == KillSent::NotSent);

    tokio::time::resume();
    slot.dispose_and_stop().await;
}

/// The start and the end of a hold are one log line each, and the end names its
/// length. The hold of the run `1` starts at its due time, and it ends one gap
/// after the frame of the run `2`, with the kill of the child.
#[tokio::test]
async fn a_hold_is_recorded_at_its_start_and_at_its_end_with_its_length() {
    let capture = perennial_core_store::test_support::LogCapture::new();
    let _installed = capture.set_default();
    let lines = |start: &str| capture.lines_starting(tracing::Level::DEBUG, start);
    let (mut slot, until) = slot_in_the_gap_after_a_frame().await;
    assert_eq!(lines("the due backstop of a task waits for").len(), 1);
    assert_eq!(lines("the due backstop of a task waits no longer").len(), 0);

    advance_to(until).await;
    tokio::time::resume();
    run_backstops(&mut slot.generation).await;
    let ended = lines("the due backstop of a task waits no longer");
    let [end] = ended.as_slice() else {
        panic!("one end of the hold: {ended:?}");
    };
    let held_ms: u128 = end
        .field("held_ms")
        .and_then(|text| text.parse().ok())
        .expect("the length of the hold");
    assert!(held_ms >= (2 * RECEPTION_GAP).as_millis(), "{held_ms} ms");
    assert_eq!(
        end.field("task_run_id"),
        Some(run_ref(1).task_id.to_string().as_str())
    );

    slot.dispose_and_stop().await;
}

/// H7: before the end of the gap, a check of the backstop changes nothing:
/// the backstop is held to the end of the gap, and the child is not killed.
#[tokio::test]
async fn a_due_backstop_in_its_gap_is_held_until_the_gap_ends() {
    let (mut slot, until) = slot_in_the_gap_after_a_frame().await;
    advance_to(until - ms(1)).await;
    run_backstops(&mut slot.generation).await;
    assert!(slot.generation.kill == KillSent::NotSent);
    assert_eq!(
        slot.due_of(1),
        until,
        "the hold waits for the end of the gap"
    );
    assert!(matches!(
        slot.backstop_of(1),
        Backstop::First {
            hold: ReceptionHold::HeldForGap { .. },
            ..
        }
    ));

    tokio::time::resume();
    slot.dispose_and_stop().await;
}

/// H8: at the end of the gap the hold is spent, whatever the channel shows.
/// A frame of the run `2` is in reception again, and the child is killed.
#[tokio::test]
async fn a_due_backstop_whose_gap_ended_kills_the_child_though_a_frame_is_in_reception() {
    let (mut slot, until) = slot_in_the_gap_after_a_frame().await;
    advance_to(until - ms(500)).await;
    slot.send_half_of(&progress(2, 8)).await;
    advance_to(until).await;

    tokio::time::resume();
    let lost = slot.until_lost().await;
    assert_eq!(
        slot.kill_reason(),
        &KillReason::Backstop { run: run_ref(1) }
    );
    assert_eq!(lost.cause, LossCause::KilledByParent);
    slot.end_and_stop(lost).await;
}
