//! The stop of a run whose claim is lost, in each slot kind: the stop of an
//! isolated run (killed after its declared grace, else at once), the cause
//! `claim_lost` of the `cancel_run` frame, the end `ClaimLost` of each way
//! the run ends, and the same ends of a shared run.
//!
//! In each scripted test the run is held, the test routes the stop through
//! the registry of held dispatches ([`LiveDispatches::request_stop`]) as the
//! cancel router does, and the child answers the `cancel_run` frame that the
//! slot sends.

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use super::route::{IsolatedCancelStop, IsolatedClaimLostStop};
use super::scripted::{
    act_on_runs, answer_of, answer_runs, boot, cancel_fired, claimed_at, isolated_config,
    isolated_init, read_frame, reported, result_frame, run_cancelled, run_ref, run_stuck, send,
    send_later, shared_async_init, shared_cancelled, shared_config, shared_result,
    shared_thread_init, shell, start_isolated_with_live, start_shared_with_live, started_at,
    submit_isolated, submit_isolated_with_cancel_stop, submit_shared, task, ticket, tickets,
    timeout_ms, until, Shown, TestDir, SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::seat_runs::{
    end_at_loss, end_past_deadlines, CancelSend, ChildService, CloseCulprit, CloseReason,
    LossSight, RunStopReport, RunStopSent, RunWork, SeatRun, SeatRuns, SharedChildKind,
};
use super::shared_stop::ChildKill;
use super::*;
use crate::broker::run_claim_states::LostEvidence;
use crate::events::{AttemptStart, LostClaimEnd};
use crate::worker::executor::protocol::{
    CancelGraceMs, CancelledBody, CancelledLoop, ChildFrame, NoLeftWork, ProcessId,
};
use crate::worker::executor::supervisor::{
    ChildExit, ChildLost, LossCause, PartialFrame, ReapedExit, Spawner,
};
use crate::worker::runner_beats::{LiveDispatches, StopCause, StopRouting};

/// A long deadline: no deadline or backstop of such a run comes due in a
/// test.
const LONG_MS: u64 = 60_000;

/// The cause of every stop of these tests.
const LOST: StopCause = StopCause::ClaimLost(LostEvidence::LiveAtOtherClaim);

/// The longest time from the route of the stop to the end of a run that is
/// killed at once: the kill, the exit and the answer, far below any grace
/// of these tests.
const AT_ONCE_BOUND: Duration = Duration::from_secs(5);

/// The end of a run that the worker stopped for its lost claim and whose
/// child reported the end, with the start that the scripted frames report.
fn reported_lost() -> AttemptEnd {
    AttemptEnd::ClaimLost(LostClaimEnd::ReportedByChild {
        start: AttemptStart::Reported {
            started_at: started_at(),
        },
    })
}

/// Wait until the registry holds a dispatch of `task`, then route the stop
/// of its lost claim as the cancel router does.
async fn route_claim_lost_when_held(live: &LiveDispatches, task: &ClaimedTask) {
    until("the run of the task is held", STATE_WAIT, &[], || {
        live.held_task_ids().contains(&task.task_id)
    })
    .await;
    assert_eq!(
        live.request_stop(task.task_id, claimed_at(), LOST),
        StopRouting::Routed { log: task.log() }
    );
}

// ---------------------------------------------------------------------------
// The stop of an isolated run (pure)
// ---------------------------------------------------------------------------

/// A run with a declared grace is killed that long after the stop; a run
/// with a cooperative cancel only is killed at once.
#[test]
fn the_stop_of_a_lost_claim_kills_after_the_grace_or_at_once() {
    let grace = CancelGraceMs::new(2_000).unwrap();
    assert_eq!(
        IsolatedClaimLostStop::of(IsolatedCancelStop::KillAfterGrace(grace)),
        IsolatedClaimLostStop::KillAfterGrace(grace)
    );
    assert_eq!(
        IsolatedClaimLostStop::of(IsolatedCancelStop::CooperativeOnly),
        IsolatedClaimLostStop::KillAtOnce
    );
}

// ---------------------------------------------------------------------------
// Isolated children
// ---------------------------------------------------------------------------

async fn stop_isolated(pool: IsolatedPool, spawner: Spawner) {
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// An isolated child that reads the run frame of `task`, then a
/// `cancel_run` frame with the cause `claim_lost`, then does `after_stop`;
/// any other frame ends it with exit code 3.
fn isolated_child_answering_the_stop(task: &ClaimedTask, after_stop: &str) -> String {
    format!(
        "{}{}case $meta in *{}*) ;; *) exit 3;; esac; {}case $meta in *cancel_run*claim_lost*) {after_stop};; *) exit 3;; esac; {}exit 3",
        boot(&isolated_init()),
        read_frame(),
        task.task_id,
        read_frame(),
        read_frame(),
    )
}

/// A run with no declared grace whose body ignores the stop is killed at
/// once with its child; the end is a lost claim whose child was killed, and
/// the run is no longer held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_with_no_grace_is_killed_at_once() {
    let first = task(1, ExecutionClass::Isolated);
    let script = isolated_child_answering_the_stop(&first, "sleep 60");
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let receiver = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    route_claim_lost_when_held(&live, &first).await;
    let routed_at = Instant::now();

    assert_eq!(
        answer_of(receiver).await,
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
    assert!(
        routed_at.elapsed() < AT_ONCE_BOUND,
        "{:?}",
        routed_at.elapsed()
    );
    assert!(live.held_task_ids().is_empty());
    stop_isolated(pool, spawner).await;
}

/// A run with a declared grace whose body ignores the stop is killed once
/// the grace after the stop passed, not before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_with_a_grace_is_killed_after_the_grace() {
    let first = task(1, ExecutionClass::Isolated);
    let script = isolated_child_answering_the_stop(&first, "sleep 60");
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());
    let grace = CancelGraceMs::new(300).unwrap();

    let receiver = submit_isolated_with_cancel_stop(
        &pool,
        &first,
        IsolatedDeadline::NoDeadline,
        IsolatedCancelStop::KillAfterGrace(grace),
    );
    route_claim_lost_when_held(&live, &first).await;
    let routed_at = Instant::now();

    assert_eq!(
        answer_of(receiver).await,
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
    assert!(routed_at.elapsed() >= Duration::from_millis(grace.get()));
    stop_isolated(pool, spawner).await;
}

/// A child that gives the stop to the body and reports `run_cancelled` ends
/// the run as a lost claim that the child reported, with its start; with a
/// grace, the child is not killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_that_reports_the_stopped_run_ends_it_as_a_lost_claim() {
    let first = task(1, ExecutionClass::Isolated);
    let script = isolated_child_answering_the_stop(
        &first,
        &send(&[run_cancelled(
            &first,
            CancelledBody::Ran,
            CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop),
        )]),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let receiver = submit_isolated_with_cancel_stop(
        &pool,
        &first,
        IsolatedDeadline::NoDeadline,
        IsolatedCancelStop::KillAfterGrace(CancelGraceMs::new(5_000).unwrap()),
    );
    route_claim_lost_when_held(&live, &first).await;

    assert_eq!(answer_of(receiver).await, reported_lost());
    assert!(live.held_task_ids().is_empty());
    stop_isolated(pool, spawner).await;
}

/// A run whose body returned before its child read the stop sends a plain
/// result frame after `cancel_run`: the end is that result, which the worker
/// writes as without a stop, and which the fence then refuses
/// (`a_result_of_a_run_whose_claim_is_lost_is_refused_by_the_fence`). With a
/// grace, the child is not killed before it answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_result_after_the_stop_is_the_end_to_write() {
    let first = task(1, ExecutionClass::Isolated);
    let script = isolated_child_answering_the_stop(&first, &send(&[result_frame(&first, 4)]));
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let receiver = submit_isolated_with_cancel_stop(
        &pool,
        &first,
        IsolatedDeadline::NoDeadline,
        IsolatedCancelStop::KillAfterGrace(CancelGraceMs::new(5_000).unwrap()),
    );
    route_claim_lost_when_held(&live, &first).await;

    assert_eq!(answer_of(receiver).await, reported(4));
    assert!(live.held_task_ids().is_empty());
    stop_isolated(pool, spawner).await;
}

// ---------------------------------------------------------------------------
// The rules of a shared run after the stop of a lost claim (pure)
// ---------------------------------------------------------------------------

fn seat(work: RunWork, report: RunStopReport) -> SeatRun<()> {
    SeatRun {
        run: run_ref(&task(1, ExecutionClass::SharedAsync), 1),
        work,
        sent_at: tokio::time::Instant::now(),
        report,
        attached: (),
    }
}

fn async_work() -> RunWork {
    RunWork::AsyncTask {
        timeout: timeout_ms(LONG_MS),
        grace: CancelGraceMs::new(100).unwrap(),
    }
}

fn thread_work() -> RunWork {
    RunWork::ThreadTask {
        timeout: timeout_ms(LONG_MS),
    }
}

fn seen_loss(cause: LossCause) -> super::seat_runs::SeenLoss {
    match LossSight::of(ChildLost {
        cause,
        exit: ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)),
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(7).unwrap(),
    }) {
        LossSight::Seen(seen) => seen,
        LossSight::NotSeen(lost) => panic!("a reaped exit is seen: {lost}"),
    }
}

/// The stop of a lost claim takes the cancel path of a shared run with its
/// cause: the run gets `cancel_run` once, and the cause stays with each
/// later report.
#[test]
fn a_shared_run_keeps_the_cause_of_its_stop() {
    let mut runs = SeatRuns::new(NonZeroUsize::new(2).unwrap());
    let added = seat(async_work(), RunStopReport::NotReported);
    let run = added.run;
    runs.add(added);

    assert_eq!(
        runs.note_cancel_sent(run.dispatch, LOST),
        CancelSend::Send(run)
    );
    assert_eq!(
        runs.note_cancel_sent(run.dispatch, StopCause::OperatorCancel),
        CancelSend::Skip
    );
    runs.note_cancel_fired(run)
        .expect("cancel_fired after the stop");

    let report = &runs.iter().next().expect("the run is in flight").report;
    assert_eq!(*report, RunStopReport::CancelReported { cause: LOST });
    assert_eq!(report.stop_sent(), RunStopSent::Sent(LOST));
}

/// Once the parent sent the stop of a lost claim, a kill by the worker ends
/// the run as a lost claim whose child was killed, any other loss as one
/// whose child was lost, and a kill of a closing child past the deadlines
/// as killed, in an async and a thread child.
#[test]
fn a_kill_or_a_loss_after_the_stop_ends_the_run_as_a_lost_claim() {
    let now = tokio::time::Instant::now();
    for report in [
        RunStopReport::CancelRequested { cause: LOST },
        RunStopReport::CancelReported { cause: LOST },
        RunStopReport::CancelSecondReported { cause: LOST },
        RunStopReport::CancelStuckReported { cause: LOST },
    ] {
        let stopped = seat(async_work(), report.clone());
        assert_eq!(
            end_at_loss(
                &stopped,
                &ChildKill::NoNamedKill,
                CloseCulprit::NotNamed,
                seen_loss(LossCause::KilledByParent),
                now,
            ),
            AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled),
            "{report:?}"
        );
        assert_eq!(
            end_at_loss(
                &stopped,
                &ChildKill::NoNamedKill,
                CloseCulprit::NotNamed,
                seen_loss(LossCause::ChildDied),
                now,
            ),
            AttemptEnd::ClaimLost(LostClaimEnd::ChildLost),
            "{report:?}"
        );
    }
    assert_eq!(
        end_past_deadlines(
            &seat(
                async_work(),
                RunStopReport::CancelStuckReported { cause: LOST }
            ),
            SharedChildKind::Async,
            CloseReason::SecondCancel,
        ),
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
    assert_eq!(
        end_past_deadlines(
            &seat(
                thread_work(),
                RunStopReport::CancelDeadlineReported { cause: LOST }
            ),
            SharedChildKind::Thread,
            CloseReason::AtDeadline {
                culprit: run_ref(&task(1, ExecutionClass::SharedThread), 1)
            },
        ),
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
}

/// The stop of a lost claim closes a thread child (a thread cannot be
/// stopped) and leaves an async child open (it closes after the cancel
/// rounds). A later deadline of the thread child names its culprit, as at
/// any deadline.
#[test]
fn the_stop_of_a_lost_claim_closes_a_thread_child_only() {
    let stopped = run_ref(&task(1, ExecutionClass::SharedThread), 1);
    let neighbour = run_ref(&task(2, ExecutionClass::SharedThread), 2);
    let mut async_child = ChildService::Open;
    async_child.close_at_lost_claim(SharedChildKind::Async, stopped);
    assert_eq!(async_child, ChildService::Open);

    let mut thread_child = ChildService::Open;
    thread_child.close_at_lost_claim(SharedChildKind::Thread, stopped);
    assert_eq!(
        thread_child,
        ChildService::Closing(CloseReason::ClaimLost { run: stopped })
    );
    assert_eq!(thread_child.close_culprit(), CloseCulprit::NotNamed);
    thread_child.close_at_deadline(SharedChildKind::Thread, neighbour);
    assert_eq!(
        thread_child.close_culprit(),
        CloseCulprit::Named(neighbour)
    );
}

// ---------------------------------------------------------------------------
// Shared children
// ---------------------------------------------------------------------------

/// Read the next parent frame; when it is a `cancel_run` with the cause
/// `claim_lost`, send `frames`, else end the child with exit code 3.
fn on_claim_lost(frames: &[ChildFrame]) -> String {
    format!(
        "{}case $meta in *cancel_run*claim_lost*) {};; *) exit 3;; esac; ",
        read_frame(),
        send(frames)
    )
}

/// The slot sends `cancel_run` with the cause `claim_lost` to the shared
/// child of a run whose claim is lost; the child answers `cancel_fired` and
/// ends the run cancelled; the end is a lost claim that the child reported,
/// in an async and a thread child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_gets_the_stop_and_the_run_ends_as_a_lost_claim() {
    for kind in [ExecutionClass::SharedAsync, ExecutionClass::SharedThread] {
        let first = task(1, kind);
        let run = run_ref(&first, 1);
        let (board_layout, init, work) = match kind {
            ExecutionClass::SharedThread => (
                super::scripted::layout(0, 0, 1),
                shared_thread_init(2),
                super::scripted::thread_work(LONG_MS),
            ),
            ExecutionClass::SharedAsync | ExecutionClass::Isolated => (
                super::scripted::layout(0, 1, 0),
                shared_async_init(2),
                super::scripted::async_work(LONG_MS, 100),
            ),
        };
        let script = format!(
            "{}{}",
            boot(&init),
            act_on_runs(
                &[(
                    &first,
                    on_claim_lost(&[cancel_fired(run), shared_cancelled(run, CancelledBody::Ran)])
                )],
                1
            )
        );
        let spawner = Spawner::start().unwrap();
        let live = LiveDispatches::default();
        let board = std::sync::Arc::new(PoolBoard::new(board_layout));
        let pool = start_shared_with_live(
            &spawner,
            &board,
            shared_config(shell(&script), init),
            live.clone(),
        );

        let receiver = submit_shared(&pool, &first, work);
        route_claim_lost_when_held(&live, &first).await;

        assert_eq!(answer_of(receiver).await, reported_lost(), "{kind}");
        assert!(live.held_task_ids().is_empty());
        let _ = pool.stop(Duration::from_secs(5)).await;
        let _ = spawner.stop(SPAWNER_STOP_WAIT);
    }
}

/// A shared async run whose body ignores the stop of its lost claim: the
/// child reports `cancel_fired`, the second cancel and the stuck run. The
/// child is killed once no run in it has time left, and the run ends as a
/// lost claim whose child was killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_run_that_ignores_the_stop_ends_with_its_child_killed() {
    let first = task(1, ExecutionClass::SharedAsync);
    let run = run_ref(&first, 1);
    let script = format!(
        "{}{}",
        boot(&shared_async_init(1)),
        act_on_runs(
            &[(
                &first,
                format!(
                    "{}sleep 60",
                    on_claim_lost(&[
                        cancel_fired(run),
                        ChildFrame::SecondCancel(run),
                        run_stuck(run),
                    ])
                )
            )],
            1
        )
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let board = std::sync::Arc::new(PoolBoard::new(super::scripted::layout(0, 1, 0)));
    let pool = start_shared_with_live(
        &spawner,
        &board,
        shared_config(shell(&script), shared_async_init(1)),
        live.clone(),
    );

    let receiver = submit_shared(&pool, &first, super::scripted::async_work(LONG_MS, 100));
    route_claim_lost_when_held(&live, &first).await;

    assert_eq!(
        answer_of(receiver).await,
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
    assert!(live.held_task_ids().is_empty());
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// The time that the stopped thread run of
/// [`a_thread_child_takes_no_new_task_after_the_stop_of_a_lost_claim`] runs
/// on after `cancel_fired`, in seconds: long enough for the slot to send the
/// next run to the child if the child were open.
const STOPPED_THREAD_RUN_ON_S: &str = "1";

/// A thread child whose run gets the stop of a lost claim takes no new task:
/// the next task waits until the stopped run ended, the child retired, and a
/// new child booted. The first child exits with code 3 if it reads any frame
/// but the stop after `cancel_run`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_child_takes_no_new_task_after_the_stop_of_a_lost_claim() {
    let dir = TestDir::new();
    let first = task(1, ExecutionClass::SharedThread);
    let second = task(2, ExecutionClass::SharedThread);
    let first_run = run_ref(&first, 1);
    let stop_seen = dir.path().join("stop-seen");
    let first_child = format!(
        "{}{}case $meta in *{}*) ;; *) exit 3;; esac; {}case $meta in *cancel_run*claim_lost*) touch '{}'; {}{};; *) exit 3;; esac; {}exit 3",
        boot(&shared_thread_init(2)),
        read_frame(),
        first.task_id,
        read_frame(),
        stop_seen.display(),
        send(&[cancel_fired(first_run)]),
        send_later(
            STOPPED_THREAD_RUN_ON_S,
            &[shared_cancelled(first_run, CancelledBody::Ran)]
        ),
        read_frame(),
    );
    let second_child = format!(
        "{}{}",
        boot(&shared_thread_init(2)),
        answer_runs(&[(&second, vec![shared_result(run_ref(&second, 2), 2)])], 1),
    );
    let script = format!(
        "{}case $n in 1) {first_child};; *) {second_child};; esac",
        ticket(&dir)
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let board = std::sync::Arc::new(PoolBoard::new(super::scripted::layout(0, 0, 1)));
    let pool = start_shared_with_live(
        &spawner,
        &board,
        shared_config(shell(&script), shared_thread_init(2)),
        live.clone(),
    );

    let first_answer = submit_shared(&pool, &first, super::scripted::thread_work(LONG_MS));
    route_claim_lost_when_held(&live, &first).await;
    until(
        "the first child read the stop",
        STATE_WAIT,
        &[Shown::Tickets(&dir)],
        || stop_seen.exists(),
    )
    .await;
    let second_answer = submit_shared(&pool, &second, super::scripted::thread_work(LONG_MS));

    assert_eq!(answer_of(first_answer).await, reported_lost());
    assert_eq!(answer_of(second_answer).await, reported(2));
    assert_eq!(tickets(&dir), 2);
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}
