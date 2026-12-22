//! The slot paths of a killed or lost child whose exit is not seen within
//! the kill wait, a spawn refused in the parent, and the runner beat
//! registry of shared runs. The children are real; [`HeldExits`] holds back
//! the exit that the spawner published (Python tests use a process double
//! that never ends).
//!
//! An occupant of such a child may still run, so it has no end while the
//! exit is not seen. It ends with the verdict of the loss once the exit is
//! seen, or at the seat lease bound of the child with an exit that was not
//! seen. The slot boots its next child meanwhile. Only the drain deadline of
//! the stop of the pool gives an unknown end.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;

use super::board::KilledChild;
use super::held_exits::{ExitRelease, HeldExits};
use super::scripted::{
    act_on_runs, async_work, boot, ended, exit_of, idle_child, input, isolated_config,
    isolated_init, keep_socket_open, layout, leftover_cancel, loop_blocked, ok_envelope,
    printf_bytes, read_frame, reported, result_frame, run_ref, seat_end_of, send, serving,
    serving_pid, shared_async_init, shared_config, shared_result, shared_thread_init, shell,
    start_isolated_from, start_shared_from, submit_shared, task, thread_work, ticket,
    timeout_micros, until, wake_up_frame, Shown, TestDir, ANSWER_WAIT, SPAWNER_STOP_WAIT,
    STATE_WAIT,
};
use super::RetryPlacement;
use super::*;
use crate::catalog::{ChildProcessExitKind, SeatEndCode};
use crate::core::lifecycle::ExitFacts;
use crate::events::LostClaimEnd;
use crate::worker::cancel_router::{AttemptFenceKey, LiveDispatches, StopCause, StopRouting};
use crate::worker::executor::protocol::{
    encode_child_frame, BodyEnd, BodyReturnedFrame, CancelGraceMicros, ChildFrame, InitFrame,
    IsolatedWork, LeftoverName, LoopCulprit, LoopHoldsTasks, ShortageErrno,
};
use crate::worker::executor::supervisor::{BootFailureCause, Spawner};
use crate::worker::probation::{BlockedLoopCulprit, ChildExitTrigger};
use crate::worker::retry::MIN_TASK_TIMEOUT_MICROS;

/// The kill wait of the pools of these tests, in place of the one of a
/// worker.
const SHORT_KILL_WAIT: Duration = Duration::from_millis(500);
/// The deadline of the tasks that a deadline ends: the shortest timeout a
/// task can have (Python `MIN_TASK_TIMEOUT_MICROS`).
const SHORT_DEADLINE_MICROS: u64 = MIN_TASK_TIMEOUT_MICROS;
/// A kill wait that the tests of an exit seen within it never pass: the
/// test releases the held exit long before.
const LONG_KILL_WAIT: Duration = Duration::from_secs(20);
/// How long the test watches a slot that waits for the exit of its killed
/// child, within [`LONG_KILL_WAIT`].
const WATCHED_IN_THE_KILL_WAIT: Duration = Duration::from_millis(500);
/// A seat lease bound that no test reaches: the test releases the held exit,
/// or stops the pool, long before.
const LONG_LEASE: Duration = Duration::from_secs(600);
/// The seat lease bound of the tests that reach it.
const SHORT_LEASE: Duration = Duration::from_millis(500);

/// The exit of a child by `SIGKILL`.
const SIGKILLED: ExitFacts = ExitFacts {
    kind: ChildProcessExitKind::OsSignal,
    value: Some(9),
};
/// An exit that the worker never saw.
const NOT_SEEN: ExitFacts = ExitFacts {
    kind: ChildProcessExitKind::NotSeen,
    value: None,
};

fn isolated(script: &str, kill_wait: Duration) -> IsolatedPoolConfig {
    IsolatedPoolConfig {
        kill_wait,
        ..isolated_config(shell(script))
    }
}

fn shared(script: &str, init: InitFrame) -> SharedPoolConfig {
    SharedPoolConfig {
        kill_wait: SHORT_KILL_WAIT,
        ..shared_config(shell(script), init)
    }
}

/// The killed child of slot 0 of `class`, once the board keeps one whose
/// exit is not seen: the kill wait passed, and the child left its slot.
async fn killed_child(board: &PoolBoard, class: ExecutionMode) -> KilledChild {
    let killed = || board.slot_children_of(class)[0].killed.first().copied();
    until(
        "the board keeps the killed child whose exit is not seen",
        STATE_WAIT,
        &[Shown::Board(board)],
        || killed().is_some(),
    )
    .await;
    killed().expect("the board keeps the killed child")
}

/// The board drops the killed child of slot 0 of `class` once its exit is
/// seen.
async fn no_killed_child(board: &PoolBoard, class: ExecutionMode) {
    until(
        "the board drops the killed child whose exit was seen",
        STATE_WAIT,
        &[Shown::Board(board)],
        || board.slot_children_of(class)[0].killed.is_empty(),
    )
    .await;
}

/// One isolated slot whose child exits are held from the start.
struct HeldPool {
    spawner: Spawner,
    source: Arc<HeldExits>,
    pool: IsolatedPool,
    board: Arc<PoolBoard>,
}

impl HeldPool {
    /// A pool whose tests release the held exits: it never reaches its seat
    /// lease bound.
    fn start(script: &str) -> Self {
        Self::start_on(
            script,
            SHORT_KILL_WAIT,
            LONG_LEASE,
            LiveDispatches::default(),
        )
    }

    fn start_with_kill_wait(script: &str, kill_wait: Duration) -> Self {
        Self::start_on(script, kill_wait, LONG_LEASE, LiveDispatches::default())
    }

    fn start_on(script: &str, kill_wait: Duration, lease: Duration, live: LiveDispatches) -> Self {
        let spawner = Spawner::start().unwrap();
        let source = HeldExits::new(spawner.handle(), ExitRelease::Held);
        let board =
            PoolBoard::new(layout(1, 0, 0)).with_seat_lease_bound(SeatLeaseBound::for_tests(lease));
        let board = Arc::new(board);
        let children: Arc<dyn crate::worker::executor::supervisor::ChildSource> =
            Arc::<HeldExits>::clone(&source);
        let pool = IsolatedPool::start_from_source(
            isolated(script, kill_wait),
            Arc::clone(&board),
            spawner.handle(),
            children,
            live,
        );
        Self {
            spawner,
            source,
            pool,
            board,
        }
    }

    fn submit(
        &self,
        task: &ClaimedTask,
        deadline: IsolatedDeadline,
    ) -> oneshot::Receiver<AttemptEnd> {
        super::scripted::queued(
            self.pool.submit(
                task,
                input(),
                IsolatedWork::Run {
                    cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                        crate::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                    )
                    .expect("default grace"),
                },
                deadline,
            ),
        )
    }

    async fn stop(self) {
        self.source.release();
        let _ = self.pool.stop(Duration::from_secs(5)).await;
        let _ = self.spawner.stop(SPAWNER_STOP_WAIT);
    }
}

async fn answer_within(receiver: oneshot::Receiver<AttemptEnd>) -> AttemptEnd {
    tokio::time::timeout(ANSWER_WAIT, receiver)
        .await
        .expect("the task is answered within the test wait")
        .expect("every task gets an answer")
}

/// The answer has not come yet.
fn still_waiting(receiver: &mut oneshot::Receiver<AttemptEnd>) {
    assert_eq!(
        receiver.try_recv(),
        Err(oneshot::error::TryRecvError::Empty),
        "the task was answered before its child's exit was seen"
    );
}

/// Boot, read one run frame, then run `after`.
fn after_one_run(after: &str) -> String {
    format!("{}{}{after}", boot(&isolated_init()), read_frame())
}

fn body_returned(task: &ClaimedTask, value: u32) -> ChildFrame {
    ChildFrame::BodyReturned(BodyReturnedFrame {
        task_id: task.task_id,
        returned: BodyEnd::Result(ok_envelope(value)),
        left: LoopHoldsTasks::new(NonZeroU64::MIN, vec![LeftoverName::cut("_write_after")])
            .unwrap(),
        started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
    })
}

fn deadline(micros: u64) -> IsolatedDeadline {
    IsolatedDeadline::After(timeout_micros(micros))
}

// ---------------------------------------------------------------------------
// Isolated children
// ---------------------------------------------------------------------------

/// Python `TestLossWithNoExitSeen::test_a_lost_channel`,
/// `::test_a_child_that_sent_a_bad_frame` and `::test_a_cleared_slot` (the
/// slot half): a child that is lost with its exit not seen may still run its
/// task. The task has no end meanwhile, and the board keeps the child with
/// it. Once the exit is seen, the task ends by the cause of the loss with the
/// facts of that exit, and the board drops the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_of_a_lost_child_ends_only_once_the_exit_of_the_child_is_seen() {
    let first = task(1, ExecutionMode::Isolated);
    let unsendable = ClaimedTask {
        task_name: "x".repeat(crate::worker::executor::protocol::MAX_META_BYTES as usize + 1),
        ..task(1, ExecutionMode::Isolated)
    };
    let bad_frame = format!(
        r#"printf '{}' >&"$0"; exec sleep 60"#,
        printf_bytes(&[0; 12])
    );
    let exited = ExitFacts {
        kind: ChildProcessExitKind::ExitCode,
        value: Some(0),
    };
    let violated = ExitFacts {
        kind: ChildProcessExitKind::ProtocolViolation,
        value: None,
    };
    for (script, sent, trigger) in [
        (
            after_one_run("exit 0"),
            &first,
            ChildExitTrigger::UnexpectedDeath { exit_facts: exited },
        ),
        (
            after_one_run(&bad_frame),
            &first,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: violated,
            },
        ),
        (
            idle_child(&isolated_init()),
            &unsendable,
            ChildExitTrigger::SeatDefect {
                exit_facts: SIGKILLED,
            },
        ),
    ] {
        let held = HeldPool::start(&script);
        let child = serving(&held.board, 0).await;
        let mut answer = held.submit(sent, IsolatedDeadline::NoDeadline);

        let killed = killed_child(&held.board, ExecutionMode::Isolated).await;
        assert_eq!(
            killed,
            KilledChild {
                pid: child,
                runs: 1,
                stuck: 0,
            }
        );
        still_waiting(&mut answer);
        held.source.release();
        let end = answer_within(answer).await;

        assert_eq!(exit_of(&end, sent).0.trigger, trigger);
        no_killed_child(&held.board, ExecutionMode::Isolated).await;
        held.stop().await;
    }
}

/// Python `TestNoExitSeen::test_no_retry_and_no_phase_2_without_the_exit`,
/// `TestSlotAnsweredAfterTheDeadline::test_a_late_loss_with_no_exit_seen_writes_nothing`
/// and `TestKillAndWait::test_a_child_that_does_not_end_in_the_wait_is_reported`
/// (the slot half): the deadline kills the child, and its exit is not seen
/// within the kill wait. The task waits, and the next child of the slot
/// serves the next task meanwhile. Once the exit is seen, the end is the
/// timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_slot_serves_on_while_a_task_waits_for_the_exit_of_its_killed_child() {
    let (late, next) = (
        task(1, ExecutionMode::Isolated),
        task(2, ExecutionMode::Isolated),
    );
    let answers = act_on_runs(
        &[
            (&late, "exec sleep 60".to_owned()),
            (&next, send(&[result_frame(&next, 2)])),
        ],
        1,
    );
    let held = HeldPool::start(&format!("{}{answers}", boot(&isolated_init())));
    let mut late_answer = held.submit(&late, deadline(SHORT_DEADLINE_MICROS));
    let killed = killed_child(&held.board, ExecutionMode::Isolated).await;

    let next_end = answer_within(held.submit(&next, IsolatedDeadline::NoDeadline)).await;

    assert_eq!(next_end, reported(2));
    assert_ne!(serving_pid(&held.board, 0), Some(killed.pid));
    still_waiting(&mut late_answer);
    held.source.release();
    assert_eq!(
        answer_within(late_answer).await,
        timed_out(TimeoutSeen::AtKill)
    );
    held.stop().await;
}

/// A child whose exit is never seen holds its task until its seat lease
/// ended: then no code of it can still write, and the task ends by the cause
/// of the loss with an exit that was not seen. The board keeps the child: it
/// may still be there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_ends_at_the_seat_lease_bound_when_the_exit_is_never_seen() {
    let first = task(1, ExecutionMode::Isolated);
    let on_short_lease = |script: &str| {
        HeldPool::start_on(
            script,
            SHORT_KILL_WAIT,
            SHORT_LEASE,
            LiveDispatches::default(),
        )
    };
    let lost = on_short_lease(&after_one_run("exit 0"));

    let end = answer_within(lost.submit(&first, IsolatedDeadline::NoDeadline)).await;

    assert_eq!(
        exit_of(&end, &first).0.trigger,
        ChildExitTrigger::UnexpectedDeath {
            exit_facts: NOT_SEEN,
        }
    );
    let _still_kept = killed_child(&lost.board, ExecutionMode::Isolated).await;
    lost.stop().await;

    let late = on_short_lease(&after_one_run("exec sleep 60"));
    let end = answer_within(late.submit(&first, deadline(SHORT_DEADLINE_MICROS))).await;
    assert_eq!(end, timed_out(TimeoutSeen::AtKillExitNotSeen));
    late.stop().await;
}

/// The stop of a pool waits for the exit of a lost child as for a running
/// task: an exit that is seen in the drain time ends the task. At the drain
/// deadline the end is not known, and the stop does not wait on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_stop_waits_for_an_unseen_exit_until_its_drain_deadline() {
    let first = task(1, ExecutionMode::Isolated);
    let seen = HeldPool::start(&after_one_run("exit 0"));
    let mut answer = seen.submit(&first, IsolatedDeadline::NoDeadline);
    let _killed = killed_child(&seen.board, ExecutionMode::Isolated).await;
    let stopping = tokio::spawn(seen.pool.clone().stop(STATE_WAIT));
    until(
        "the pool stops",
        STATE_WAIT,
        &[Shown::Board(&seen.board)],
        || seen.board.health() == PoolHealth::Stopping,
    )
    .await;
    still_waiting(&mut answer);

    seen.source.release();
    let end = answer_within(answer).await;

    let (exit, _occupant) = exit_of(&end, &first);
    assert!(matches!(
        exit.trigger,
        ChildExitTrigger::UnexpectedDeath { .. }
    ));
    assert_eq!(
        stopping.await.expect("the stop ends"),
        PoolStopReport::Drained
    );
    let _stopped = seen.spawner.stop(SPAWNER_STOP_WAIT);

    // The next child never becomes ready, so the stop ends it by a kill.
    let dir = TestDir::new();
    let unseen = HeldPool::start(&format!(
        r#"{}if [ "$n" -ge 2 ]; then exec sleep 60; fi; {}"#,
        ticket(&dir),
        after_one_run("exit 0")
    ));
    let child = serving(&unseen.board, 0).await;
    let answer = unseen.submit(&first, IsolatedDeadline::NoDeadline);
    let _killed = killed_child(&unseen.board, ExecutionMode::Isolated).await;
    let report = unseen.pool.clone().stop(SHORT_LEASE).await;
    assert_eq!(
        answer_within(answer).await,
        AttemptEnd::EndUnknown { pid: child }
    );
    assert_eq!(
        report,
        PoolStopReport::KilledAtDrainDeadline { killed: Vec::new() }
    );
    unseen.stop().await;
}

/// A task that a stop reached: after a stop request, the kill of its child at
/// the end of the grace gives no end before the exit is seen (its row is
/// ended by the worker, and the child may still run it). A lost claim ends at
/// once, because nothing is written for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_task_waits_for_the_exit_of_its_killed_child_unless_its_claim_is_lost() {
    let first = task(1, ExecutionMode::Isolated);
    // The child takes the run frame and the stop frame, and does not stop.
    let script = after_one_run(&format!("{}exec sleep 60", read_frame()));
    let grace = CancelGraceMicros::new(100_000).expect("a grace");
    for cause in [StopCause::OperatorCancel, StopCause::ClaimLost] {
        let live = LiveDispatches::default();
        let held = HeldPool::start_on(&script, SHORT_KILL_WAIT, LONG_LEASE, live.clone());
        let mut answer = super::scripted::submit_isolated_with_cancel_stop(
            &held.pool,
            &first,
            IsolatedDeadline::NoDeadline,
            IsolatedCancelStop::KillAfterGrace(grace),
        );
        until("the run is held", STATE_WAIT, &[], || {
            live.held_task_ids().contains(&first.task_id)
        })
        .await;
        let key = AttemptFenceKey::new(first.task_id, first.claim_generation);
        assert_eq!(live.request_stop(key, cause), StopRouting::Routed);

        let _killed = killed_child(&held.board, ExecutionMode::Isolated).await;
        match cause {
            StopCause::ClaimLost => assert_eq!(
                answer.try_recv(),
                Ok(AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled))
            ),
            StopCause::OperatorCancel
            | StopCause::WorkflowEnding
            | StopCause::WorkflowStopSteps
            | StopCause::RunCancel => {
                still_waiting(&mut answer);
                held.source.release();
                assert_eq!(
                    answer_within(answer).await,
                    AttemptEnd::Cancelled(CancelledEnd::ChildKilled)
                );
            }
        }
        held.stop().await;
    }
}

/// The timeout of a task of [`SHORT_DEADLINE_MICROS`] at the kill of its
/// child, seen as `seen`.
fn timed_out(seen: TimeoutSeen) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: timeout_micros(SHORT_DEADLINE_MICROS),
        retry: RetryPlacement::SameClass,
        cancel: TimeoutCancel::NoSignal,
        seen,
    }
}

/// At the deadline the slot kills the child (the spawner reaps it), and
/// while its exit is not seen, within the kill wait, the task has no end.
/// The worker writes an end only after the answer
/// (`worker::worker`, `Worker::dispatch`), so nothing is written while the
/// child may run. Once the exit is seen, the end is the timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_kill_gives_no_end_before_the_exit_is_seen() {
    let held = HeldPool::start_with_kill_wait(&after_one_run("exec sleep 60"), LONG_KILL_WAIT);
    let child = serving(&held.board, 0).await;
    let mut answer = held.submit(
        &task(1, ExecutionMode::Isolated),
        deadline(SHORT_DEADLINE_MICROS),
    );

    ended(child.as_pid_t()).await;
    tokio::time::sleep(WATCHED_IN_THE_KILL_WAIT).await;
    still_waiting(&mut answer);
    held.source.release();
    let end = answer_within(answer).await;

    assert_eq!(end, timed_out(TimeoutSeen::AtKill));
    held.stop().await;
}

/// How long after the run frame the late writer of
/// [`a_result_that_reaches_the_socket_after_the_deadline_is_not_read`]
/// sends the result: past the deadline by two seconds.
const LATE_RESULT_AFTER_S: u64 = 3;

/// A complete result frame that reaches the socket after
/// the deadline is not read; the end is the timeout. The late writer is a
/// process of the child in a session of its own (`perl`, `POSIX::setsid`),
/// so the kill of the child's session does not end it, and it holds the
/// child's socket. The exit of the killed child is held until the frame was
/// written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_that_reaches_the_socket_after_the_deadline_is_not_read() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let frame = encode_child_frame(&result_frame(&first, 1))
        .unwrap()
        .to_bytes();
    let late_writer = dir.file("late_writer.sh");
    std::fs::write(
        &late_writer,
        format!(
            r#"sleep {LATE_RESULT_AFTER_S}; printf '{}' >&"$1"; touch "{}""#,
            printf_bytes(&frame),
            dir.file("sent"),
        ),
    )
    .unwrap();
    let script = after_one_run(&format!(
        r#"( exec perl -MPOSIX -e 'defined POSIX::setsid() or die "setsid: $!"; exec @ARGV or die "exec: $!"' {shell} "{late_writer}" "$0" ) & exec sleep 60"#,
        shell = crate::test_support::SCRIPT_SHELL,
    ));
    let held = HeldPool::start_with_kill_wait(&script, LONG_KILL_WAIT);
    let child = serving(&held.board, 0).await;
    let mut answer = held.submit(&first, deadline(SHORT_DEADLINE_MICROS));

    ended(child.as_pid_t()).await;
    until(
        "the late writer sent the result",
        STATE_WAIT,
        &[Shown::Board(&held.board)],
        || dir.path().join("sent").exists(),
    )
    .await;
    still_waiting(&mut answer);
    held.source.release();
    let end = answer_within(answer).await;

    assert_eq!(end, timed_out(TimeoutSeen::AtKill));
    held.stop().await;
}

/// The body returned with work left, then the child was lost and its exit
/// not seen. The left work may still run, so the task has no end before the
/// exit is seen; then it ends with what its body returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_returned_task_of_a_lost_child_keeps_its_return_until_the_exit_is_seen() {
    let first = task(1, ExecutionMode::Isolated);
    let script = after_one_run(&format!("{}exit 0", send(&[body_returned(&first, 4)])));
    let held = HeldPool::start(&script);
    let mut answer = held.submit(&first, IsolatedDeadline::NoDeadline);

    let _killed = killed_child(&held.board, ExecutionMode::Isolated).await;
    still_waiting(&mut answer);
    held.source.release();

    assert_eq!(answer_within(answer).await, reported(4));
    held.stop().await;
}

/// The wait for the end of the wake-up of `submitted`.
fn wake_up_answer(submitted: SubmittedWakeUp) -> oneshot::Receiver<WakeUpEnd> {
    match submitted {
        SubmittedWakeUp::Queued(receiver) => receiver,
        SubmittedWakeUp::NotDispatched(cause) => panic!("the wake-up was not dispatched: {cause}"),
    }
}

/// The wake-up of `answer`, on the one child of `board` of `class` that was
/// lost with its exit held, has no end before `source` releases the exit;
/// then it is the occupant of an unexplained death with that exit.
async fn assert_a_wake_up_waits_for_the_exit(
    mut answer: oneshot::Receiver<WakeUpEnd>,
    board: &PoolBoard,
    class: ExecutionMode,
    source: &HeldExits,
) {
    let killed = killed_child(board, class).await;
    assert_eq!((killed.runs, killed.stuck), (1, 0), "{class}");
    assert_eq!(
        answer.try_recv(),
        Err(oneshot::error::TryRecvError::Empty),
        "the {class} wake-up ended before the exit of its child was seen"
    );
    source.release();
    let end = tokio::time::timeout(ANSWER_WAIT, answer)
        .await
        .expect("the wake-up ends within the test wait")
        .expect("every wake-up gets an end");
    let WakeUpEnd::LostWithChild(share) = end else {
        panic!("the {class} wake-up is an occupant of the exit: {end:?}");
    };
    assert_eq!(
        share.exit().trigger,
        ChildExitTrigger::UnexpectedDeath {
            exit_facts: ExitFacts {
                kind: ChildProcessExitKind::ExitCode,
                value: Some(0),
            },
        },
        "{class}"
    );
}

/// A wake-up of a child that is lost with its exit not seen waits for that
/// exit, on an isolated and on a shared child, as a task does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_of_a_lost_child_ends_only_once_the_exit_of_the_child_is_seen() {
    let held = HeldPool::start(&after_one_run("exit 0"));
    let seats = held.pool.wake_up_seats();
    let answer = wake_up_answer(seats.submit(wake_up_frame(1), ChildOfRun::AnyChild));
    assert_a_wake_up_waits_for_the_exit(answer, &held.board, ExecutionMode::Isolated, &held.source)
        .await;
    held.stop().await;

    let init = shared_async_init(1);
    let held = HeldSharedPool::start(
        shared(&format!("{}{}exit 0", boot(&init), read_frame()), init),
        ExecutionMode::SharedAsync,
        ExitRelease::Held,
        LiveDispatches::default(),
    );
    let answer = wake_up_answer(held.pool.wake_up_seats().submit(wake_up_frame(2)));
    assert_a_wake_up_waits_for_the_exit(
        answer,
        &held.board,
        ExecutionMode::SharedAsync,
        &held.source,
    )
    .await;
    held.stop().await;
}

// ---------------------------------------------------------------------------
// A spawn refused in the parent
// ---------------------------------------------------------------------------

/// Python `TestDownSlots::test_a_parent_out_of_descriptors_takes_only_the_replacing_slot_down`
/// (the spawn half): the spawn of a replacement fails short of descriptors
/// in the parent; only that slot goes down, the other keeps serving.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_short_of_descriptors_takes_only_the_replacing_slot_down() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}",
        boot(&isolated_init()),
        super::scripted::answer_runs(&[(&first, vec![result_frame(&first, 1)])], 1),
    );
    let spawner = Spawner::start().unwrap();
    let source = HeldExits::new(spawner.handle(), ExitRelease::Released);
    let config = IsolatedPoolConfig {
        tasks_per_child: TaskLimit::After(NonZeroU64::MIN),
        ..isolated(&script, SHORT_KILL_WAIT)
    };
    let (pool, board) =
        start_isolated_from(&spawner, &source, 2, config, LiveDispatches::default());
    let _ = serving(&board, 0).await;
    let _ = serving(&board, 1).await;
    source.refuse_next_spawn(ShortageErrno::Emfile);

    let answer = answer_within(super::scripted::queued(
        pool.submit(
            &first,
            input(),
            IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    crate::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            IsolatedDeadline::NoDeadline,
        ),
    ))
    .await;
    // The down slot boots again after its wait, so the view is taken in the
    // poll that sees it down.
    let mut seen = Vec::new();
    until(
        "the replacing slot is down",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || {
            let down = board.down_slots();
            let other_serves = down.first().is_some_and(|(slot, _)| {
                matches!(board.phase(1 - *slot), SlotPhase::Serving { .. })
            });
            match (down.len(), other_serves) {
                (1, true) => {
                    seen = down;
                    true
                }
                _ => false,
            }
        },
    )
    .await;

    assert_eq!(answer, reported(1));
    assert_eq!(
        seen[0].1.cause,
        BootFailureCause::ResourceShortage(ShortageErrno::Emfile)
    );
    assert_eq!(board.health(), PoolHealth::Serving);
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

// ---------------------------------------------------------------------------
// Shared children
// ---------------------------------------------------------------------------

/// A shared pool of one slot whose child exits are held from the start.
struct HeldSharedPool {
    spawner: Spawner,
    source: Arc<HeldExits>,
    pool: SharedPool,
    board: Arc<PoolBoard>,
}

impl HeldSharedPool {
    /// A pool whose tests release the held exits: it never reaches its seat
    /// lease bound.
    fn start(
        config: SharedPoolConfig,
        class: ExecutionMode,
        release: ExitRelease,
        live: LiveDispatches,
    ) -> Self {
        Self::start_with_lease(config, class, release, live, LONG_LEASE)
    }

    fn start_with_lease(
        config: SharedPoolConfig,
        class: ExecutionMode,
        release: ExitRelease,
        live: LiveDispatches,
        lease: Duration,
    ) -> Self {
        let spawner = Spawner::start().unwrap();
        let source = HeldExits::new(spawner.handle(), release);
        let board = match class {
            ExecutionMode::SharedThread => PoolBoard::new(layout(0, 0, 1)),
            ExecutionMode::SharedAsync | ExecutionMode::Isolated => PoolBoard::new(layout(0, 1, 0)),
        };
        let board = Arc::new(board.with_seat_lease_bound(SeatLeaseBound::for_tests(lease)));
        let pool = start_shared_from(&spawner, &source, &board, config, live);
        Self {
            spawner,
            source,
            pool,
            board,
        }
    }

    async fn stop(self) {
        self.source.release();
        let _ = self.pool.stop(Duration::from_secs(5)).await;
        let _ = self.spawner.stop(SPAWNER_STOP_WAIT);
    }
}

/// A thread child closed at a deadline is killed when no run has time left;
/// its exit is not seen, so its stuck run has no end, and the board keeps the
/// child with it. Once the exit is seen, the run is the stuck occupant of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_run_of_a_killed_thread_child_ends_only_once_the_exit_is_seen() {
    let late = task(1, ExecutionMode::SharedThread);
    let init = shared_thread_init(1);
    let script = format!(
        "{}{}{}exec sleep 60",
        boot(&init),
        read_frame(),
        send(&[ChildFrame::DeadlineFired(run_ref(&late, 1))]),
    );
    let held = HeldSharedPool::start(
        shared(&script, init),
        ExecutionMode::SharedThread,
        ExitRelease::Held,
        LiveDispatches::default(),
    );
    let child = serving(&held.board, 0).await;
    let mut answer = submit_shared(&held.pool, &late, thread_work(SHORT_DEADLINE_MICROS));

    let killed = killed_child(&held.board, ExecutionMode::SharedThread).await;
    assert_eq!(
        killed,
        KilledChild {
            pid: child,
            runs: 1,
            stuck: 1,
        }
    );
    still_waiting(&mut answer);
    held.source.release();
    let end = answer_within(answer).await;

    assert_eq!(seat_end_of(&end, &late), SeatEndCode::StuckChildKilled);
    assert_eq!(
        exit_of(&end, &late).0.trigger,
        ChildExitTrigger::DrainingKill {
            exit_facts: SIGKILLED,
        }
    );
    no_killed_child(&held.board, ExecutionMode::SharedThread).await;
    held.stop().await;
}

/// A blocked event loop makes the worker kill a shared child, and neither its
/// exit nor the end of its socket is ever seen. At the end of the kill wait
/// the child leaves its slot, and the next child serves the next run. The run
/// of the lost child ends at the seat lease bound, by the cause of the kill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_shared_child_that_keeps_its_socket_open_leaves_its_slot_after_the_kill_wait() {
    let dir = TestDir::new();
    let (blocked, next) = (
        task(1, ExecutionMode::SharedAsync),
        task(2, ExecutionMode::SharedAsync),
    );
    let init = shared_async_init(1);
    let answers = act_on_runs(
        &[
            (
                &blocked,
                format!(
                    "{}{}exec sleep 60",
                    keep_socket_open(&dir),
                    send(&[loop_blocked(LoopCulprit::Run(run_ref(&blocked, 1)))]),
                ),
            ),
            (&next, send(&[shared_result(run_ref(&next, 2), 2)])),
        ],
        1,
    );
    let held = HeldSharedPool::start_with_lease(
        shared(&format!("{}{answers}", boot(&init)), init),
        ExecutionMode::SharedAsync,
        ExitRelease::Held,
        LiveDispatches::default(),
        SHORT_LEASE,
    );
    let child = serving(&held.board, 0).await;
    let answer = submit_shared(&held.pool, &blocked, async_work(60_000_000, 1_000_000));

    let killed = killed_child(&held.board, ExecutionMode::SharedAsync).await;
    assert_eq!(
        killed,
        KilledChild {
            pid: child,
            runs: 1,
            stuck: 0,
        }
    );
    let next_answer = submit_shared(&held.pool, &next, async_work(60_000_000, 1_000_000));
    assert_eq!(answer_within(next_answer).await, reported(2));
    let end = answer_within(answer).await;
    assert_eq!(
        exit_of(&end, &blocked).0.trigger,
        ChildExitTrigger::BlockedEventLoop {
            culprit: BlockedLoopCulprit::Named(blocked.task_id),
            exit_facts: NOT_SEEN,
        }
    );
    assert_eq!(
        seat_end_of(&end, &blocked),
        SeatEndCode::BlockedSharedEventLoop
    );
    std::fs::write(dir.file("free"), b"").unwrap();
    held.stop().await;
}

/// A run that reported its return, on a child lost with no exit seen, keeps
/// its return until the exit is seen: the work it left may still run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_returned_run_of_a_lost_shared_child_keeps_its_return_until_the_exit_is_seen() {
    let returned = task(1, ExecutionMode::SharedAsync);
    let init = shared_async_init(1);
    let script = format!(
        "{}{}{}exit 0",
        boot(&init),
        read_frame(),
        send(&[leftover_cancel(run_ref(&returned, 1), 4)]),
    );
    let held = HeldSharedPool::start(
        shared(&script, init),
        ExecutionMode::SharedAsync,
        ExitRelease::Held,
        LiveDispatches::default(),
    );
    let mut answer = submit_shared(&held.pool, &returned, async_work(60_000_000, 1_000_000));

    let _killed = killed_child(&held.board, ExecutionMode::SharedAsync).await;
    still_waiting(&mut answer);
    held.source.release();

    assert_eq!(answer_within(answer).await, reported(4));
    held.stop().await;
}

/// Every run of a shared child is held for the runner beats while it runs,
/// and released at its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_run_of_a_shared_child_is_held_while_it_runs() {
    for (init, class, work) in [
        (
            shared_async_init(2),
            ExecutionMode::SharedAsync,
            async_work(60_000_000, 1_000_000),
        ),
        (
            shared_thread_init(2),
            ExecutionMode::SharedThread,
            thread_work(60_000_000),
        ),
    ] {
        let dir = TestDir::new();
        let go = dir.file("go");
        let first = task(1, class);
        let second = task(2, class);
        let script = format!(
            "{}{}{}n=0; while [ ! -f {go} ] && [ $n -lt 600 ]; do sleep 0.05; n=$((n + 1)); done; {}{}exit 3",
            boot(&init),
            read_frame(),
            read_frame(),
            send(&[
                shared_result(run_ref(&first, 1), 1),
                shared_result(run_ref(&second, 2), 2),
            ]),
            read_frame(),
        );
        let live = LiveDispatches::default();
        let held = HeldSharedPool::start(
            shared(&script, init),
            class,
            ExitRelease::Released,
            live.clone(),
        );
        let _ = serving(&held.board, 0).await;
        let first_answer = submit_shared(&held.pool, &first, work.clone());
        let second_answer = submit_shared(&held.pool, &second, work);

        until(
            "both runs are held",
            STATE_WAIT,
            &[Shown::Board(&held.board)],
            || live.held_task_ids() == vec![first.task_id, second.task_id],
        )
        .await;
        std::fs::write(&go, b"").unwrap();
        let answers = (
            answer_within(first_answer).await,
            answer_within(second_answer).await,
        );

        assert_eq!(answers, (reported(1), reported(2)), "{class}");
        until(
            "both runs are released",
            STATE_WAIT,
            &[Shown::Board(&held.board)],
            || live.held_task_ids().is_empty(),
        )
        .await;
        held.stop().await;
    }
}
