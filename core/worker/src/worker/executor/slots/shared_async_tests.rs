//! A shared async pool driven by scripted children that
//! report the stop of each run with frames.
//!
//! Python's child cancels a run at its deadline and reports each step; the
//! scripts here send those reports, so each test checks what the parent
//! does with them.

use super::scripted::seat_end_of;
use perennial_core_model::catalog::SeatEndCode;
use std::collections::HashMap;
use std::io::{self, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::oneshot::error::TryRecvError;
use uuid::Uuid;

use super::scripted::{
    act_on_runs, act_on_runs_then, answer_of, boot, ended, keep_socket_open, layout,
    leftover_cancel, leftover_stuck, loop_blocked, ok_envelope, process_ended, read_frame,
    reported, run_ref, run_stuck, send, send_later, serving, serving_pid, shared_async_init,
    shared_config, shared_result, shared_result_with_rss, shared_timed_out, shell, start_shared,
    started_at, submit_shared, task, ticket, tickets, until, Shown, SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::seat_runs::{
    backstop_step, place_on_shared_child, shared_recycle, Backstop, BackstopStep, CloseCulprit,
    LossSight, OpenChildLoad, Placement, Recycle, RunStopReport, RunWork, SeatRun,
};
use super::*;
use crate::worker::executor::protocol::{
    ChildFrame, ChildKind, LoopCulprit, ProcessId, RefusalReason, RunEnd, SeatEnd,
    SharedResultFrame, SharedWork, StoredOptionsRefusal, CORE_STOPPED_EXIT_CODE,
};
use crate::worker::executor::supervisor::{
    ChildExit, ChildLost, LossCause, PartialFrame, ReapedExit, Spawner,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::reported_work::{RssMb, RssReading};
use perennial_core_model::model_test_support::test_dir::TestDir;

/// A long deadline: no backstop of such a run comes due in a test.
const LONG_MICROS: u64 = 60_000_000;
/// The shortest timeout and grace the tests give a run that times out.
const SHORT_MICROS: u64 = 1_000_000;
const GRACE_MICROS: u64 = 100_000;

fn long_work() -> SharedWork {
    super::scripted::async_work(LONG_MICROS, 1_000_000_000)
}

fn short_work() -> SharedWork {
    super::scripted::async_work(SHORT_MICROS, GRACE_MICROS)
}

fn shared_task(number: u128) -> ClaimedTask {
    task(number, ExecutionMode::SharedAsync)
}

/// A shared async pool of `children` children with `seats` seats each.
fn async_pool(
    spawner: &Spawner,
    children: usize,
    config: SharedPoolConfig,
) -> (SharedPool, Arc<PoolBoard>) {
    let board = Arc::new(PoolBoard::new(layout(0, children, 0)));
    let pool = start_shared(spawner, &board, config);
    (pool, board)
}

/// The children of a test: each takes a boot number, boots, and acts on
/// `runs` run frames.
fn children(dir: &TestDir, seats: u64, actions: &[(&ClaimedTask, String)], runs: usize) -> String {
    format!(
        "{}{}{}",
        ticket(dir),
        boot(&shared_async_init(seats)),
        act_on_runs(actions, runs)
    )
}

/// Log `<boot number> <task id>`, then do `action`.
fn logged(dir: &TestDir, task: &ClaimedTask, action: &str) -> String {
    format!(
        r#"echo "$n {}" >> "{}"; {action}"#,
        task.task_id,
        dir.file("runs")
    )
}

/// The boot number of the child that ran each task of the log.
fn child_by_task(dir: &TestDir) -> HashMap<Uuid, String> {
    dir.lines("runs")
        .iter()
        .map(|line| {
            let (child, task_id) = line.split_once(' ').unwrap();
            (Uuid::parse_str(task_id).unwrap(), child.to_owned())
        })
        .collect()
}

/// The open child that slot 0 of `board` serves.
fn served_by(board: &PoolBoard) -> Option<ProcessId> {
    match board.phase(0) {
        SlotPhase::Serving { pid, runs: _ } => Some(pid),
        SlotPhase::NoChildNeeded
        | SlotPhase::Booting
        | SlotPhase::Closing { .. }
        | SlotPhase::Retiring
        | SlotPhase::Down(_) => None,
    }
}

async fn stop_shared(pool: SharedPool, spawner: Spawner) {
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

fn crash_reason(end: AttemptEnd) -> String {
    match end {
        AttemptEnd::LostWithChild(share) => share.exit().loss.as_str().to_owned(),
        other => panic!("expected the crash path, got {other:?}"),
    }
}

/// The timeout of a run at a kill of its child: no start reached the worker.
fn timed_out(retry: RetryPlacement, cancel: TimeoutCancel) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: super::scripted::timeout_micros(SHORT_MICROS),
        retry,
        cancel,
        seen: crate::worker::executor::slots::TimeoutSeen::AtKill,
    }
}

/// The timeout of a run that its child ended at the deadline, with the
/// start of the scripted `shared_result` frame.
fn timed_out_in_child(retry: RetryPlacement, cancel: TimeoutCancel) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: super::scripted::timeout_micros(SHORT_MICROS),
        retry,
        cancel,
        seen: crate::worker::executor::slots::TimeoutSeen::ReportedByChild {
            start: perennial_core_model::events::AttemptStart::Reported {
                started_at: super::scripted::started_at(),
            },
        },
    }
}

fn not_answered(receiver: &mut tokio::sync::oneshot::Receiver<AttemptEnd>) -> bool {
    matches!(receiver.try_recv(), Err(TryRecvError::Empty))
}

// ---------------------------------------------------------------------------
// Pure rules
// ---------------------------------------------------------------------------

/// Python `TestPlacement::test_the_child_with_the_fewest_tasks_takes_the_next`,
/// `::test_the_lowest_index_wins_among_equals`, `::test_a_full_child_takes_no_task`,
/// `::test_no_free_seat`.
#[test]
fn placement_picks_the_fewest_runs_skips_a_full_child_and_the_lowest_slot_wins() {
    let load = |slot, runs, seats| OpenChildLoad {
        slot,
        runs,
        seats: NonZeroUsize::new(seats).unwrap(),
    };
    assert_eq!(
        place_on_shared_child(&[load(2, 3, 5), load(3, 1, 5), load(4, 2, 5)]),
        Placement::OnSlot(3)
    );
    assert_eq!(
        place_on_shared_child(&[load(5, 1, 2), load(4, 1, 2)]),
        Placement::OnSlot(4)
    );
    assert_eq!(
        place_on_shared_child(&[load(0, 2, 2), load(1, 3, 4)]),
        Placement::OnSlot(1)
    );
    assert_eq!(
        place_on_shared_child(&[load(0, 1, 1)]),
        Placement::NoSeatFree
    );
    assert_eq!(place_on_shared_child(&[]), Placement::NoSeatFree);
}

/// Python `TestRecycleReason::test_no_limit_never_closes`.
#[test]
fn a_shared_child_with_no_limit_never_closes() {
    assert_eq!(
        shared_recycle(
            TaskLimit::Off,
            MemoryLimit::Off,
            1_000_000_000,
            RssReading::Mb(RssMb::new(1_000_000.0).unwrap()),
        ),
        Recycle::ServeOn
    );
}

// ---------------------------------------------------------------------------
// Seats and placement with real children
// ---------------------------------------------------------------------------

/// Python `TestSeats::test_one_child_runs_its_seats_at_once`: the child
/// reads four run frames before it answers any.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_child_runs_its_seats_at_once() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=4).map(shared_task).collect();
    let all_results: Vec<ChildFrame> = tasks
        .iter()
        .zip(1_u32..)
        .map(|(task, value)| shared_result(run_ref(task, u64::from(value)), value))
        .collect();
    let mut actions: Vec<(&ClaimedTask, String)> = tasks[..3]
        .iter()
        .map(|task| (task, ":".to_owned()))
        .collect();
    actions.push((&tasks[3], send(&all_results)));
    let script = children(&dir, 4, &actions, 4);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(4)),
    );

    let receivers: Vec<_> = tasks
        .iter()
        .map(|task| submit_shared(&pool, task, long_work()))
        .collect();

    for (receiver, value) in receivers.into_iter().zip(1_u32..) {
        assert_eq!(answer_of(receiver).await, reported(value));
    }
    assert_eq!(tickets(&dir), 1);
    stop_shared(pool, spawner).await;
}

/// A shared result frame with the end `stopped_at_drain` ends the run as the
/// release of its begun attempt; the other run of the child ends as usual.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_run_that_stopped_at_a_drain_is_the_release_of_its_attempt() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=2).map(shared_task).collect();
    let stopped = ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(&tasks[0], 1),
        end: SeatEnd::Finished(RunEnd::StoppedAtDrain),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: super::scripted::started_at(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    });
    let actions = vec![
        (&tasks[0], ":".to_owned()),
        (
            &tasks[1],
            send(&[stopped, shared_result(run_ref(&tasks[1], 2), 2)]),
        ),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );

    let receivers: Vec<_> = tasks
        .iter()
        .map(|task| submit_shared(&pool, task, long_work()))
        .collect();
    let mut answers = Vec::new();
    for receiver in receivers {
        answers.push(answer_of(receiver).await);
    }

    assert_eq!(
        answers[0],
        AttemptEnd::ReleasedAtDrain {
            start: perennial_core_model::events::AttemptStart::Reported {
                started_at: super::scripted::started_at(),
            },
        }
    );
    assert_eq!(answers[1], reported(2));
    stop_shared(pool, spawner).await;
}

/// The child of slot 0 dies while it holds no run, and a process that it
/// started keeps its socket open. The worker reads on from that socket for
/// 5 s, and the child still has the fewest runs of the pool. The next run goes
/// to the other child at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_child_whose_socket_stays_open_holds_no_run_back() {
    let dir = TestDir::new();
    let next = shared_task(1);
    let script = format!(
        "{}{}{}",
        keep_socket_open(&dir),
        boot(&shared_async_init(1)),
        act_on_runs(&[(&next, send(&[shared_result(run_ref(&next, 1), 1)]))], 1),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        2,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let dead = serving(&board, 0).await.as_pid_t();
    let _other = serving(&board, 1).await;
    // SAFETY: a signal to a process that this test started.
    let killed = unsafe { libc::kill(dead, libc::SIGKILL) };
    assert_eq!(killed, 0, "SIGKILL to {dead}");
    ended(dead).await;

    let sent_at = Instant::now();
    let answer = answer_of(submit_shared(&pool, &next, long_work())).await;

    assert_eq!(answer, reported(1));
    assert!(
        sent_at.elapsed() < Duration::from_secs(4),
        "the run waited for the dead child: {:?}",
        sent_at.elapsed()
    );
    std::fs::write(dir.file("free"), b"").unwrap();
    stop_shared(pool, spawner).await;
}

/// Python `TestSeats::test_a_free_seat_takes_the_next_task_at_once`: the
/// third task reaches the child as soon as the first run ends, while the
/// second still runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_free_seat_takes_the_next_task_at_once() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=3).map(shared_task).collect();
    let run = |index: usize| run_ref(&tasks[index], u64::try_from(index + 1).unwrap());
    let actions = vec![
        (&tasks[0], ":".to_owned()),
        (
            &tasks[1],
            format!("sleep 0.3; {}", send(&[shared_result(run(0), 1)])),
        ),
        (
            &tasks[2],
            send(&[shared_result(run(2), 3), shared_result(run(1), 2)]),
        ),
    ];
    let script = children(&dir, 2, &actions, 3);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );

    let receivers: Vec<_> = tasks
        .iter()
        .map(|task| submit_shared(&pool, task, long_work()))
        .collect();

    for (receiver, value) in receivers.into_iter().zip(1_u32..) {
        assert_eq!(answer_of(receiver).await, reported(value));
    }
    assert_eq!(tickets(&dir), 1);
    stop_shared(pool, spawner).await;
}

/// Python `TestSeats::test_a_task_goes_to_the_child_with_the_fewest_tasks`:
/// four tasks on two open children of three seats go two to each, in turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tasks_spread_over_the_open_children_by_their_runs() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=4).map(shared_task).collect();
    let actions: Vec<(&ClaimedTask, String)> = tasks
        .iter()
        .zip(1_u32..)
        .map(|(task, value)| {
            let answer = format!(
                "sleep 0.3; {}",
                send(&[shared_result(run_ref(task, u64::from(value)), value)])
            );
            (task, logged(&dir, task, &answer))
        })
        .collect();
    let script = children(&dir, 3, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        2,
        shared_config(shell(&script), shared_async_init(3)),
    );
    let _ = serving(&board, 0).await;
    let _ = serving(&board, 1).await;

    let receivers: Vec<_> = tasks
        .iter()
        .map(|task| submit_shared(&pool, task, long_work()))
        .collect();

    for (receiver, value) in receivers.into_iter().zip(1_u32..) {
        assert_eq!(answer_of(receiver).await, reported(value));
    }
    let by_task = child_by_task(&dir);
    let child_of = |index: usize| by_task[&tasks[index].task_id].clone();
    assert_eq!(child_of(0), child_of(2));
    assert_eq!(child_of(1), child_of(3));
    assert_ne!(child_of(0), child_of(1));
    stop_shared(pool, spawner).await;
}

// ---------------------------------------------------------------------------
// Recycle
// ---------------------------------------------------------------------------

/// Python `TestRecycle::test_a_child_closes_after_its_tasks_per_seat`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_closes_after_its_tasks_per_child() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=4).map(shared_task).collect();
    let actions: Vec<(&ClaimedTask, String)> = tasks
        .iter()
        .zip(1_u32..)
        .map(|(task, value)| {
            let answer = send(&[shared_result(run_ref(task, u64::from(value)), value)]);
            (task, logged(&dir, task, &answer))
        })
        .collect();
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let config = SharedPoolConfig {
        tasks_per_child: TaskLimit::After(NonZeroU64::new(2).unwrap()),
        ..shared_config(shell(&script), shared_async_init(2))
    };
    let (pool, board) = async_pool(&spawner, 1, config);
    let first_child = serving(&board, 0).await;

    for (task, value) in tasks.iter().zip(1_u32..) {
        assert_eq!(
            answer_of(submit_shared(&pool, task, long_work())).await,
            reported(value)
        );
    }

    let by_task = child_by_task(&dir);
    let child_of = |index: usize| by_task[&tasks[index].task_id].clone();
    assert_eq!(child_of(0), child_of(1));
    assert_eq!(child_of(2), child_of(3));
    assert_ne!(child_of(0), child_of(2));
    ended(first_child.as_pid_t()).await;
    stop_shared(pool, spawner).await;
}

/// Python `TestRecycle::test_a_closing_child_finishes_its_tasks_before_it_retires`,
/// with the replacement that boots while the closing child finishes: a
/// child that reaches its task limit takes no new task, goes on with its
/// last run beside a replacement that the slot boots at once, and retires
/// after that run; the claim counts that run beside the seats of the
/// replacement. The waiting task runs on the replacement before the closing
/// child's last run ends, and no third child boots.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closing_child_finishes_its_runs_beside_its_replacement_before_it_retires() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=4).map(shared_task).collect();
    let result = |index: usize| {
        let value = u32::try_from(index + 1).unwrap();
        shared_result(run_ref(&tasks[index], u64::from(value)), value)
    };
    let release_first = dir.path().join("release_task_0");
    let actions = vec![
        (
            &tasks[0],
            logged(
                &dir,
                &tasks[0],
                &format!(
                    r#"( while [ ! -e "{}" ]; do sleep 0.02; done; {} ) & "#,
                    release_first.display(),
                    send(&[result(0)])
                ),
            ),
        ),
        (&tasks[1], logged(&dir, &tasks[1], &send(&[result(1)]))),
        (&tasks[2], logged(&dir, &tasks[2], &send(&[result(2)]))),
        (&tasks[3], logged(&dir, &tasks[3], &send(&[result(3)]))),
    ];
    let script = children(&dir, 2, &actions, 3);
    let spawner = Spawner::start().unwrap();
    let config = SharedPoolConfig {
        tasks_per_child: TaskLimit::After(NonZeroU64::new(2).unwrap()),
        ..shared_config(shell(&script), shared_async_init(2))
    };
    let (pool, board) = async_pool(&spawner, 1, config);
    let first_child = serving(&board, 0).await;

    let mut receivers: Vec<_> = tasks
        .iter()
        .map(|task| submit_shared(&pool, task, long_work()))
        .collect();
    until(
        "the closing child drains beside its replacement",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || {
            board.draining_child(0)
                == DrainingChild::Closing {
                    pid: first_child,
                    runs: 1,
                }
        },
    )
    .await;

    assert_eq!(shared_capacity(&pool.service()), 3);
    let last = receivers.pop().expect("four receivers");
    assert_eq!(answer_of(last).await, reported(4));
    assert!(not_answered(&mut receivers[0]));
    std::fs::write(&release_first, b"").expect("release task 0");
    for (receiver, value) in receivers.into_iter().zip(1_u32..) {
        assert_eq!(answer_of(receiver).await, reported(value));
    }
    ended(first_child.as_pid_t()).await;
    let by_task = child_by_task(&dir);
    let child_of = |index: usize| by_task[&tasks[index].task_id].clone();
    assert_eq!(child_of(0), child_of(1));
    assert_eq!(child_of(0), child_of(2));
    assert_ne!(child_of(0), child_of(3));
    assert_eq!(tickets(&dir), 2);
    stop_shared(pool, spawner).await;
}

/// A shared child reached its task limit and goes on with its last run beside
/// its replacement when the pool stops. That run is told that its worker
/// drains, as a run of an open child is: its body ends and gives the run back,
/// long before the drain deadline of the stop. The child of the test answers
/// its run only after that notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_of_a_closing_child_hears_the_stop_of_its_worker() {
    let dir = TestDir::new();
    let (last, limit) = (shared_task(1), shared_task(2));
    let given_back = ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(&last, 1),
        end: SeatEnd::Finished(RunEnd::StoppedAtDrain),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    });
    let after_the_notice = format!(
        "{}case $meta in *worker_draining*) {};; *) exit 3;; esac; {}exit 3",
        read_frame(),
        send(&[given_back]),
        read_frame(),
    );
    let runs = [
        (&last, ":".to_owned()),
        (&limit, send(&[shared_result(run_ref(&limit, 2), 2)])),
    ];
    let script = format!(
        "{}{}{}",
        ticket(&dir),
        boot(&shared_async_init(2)),
        act_on_runs_then(&runs, 2, &after_the_notice),
    );
    let spawner = Spawner::start().unwrap();
    let config = SharedPoolConfig {
        tasks_per_child: TaskLimit::After(NonZeroU64::MIN),
        ..shared_config(shell(&script), shared_async_init(2))
    };
    let (pool, board) = async_pool(&spawner, 1, config);
    let closing = serving(&board, 0).await;
    let last_answer = submit_shared(&pool, &last, long_work());
    let limit_answer = submit_shared(&pool, &limit, long_work());
    assert_eq!(answer_of(limit_answer).await, reported(2));
    until(
        "the closing child drains beside its replacement",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || {
            board.draining_child(0)
                == DrainingChild::Closing {
                    pid: closing,
                    runs: 1,
                }
        },
    )
    .await;

    let report = pool.stop(Duration::from_secs(10)).await;

    assert_eq!(
        answer_of(last_answer).await,
        AttemptEnd::ReleasedAtDrain {
            start: perennial_core_model::events::AttemptStart::Reported {
                started_at: started_at(),
            },
        }
    );
    assert_eq!(report, PoolStopReport::Drained);
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A shared result frame that says the child ends itself (its core
/// stopped) answers its run and closes the child to new runs: the second
/// task, queued at once, runs on a new child. The first child waits 0.5 s
/// after the frame, notes its end in a file and exits with the core-stopped
/// code. A run frame sent to it in that time is never read, and its task
/// would take the crash path; a kill in that time would leave no note.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_that_ends_itself_gets_no_next_run() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let second = shared_task(2);
    let init = shared_async_init(1);
    let ending = ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(&first, 1),
        end: SeatEnd::Finished(RunEnd::Result(ok_envelope(1))),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::EndsItself,
    });
    let second_result = send(&[shared_result(run_ref(&second, 2), 2)]);
    let script = format!(
        r#"{}case $n in 1) {}{}{}sleep 0.5; echo ended >> "{}"; exit {CORE_STOPPED_EXIT_CODE};; *) {}{};; esac"#,
        ticket(&dir),
        boot(&init),
        read_frame(),
        send(&[ending]),
        dir.file("first-child"),
        boot(&init),
        act_on_runs(&[(&second, second_result)], 1),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(&spawner, 1, shared_config(shell(&script), init));

    let first_answer = submit_shared(&pool, &first, long_work());
    let second_answer = submit_shared(&pool, &second, long_work());

    assert_eq!(answer_of(first_answer).await, reported(1));
    assert_eq!(answer_of(second_answer).await, reported(2));
    assert_eq!(dir.lines("first-child"), vec!["ended".to_owned()]);
    assert_eq!(tickets(&dir), 2);
    stop_shared(pool, spawner).await;
}

/// A child that says it ends itself while a neighbour still runs on it
/// follows the slot rule of a closed child: the slot boots a replacement
/// that serves the next task, the ending child drains beside it with its
/// neighbour, and after the neighbour ends the worker waits for the exit
/// of the ending child without sending it a stop frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_ends_itself_drains_beside_a_replacement() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let neighbour = shared_task(2);
    let next = shared_task(3);
    let init = shared_async_init(2);
    let ending = ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(&first, 1),
        end: SeatEnd::Finished(RunEnd::Result(ok_envelope(1))),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::EndsItself,
    });
    let first_ending = send(&[ending]);
    let neighbour_result = send(&[shared_result(run_ref(&neighbour, 2), 2)]);
    let next_result = send(&[shared_result(run_ref(&next, 3), 3)]);
    let script = format!(
        r#"{}case $n in 1) {}{}{}{}sleep 2; {}sleep 0.2; exit {CORE_STOPPED_EXIT_CODE};; *) {}{};; esac"#,
        ticket(&dir),
        boot(&init),
        read_frame(),
        first_ending,
        read_frame(),
        neighbour_result,
        boot(&init),
        act_on_runs(&[(&next, next_result)], 1),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(&spawner, 1, shared_config(shell(&script), init));
    let first_child = serving(&board, 0).await;
    let first_answer = submit_shared(&pool, &first, long_work());
    let mut neighbour_answer = submit_shared(&pool, &neighbour, long_work());
    let next_answer = submit_shared(&pool, &next, long_work());

    assert_eq!(answer_of(first_answer).await, reported(1));
    until(
        "the ending child drains beside its replacement",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || {
            board.draining_child(0)
                == DrainingChild::Closing {
                    pid: first_child,
                    runs: 1,
                }
                && matches!(board.phase(0), SlotPhase::Serving { .. })
        },
    )
    .await;
    let replacement = serving_pid(&board, 0).expect("the replacement serves");
    assert_ne!(replacement, first_child);
    assert_eq!(answer_of(next_answer).await, reported(3));
    assert!(not_answered(&mut neighbour_answer));
    assert_eq!(answer_of(neighbour_answer).await, reported(2));
    until(
        "the ending child drains out",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || board.draining_children(0).is_empty(),
    )
    .await;
    assert_eq!(served_by(&board), Some(replacement));
    stop_shared(pool, spawner).await;
}

/// Python `TestRecycle::test_a_child_above_its_memory_limit_is_replaced`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_above_its_memory_limit_is_replaced() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=2).map(shared_task).collect();
    let rss = RssReading::Mb(RssMb::new(5.0).unwrap());
    let actions: Vec<(&ClaimedTask, String)> = tasks
        .iter()
        .zip(1_u32..)
        .map(|(task, value)| {
            let answer = send(&[shared_result_with_rss(
                run_ref(task, u64::from(value)),
                value,
                rss,
            )]);
            (task, logged(&dir, task, &answer))
        })
        .collect();
    let script = children(&dir, 2, &actions, 1);
    let spawner = Spawner::start().unwrap();
    let config = SharedPoolConfig {
        memory_per_child: MemoryLimit::AtBytes(NonZeroU64::new(1_048_576).unwrap()),
        ..shared_config(shell(&script), shared_async_init(2))
    };
    let (pool, _board) = async_pool(&spawner, 1, config);

    for (task, value) in tasks.iter().zip(1_u32..) {
        assert_eq!(
            answer_of(submit_shared(&pool, task, long_work())).await,
            reported(value)
        );
    }

    let by_task = child_by_task(&dir);
    assert_ne!(by_task[&tasks[0].task_id], by_task[&tasks[1].task_id]);
    stop_shared(pool, spawner).await;
}

/// The ready frame gives the first RSS reading of the slot; the RSS of
/// each result frame of the same child replaces it, an unreadable one too,
/// before the run is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rss_of_each_result_frame_is_the_last_reading_of_its_slot() {
    let dir = TestDir::new();
    let tasks: Vec<ClaimedTask> = (1..=2).map(shared_task).collect();
    let readings = [
        RssReading::Mb(RssMb::new(30.0).unwrap()),
        RssReading::Unreadable,
    ];
    let actions: Vec<(&ClaimedTask, String)> = tasks
        .iter()
        .zip(1_u32..)
        .zip(readings)
        .map(|((task, value), rss)| {
            let answer = send(&[shared_result_with_rss(
                run_ref(task, u64::from(value)),
                value,
                rss,
            )]);
            (task, answer)
        })
        .collect();
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );
    let child = serving(&board, 0).await;
    let slot_reading = |rss: RssReading| {
        vec![ChildRss {
            slot: 0,
            class: ExecutionMode::SharedAsync,
            pid: child,
            rss,
        }]
    };
    assert_eq!(board.child_rss(), slot_reading(RssReading::Unreadable));

    for ((task, value), rss) in tasks.iter().zip(1_u32..).zip(readings) {
        assert_eq!(
            answer_of(submit_shared(&pool, task, long_work())).await,
            reported(value)
        );
        assert_eq!(board.child_rss(), slot_reading(rss));
    }
    stop_shared(pool, spawner).await;
}

// ---------------------------------------------------------------------------
// Deadlines and backstops
// ---------------------------------------------------------------------------

/// Python `TestDeadline::test_the_child_cancels_a_task_at_its_deadline` and
/// `::test_a_value_after_the_deadline_is_the_timeout` (the parent half):
/// a run the child ended at its deadline times out in its class; its
/// neighbour ends with its result, and the child serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_timed_out_in_its_child_ends_at_its_timeout_beside_a_neighbour() {
    let dir = TestDir::new();
    let late = shared_task(1);
    let neighbour = shared_task(2);
    let late_run = run_ref(&late, 1);
    let actions = vec![
        (
            &late,
            send(&[
                ChildFrame::DeadlineFired(late_run),
                shared_timed_out(late_run),
            ]),
        ),
        (
            &neighbour,
            send(&[shared_result(run_ref(&neighbour, 2), 2)]),
        ),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );

    let late_answer = submit_shared(&pool, &late, short_work());
    let neighbour_answer = submit_shared(&pool, &neighbour, long_work());

    assert_eq!(
        answer_of(late_answer).await,
        timed_out_in_child(
            RetryPlacement::SameClass,
            TimeoutCancel::Ended(CancelEnd::ReturnedAfterSignal)
        )
    );
    assert_eq!(answer_of(neighbour_answer).await, reported(2));
    assert_eq!(tickets(&dir), 1);
    stop_shared(pool, spawner).await;
}

/// The JSON log line of the timeout names the task run in `task_run_id`.
#[tokio::test]
async fn the_timeout_json_log_line_carries_the_task_run_id() {
    #[derive(Clone, Default)]
    struct JsonLogBuffer(Arc<Mutex<Vec<u8>>>);

    impl Write for JsonLogBuffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .expect("the buffer lock")
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let dir = TestDir::new();
    let late = shared_task(1);
    let late_run = run_ref(&late, 1);
    let actions = vec![(
        &late,
        send(&[
            ChildFrame::DeadlineFired(late_run),
            shared_timed_out(late_run),
        ]),
    )];
    let script = children(&dir, 1, &actions, 1);
    let spawner = Spawner::start().unwrap();
    let buffer = JsonLogBuffer::default();
    let subscriber = perennial_core_telemetry::telemetry::logs::LogSubscriber::new(
        perennial_core_telemetry::telemetry::logs::LogFormat::Json,
        tracing::Level::INFO,
        buffer.clone(),
    );
    let guard = tracing::subscriber::set_default(subscriber);
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let answer = answer_of(submit_shared(&pool, &late, short_work())).await;
    stop_shared(pool, spawner).await;
    drop(guard);

    assert_eq!(
        answer,
        timed_out_in_child(
            RetryPlacement::SameClass,
            TimeoutCancel::Ended(CancelEnd::ReturnedAfterSignal)
        )
    );
    let text = String::from_utf8(buffer.0.lock().expect("the buffer lock").clone())
        .expect("the log lines are UTF-8");
    let line = text
        .lines()
        .map(|text| serde_json::from_str::<serde_json::Value>(text).expect("a JSON log line"))
        .find(|value| value["message"] == "a task reached its timeout_micros")
        .expect("the timeout log line");
    assert_eq!(
        line["task_run_id"],
        perennial_core_model::core::id_texts::TaskRunIdText(late.task_id)
            .to_text()
            .expect("a task run id has a text form")
    );
    assert_eq!(line["attempt"], 1);
}

/// Python `TestDeadline::test_a_refusal_has_no_deadline_in_the_child` (the
/// parent half): a refusal on a seat ends with what the child reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_on_a_shared_seat_ends_with_its_result() {
    let dir = TestDir::new();
    let refused = shared_task(1);
    let actions = vec![(&refused, send(&[shared_result(run_ref(&refused, 1), 1)]))];
    let script = children(&dir, 1, &actions, 1);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let refusal = SharedWork::Refusal(StoredOptionsRefusal::TimeoutValueInvalid(
        RefusalReason::cut("y"),
    ));

    let answer = answer_of(submit_shared(&pool, &refused, refusal)).await;

    assert_eq!(answer, reported(1));
    stop_shared(pool, spawner).await;
}

/// Python `TestDeadline::test_the_backstop_kills_a_frozen_child` and
/// `TestBlockedLoop::test_a_block_that_holds_the_gil_names_no_culprit`: a
/// child that reports nothing is killed by the backstop of the run past
/// its deadline; that run is stuck (seat end 14), and its neighbour, with
/// time left, ends as the neighbour of a stuck run (seat end 21).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_backstop_kills_a_frozen_async_child_and_its_neighbour_ends_as_a_neighbour() {
    let frozen = shared_task(1);
    let neighbour = shared_task(2);
    let script = format!(
        "{}{}{}exec sleep 120",
        boot(&shared_async_init(2)),
        super::scripted::read_frame(),
        super::scripted::read_frame(),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );
    let started = Instant::now();

    let frozen_answer = submit_shared(&pool, &frozen, short_work());
    let neighbour_answer = submit_shared(&pool, &neighbour, long_work());

    assert_eq!(
        seat_end_of(&answer_of(frozen_answer).await, &frozen),
        SeatEndCode::StuckChildKilled
    );
    assert!(started.elapsed() >= Duration::from_secs(11));
    assert_eq!(
        seat_end_of(&answer_of(neighbour_answer).await, &neighbour),
        SeatEndCode::KilledAsNeighbourOfStuckOccupant
    );
    stop_shared(pool, spawner).await;
}

/// Python `TestDeadline::test_the_backstop_leaves_a_live_child_whose_task_is_stuck`
/// and `TestNamedCulpritAtAKill::test_a_stuck_task_killed_at_the_drain_deadline_retries_isolated`:
/// a child that reported a run stuck is alive, so the backstops pass it,
/// and it drains beside its replacement; the drain deadline of the stop
/// kills it before its `max_drain_time`, and both runs end lost at the
/// worker's stop (never blamed).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_reported_a_run_stuck_survives_the_backstops_and_ends_at_the_drain_kill() {
    let stuck = shared_task(1);
    let neighbour = shared_task(2);
    let stuck_run = run_ref(&stuck, 1);
    let script = format!(
        "{}{}{}{}exec sleep 120",
        boot(&shared_async_init(2)),
        super::scripted::read_frame(),
        super::scripted::read_frame(),
        send(&[
            ChildFrame::DeadlineFired(stuck_run),
            ChildFrame::SecondCancel(stuck_run),
            run_stuck(stuck_run),
        ]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );
    let pid = serving(&board, 0).await;
    let started = Instant::now();
    let mut stuck_answer = submit_shared(&pool, &stuck, short_work());
    let mut neighbour_answer = submit_shared(&pool, &neighbour, long_work());

    until(
        "the child drains beside its replacement",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || {
            matches!(
                board.draining_child(0),
                DrainingChild::Draining {
                    pid: draining,
                    runs: 2,
                    stuck: 1,
                    ..
                } if draining == pid
            )
        },
    )
    .await;
    tokio::time::sleep_until((started + Duration::from_secs(12)).into()).await;
    assert!(!process_ended(pid.as_pid_t()));
    assert!(not_answered(&mut stuck_answer));
    assert!(not_answered(&mut neighbour_answer));
    let report = pool.stop(Duration::from_millis(500)).await;

    assert_eq!(
        report,
        PoolStopReport::KilledAtDrainDeadline {
            killed: vec![stuck.task_id, neighbour.task_id]
        }
    );
    assert_eq!(
        seat_end_of(&answer_of(stuck_answer).await, &stuck),
        SeatEndCode::WorkerShutdownDrainBound
    );
    assert_eq!(
        seat_end_of(&answer_of(neighbour_answer).await, &neighbour),
        SeatEndCode::WorkerShutdownDrainBound
    );
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// Python `TestDeadline::test_the_backstop_kills_a_child_that_froze_after_the_deadline`:
/// the child reported the deadline and froze before the second cancel;
/// the backstop kills it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_backstop_kills_a_child_that_reported_only_the_deadline() {
    let frozen = shared_task(1);
    let neighbour = shared_task(2);
    let script = format!(
        "{}{}{}{}exec sleep 120",
        boot(&shared_async_init(2)),
        super::scripted::read_frame(),
        super::scripted::read_frame(),
        send(&[ChildFrame::DeadlineFired(run_ref(&frozen, 1))]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );

    let frozen_answer = submit_shared(&pool, &frozen, short_work());
    let neighbour_answer = submit_shared(&pool, &neighbour, long_work());

    assert_eq!(
        seat_end_of(&answer_of(frozen_answer).await, &frozen),
        SeatEndCode::StuckChildKilled
    );
    assert_eq!(
        seat_end_of(&answer_of(neighbour_answer).await, &neighbour),
        SeatEndCode::KilledAsNeighbourOfStuckOccupant
    );
    stop_shared(pool, spawner).await;
}

/// Python `TestDeadline::test_the_backstop_after_the_end_kills_nothing`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_backstop_of_an_ended_run_kills_nothing() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let second = shared_task(2);
    let actions = vec![
        (&first, send(&[shared_result(run_ref(&first, 1), 1)])),
        (&second, send(&[shared_result(run_ref(&second, 2), 2)])),
    ];
    let script = children(&dir, 1, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let pid = serving(&board, 0).await;
    let started = Instant::now();

    assert_eq!(
        answer_of(submit_shared(&pool, &first, short_work())).await,
        reported(1)
    );
    tokio::time::sleep_until((started + Duration::from_secs(12)).into()).await;

    assert!(!process_ended(pid.as_pid_t()));
    assert_eq!(
        answer_of(submit_shared(&pool, &second, long_work())).await,
        reported(2)
    );
    assert_eq!(tickets(&dir), 1);
    stop_shared(pool, spawner).await;
}

// ---------------------------------------------------------------------------
// The stop of a run
// ---------------------------------------------------------------------------

/// Python `TestTheStopOfARun::test_a_stuck_task_closes_the_child_and_is_killed_when_only_stuck_tasks_are_left`,
/// with the replacement that spawns while the child drains: the stuck run
/// makes its child drain, and the child goes on in its own task with its
/// two runs while the slot boots a replacement. The board keeps the drained
/// child as the slot's draining child and the phase of the slot serves the
/// replacement. The two runs of the drained child keep the two seats of the
/// pool, so the claim finds no free seat. A task submitted all the same runs on
/// the replacement while the drained child holds its runs. Once the neighbour
/// ends, only the stuck run is left, the child is killed, and the stuck run
/// ends with seat end 14; the slot's phase still serves the replacement,
/// and no third child boots.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_run_drains_its_child_beside_a_replacement_that_serves_the_next_task() {
    let dir = TestDir::new();
    let neighbour = shared_task(1);
    let stuck = shared_task(2);
    let next = shared_task(3);
    let stuck_run = run_ref(&stuck, 2);
    let actions = vec![
        (
            &neighbour,
            send_later("2.5", &[shared_result(run_ref(&neighbour, 1), 1)]),
        ),
        (
            &stuck,
            send(&[
                ChildFrame::DeadlineFired(stuck_run),
                ChildFrame::SecondCancel(stuck_run),
                run_stuck(stuck_run),
            ]),
        ),
        (&next, send(&[shared_result(run_ref(&next, 3), 3)])),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let init = shared_async_init(2);
    let max_drain_time = match &init.child_kind {
        ChildKind::SharedAsync(child) => Duration::from_micros(child.max_drain_time.get()),
        other => panic!("a shared async pool starts from a shared async init frame: {other:?}"),
    };
    let (pool, board) = async_pool(&spawner, 1, shared_config(shell(&script), init));
    let first_child = serving(&board, 0).await;
    let mut neighbour_answer = submit_shared(&pool, &neighbour, long_work());
    let mut stuck_answer = submit_shared(&pool, &stuck, short_work());

    until(
        "the child drains beside its open replacement",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || {
            matches!(
                board.draining_child(0),
                DrainingChild::Draining {
                    pid,
                    runs: 2,
                    stuck: 1,
                    ..
                } if pid == first_child
            ) && serving_pid(&board, 0).is_some()
        },
    )
    .await;
    let DrainingChild::Draining { clock, .. } = board.draining_child(0) else {
        panic!("the child still drains: {:?}", board.draining_child(0));
    };
    assert!(
        clock.started_at <= tokio::time::Instant::now(),
        "the drain clock started before it was read"
    );
    assert_eq!(
        clock.kill_at - clock.started_at,
        max_drain_time,
        "the drain clock runs from its start to the max_drain_time of the pool"
    );
    let replacement = serving_pid(&board, 0).expect("the replacement serves");
    assert_ne!(replacement, first_child);
    assert_eq!(shared_capacity(&pool.service()), 4);
    assert_eq!(pool.taken().taken, 2);
    assert_eq!(pool.free_seats(), 0, "the drained child holds both seats");

    assert_eq!(
        answer_of(submit_shared(&pool, &next, long_work())).await,
        reported(3)
    );
    assert!(not_answered(&mut neighbour_answer));
    assert!(not_answered(&mut stuck_answer));
    assert_eq!(answer_of(neighbour_answer).await, reported(1));
    assert_eq!(
        seat_end_of(&answer_of(stuck_answer).await, &stuck),
        SeatEndCode::StuckChildKilled,
    );
    ended(first_child.as_pid_t()).await;
    until(
        "the drain of the slot ends",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || board.draining_child(0) == DrainingChild::NoChild,
    )
    .await;
    assert_eq!(served_by(&board), Some(replacement));
    assert_eq!(pool.taken().taken, 0);
    assert_eq!(pool.free_seats(), 2);
    assert_eq!(tickets(&dir), 2);
    stop_shared(pool, spawner).await;
}

/// Python `TestTheStopOfARun::test_a_task_that_needed_the_second_cancel_closes_its_child`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_needed_the_second_cancel_closes_its_child() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let next = shared_task(2);
    let run = run_ref(&first, 1);
    let actions = vec![
        (
            &first,
            send(&[
                ChildFrame::DeadlineFired(run),
                ChildFrame::SecondCancel(run),
                shared_timed_out(run),
            ]),
        ),
        (&next, send(&[shared_result(run_ref(&next, 2), 2)])),
    ];
    let script = children(&dir, 1, &actions, 1);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let first_child = serving(&board, 0).await;

    let answer = answer_of(submit_shared(&pool, &first, short_work())).await;

    assert_eq!(
        answer,
        timed_out_in_child(
            RetryPlacement::SameClass,
            TimeoutCancel::Ended(CancelEnd::DroppedAfterGrace)
        )
    );
    assert_eq!(
        answer_of(submit_shared(&pool, &next, long_work())).await,
        reported(2)
    );
    assert_eq!(tickets(&dir), 2);
    ended(first_child.as_pid_t()).await;
    stop_shared(pool, spawner).await;
}

/// A run that needed the second cancel closes its child while a neighbour
/// still runs on it, and no run of the child is stuck (no drain clock): the
/// closed child goes on with the neighbour in its own task, beside a
/// replacement that the slot boots at once. The board keeps the closed
/// child as the slot's draining child and the claim counts its run beside
/// the seats of the replacement. A task submitted then runs on the
/// replacement while the neighbour still runs on the closed child; the
/// closed child retires after the neighbour's end, and no third child
/// boots. A slot that kept the closed child would have no open seat until
/// the neighbour ended, also for the wake-ups that the neighbour's run may
/// wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_closed_by_a_second_cancel_drains_beside_a_replacement_that_serves_the_next_task() {
    let dir = TestDir::new();
    let neighbour = shared_task(1);
    let stopped = shared_task(2);
    let next = shared_task(3);
    let stopped_run = run_ref(&stopped, 2);
    let actions = vec![
        (
            &neighbour,
            send_later("2.5", &[shared_result(run_ref(&neighbour, 1), 1)]),
        ),
        (
            &stopped,
            send(&[
                ChildFrame::DeadlineFired(stopped_run),
                ChildFrame::SecondCancel(stopped_run),
                shared_timed_out(stopped_run),
            ]),
        ),
        (&next, send(&[shared_result(run_ref(&next, 3), 3)])),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );
    let first_child = serving(&board, 0).await;
    let mut neighbour_answer = submit_shared(&pool, &neighbour, long_work());

    assert_eq!(
        answer_of(submit_shared(&pool, &stopped, short_work())).await,
        timed_out_in_child(
            RetryPlacement::SameClass,
            TimeoutCancel::Ended(CancelEnd::DroppedAfterGrace)
        )
    );
    until(
        "the closed child drains beside its replacement",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || {
            board.draining_child(0)
                == DrainingChild::Closing {
                    pid: first_child,
                    runs: 1,
                }
        },
    )
    .await;
    assert_eq!(shared_capacity(&pool.service()), 3);
    assert_eq!(
        answer_of(submit_shared(&pool, &next, long_work())).await,
        reported(3)
    );
    let replacement = serving_pid(&board, 0).expect("the replacement serves");
    assert_ne!(replacement, first_child);
    assert!(not_answered(&mut neighbour_answer));
    assert_eq!(answer_of(neighbour_answer).await, reported(1));
    ended(first_child.as_pid_t()).await;
    until(
        "the drain of the slot ends",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || board.draining_child(0) == DrainingChild::NoChild,
    )
    .await;
    assert_eq!(served_by(&board), Some(replacement));
    assert_eq!(tickets(&dir), 2);
    stop_shared(pool, spawner).await;
}

/// Two children close in a row while each still runs its neighbour: the
/// first and second closed children drain beside the open replacement that
/// the slot boots after each close, each with its own neighbour run, and the
/// third child serves the last task. The board lists both closed children,
/// the slot still has one open child, and both drains end after their
/// neighbours finish.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_closed_children_drain_beside_one_open_replacement() {
    let dir = TestDir::new();
    let stopped1 = shared_task(1);
    let neighbour1 = shared_task(2);
    let stopped2 = shared_task(3);
    let neighbour2 = shared_task(4);
    let next = shared_task(5);
    let stopped1_run = run_ref(&stopped1, 1);
    let stopped2_run = run_ref(&stopped2, 3);
    let actions = vec![
        (
            &stopped1,
            send(&[
                ChildFrame::DeadlineFired(stopped1_run),
                ChildFrame::SecondCancel(stopped1_run),
                shared_timed_out(stopped1_run),
            ]),
        ),
        (
            &neighbour1,
            send_later("5", &[shared_result(run_ref(&neighbour1, 2), 2)]),
        ),
        (
            &stopped2,
            send(&[
                ChildFrame::DeadlineFired(stopped2_run),
                ChildFrame::SecondCancel(stopped2_run),
                shared_timed_out(stopped2_run),
            ]),
        ),
        (
            &neighbour2,
            send_later("5", &[shared_result(run_ref(&neighbour2, 4), 4)]),
        ),
        (&next, send(&[shared_result(run_ref(&next, 5), 5)])),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );
    let first_child = serving(&board, 0).await;
    let stopped1_answer = submit_shared(&pool, &stopped1, short_work());
    let neighbour1_answer = submit_shared(&pool, &neighbour1, long_work());
    let stopped2_answer = submit_shared(&pool, &stopped2, short_work());
    let neighbour2_answer = submit_shared(&pool, &neighbour2, long_work());
    let next_answer = submit_shared(&pool, &next, long_work());

    for stopped_answer in [stopped1_answer, stopped2_answer] {
        assert_eq!(
            answer_of(stopped_answer).await,
            timed_out_in_child(
                RetryPlacement::SameClass,
                TimeoutCancel::Ended(CancelEnd::DroppedAfterGrace)
            )
        );
    }
    until(
        "two closed children drain beside one open replacement",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || {
            let closed = board.draining_children(0);
            closed.len() == 2
                && matches!(board.phase(0), SlotPhase::Serving { .. })
                && closed
                    .iter()
                    .all(|child| matches!(child, DrainingChild::Closing { runs: 1, .. }))
        },
    )
    .await;
    let closed = board.draining_children(0);
    let third = serving_pid(&board, 0).expect("the third child serves");
    assert_ne!(third, first_child);
    let closed_pids: Vec<ProcessId> = closed
        .iter()
        .map(|child| match child {
            DrainingChild::Closing { pid, .. } => *pid,
            _ => panic!("a draining child is closing: {child:?}"),
        })
        .collect();
    assert!(closed_pids.iter().all(|pid| *pid != third));
    assert!(closed_pids.contains(&first_child));
    assert_ne!(closed_pids[0], closed_pids[1]);
    assert_eq!(tickets(&dir), 3);
    assert_eq!(answer_of(next_answer).await, reported(5));
    assert_eq!(answer_of(neighbour1_answer).await, reported(2));
    assert_eq!(answer_of(neighbour2_answer).await, reported(4));
    until(
        "both drains of the slot end",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || board.draining_children(0).is_empty(),
    )
    .await;
    assert_eq!(served_by(&board), Some(third));
    stop_shared(pool, spawner).await;
}

/// Python `TestTheStopOfARun::test_an_executor_thread_that_runs_on_is_stuck`
/// (the parent half): the only run of the child is stuck, so the child is
/// killed at once, and the run times out with an isolated retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_stuck_alone_is_killed_at_once_and_retries_isolated() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let run = run_ref(&first, 1);
    let actions = vec![(
        &first,
        send(&[
            ChildFrame::DeadlineFired(run),
            ChildFrame::SecondCancel(run),
            run_stuck(run),
        ]),
    )];
    let script = children(&dir, 1, &actions, 1);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let pid = serving(&board, 0).await;

    let answer = answer_of(submit_shared(&pool, &first, short_work())).await;

    assert_eq!(seat_end_of(&answer, &first), SeatEndCode::StuckChildKilled);
    ended(pid.as_pid_t()).await;
    stop_shared(pool, spawner).await;
}

// ---------------------------------------------------------------------------
// Work left after a return
// ---------------------------------------------------------------------------

/// Python `TestWorkLeftAfterAReturn::test_work_that_ends_within_the_grace_keeps_the_child_open`
/// (the parent half): a run that ends after its deadline time with no stop
/// report ends with its result, and its child serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_past_the_deadline_time_with_no_report_keeps_the_child_open() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let next = shared_task(2);
    let actions = vec![
        (
            &first,
            format!(
                "sleep 1.5; {}",
                send(&[shared_result(run_ref(&first, 1), 1)])
            ),
        ),
        (&next, send(&[shared_result(run_ref(&next, 2), 2)])),
    ];
    let script = children(&dir, 1, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );

    let answer = answer_of(submit_shared(
        &pool,
        &first,
        super::scripted::async_work(SHORT_MICROS, 3_000_000_000),
    ))
    .await;

    assert_eq!(answer, reported(1));
    assert_eq!(
        answer_of(submit_shared(&pool, &next, long_work())).await,
        reported(2)
    );
    assert_eq!(tickets(&dir), 1);
    stop_shared(pool, spawner).await;
}

/// Python `TestWorkLeftAfterAReturn::test_work_cancelled_after_the_grace_keeps_the_result_and_closes_the_child`
/// and `::test_a_client_opened_on_first_use_costs_a_restart_not_a_timeout`:
/// a leftover cancel keeps what the run returned and replaces the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leftover_cancel_keeps_the_result_and_replaces_the_child() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let next = shared_task(2);
    let run = run_ref(&first, 1);
    let actions = vec![
        (
            &first,
            send(&[leftover_cancel(run, 1), shared_result(run, 1)]),
        ),
        (&next, send(&[shared_result(run_ref(&next, 2), 2)])),
    ];
    let script = children(&dir, 1, &actions, 1);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let first_child = serving(&board, 0).await;

    let answer = answer_of(submit_shared(&pool, &first, long_work())).await;

    assert_eq!(answer, reported(1));
    assert_eq!(
        answer_of(submit_shared(&pool, &next, long_work())).await,
        reported(2)
    );
    assert_eq!(tickets(&dir), 2);
    ended(first_child.as_pid_t()).await;
    stop_shared(pool, spawner).await;
}

/// Python `TestWorkLeftAfterAReturn::test_stuck_work_alone_is_killed_and_the_result_kept`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_left_work_alone_is_killed_and_the_result_kept() {
    let dir = TestDir::new();
    let first = shared_task(1);
    let next = shared_task(2);
    let run = run_ref(&first, 1);
    let actions = vec![
        (
            &first,
            send(&[leftover_cancel(run, 1), leftover_stuck(run, 1)]),
        ),
        (&next, send(&[shared_result(run_ref(&next, 2), 2)])),
    ];
    let script = children(&dir, 1, &actions, 1);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(1)),
    );
    let first_child = serving(&board, 0).await;

    let answer = answer_of(submit_shared(&pool, &first, long_work())).await;

    assert_eq!(answer, reported(1));
    ended(first_child.as_pid_t()).await;
    assert_eq!(
        answer_of(submit_shared(&pool, &next, long_work())).await,
        reported(2)
    );
    stop_shared(pool, spawner).await;
}

/// Python `TestWorkLeftAfterAReturn::test_stuck_work_waits_for_a_neighbour_with_time`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_left_work_waits_for_a_neighbour_with_time() {
    let dir = TestDir::new();
    let neighbour = shared_task(1);
    let stuck = shared_task(2);
    let stuck_run = run_ref(&stuck, 2);
    let actions = vec![
        (
            &neighbour,
            send_later("2.5", &[shared_result(run_ref(&neighbour, 1), 1)]),
        ),
        (
            &stuck,
            send(&[leftover_cancel(stuck_run, 2), leftover_stuck(stuck_run, 2)]),
        ),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );
    let neighbour_answer = submit_shared(&pool, &neighbour, long_work());
    let mut stuck_answer = submit_shared(&pool, &stuck, long_work());

    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(not_answered(&mut stuck_answer));

    assert_eq!(answer_of(neighbour_answer).await, reported(1));
    assert_eq!(answer_of(stuck_answer).await, reported(2));
    stop_shared(pool, spawner).await;
}

/// Python `TestWorkLeftAfterAReturn::test_the_backstop_leaves_a_live_child_whose_left_work_is_stuck`
/// and `::test_an_outside_kill_keeps_what_a_stuck_run_returned`: the
/// backstops pass a child that reported the left work stuck; a `SIGKILL`
/// from outside then ends the child, the stuck run keeps what it returned,
/// and only the neighbour takes the crash path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_left_work_survives_the_backstops_and_an_outside_kill_keeps_the_result() {
    let neighbour = shared_task(1);
    let stuck = shared_task(2);
    let stuck_run = run_ref(&stuck, 2);
    let script = format!(
        "{}{}{}{}exec sleep 120",
        boot(&shared_async_init(2)),
        super::scripted::read_frame(),
        super::scripted::read_frame(),
        send(&[leftover_cancel(stuck_run, 2), leftover_stuck(stuck_run, 2)]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );
    let pid = serving(&board, 0).await;
    let started = Instant::now();
    let mut neighbour_answer = submit_shared(&pool, &neighbour, long_work());
    let mut stuck_answer = submit_shared(&pool, &stuck, short_work());

    tokio::time::sleep_until((started + Duration::from_secs(12)).into()).await;
    assert!(!process_ended(pid.as_pid_t()));
    assert!(not_answered(&mut stuck_answer));
    assert!(not_answered(&mut neighbour_answer));
    // SAFETY: a signal to the child of this test, which is not reaped.
    let sent = unsafe { libc::kill(pid.as_pid_t(), libc::SIGKILL) };
    assert_eq!(sent, 0);

    assert_eq!(answer_of(stuck_answer).await, reported(2));
    let reason = crash_reason(answer_of(neighbour_answer).await);
    assert!(reason.contains("child died"), "{reason}");
    stop_shared(pool, spawner).await;
}

// ---------------------------------------------------------------------------
// A blocked loop
// ---------------------------------------------------------------------------

/// Python `TestBlockedLoop::test_the_watchdog_names_the_culprit_and_the_child_is_killed`:
/// the run that held the loop gets its own code and an isolated retry; its
/// neighbour gets the neighbour code in its class. Neither was past its
/// deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_loop_names_the_culprit_and_its_neighbour() {
    let dir = TestDir::new();
    let neighbour = shared_task(1);
    let culprit = shared_task(2);
    let actions = vec![
        (&neighbour, ":".to_owned()),
        (
            &culprit,
            send(&[loop_blocked(LoopCulprit::Run(run_ref(&culprit, 2)))]),
        ),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );

    let neighbour_answer = submit_shared(&pool, &neighbour, long_work());
    let culprit_answer = submit_shared(&pool, &culprit, long_work());

    assert_eq!(
        seat_end_of(&answer_of(culprit_answer).await, &culprit),
        SeatEndCode::BlockedSharedEventLoop
    );
    assert_eq!(
        seat_end_of(&answer_of(neighbour_answer).await, &neighbour),
        SeatEndCode::KilledAsNeighbourOfBlockedLoop
    );
    stop_shared(pool, spawner).await;
}

/// A result that the child wrote before the worker killed it ends its run
/// with that result, not with a verdict of the kill. The child writes the
/// blocked-loop report of the culprit and the result of its neighbour in
/// one write: the worker reads the report, sends the kill, and reads the
/// result after the kill, before the loss of the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_written_before_the_kill_ends_its_run_with_the_result() {
    let dir = TestDir::new();
    let neighbour = shared_task(1);
    let culprit = shared_task(2);
    let actions = vec![
        (&neighbour, ":".to_owned()),
        (
            &culprit,
            send(&[
                loop_blocked(LoopCulprit::Run(run_ref(&culprit, 2))),
                shared_result(run_ref(&neighbour, 1), 1),
            ]),
        ),
    ];
    let script = children(&dir, 2, &actions, 2);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = async_pool(
        &spawner,
        1,
        shared_config(shell(&script), shared_async_init(2)),
    );

    let neighbour_answer = submit_shared(&pool, &neighbour, long_work());
    let culprit_answer = submit_shared(&pool, &culprit, long_work());

    assert_eq!(answer_of(neighbour_answer).await, reported(1));
    assert_eq!(
        seat_end_of(&answer_of(culprit_answer).await, &culprit),
        SeatEndCode::BlockedSharedEventLoop
    );
    stop_shared(pool, spawner).await;
}
