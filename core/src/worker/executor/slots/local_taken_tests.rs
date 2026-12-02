//! What is taken in a pool, for the claim, on pools with scripted
//! children: an isolated slot is taken from the moment a task waits for it
//! until its slot ended the run and, when the child leaves with the task,
//! until the child's exit is seen; a seat of a shared child is taken by each
//! run on it (a closing child's included) and by each task that waits for
//! one. The task of each such slot or seat is live: the claim of the worker
//! takes no row of it.
//!
//! Each run that the children hold here stands for a run whose row stale
//! recovery moved: the pools never read the database, so the counts are
//! the same. [`HeldExits`] holds back the exit of a killed child, as a kill
//! that is not delivered or an exit that the spawner does not see would.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use super::held_exits::{ExitRelease, HeldExits};
use super::route::IsolatedCancelStop;
use super::scripted::{
    act_on_runs, answer_of, answer_runs, async_work, boot, claimed_at, isolated_config,
    isolated_init, layout, read_frame, reported, result_frame, run_cancelled, run_ref, send,
    serving, serving_pid, shared_async_init, shared_config, shared_thread_init, shell,
    start_isolated, start_isolated_from, start_isolated_with_live, start_shared_from,
    start_shared_with_live, submit_isolated, submit_isolated_with_cancel_stop, submit_shared, task,
    thread_work, timeout_ms, until, Shown, SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::*;
use crate::broker::run_claim_states::LostEvidence;
use crate::events::LostClaimEnd;
use crate::worker::executor::protocol::{
    CancelGraceMs, CancelledBody, CancelledLoop, ChildFrame, LeftoverName, LoopHoldsTasks,
};
use crate::worker::executor::supervisor::Spawner;
use crate::worker::retry::MIN_TASK_TIMEOUT_MS;
use crate::worker::runner_beats::{LiveDispatches, StopCause, StopRouting};

/// The grace of a stopped run: long enough that the checks right after
/// the route of the stop run inside it.
const STOP_GRACE_MS: u64 = 1_000;

/// A deadline that no run of these tests reaches.
const LONG_MS: u64 = 60_000;

/// The kill wait of the pools whose child's exit is not seen in time.
const SHORT_KILL_WAIT: Duration = Duration::from_millis(500);

/// Past the kill wait of the run's end and the kill wait of the disposal of
/// its child: the slot has given up on the exit by then.
const PAST_BOTH_KILL_WAITS: Duration = Duration::from_millis(2_000);

/// A kill wait that the test of a held kill never passes: the test
/// releases the exit long before.
const LONG_KILL_WAIT: Duration = Duration::from_secs(20);

/// How long the test watches a slot whose killed child's exit is held,
/// within [`LONG_KILL_WAIT`].
const WATCHED_WHILE_HELD: Duration = Duration::from_millis(500);

/// How long the child of a stopped run that left work runs after its report
/// before it exits: the slot retires the child for this long, and the test
/// reads the pool in that time.
const LEFT_WORK_RUNS_S: u64 = 2;

/// The cause of every lost-claim stop of these tests.
const LOST: StopCause = StopCause::ClaimLost(LostEvidence::InHistory);

/// The ids of a pool's live tasks, sorted: the order depends on which slot
/// takes its task first.
fn sorted(mut ids: Vec<uuid::Uuid>) -> Vec<uuid::Uuid> {
    ids.sort();
    ids
}

/// One isolated slot whose children's exits `source` can hold back.
fn isolated_with_held_exits(
    script: &str,
    release: ExitRelease,
    kill_wait: Duration,
    live: LiveDispatches,
) -> (Spawner, Arc<HeldExits>, IsolatedPool, Arc<PoolBoard>) {
    let spawner = Spawner::start().unwrap();
    let source = HeldExits::new(spawner.handle(), release);
    let config = IsolatedPoolConfig {
        kill_wait,
        exit_not_seen: ExitNotSeen::LeaveToRecovery,
        ..isolated_config(shell(script))
    };
    let (pool, board) = start_isolated_from(&spawner, &source, 1, config, live);
    (spawner, source, pool, board)
}

/// Boot, read one run frame, then hold it: the body never answers.
fn holding_its_run() -> String {
    format!("{}{}exec sleep 60", boot(&isolated_init()), read_frame())
}

/// Two isolated slots hold the runs of A and B; C waits for a slot. Each
/// counts as taken. The run of B gets the stop of a lost claim with a
/// grace: until its slot ended the run, B stays live and its slot stays
/// taken. Then C takes the slot, and only A and C are live.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_slot_stays_taken_until_its_slot_ended_the_run_and_its_stop() {
    let first = task(1, ExecutionClass::Isolated);
    let stopped = task(2, ExecutionClass::Isolated);
    let waiting = task(3, ExecutionClass::Isolated);
    let hold = "exec sleep 60".to_owned();
    let script = format!(
        "{}{}",
        boot(&isolated_init()),
        act_on_runs(
            &[
                (&first, hold.clone()),
                (&stopped, hold.clone()),
                (&waiting, hold),
            ],
            1,
        ),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, board) =
        start_isolated_with_live(&spawner, 2, isolated_config(shell(&script)), live.clone());
    until(
        "both children wait for a task",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.free_slots() == 2,
    )
    .await;
    assert_eq!(
        pool.taken(),
        PoolTaken::default(),
        "an idle child takes no slot"
    );

    let _first = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    let stopped_end = submit_isolated_with_cancel_stop(
        &pool,
        &stopped,
        IsolatedDeadline::NoDeadline,
        IsolatedCancelStop::KillAfterGrace(CancelGraceMs::new(STOP_GRACE_MS).unwrap()),
    );
    assert_eq!(
        pool.taken().taken,
        2,
        "a submitted task takes its slot at once"
    );
    until(
        "both children hold their run",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || live.held_task_ids().len() == 2,
    )
    .await;
    assert_eq!(pool.taken().taken, 2, "a busy child takes its slot");
    let _waiting = submit_isolated(&pool, &waiting, IsolatedDeadline::NoDeadline);
    assert_eq!(pool.taken().taken, 3, "a task that waits for a slot counts");

    assert!(matches!(
        live.request_stop(stopped.task_id, claimed_at(), LOST),
        StopRouting::Routed { .. }
    ));
    let in_grace = pool.taken();
    assert_eq!(in_grace.taken, 3, "a run in its grace takes its slot");
    assert_eq!(
        sorted(in_grace.live_task_ids),
        sorted(vec![first.task_id, stopped.task_id]),
        "a run in the grace of its stop is live"
    );

    assert_eq!(
        answer_of(stopped_end).await,
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
    until(
        "the task that waited takes the slot of the stopped run",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || live.held_task_ids().contains(&waiting.task_id),
    )
    .await;
    until(
        "the slot of the stopped run counts once, for the task that took it",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.taken().taken == 2,
    )
    .await;
    assert_eq!(
        sorted(pool.taken().live_task_ids),
        sorted(vec![first.task_id, waiting.task_id]),
        "a stopped run whose killed child's exit is seen is not live"
    );

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A run that ends with a result on a child that serves on: once its slot
/// ended the run and waits for the next task on the same child, the slot is
/// free, nothing is taken, and the task is not live.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_ended_on_a_child_that_serves_on_frees_its_slot() {
    let ended = task(1, ExecutionClass::Isolated);
    let script = format!(
        "{}{}",
        boot(&isolated_init()),
        answer_runs(&[(&ended, vec![result_frame(&ended, 1)])], 1),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));
    let child = serving(&board, 0).await;
    until(
        "the child waits for a task",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.free_slots() == 1,
    )
    .await;

    let end = submit_isolated(&pool, &ended, IsolatedDeadline::NoDeadline);
    assert_eq!(
        pool.taken().taken,
        1,
        "a submitted task takes its slot at once"
    );
    assert_eq!(answer_of(end).await, reported(1));
    // The slot counts as free only once it waits for its next task again,
    // which is after it ended the run.
    until(
        "the slot of the ended run waits for its next task",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.free_slots() == 1,
    )
    .await;
    assert_eq!(
        serving_pid(&board, 0),
        Some(child),
        "the child that ran the task serves on"
    );
    assert_eq!(
        pool.taken(),
        PoolTaken::default(),
        "a run that its slot ended on a child that serves on takes no slot and is not live"
    );

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// The kill of a stopped run: the slot drops the run's dispatch and kills
/// the child, but the exit of the child is held back (the kill is not
/// delivered yet). The task stays taken and live in the pool, also with no
/// dispatch in the registry, until the child's exit is seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_run_stays_live_until_its_childs_exit_is_seen() {
    let killed = task(1, ExecutionClass::Isolated);
    let live = LiveDispatches::default();
    let (spawner, source, pool, board) = isolated_with_held_exits(
        &holding_its_run(),
        ExitRelease::Held,
        LONG_KILL_WAIT,
        live.clone(),
    );
    let end = submit_isolated(&pool, &killed, IsolatedDeadline::NoDeadline);
    until(
        "the child holds its run",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || live.held_task_ids() == vec![killed.task_id],
    )
    .await;

    assert!(matches!(
        live.request_stop(killed.task_id, claimed_at(), LOST),
        StopRouting::Routed { .. }
    ));
    until(
        "the slot dropped the dispatch of the killed run",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || live.live_task_ids().is_empty(),
    )
    .await;
    tokio::time::sleep(WATCHED_WHILE_HELD).await;
    assert_eq!(
        pool.taken(),
        PoolTaken {
            taken: 1,
            live_task_ids: vec![killed.task_id],
        },
        "the child may still run the task until its exit is seen"
    );

    source.release();
    assert_eq!(
        answer_of(end).await,
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
    until(
        "the task leaves the pool once the child's exit is seen",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.taken().live_task_ids.is_empty(),
    )
    .await;

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A stopped run whose child reports that the body left work on its loop:
/// the end is written, and the slot retires the child, which runs that work
/// until it exits. The task stays taken and live while the slot retires the
/// child, until the exit is seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_run_that_left_work_stays_live_until_the_retired_child_exits() {
    let left_work = task(1, ExecutionClass::Isolated);
    let report = run_cancelled(
        &left_work,
        CancelledBody::Ran,
        CancelledLoop::WorkLeft(
            LoopHoldsTasks::new(NonZeroU64::MIN, vec![LeftoverName::cut("_write_after")]).unwrap(),
        ),
    );
    let script = format!(
        "{}{}{}{}sleep {LEFT_WORK_RUNS_S}; exit 0",
        boot(&isolated_init()),
        read_frame(),
        read_frame(),
        send(&[report]),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());
    let end = submit_isolated_with_cancel_stop(
        &pool,
        &left_work,
        IsolatedDeadline::NoDeadline,
        IsolatedCancelStop::KillAfterGrace(CancelGraceMs::new(5_000).unwrap()),
    );
    until(
        "the child holds its run",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || live.held_task_ids() == vec![left_work.task_id],
    )
    .await;

    assert!(matches!(
        live.request_stop(left_work.task_id, claimed_at(), LOST),
        StopRouting::Routed { .. }
    ));
    assert!(matches!(
        answer_of(end).await,
        AttemptEnd::ClaimLost(LostClaimEnd::ReportedByChild { .. })
    ));
    // The slot answers the task before it leaves its serve loop: the pool
    // is read once the slot retires the child, past the end of the run. The
    // child exits by itself only `LEFT_WORK_RUNS_S` after its report.
    until(
        "the slot retires the child that runs the work that the task left",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || {
            matches!(
                board.phases_of(ExecutionClass::Isolated).as_slice(),
                [SlotPhase::Retiring]
            )
        },
    )
    .await;
    assert_eq!(
        pool.taken(),
        PoolTaken {
            taken: 1,
            live_task_ids: vec![left_work.task_id],
        },
        "the retired child runs the work that the task left until it exits"
    );
    until(
        "the task leaves the pool once the retired child exited",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.taken().live_task_ids.is_empty(),
    )
    .await;

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A run killed at its deadline whose child's exit is not seen within the
/// kill wait, nor at the disposal of the child: the end is not known, and
/// the slot boots its next child. The task stays taken and live until the
/// exit is seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_whose_childs_exit_is_not_seen_stays_live_until_it_is_seen() {
    let unseen = task(1, ExecutionClass::Isolated);
    let live = LiveDispatches::default();
    let (spawner, source, pool, board) =
        isolated_with_held_exits(&holding_its_run(), ExitRelease::Held, SHORT_KILL_WAIT, live);
    let end = submit_isolated(
        &pool,
        &unseen,
        IsolatedDeadline::After(timeout_ms(MIN_TASK_TIMEOUT_MS)),
    );
    assert!(matches!(
        answer_of(end).await,
        AttemptEnd::EndUnknown { .. }
    ));
    tokio::time::sleep(PAST_BOTH_KILL_WAITS).await;
    assert_eq!(
        pool.taken().live_task_ids,
        vec![unseen.task_id],
        "the child may still run the task until its exit is seen"
    );

    source.release();
    until(
        "the task leaves the pool once the child's exit is seen",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.taken().live_task_ids.is_empty(),
    )
    .await;

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// One shared child of two seats holds the runs of A and B; C waits for a
/// seat. The pool counts three taken seats: two runs and one task that
/// waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_run_on_a_seat_and_each_task_that_waits_takes_a_seat() {
    let first = task(1, ExecutionClass::SharedAsync);
    let second = task(2, ExecutionClass::SharedAsync);
    let waiting = task(3, ExecutionClass::SharedAsync);
    let hold = ":".to_owned();
    let script = format!(
        "{}{}",
        boot(&shared_async_init(2)),
        act_on_runs(
            &[
                (&first, hold.clone()),
                (&second, hold.clone()),
                (&waiting, hold),
            ],
            2,
        ),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let board = Arc::new(PoolBoard::new(layout(0, 1, 0)));
    let pool = start_shared_with_live(
        &spawner,
        &board,
        shared_config(shell(&script), shared_async_init(2)),
        live.clone(),
    );
    until(
        "the child opens its 2 seats",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.free_seats() == 2,
    )
    .await;
    assert_eq!(
        pool.taken(),
        PoolTaken::default(),
        "an open child with no run takes no seat"
    );

    let _first = submit_shared(&pool, &first, async_work(LONG_MS, 500));
    let _second = submit_shared(&pool, &second, async_work(LONG_MS, 500));
    let _waiting = submit_shared(&pool, &waiting, async_work(LONG_MS, 500));
    assert_eq!(
        pool.taken().taken,
        3,
        "each submitted task takes a seat at once"
    );
    until(
        "the child holds two runs",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || live.held_task_ids().len() == 2,
    )
    .await;
    let taken = pool.taken();
    assert_eq!(
        taken.taken, 3,
        "two runs on their seats, and one task that waits for a seat"
    );
    assert_eq!(
        sorted(taken.live_task_ids),
        sorted(vec![first.task_id, second.task_id])
    );

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A shared thread child closes when the run of A gets the stop of a lost
/// claim: it takes no new task, and its run goes on, since a thread cannot
/// be stopped. The run of the closing child stays taken and live.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_run_of_a_closing_shared_child_stays_taken() {
    let stopped = task(1, ExecutionClass::SharedThread);
    let init = shared_thread_init(2);
    // The child reads every frame and answers none: the run frame, then the
    // cancel of the stop; it exits at the stop frame.
    let script = format!("{}while :; do {}done", boot(&init), read_frame());
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let board = Arc::new(PoolBoard::new(layout(0, 0, 1)));
    let pool = start_shared_with_live(
        &spawner,
        &board,
        shared_config(shell(&script), init),
        live.clone(),
    );
    let _end = submit_shared(&pool, &stopped, thread_work(LONG_MS));
    until(
        "the child holds the run",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || live.held_task_ids() == vec![stopped.task_id],
    )
    .await;

    assert!(matches!(
        live.request_stop(stopped.task_id, claimed_at(), LOST),
        StopRouting::Routed { .. }
    ));
    until(
        "the child closes at the lost claim",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || {
            matches!(
                board.phases_of(ExecutionClass::SharedThread).as_slice(),
                [SlotPhase::Closing { runs: 1, .. }]
            )
        },
    )
    .await;
    assert_eq!(pool.free_seats(), 0, "a closing child takes no new task");
    assert_eq!(
        pool.taken(),
        PoolTaken {
            taken: 1,
            live_task_ids: vec![stopped.task_id],
        },
        "the run of a closing child takes its seat and is live"
    );

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A shared thread child that no run has time left in is killed, and its
/// exit is not seen within the kill wait, nor at its disposal: the end is
/// not known, and the slot boots its next child. The run stays taken and
/// live until the exit is seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_runs_of_a_killed_shared_child_stay_live_until_its_exit_is_seen() {
    let late = task(1, ExecutionClass::SharedThread);
    let init = shared_thread_init(1);
    let script = format!(
        "{}{}{}exec sleep 60",
        boot(&init),
        read_frame(),
        send(&[ChildFrame::DeadlineFired(run_ref(&late, 1))]),
    );
    let spawner = Spawner::start().unwrap();
    let source = HeldExits::new(spawner.handle(), ExitRelease::Held);
    let board = Arc::new(PoolBoard::new(layout(0, 0, 1)));
    let config = SharedPoolConfig {
        kill_wait: SHORT_KILL_WAIT,
        exit_not_seen: ExitNotSeen::LeaveToRecovery,
        ..shared_config(shell(&script), init)
    };
    let pool = start_shared_from(&spawner, &source, &board, config, LiveDispatches::default());

    let end = submit_shared(&pool, &late, thread_work(MIN_TASK_TIMEOUT_MS));
    assert!(matches!(
        answer_of(end).await,
        AttemptEnd::EndUnknown { .. }
    ));
    tokio::time::sleep(PAST_BOTH_KILL_WAITS).await;
    assert_eq!(
        pool.taken(),
        PoolTaken {
            taken: 1,
            live_task_ids: vec![late.task_id],
        },
        "the killed child may still run the task until its exit is seen"
    );

    source.release();
    until(
        "the run leaves the pool once the child's exit is seen",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || pool.taken() == PoolTaken::default(),
    )
    .await;

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}
