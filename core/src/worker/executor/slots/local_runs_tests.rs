//! What the runs of a pool take, for the claim, on pools with scripted
//! children: an isolated slot is taken from the moment a task waits for it
//! until its slot ended the run and the stop of the run, whatever the
//! database says of the row; a seat of a shared child is taken by each run
//! on it and by each task that waits for one. The registry of held
//! dispatches names the task of a run whose stop has not ended.
//!
//! Each run that the children hold here stands for a run whose row stale
//! recovery moved: the pools never read the database, so the counts are
//! the same.

use std::sync::Arc;
use std::time::Duration;

use super::route::IsolatedCancelStop;
use super::scripted::{
    act_on_runs, answer_of, async_work, boot, claimed_at, isolated_config, isolated_init, layout,
    shared_async_init, shared_config, shell, start_isolated_with_live, start_shared_with_live,
    submit_isolated, submit_isolated_with_cancel_stop, submit_shared, task, until, Shown,
    SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::*;
use crate::broker::run_claim_states::LostEvidence;
use crate::events::LostClaimEnd;
use crate::worker::executor::protocol::CancelGraceMs;
use crate::worker::executor::supervisor::Spawner;
use crate::worker::runner_beats::{LiveDispatches, StopCause, StopRouting};

/// The grace of the stopped run: long enough that the checks right after
/// the route of the stop run inside it.
const STOP_GRACE_MS: u64 = 1_000;

/// A deadline that no run of these tests reaches.
const LONG_MS: u64 = 60_000;

/// The ids of `tasks`, sorted: the registry names them in ticket order,
/// which depends on which slot takes its task first.
fn sorted(mut ids: Vec<uuid::Uuid>) -> Vec<uuid::Uuid> {
    ids.sort();
    ids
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
    assert_eq!(pool.taken_slots(), 0, "an idle child takes no slot");

    let _first = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    let stopped_end = submit_isolated_with_cancel_stop(
        &pool,
        &stopped,
        IsolatedDeadline::NoDeadline,
        IsolatedCancelStop::KillAfterGrace(CancelGraceMs::new(STOP_GRACE_MS).unwrap()),
    );
    assert_eq!(
        pool.taken_slots(),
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
    assert_eq!(pool.taken_slots(), 2, "a busy child takes its slot");
    let _waiting = submit_isolated(&pool, &waiting, IsolatedDeadline::NoDeadline);
    assert_eq!(pool.taken_slots(), 3, "a task that waits for a slot counts");

    assert!(matches!(
        live.request_stop(
            stopped.task_id,
            claimed_at(),
            StopCause::ClaimLost(LostEvidence::InHistory),
        ),
        StopRouting::Routed { .. }
    ));
    assert_eq!(
        sorted(live.live_task_ids()),
        sorted(vec![first.task_id, stopped.task_id]),
        "a run in the grace of its stop is live"
    );
    assert_eq!(pool.taken_slots(), 3, "a run in its grace takes its slot");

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
        || pool.taken_slots() == 2,
    )
    .await;
    assert_eq!(
        sorted(live.live_task_ids()),
        sorted(vec![first.task_id, waiting.task_id]),
        "a stopped run whose slot ended it is not live"
    );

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
                (&waiting, hold)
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
        pool.taken_seats(),
        0,
        "an open child with no run takes no seat"
    );

    let _first = submit_shared(&pool, &first, async_work(LONG_MS, 500));
    let _second = submit_shared(&pool, &second, async_work(LONG_MS, 500));
    let _waiting = submit_shared(&pool, &waiting, async_work(LONG_MS, 500));
    assert_eq!(
        pool.taken_seats(),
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
    assert_eq!(
        pool.taken_seats(),
        3,
        "two runs on their seats, and one task that waits for a seat"
    );
    assert_eq!(
        sorted(live.live_task_ids()),
        sorted(vec![first.task_id, second.task_id])
    );

    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}
