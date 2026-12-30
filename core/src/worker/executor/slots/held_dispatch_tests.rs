//! Which dispatches the runner beats hold when a slot goes down, on an
//! isolated pool with scripted children.

use std::sync::Arc;
use std::time::Duration;

use super::scripted::{
    act_on_runs, answer_of, boot, fail_boot, isolated_config, isolated_init, serving_pid, shell,
    short_of_descriptors, submit_isolated, task, ticket, until, Shown, SPAWNER_STOP_WAIT,
    STATE_WAIT,
};
use super::*;
use crate::worker::cancel_router::LiveDispatches;
use crate::worker::executor::protocol::ProcessId;
use crate::worker::executor::supervisor::Spawner;
use perennial_core_model::model_test_support::test_dir::TestDir;

/// Python `test_a_slot_that_goes_down_holds_no_task`: the child of one slot
/// dies in its task, and its replacement cannot boot for a cause that can
/// clear (a resource shortage). That slot is down, and only the task of the
/// serving slot is held for the runner beats, on the serving child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_that_goes_down_holds_no_task() {
    let dir = TestDir::new();
    let lost = task(1, ExecutionMode::Isolated);
    let running = task(2, ExecutionMode::Isolated);
    let init = isolated_init();
    // The first two children serve: the lost task ends its child, the
    // running task holds its child. Every later child is short of
    // descriptors at boot.
    let script = format!(
        "{}case $n in 1|2) {}{};; *) {};; esac",
        ticket(&dir),
        boot(&init),
        act_on_runs(
            &[
                (&lost, "exit 1".to_owned()),
                (&running, "exec sleep 60".to_owned()),
            ],
            1,
        ),
        fail_boot(&init, &short_of_descriptors()),
    );
    let spawner = Spawner::start().unwrap();
    let board = Arc::new(PoolBoard::new(ChildLayout {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    }));
    let live = LiveDispatches::default();
    let pool = IsolatedPool::start(
        isolated_config(shell(&script)),
        Arc::clone(&board),
        spawner.handle(),
        live.clone(),
    );
    until(
        "both slots serve",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || pool.free_slots() == 2,
    )
    .await;

    let lost_end = answer_of(submit_isolated(&pool, &lost, IsolatedDeadline::NoDeadline)).await;
    assert!(
        matches!(lost_end, AttemptEnd::LostWithChild(_)),
        "{lost_end:?}"
    );
    until(
        "one slot is down",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || board.down_slots().len() == 1,
    )
    .await;
    let _running_end = submit_isolated(&pool, &running, IsolatedDeadline::NoDeadline);
    until(
        "the running task is held",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || live.held_task_ids() == vec![running.task_id],
    )
    .await;

    let serving_pids: Vec<ProcessId> = (0..board.slot_count())
        .filter_map(|index| serving_pid(&board, index))
        .collect();
    assert_eq!(board.down_slots().len(), 1, "the down slot stays down");
    assert_eq!(live.held_task_ids(), vec![running.task_id]);
    assert_eq!(
        live.held_child_pids(),
        serving_pids,
        "the held task runs on the one serving child"
    );

    let _ = pool.stop(Duration::ZERO).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
    assert!(
        live.held_task_ids().is_empty(),
        "the stop releases every held task"
    );
}
