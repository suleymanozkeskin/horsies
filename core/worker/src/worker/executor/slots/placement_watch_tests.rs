//! The placement watch of a submitted task: the child that took the task,
//! told once, with the execution class of the child; a task that reached no
//! child is not placed; the placement that the attempt row keeps.

use std::time::Duration;

use super::scripted::{
    answer_of, answer_runs, boot, idle_child, input, isolated_config, isolated_init, queued,
    reported, result_frame, serving, shell, start_isolated, task, ANSWER_WAIT, SPAWNER_STOP_WAIT,
};
use super::*;
use crate::worker::executor::protocol::IsolatedWork;
use crate::worker::executor::supervisor::Spawner;

async fn stop_pool(pool: IsolatedPool, spawner: Spawner) {
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A task of a shared class that its route sends to the isolated pool runs
/// on an isolated child: the placement names that child and the kind
/// `ISOLATED`, once, before the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watched_task_is_placed_once_on_the_child_that_took_it() {
    let routed = task(1, ExecutionMode::SharedAsync);
    let script = format!(
        "{}{}",
        boot(&isolated_init()),
        answer_runs(&[(&routed, vec![result_frame(&routed, 1)])], 1)
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));
    let pid = serving(&board, 0).await;
    let (watch, receipt) = super::pool::test_watched_placement();
    let before = tokio::time::Instant::now();

    let answer = queued(
        pool.submit_watched(
            &routed,
            input(),
            IsolatedRunPlan {
                work: IsolatedWork::Run {
                    cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                        perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                    )
                    .expect("default grace"),
                },
                deadline: IsolatedDeadline::NoDeadline,
                cancel_stop: IsolatedCancelStop::CooperativeOnly,
                child: ChildOfRun::AnyChild,
            },
            watch,
        ),
    );
    let placement = tokio::time::timeout(ANSWER_WAIT, receipt.placement())
        .await
        .expect("the placement is told within the test wait")
        .placement();

    match placement {
        ChildPlacement::Placed(placed) => {
            assert_eq!(placed.child_pid, pid);
            assert_eq!(placed.child_execution, ExecutionMode::Isolated);
            assert!(placed.at >= before);
        }
        other => panic!("the child took the task, not {other:?}"),
    }
    assert_eq!(answer_of(answer).await, reported(1));
    stop_pool(pool, spawner).await;
}

/// A task that the pool refuses (the pools stop) reaches no child: its
/// placement is `NotPlaced`, at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_reaches_no_child_is_not_placed() {
    let refused = task(1, ExecutionMode::Isolated);
    let spawner = Spawner::start().unwrap();
    let (pool, board) = start_isolated(
        &spawner,
        1,
        isolated_config(shell(&idle_child(&isolated_init()))),
    );
    board.begin_stop();
    let (watch, receipt) = super::pool::test_watched_placement();

    let submitted = pool.submit_watched(
        &refused,
        input(),
        IsolatedRunPlan {
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            deadline: IsolatedDeadline::NoDeadline,
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
            child: ChildOfRun::AnyChild,
        },
        watch,
    );
    let placement = tokio::time::timeout(ANSWER_WAIT, receipt.placement())
        .await
        .expect("an untold placement ends at once");

    assert!(
        matches!(
            submitted,
            Submitted::NotDispatched(NotRunCause::PoolStopping)
        ),
        "{submitted:?}"
    );
    assert_eq!(placement.placement(), ChildPlacement::NotPlaced);
    stop_pool(pool, spawner).await;
}
