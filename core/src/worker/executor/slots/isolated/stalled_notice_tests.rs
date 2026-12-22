//! The notice of the worker's drain to a run whose isolated child does not
//! read its socket. The child is a real process, and its socket is full; the
//! clock is paused, so the write bound passes at once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use super::{first_answer_of_sent_run, CancelWatch, SentRunWait};
use crate::worker::cancel_router::{AttemptFenceKey, CancelBell, LiveDispatches};
use crate::worker::executor::protocol::TaskTimeoutMicros;
use crate::worker::executor::slots::board::PoolBoard;
use crate::worker::executor::slots::dispatch::ExecutionMode;
use crate::worker::executor::slots::pool::IsolatedPool;
use crate::worker::executor::slots::scripted::{
    child_with_a_full_socket, isolated_config, layout, shell, task, SPAWNER_STOP_WAIT,
};
use crate::worker::executor::supervisor::{SendFailure, Spawner, SpawnerStopReport};

/// A deadline far past the write bound of a frame.
const FAR_DEADLINE_MICROS: u64 = 3_600_000_000;

/// The worker stops while a run is in flight, and the child of the run takes
/// no byte. The notice stalls, so a part of it can be on the socket: the wait
/// ends with that failure, and the slot kills the child for it. It does not
/// wait on for a child that can read no frame any more.
#[tokio::test]
async fn a_drain_notice_that_stalls_ends_the_wait_for_the_run() {
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    // A pool with no slot of its own: the test plays the slot.
    let pool = IsolatedPool::start(
        isolated_config(shell("exit 3")),
        Arc::new(PoolBoard::new(layout(0, 0, 0))),
        spawner.handle(),
        live.clone(),
    );
    let mut channel = child_with_a_full_socket(&spawner).await;
    let run = task(1, ExecutionMode::Isolated);
    let bell = CancelBell::default();
    let held = live
        .hold(
            AttemptFenceKey::new(run.task_id, run.claim_generation),
            bell.clone(),
            None,
        )
        .expect("the registry is open");
    pool.shared().board.begin_stop();
    tokio::time::pause();

    let wait = first_answer_of_sent_run(
        pool.shared(),
        &mut channel,
        run.task_id,
        Some(TaskTimeoutMicros::new(FAR_DEADLINE_MICROS).unwrap()),
        CancelWatch::Watching(&bell, &held),
    )
    .await;

    let SentRunWait::NoticeNotSent(failure) = wait else {
        panic!("the slot waits on for a child that took no notice");
    };
    assert_eq!(failure, SendFailure::TimedOut);
    tokio::time::resume();
    let _exit = channel.dispose_lost().await;
    let _report = pool.stop(Duration::from_secs(5)).await;
    assert_eq!(
        spawner.stop(SPAWNER_STOP_WAIT),
        SpawnerStopReport::AllReaped
    );
}
