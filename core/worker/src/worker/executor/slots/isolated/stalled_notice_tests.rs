//! A notice to a run whose isolated child does not read its socket: the word of
//! the worker's drain, and the stop of the timeout. The child is a real process,
//! and its socket is full; the clock is paused, so each bound passes at once.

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

use super::{first_answer_of_sent_run, CancelWatch, FirstAnswer, RunClock, SentRun, SentRunWait};
use crate::worker::cancel_router::{AttemptFenceKey, CancelBell, LiveDispatches};
use crate::worker::executor::protocol::{CancelGraceMicros, TaskTimeoutMicros};
use crate::worker::executor::slots::board::PoolBoard;
use crate::worker::executor::slots::pool::IsolatedPool;
use crate::worker::executor::slots::scripted::{
    child_with_a_full_socket, isolated_config, layout, shell, task, SPAWNER_STOP_WAIT,
};
use crate::worker::executor::supervisor::{FrameWait, SendFailure, Spawner, SpawnerStopReport};
use perennial_core_model::core::task::execution::ExecutionMode;

/// A deadline far past the write bound of a frame.
const FAR_DEADLINE_MICROS: u64 = 3_600_000_000;
/// The grace of the runs. It is shorter than the write bound of a frame.
const GRACE_MICROS: u64 = 2_000_000;

/// Whether the worker of a run stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Worker {
    Serves,
    Stops,
}

/// What the slot gets for a run with the timeout `timeout` whose child takes no
/// byte, and the time that it waited on the paused clock.
async fn wait_for_a_silent_child(worker: Worker, timeout: u64) -> (SentRunWait, Duration) {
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
    let claimed = task(1, ExecutionMode::Isolated);
    let bell = CancelBell::default();
    let key = AttemptFenceKey::new(claimed.task_id, claimed.claim_generation);
    let held = live
        .hold(key, bell.clone(), None)
        .expect("the registry is open");
    match worker {
        Worker::Serves => {}
        Worker::Stops => pool.shared().board.begin_stop(),
    }
    let run = SentRun {
        task_id: claimed.task_id,
        log: claimed.log(),
        timeout: Some(TaskTimeoutMicros::new(timeout).unwrap()),
        grace: CancelGraceMicros::new(GRACE_MICROS).unwrap(),
    };
    tokio::time::pause();
    let sent_at = tokio::time::Instant::now();

    let watch = CancelWatch::Watching(&bell, &held);
    let wait = first_answer_of_sent_run(pool.shared(), &mut channel, &run, watch).await;

    let waited = sent_at.elapsed();
    tokio::time::resume();
    let _exit = channel.dispose_lost().await;
    let _report = pool.stop(Duration::from_secs(5)).await;
    assert_eq!(
        spawner.stop(SPAWNER_STOP_WAIT),
        SpawnerStopReport::AllReaped
    );
    (wait, waited)
}

/// The worker stops while a run is in flight, and the child of the run takes
/// no byte. The notice stalls, so a part of it can be on the socket: the wait
/// ends with that failure, and the slot kills the child for it. It does not
/// wait on for a child that can read no frame any more.
#[tokio::test]
async fn a_drain_notice_that_stalls_ends_the_wait_for_the_run() {
    let (wait, _waited) = wait_for_a_silent_child(Worker::Stops, FAR_DEADLINE_MICROS).await;

    let SentRunWait::NoticeNotSent(failure) = wait else {
        panic!("the slot waits on for a child that took no notice");
    };
    assert_eq!(failure, SendFailure::TimedOut);
}

/// The timeout of a run passes, and its child takes no byte, so the body cannot
/// see the stop. The wait ends at the end of the grace, not at the longer write
/// bound of a frame, and it ends as a timeout, not as a failure of the frame.
#[tokio::test]
async fn a_stop_of_the_timeout_that_stalls_ends_the_wait_at_the_end_of_the_grace() {
    let timeout = 1_000_000;

    let (wait, waited) = wait_for_a_silent_child(Worker::Serves, timeout).await;

    assert!(
        matches!(
            wait,
            SentRunWait::Answer {
                first: FirstAnswer::Wait(FrameWait::Expired),
                clock: RunClock::GraceAfterDeadline { .. },
            }
        ),
        "the run ends by its timeout"
    );
    let end_of_grace = Duration::from_micros(timeout + GRACE_MICROS);
    assert!(
        waited >= end_of_grace && waited < end_of_grace + Duration::from_secs(1),
        "the wait took {waited:?}"
    );
}
