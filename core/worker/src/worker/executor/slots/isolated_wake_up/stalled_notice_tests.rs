//! The cancel of the worker's stop and a linger signal to a wake-up whose
//! isolated child does not read its socket. The child is a real process, and
//! its socket is full; the clock is paused, so the write bound passes at once.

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

use tokio::time::Instant;
use uuid::Uuid;

use super::{wait_for_end, HeldSignals, WakeUpWait};
use crate::worker::cancel_router::{CancelBell, LiveDispatches, WakeUpFenceKey};
use crate::worker::executor::slots::board::PoolBoard;
use crate::worker::executor::slots::pool::{IsolatedPool, PoolShared};
use crate::worker::executor::slots::scripted::{
    child_with_a_full_socket, isolated_config, layout, shell, SPAWNER_STOP_WAIT,
};
use crate::worker::executor::supervisor::{SendFailure, Spawner, SpawnerStopReport};
use perennial_core_model::core::task::execution::ExecutionMode;

/// A bound of the report far past the write bound of a frame.
const FAR_BOUND: Duration = Duration::from_secs(3_600);

/// The slot waits for the end of a wake-up whose child takes no byte, and
/// `ask` makes it send a frame. The frame stalls, so a part of it can be on the
/// socket: the wait ends with that failure, and the slot kills the child for
/// it.
async fn assert_a_stalled_frame_ends_the_wait(what: &str, ask: impl FnOnce(&PoolShared)) {
    let spawner = Spawner::start().unwrap();
    // A pool with no slot of its own: the test plays the slot.
    let pool = IsolatedPool::start(
        isolated_config(shell("exit 3")),
        Arc::new(PoolBoard::new(layout(0, 0, 0))),
        spawner.handle(),
        LiveDispatches::default(),
    );
    let mut channel = child_with_a_full_socket(&spawner).await;
    let bell = CancelBell::default();
    let held = pool
        .shared()
        .wake_ups
        .hold(
            ExecutionMode::Isolated,
            WakeUpFenceKey::new(Uuid::from_u128(7), 3),
            bell.clone(),
            None,
        )
        .expect("the registry is open");
    let signals = HeldSignals {
        held: &held,
        bell: &bell,
    };
    ask(pool.shared());
    tokio::time::pause();

    let until = Instant::now() + FAR_BOUND;
    let wait = wait_for_end(pool.shared(), &mut channel, &signals, until).await;

    let WakeUpWait::NoticeNotSent(failure) = wait else {
        panic!("the slot waits on for a child that did not take {what}");
    };
    assert_eq!(failure, SendFailure::TimedOut, "{what}");
    tokio::time::resume();
    let _exit = channel.dispose_lost().await;
    let _report = pool.stop(Duration::from_secs(5)).await;
    assert_eq!(
        spawner.stop(SPAWNER_STOP_WAIT),
        SpawnerStopReport::AllReaped
    );
}

#[tokio::test]
async fn a_stop_cancel_that_stalls_ends_the_wait_for_the_wake_up() {
    assert_a_stalled_frame_ends_the_wait("the cancel of the stop", |shared| {
        shared.board.begin_stop();
    })
    .await;
}

#[tokio::test]
async fn a_linger_signal_that_stalls_ends_the_wait_for_the_wake_up() {
    assert_a_stalled_frame_ends_the_wait("the linger signal", |shared| {
        let signalled = shared
            .wake_ups
            .preempt_lingering_of(ExecutionMode::Isolated);
        assert_eq!(signalled, 1);
    })
    .await;
}
