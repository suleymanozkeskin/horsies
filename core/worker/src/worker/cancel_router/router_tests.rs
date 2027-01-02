//! The stop notice router on a real listener (PostgreSQL 18.2) with a
//! scripted stop poll: a notice routes the stop that it names; an
//! unreadable notice, an overflow of the notice queue and each beat ring
//! poll the held attempts; a listener that stopped leaves the polls after
//! each beat. Each test reads the stops that the router routed, by what
//! found each.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use perennial_core_db::db::{ConnectPurpose, PayloadFilter, QueueCapacity, WakeEvent};
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;
use perennial_core_store::broker::claims::StopRequestFacts;
use perennial_core_store::broker::process_listener::{fixed_channel, ProcessListener};
use perennial_core_store::test_support::TestDatabase;

/// The longest wait for a routed stop.
const ROUTE_WAIT: Duration = Duration::from_secs(10);
/// The pause between two reads of the held attempts.
const POLL: Duration = Duration::from_millis(20);

/// A stop poll that answers each key of `stopped` with a stop request of
/// the operator, and every other key as running.
struct StoppedKeys {
    stopped: Vec<AttemptFenceKey>,
}

impl AttemptStopPoller for StoppedKeys {
    async fn poll_stop_states(
        &self,
        keys: &[AttemptFenceKey],
    ) -> Result<HashMap<AttemptFenceKey, AttemptStopState>, BrokerError> {
        Ok(keys
            .iter()
            .map(|&key| match self.stopped.contains(&key) {
                true => (
                    key,
                    AttemptStopState::StopRequested(StopRequestFacts {
                        stop_cause: AttemptStopCause::TaskRunCancel,
                        stop_requested_at: Utc::now(),
                    }),
                ),
                false => (key, AttemptStopState::Running),
            })
            .collect())
    }
}

/// The listener of the process on `database`.
fn listener_on(database: &TestDatabase) -> ProcessListener {
    ProcessListener::on_session_url(
        database.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
}

/// Sends a stop notice with `payload` on `database`.
async fn notify_stop(database: &TestDatabase, payload: &str) {
    let _sent = database
        .client()
        .execute("SELECT pg_notify($1, $2)", &[&CANCEL_CHANNEL, &payload])
        .await
        .expect("send the stop notice");
}

/// Waits until the held attempt `key` of `live` has a stop.
async fn until_stopped(live: &LiveDispatches, key: AttemptFenceKey) {
    let waited = tokio::time::timeout(ROUTE_WAIT, async {
        while live.unstopped_keys().contains(&key) {
            tokio::time::sleep(POLL).await;
        }
    })
    .await;
    assert!(
        waited.is_ok(),
        "the stop of {key:?} is routed within {ROUTE_WAIT:?}"
    );
}

/// A held attempt of a fresh key.
fn fresh_key(generation: i64) -> AttemptFenceKey {
    AttemptFenceKey::new(Uuid::new_v4(), generation)
}

/// Stops the router of `task` and returns what it routed.
async fn stop_router(stop: CancellationToken, task: JoinHandle<StopRoutes>) -> StopRoutes {
    stop.cancel();
    tokio::time::timeout(ROUTE_WAIT, task)
        .await
        .expect("the router stops within its bound")
        .expect("the router task ends")
}

#[tokio::test]
async fn a_stop_notice_routes_its_stop_and_an_unreadable_notice_polls_the_held_attempts() {
    let database = TestDatabase::create_empty().await;
    let listener = listener_on(&database);
    let subscription = listener
        .subscribe_payloads(fixed_channel(CANCEL_CHANNEL), default_capacity())
        .await
        .expect("subscribe the stop notices");
    let live = LiveDispatches::new();
    let (named, polled) = (fresh_key(1), fresh_key(2));
    let _held_named = live.hold(named, CancelBell::default(), None).expect("hold");
    let _held_polled = live
        .hold(polled, CancelBell::default(), None)
        .expect("hold");
    let poller = StoppedKeys {
        stopped: vec![polled],
    };
    let stop = CancellationToken::new();
    let task = spawn_cancel_router(
        subscription,
        live.clone(),
        Arc::new(poller),
        BeatBell::new(),
        stop.clone(),
    );

    notify_stop(
        &database,
        &format!("{} {} 3", named.task_run_id, named.claim_generation),
    )
    .await;
    until_stopped(&live, named).await;
    assert!(live.unstopped_keys().contains(&polled), "no poll ran yet");
    notify_stop(&database, "not a stop notice").await;
    until_stopped(&live, polled).await;

    let routes = stop_router(stop, task).await;
    assert_eq!(
        routes,
        StopRoutes {
            by_notice: 1,
            after_unreadable_notice: 1,
            ..StopRoutes::default()
        }
    );
    drop(listener);
    database.drop().await;
}

/// The payload queue size of the stop notices in these tests.
fn default_capacity() -> QueueCapacity {
    perennial_core_store::broker::process_listener::default_payload_capacity()
}

#[tokio::test]
async fn an_overflow_of_the_stop_notice_queue_polls_the_held_attempts() {
    let database = TestDatabase::create_empty().await;
    let listener = listener_on(&database);
    let subscription = listener
        .subscribe_payloads(
            fixed_channel(CANCEL_CHANNEL),
            QueueCapacity::new(1).expect("a queue of one"),
        )
        .await
        .expect("subscribe the stop notices");
    let marker = listener
        .subscribe_wake(
            fixed_channel("perennial_router_marker"),
            PayloadFilter::AnyPayload,
        )
        .await
        .expect("subscribe the marker");
    for generation in 1..=3 {
        let other = fresh_key(generation);
        notify_stop(
            &database,
            &format!("{} {}", other.task_run_id, other.claim_generation),
        )
        .await;
    }
    let _sent = database
        .client()
        .execute("SELECT pg_notify('perennial_router_marker', 'x')", &[])
        .await
        .expect("send the marker");
    assert_eq!(
        tokio::time::timeout(ROUTE_WAIT, marker.recv()).await,
        Ok(WakeEvent::Notified),
        "the notices before the marker are in the queue"
    );
    let live = LiveDispatches::new();
    let held = fresh_key(9);
    let _held = live.hold(held, CancelBell::default(), None).expect("hold");
    let stop = CancellationToken::new();
    let poller = StoppedKeys {
        stopped: vec![held],
    };
    let task = spawn_cancel_router(
        subscription,
        live.clone(),
        Arc::new(poller),
        BeatBell::new(),
        stop.clone(),
    );

    until_stopped(&live, held).await;
    let routes = stop_router(stop, task).await;
    assert_eq!(
        routes,
        StopRoutes {
            after_overflow: 1,
            ..StopRoutes::default()
        }
    );
    drop((marker, listener));
    database.drop().await;
}

/// A beat ring polls the held attempts; a listener that stopped ends the
/// router (a worker that serves reports the death of its router).
#[tokio::test]
async fn each_beat_ring_polls_the_held_attempts_and_a_stopped_listener_ends_the_router() {
    let database = TestDatabase::create_empty().await;
    let listener = listener_on(&database);
    let subscription = listener
        .subscribe_payloads(fixed_channel(CANCEL_CHANNEL), default_capacity())
        .await
        .expect("subscribe the stop notices");
    let live = LiveDispatches::new();
    let first = fresh_key(1);
    let _held_first = live.hold(first, CancelBell::default(), None).expect("hold");
    let beats = BeatBell::new();
    let stop = CancellationToken::new();
    let poller = StoppedKeys {
        stopped: vec![first],
    };
    let task = spawn_cancel_router(
        subscription,
        live.clone(),
        Arc::new(poller),
        beats.clone(),
        stop.clone(),
    );

    beats.ring();
    until_stopped(&live, first).await;
    listener.close_shared_for_test().await;
    let routes = tokio::time::timeout(ROUTE_WAIT, task)
        .await
        .expect("the router ends when its listener stopped")
        .expect("the router task ends");
    assert_eq!(
        routes,
        StopRoutes {
            after_beat: 1,
            ..StopRoutes::default()
        }
    );
    assert!(!stop.is_cancelled(), "the router ended with no stop");
    database.drop().await;
}
