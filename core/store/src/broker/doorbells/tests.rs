//! The claim wakes of a worker: the doorbell channel of a route fits the
//! channel limit; on a real listener (PostgreSQL 18.2), a burst of notices
//! on several doorbells and the queue pause notice wakes once and a wake
//! takes at most its bound of the pending ones, noting the budget of each
//! task route that rang; a listener that stopped wakes once as stopped,
//! and then never again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::time::Duration;

use super::*;
use crate::test_support::TestDatabase;
use perennial_core_db::db::{ConnectPurpose, MAX_CHANNEL_NAME_BYTES};
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

/// The longest wait for a notice.
const NOTICE_WAIT: Duration = Duration::from_secs(10);
/// The channel whose notice tells a test that the notices before it
/// arrived.
const MARKER_CHANNEL: &str = "perennial_doorbell_marker";

fn bound(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("a bound above 0")
}

#[test]
fn the_doorbell_of_a_route_is_its_channel_within_the_channel_limit() {
    assert_eq!(route_doorbell_channel(7).as_str(), "perennial_route_7");
    let widest = route_doorbell_channel(i32::MAX);
    assert_eq!(widest.as_str(), "perennial_route_2147483647");
    assert!(widest.as_str().len() <= MAX_CHANNEL_NAME_BYTES);
}

/// The listener of the process on `database`.
fn listener_on(database: &TestDatabase) -> ProcessListener {
    ProcessListener::on_session_url(
        database.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
}

/// Sends a notice on each of `channels`, twice, in one transaction, then the
/// marker in its own transaction, and waits for the marker on `marker`: the
/// notices before it arrived, in their commit order.
async fn notify_then_mark(database: &TestDatabase, channels: &[&str], marker: &WakeSubscription) {
    let mut statements = String::from("BEGIN;");
    for channel in channels {
        for payload in ["first", "second"] {
            statements.push_str(&format!("SELECT pg_notify('{channel}', '{payload}');"));
        }
    }
    statements.push_str("COMMIT;");
    database
        .client()
        .batch_execute(&statements)
        .await
        .expect("send the notices");
    database
        .client()
        .batch_execute(&format!("SELECT pg_notify('{MARKER_CHANNEL}', 'x')"))
        .await
        .expect("send the marker");
    assert_eq!(
        tokio::time::timeout(NOTICE_WAIT, marker.recv()).await,
        Ok(WakeEvent::Notified),
        "the marker arrives"
    );
}

/// The routes of the burst test: two task routes, one of each of two
/// budgets, and a wake-up route.
fn burst_routes() -> BTreeMap<i32, RingDemand> {
    [
        (3, RingDemand::AttemptOf(ExecutionMode::Isolated)),
        (5, RingDemand::AttemptOf(ExecutionMode::SharedAsync)),
        (8, RingDemand::WakeUpOf(ExecutionMode::Isolated)),
    ]
    .into_iter()
    .collect()
}

#[tokio::test]
async fn a_burst_on_several_doorbells_wakes_once_and_a_wake_takes_at_most_its_bound() {
    let database = TestDatabase::create_empty().await;
    let listener = listener_on(&database);
    let wakes = ClaimWakes::subscribe(&listener, &burst_routes(), &[])
        .await
        .expect("subscribe the claim wakes");
    let marker = listener
        .subscribe_wake(fixed_channel(MARKER_CHANNEL), PayloadFilter::AnyPayload)
        .await
        .expect("subscribe the marker");

    let channels = [
        "perennial_route_3",
        "perennial_route_5",
        "perennial_route_8",
        QUEUE_PAUSE_NOTICE_CHANNEL,
    ];
    notify_then_mark(&database, &channels, &marker).await;
    let first = tokio::time::timeout(NOTICE_WAIT, wakes.next())
        .await
        .expect("a wake comes");
    assert!(matches!(first, ClaimWake::Rang(_)), "{first:?}");
    let mut rung = RungTurns::default();
    let mut gap = ListenerGap::NoGap;
    note_wake(&mut rung, first);
    assert_eq!(
        wakes.take_pending(bound(1), &mut rung, &mut gap),
        1,
        "the bound holds"
    );
    assert_eq!(
        wakes.take_pending(bound(10), &mut rung, &mut gap),
        2,
        "each channel held one pending signal for its two notices"
    );
    assert_eq!(
        wakes.take_pending(bound(10), &mut rung, &mut gap),
        0,
        "nothing is left"
    );
    assert_eq!(gap, ListenerGap::NoGap, "no reconnect");
    assert!(rung.attempt_rang(ExecutionMode::Isolated));
    assert!(rung.attempt_rang(ExecutionMode::SharedAsync));
    assert!(!rung.attempt_rang(ExecutionMode::SharedThread));
    assert!(rung.wake_up_rang(ExecutionMode::Isolated));
    assert!(!rung.wake_up_rang(ExecutionMode::SharedAsync));
    assert!(rung.asks_every_turn(), "the pause notice names no route");

    drop((wakes, marker, listener));
    database.drop().await;
}

/// No claim can take a wake-up that a worker holds, so its notice rings no claim
/// loop. The doorbell of an armed entry on the same channel does.
#[tokio::test]
async fn the_notice_for_a_held_wake_up_rings_no_claim_loop() {
    let database = TestDatabase::create_empty().await;
    let listener = listener_on(&database);
    let wakes = ClaimWakes::subscribe(&listener, &burst_routes(), &[])
        .await
        .expect("subscribe the claim wakes");
    let marker = listener
        .subscribe_wake(fixed_channel(MARKER_CHANNEL), PayloadFilter::AnyPayload)
        .await
        .expect("subscribe the marker");
    let run = "0190a000-0000-7000-8000-000000000009";
    let mut taken = Vec::new();
    for payload in [format!("held:{run}"), run.to_owned()] {
        database
            .client()
            .batch_execute(&format!(
                "SELECT pg_notify('perennial_route_8', '{payload}'); \
                 SELECT pg_notify('{MARKER_CHANNEL}', 'x')"
            ))
            .await
            .expect("send the notices");
        assert_eq!(
            tokio::time::timeout(NOTICE_WAIT, marker.recv()).await,
            Ok(WakeEvent::Notified),
            "the marker arrives"
        );
        let (mut rung, mut gap) = (RungTurns::default(), ListenerGap::NoGap);
        taken.push(wakes.take_pending(bound(10), &mut rung, &mut gap));
    }
    assert_eq!(taken, [0, 1], "the held wake-up, then the armed entry");

    drop((wakes, marker, listener));
    database.drop().await;
}

#[tokio::test]
async fn a_stopped_listener_wakes_once_as_stopped_and_then_never_again() {
    let database = TestDatabase::create_empty().await;
    let listener = listener_on(&database);
    let routes: BTreeMap<i32, RingDemand> = [(1, RingDemand::EveryTurn)].into_iter().collect();
    let mut wakes = ClaimWakes::subscribe(&listener, &routes, &[])
        .await
        .expect("subscribe the claim wakes");

    listener.close_shared_for_test().await;
    assert_eq!(
        tokio::time::timeout(NOTICE_WAIT, wakes.next()).await,
        Ok(ClaimWake::ListenerStopped)
    );
    wakes.note_listener_stopped();
    assert!(
        tokio::time::timeout(Duration::ZERO, wakes.next())
            .await
            .is_err(),
        "a stopped listener never wakes the claim loop again"
    );
    assert_eq!(
        wakes.take_pending(
            bound(10),
            &mut RungTurns::default(),
            &mut ListenerGap::NoGap
        ),
        0
    );

    database.drop().await;
}

/// Exact-count test: `RungTurns` tracks all three execution modes in
/// `u8` bitmasks with 0 heap allocations.
#[test]
fn rung_turns_uses_zero_heap_allocs_for_all_modes() {
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    assert!(std::mem::size_of::<RungTurns>() <= 4);
    let before = alloc_count_of_this_thread();
    for _ in 0..1_000 {
        let mut rung = RungTurns::default();
        for mode in ExecutionMode::ALL {
            assert!(!rung.attempt_rang(mode));
            assert!(!rung.wake_up_rang(mode));
            rung.note_attempt_of(mode);
            rung.note_wake_up_of(mode);
            assert!(rung.attempt_rang(mode));
            assert!(rung.wake_up_rang(mode));
        }
        assert!(!rung.asks_every_turn());
        rung.note_every_turn();
        assert!(rung.asks_every_turn());
    }
    let allocs = alloc_count_of_this_thread() - before;
    assert_eq!(
        allocs, 0,
        "1,000 RungTurns cycles across all execution modes must make 0 heap allocations, got {allocs}"
    );
}

/// Exact-count test: `ClaimWakes::next` polls subscriptions directly
/// without allocating a `Vec` or `Box::pin` per channel on each wake.
#[tokio::test(flavor = "current_thread")]
async fn claim_wakes_next_allocates_zero_heap_blocks_across_many_wakes() {
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    let database = TestDatabase::create_empty().await;
    let listener = listener_on(&database);
    let routes: BTreeMap<i32, RingDemand> = (1..=16)
        .map(|route_id| (route_id, RingDemand::AttemptOf(ExecutionMode::Isolated)))
        .collect();
    let wakes = ClaimWakes::subscribe(&listener, &routes, &[])
        .await
        .expect("subscribe 16 routes");
    let marker = listener
        .subscribe_wake(fixed_channel(MARKER_CHANNEL), PayloadFilter::AnyPayload)
        .await
        .expect("subscribe marker");

    // Pre-notify all 16 routes so each of 16 `wakes.next()` calls resolves
    // across the 17 subscriptions (16 routes + queue pause notice).
    let channels: Vec<String> = (1..=16).map(|id| format!("perennial_route_{id}")).collect();
    let channel_refs: Vec<&str> = channels.iter().map(String::as_str).collect();
    notify_then_mark(&database, &channel_refs, &marker).await;

    let before = alloc_count_of_this_thread();
    for _ in 0..16 {
        let wake = wakes.next().await;
        assert_eq!(
            wake,
            ClaimWake::Rang(RingDemand::AttemptOf(ExecutionMode::Isolated))
        );
    }
    let allocs = alloc_count_of_this_thread() - before;
    assert_eq!(
        allocs, 0,
        "16 ClaimWakes::next() calls across 17 subscriptions must make 0 heap allocations, got {allocs}"
    );

    drop((wakes, marker, listener));
    database.drop().await;
}
