//! The linger wakes of a worker: the notice that the arm of a claimed
//! wake-up entry owes on the entry's route (`perennial_route_<route_id>`,
//! payload: [`HELD_WAKE_UP_PAYLOAD`] and the workflow run id) goes to the seat
//! that holds the wake-up, as the stop notice router routes stops to the held
//! attempts.
//!
//! - A step end, a signal or a command that arms a wake-up entry that a
//!   worker claimed owes this notice; the route is one that the claiming
//!   worker serves, so the worker subscribes to the payloads of each
//!   wake-up route that it serves.
//! - A notice whose run this worker holds wakes that wake-up
//!   ([`LiveWakeUps::wake_run`]): a lingering wake-up runs its engine again
//!   in the same wake-up; a running one runs again after its suspend.
//! - The same channel carries the doorbells of the route, which ring the claim
//!   loops: they are counted and wake no seat.
//! - A reconnect of the listener, an overflow of a payload queue, or an empty
//!   payload (the database dropped owed notices of the channel) may have lost
//!   notices: every held wake-up is woken, and each reads its inbox again. A
//!   lost notice costs at most the linger time in any case:
//!   the suspend at the end of a linger tests the inbox.
//! - A listener that stopped ends the router; lingering wake-ups then
//!   suspend at the end of their linger time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::task::Poll;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::cancel_router::{LiveWakeUps, WakeUpSignalRouting};
use perennial_core_db::db::{PayloadEvent, PayloadSubscription};
use perennial_core_store::broker::doorbells::{route_doorbell_channel, HELD_WAKE_UP_PAYLOAD};
use perennial_core_store::broker::process_listener::{
    default_payload_capacity, ChannelSubscriptionRefused, ProcessListener,
};

/// The payload subscriptions of the wake-up routes that a worker serves.
pub(crate) struct LingerWakeNotices {
    subscriptions: Vec<PayloadSubscription>,
}

impl LingerWakeNotices {
    /// The notices of a worker that serves no wake-up route.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn of_no_route() -> Self {
        Self {
            subscriptions: Vec::new(),
        }
    }

    /// Subscribes, on `listener`, to the payloads of the channel of each
    /// wake-up route of `route_ids`.
    ///
    /// Errors: [`ChannelSubscriptionRefused`] of the first channel that the
    /// listener refuses; the subscriptions made before it are dropped.
    pub(crate) async fn subscribe(
        listener: &ProcessListener,
        route_ids: &BTreeSet<i32>,
    ) -> Result<Self, ChannelSubscriptionRefused> {
        let mut subscriptions = Vec::with_capacity(route_ids.len());
        for &route_id in route_ids {
            let channel = route_doorbell_channel(route_id);
            match listener
                .subscribe_payloads(channel.clone(), default_payload_capacity())
                .await
            {
                Ok(subscription) => subscriptions.push(subscription),
                Err(cause) => return Err(ChannelSubscriptionRefused { channel, cause }),
            }
        }
        Ok(Self { subscriptions })
    }
}

/// The notices that the router read, by what it did with each.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LingerWakeRoutes {
    /// A seat of this worker held the run: the wake went to it.
    pub routed: u64,
    /// No seat of this worker held the run (a wake-up of another worker, or one
    /// that ended).
    pub not_held: u64,
    /// The payload was a doorbell of the route: it names no held wake-up and
    /// wakes no seat.
    pub doorbells: u64,
    /// The payload began as one for a held wake-up and named no run.
    pub unreadable: u64,
    /// The wakes of every held wake-up after a reconnect, an overflow or an
    /// empty payload.
    pub woken_after_gap: u64,
}

/// How the router of the linger wakes ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LingerWakeEnd {
    /// The stop came before the worker served: the router did not run.
    NotRun,
    /// The router ran until the serve stop.
    RanUntilTheStop(LingerWakeRoutes),
    /// The listener stopped while the router ran (it was closed): lingering
    /// wake-ups suspend at the end of their linger time.
    ListenerStopped(LingerWakeRoutes),
    /// The router panicked: its death is reported by the run end.
    Panicked,
}

/// Routes the notices of `notices` to the wake-ups of `live` until `stop`.
pub(crate) async fn route_linger_wakes(
    notices: Arc<LingerWakeNotices>,
    live: LiveWakeUps,
    stop: CancellationToken,
) -> LingerWakeEnd {
    let mut routes = LingerWakeRoutes::default();
    loop {
        let event = tokio::select! {
            biased;
            () = stop.cancelled() => return LingerWakeEnd::RanUntilTheStop(routes),
            event = next_event(&notices.subscriptions) => event,
        };
        match event {
            PayloadEvent::Payload(payload) => route_payload(&payload, &live, &mut routes),
            PayloadEvent::Gap | PayloadEvent::Overflowed => wake_after_gap(&live, &mut routes),
            PayloadEvent::Stopped => {
                tracing::error!(
                    "the listener of the linger wakes stopped; a lingering wake-up suspends at \
                     the end of its linger time"
                );
                return LingerWakeEnd::ListenerStopped(routes);
            }
        }
    }
}

/// Wakes every held wake-up, because notices may be lost, and counts them.
fn wake_after_gap(live: &LiveWakeUps, routes: &mut LingerWakeRoutes) {
    let woken = u64::try_from(live.wake_all()).unwrap_or(u64::MAX);
    routes.woken_after_gap = routes.woken_after_gap.saturating_add(woken);
}

/// Routes the wake of the held wake-up that `payload` names, and counts it. A
/// doorbell of the route is counted and wakes nobody. The empty payload stands
/// for the owed notices of the channel that the database dropped: it is a gap.
fn route_payload(payload: &str, live: &LiveWakeUps, routes: &mut LingerWakeRoutes) {
    if payload.is_empty() {
        wake_after_gap(live, routes);
        return;
    }
    let Some(run) = payload.strip_prefix(HELD_WAKE_UP_PAYLOAD) else {
        routes.doorbells = routes.doorbells.saturating_add(1);
        return;
    };
    match Uuid::parse_str(run) {
        Ok(run) => match live.wake_run(run) {
            WakeUpSignalRouting::Routed => routes.routed = routes.routed.saturating_add(1),
            WakeUpSignalRouting::NotHeld => routes.not_held = routes.not_held.saturating_add(1),
        },
        Err(refused) => {
            tracing::warn!(
                payload,
                "a notice for a held wake-up names no workflow run ({refused}); it is ignored"
            );
            routes.unreadable = routes.unreadable.saturating_add(1);
        }
    }
}

/// The first event of any of `subscriptions`. With none it never returns.
async fn next_event(subscriptions: &[PayloadSubscription]) -> PayloadEvent {
    std::future::poll_fn(|context| {
        for subscription in subscriptions {
            if let Poll::Ready(event) = subscription.poll_recv(context) {
                return Poll::Ready(event);
            }
        }
        Poll::Pending
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::cancel_router::{CancelBell, WakeUpFenceKey, WakeUpSignal};
    use perennial_core_model::core::task::execution::ExecutionMode;

    /// A payload that names a held run wakes its wake-up; one that names
    /// another run, or no run, is counted and changes nothing.
    #[test]
    fn a_notice_wakes_the_held_wake_up_of_its_run_only() {
        let live = LiveWakeUps::default();
        let run = Uuid::from_u128(9);
        let held = live
            .hold(
                ExecutionMode::Isolated,
                WakeUpFenceKey::new(run, 4),
                CancelBell::default(),
                None,
            )
            .expect("the registry is open");
        let mut routes = LingerWakeRoutes::default();
        route_payload(&format!("held:{run}"), &live, &mut routes);
        route_payload(&format!("held:{}", Uuid::from_u128(10)), &live, &mut routes);
        route_payload("held:not a run", &live, &mut routes);
        assert_eq!(
            routes,
            LingerWakeRoutes {
                routed: 1,
                not_held: 1,
                doorbells: 0,
                unreadable: 1,
                woken_after_gap: 0,
            }
        );
        assert_eq!(held.take_signal(), Some(WakeUpSignal::LingerWake));
        assert_eq!(held.take_signal(), None);
    }

    /// Each doorbell of a route is counted and wakes no seat, also the one of an
    /// armed entry, which names its run.
    #[test]
    fn a_doorbell_of_the_route_is_counted_and_wakes_no_seat() {
        let live = LiveWakeUps::default();
        let mut routes = LingerWakeRoutes::default();
        let armed = Uuid::from_u128(9).to_string();
        for payload in ["send", "start", "queue_resumed", armed.as_str()] {
            route_payload(payload, &live, &mut routes);
        }
        assert_eq!(
            routes,
            LingerWakeRoutes {
                routed: 0,
                not_held: 0,
                doorbells: 4,
                unreadable: 0,
                woken_after_gap: 0,
            }
        );
    }

    /// The empty payload stands for the notices that the database dropped, so
    /// every held wake-up reads its inbox again.
    #[test]
    fn an_empty_payload_wakes_every_held_wake_up() {
        let live = LiveWakeUps::default();
        let held = live
            .hold(
                ExecutionMode::Isolated,
                WakeUpFenceKey::new(Uuid::from_u128(9), 4),
                CancelBell::default(),
                None,
            )
            .expect("the registry is open");
        let mut routes = LingerWakeRoutes::default();
        route_payload("", &live, &mut routes);
        assert_eq!(
            routes,
            LingerWakeRoutes {
                routed: 0,
                not_held: 0,
                doorbells: 0,
                unreadable: 0,
                woken_after_gap: 1,
            }
        );
        assert_eq!(held.take_signal(), Some(WakeUpSignal::LingerWake));
    }

    /// Exact-count test: `next_event` polls all payload subscriptions
    /// directly with 0 `Vec` / 0 `Box::pin` allocations per wake.
    #[tokio::test(flavor = "current_thread")]
    async fn next_event_polls_subscriptions_with_zero_heap_allocs() {
        use perennial_core_db::db::{ConnectPurpose, PayloadFilter, WakeEvent};
        use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;
        use perennial_core_store::test_support::TestDatabase;
        use std::time::Duration;

        let database = TestDatabase::create_empty().await;
        let listener = ProcessListener::on_session_url(
            database.url(),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let route_ids: BTreeSet<i32> = (1..=8).collect();
        let notices = LingerWakeNotices::subscribe(&listener, &route_ids)
            .await
            .expect("subscribe 8 routes");
        let marker = listener
            .subscribe_wake(
                perennial_core_store::broker::process_listener::fixed_channel(
                    "perennial_linger_wk08_marker",
                ),
                PayloadFilter::AnyPayload,
            )
            .await
            .expect("subscribe marker");

        let mut batch = String::from("BEGIN;");
        for id in 1..=8 {
            batch.push_str(&format!(
                "SELECT pg_notify('perennial_route_{id}', 'send');"
            ));
        }
        batch.push_str("COMMIT;");
        database
            .client()
            .batch_execute(&batch)
            .await
            .expect("send payloads");
        database
            .client()
            .batch_execute("SELECT pg_notify('perennial_linger_wk08_marker', 'x')")
            .await
            .expect("send marker");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), marker.recv()).await,
            Ok(WakeEvent::Notified)
        );

        let before = alloc_count_of_this_thread();
        for _ in 0..8 {
            let event = next_event(&notices.subscriptions).await;
            assert!(matches!(event, PayloadEvent::Payload(ref s) if s == "send"));
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "8 next_event() calls across 8 subscriptions must make 0 heap allocations, got {allocs}"
        );

        drop((notices, marker, listener));
        database.drop().await;
    }
}
