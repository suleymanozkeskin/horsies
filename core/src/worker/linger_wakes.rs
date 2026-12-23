//! The linger wakes of a worker: the notice that the arm of a claimed
//! wake-up entry owes on the entry's route (`horsies_route_<route_id>`,
//! payload: the workflow run id) goes to the seat that holds the wake-up,
//! as the stop notice router routes stops to the held attempts.
//!
//! - A step end, a signal or a command that arms a wake-up entry that a
//!   worker claimed owes this notice; the route is one that the claiming
//!   worker serves, so the worker subscribes to the payloads of each
//!   wake-up route that it serves.
//! - A notice whose run this worker holds wakes that wake-up
//!   ([`LiveWakeUps::wake_run`]): a lingering wake-up runs its engine again
//!   in the same wake-up; a running one runs again after its suspend.
//! - The same channel carries the doorbell of an armed waiting entry: its
//!   run is held by no seat, and the notice is counted as not held.
//! - It also carries the doorbells that name no run: a send, a start, a
//!   queue that was resumed, and the number of the route itself when a place
//!   on the route is free again.
//! - A reconnect of the listener, an overflow of a payload queue, or the
//!   empty notice of the owed notices that the database dropped, may have
//!   lost notices: every held wake-up is woken, and each reads its inbox
//!   again. A lost notice costs at most the linger time in any case:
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
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::process_listener::{
    ChannelSubscriptionRefused, ProcessListener, default_payload_capacity,
};
use crate::db::{PayloadEvent, PayloadSubscription};
use crate::worker::cancel_router::{LiveWakeUps, WakeUpSignalRouting};
use crate::worker::doorbells::route_doorbell_channel;

/// The payload subscriptions of the wake-up routes that a worker serves.
pub(crate) struct LingerWakeNotices {
    subscriptions: Vec<PayloadSubscription>,
}

impl LingerWakeNotices {
    /// The notices of a worker that serves no wake-up route.
    #[cfg(test)]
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
    /// No seat of this worker held the run (the doorbell of an armed
    /// waiting entry, or a wake-up that ended).
    pub not_held: u64,
    /// The payload was a doorbell of the route channel ([`RouteDoorbell`]):
    /// it names no run and wakes no seat.
    pub doorbells: u64,
    /// The payload was neither a doorbell nor a run id.
    pub unreadable: u64,
    /// The wakes of every held wake-up after a reconnect, an overflow or an
    /// empty notice.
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

/// The notices on a route channel that ring the doorbell of the workers that
/// serve the route, with no run to wake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RouteDoorbell {
    /// A task send made work.
    Send,
    /// A workflow start or a step start made work.
    Start,
    /// The queue of the route was resumed.
    QueueResumed,
    /// The number of the route: a place on it is free again, or its entries
    /// wait again.
    RouteNumber,
}

impl RouteDoorbell {
    /// The doorbell that `payload` is, when it is one. Pure.
    fn from_payload(payload: &str) -> Option<Self> {
        match payload {
            "send" => Some(Self::Send),
            "start" => Some(Self::Start),
            "queue_resumed" => Some(Self::QueueResumed),
            other => other.parse::<i32>().ok().map(|_route_id| Self::RouteNumber),
        }
    }
}

/// Wakes every held wake-up, because notices may be lost, and counts them.
fn wake_after_gap(live: &LiveWakeUps, routes: &mut LingerWakeRoutes) {
    let woken = u64::try_from(live.wake_all()).unwrap_or(u64::MAX);
    routes.woken_after_gap = routes.woken_after_gap.saturating_add(woken);
}

/// Routes the wake of the run that `payload` names, and counts it. A
/// doorbell is counted and wakes nobody. The empty payload stands for the
/// owed notices of the channel that the database dropped: it is a gap.
fn route_payload(payload: &str, live: &LiveWakeUps, routes: &mut LingerWakeRoutes) {
    if payload.is_empty() {
        wake_after_gap(live, routes);
        return;
    }
    if let Some(_doorbell) = RouteDoorbell::from_payload(payload) {
        routes.doorbells = routes.doorbells.saturating_add(1);
        return;
    }
    match Uuid::parse_str(payload) {
        Ok(run) => match live.wake_run(run) {
            WakeUpSignalRouting::Routed => routes.routed = routes.routed.saturating_add(1),
            WakeUpSignalRouting::NotHeld => routes.not_held = routes.not_held.saturating_add(1),
        },
        Err(refused) => {
            tracing::warn!(
                payload,
                "a notice on a wake-up route is neither a doorbell nor a workflow run id \
                 ({refused}); it is ignored"
            );
            routes.unreadable = routes.unreadable.saturating_add(1);
        }
    }
}

/// One pending wait of [`next_event`].
type ChannelWait<'a> = Pin<Box<dyn Future<Output = PayloadEvent> + Send + 'a>>;

/// The first event of any of `subscriptions`. With none it never returns.
async fn next_event(subscriptions: &[PayloadSubscription]) -> PayloadEvent {
    let mut waits: Vec<ChannelWait<'_>> = subscriptions
        .iter()
        .map(|subscription| Box::pin(subscription.recv()) as ChannelWait<'_>)
        .collect();
    std::future::poll_fn(|context| {
        for wait in &mut waits {
            if let Poll::Ready(event) = wait.as_mut().poll(context) {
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
    use crate::worker::executor::slots::ExecutionMode;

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
        route_payload(&run.to_string(), &live, &mut routes);
        route_payload(&Uuid::from_u128(10).to_string(), &live, &mut routes);
        route_payload("not a run", &live, &mut routes);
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

    /// Each doorbell that horsies sends on a route channel is counted as one,
    /// and a payload that is neither a doorbell nor a run id is unreadable.
    #[test]
    fn each_doorbell_is_counted_and_a_stray_payload_is_unreadable() {
        let live = LiveWakeUps::default();
        let mut routes = LingerWakeRoutes::default();
        route_payload("send", &live, &mut routes);
        route_payload("start", &live, &mut routes);
        route_payload("queue_resumed", &live, &mut routes);
        route_payload("17", &live, &mut routes);
        route_payload("starts", &live, &mut routes);
        assert_eq!(
            routes,
            LingerWakeRoutes {
                routed: 0,
                not_held: 0,
                doorbells: 4,
                unreadable: 1,
                woken_after_gap: 0,
            }
        );
    }

    /// The empty notice stands for the notices that the database dropped, so
    /// every held wake-up reads its inbox again.
    #[test]
    fn an_empty_notice_wakes_every_held_wake_up() {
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
}
