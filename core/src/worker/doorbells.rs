//! The claim wakes of a worker: the doorbell of each claim route that it
//! serves and the queue pause notice, each one wake subscription on the
//! process listener.
//!
//! - A doorbell is the notice channel of one claim route,
//!   `horsies_route_<route_id>` ([`route_doorbell_channel`]). Each write that
//!   makes an entry of the route claimable owes a notice on it: a send, a
//!   retry, a workflow start, an armed wake-up, a queue resume. The payload
//!   names the entry or the cause; the claim loop reads none of it.
//! - The queue pause notice ([`QUEUE_PAUSE_NOTICE_CHANNEL`], payload
//!   `<queue_id>:paused` or `<queue_id>:resumed`) wakes one claim turn. The
//!   claim gate of a paused queue is in every claim statement, so that turn
//!   reads the state of the queue in its own snapshot; the worker keeps no
//!   copy of it.
//! - A wake subscription holds at most one pending signal, so a burst of
//!   notices on one channel wakes the claim loop once. After a wake the loop
//!   takes at most [`DOORBELLS_TAKEN_PER_WAKE`] more pending signals with no
//!   wait, so one claim turn answers a burst on several routes.
//! - A reconnect of the listener reads as a gap on every subscription: the
//!   notices sent while it was down are lost, so the loop runs a claim turn.
//!   [`CLAIM_POLL_INTERVAL`] stays the safety poll of a notice lost in any
//!   other way.
//! - A listener that stopped (it was closed) rings no doorbell again; the
//!   claim loop then claims at its safety poll alone.
//!
//! [`DOORBELLS_TAKEN_PER_WAKE`]: crate::worker::config::DOORBELLS_TAKEN_PER_WAKE
//! [`CLAIM_POLL_INTERVAL`]: crate::worker::config::CLAIM_POLL_INTERVAL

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
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::Poll;

use crate::broker::process_listener::{fixed_channel, ChannelSubscriptionRefused, ProcessListener};
use crate::broker::queue_pauses::QUEUE_PAUSE_NOTICE_CHANNEL;
use crate::db::{ChannelName, PayloadFilter, PendingWake, WakeEvent, WakeSubscription};

#[cfg(test)]
mod tests;

/// The prefix of the doorbell channel of a claim route; the route id
/// follows it.
pub const ROUTE_DOORBELL_PREFIX: &str = "horsies_route_";

/// The doorbell channel of claim route `route_id`: at most 25 bytes, within
/// the channel limit. Pure.
pub(crate) fn route_doorbell_channel(route_id: i32) -> ChannelName {
    fixed_channel(&format!("{ROUTE_DOORBELL_PREFIX}{route_id}"))
}

/// What woke the claim loop from its claim wakes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimWake {
    /// A doorbell of a served route, or a queue pause notice, rang.
    Rang,
    /// The listener reconnected: notices may have been lost.
    Reconnected,
    /// The listener stopped: no claim wake comes again.
    ListenerStopped,
}

impl ClaimWake {
    /// The claim wake of a listener event. Pure.
    const fn of_event(event: WakeEvent) -> Self {
        match event {
            WakeEvent::Notified => Self::Rang,
            WakeEvent::Gap => Self::Reconnected,
            WakeEvent::Stopped => Self::ListenerStopped,
        }
    }
}

/// One pending wait of [`ClaimWakes::next`].
type ChannelWait<'a> = Pin<Box<dyn Future<Output = WakeEvent> + Send + 'a>>;

/// The claim wakes of a worker.
pub(crate) enum ClaimWakes {
    /// One wake subscription per channel: the doorbells of the served
    /// routes, then the queue pause notice.
    Listening(Vec<WakeSubscription>),
    /// The listener stopped: the claim loop claims at its safety poll alone.
    ListenerStopped,
}

impl ClaimWakes {
    /// Subscribes, on `listener`, to the doorbell of each route of
    /// `route_ids` and to the queue pause notice.
    ///
    /// Errors: [`ChannelSubscriptionRefused`] of the first channel that the
    /// listener refuses (for example past its subscription limit); the
    /// channels subscribed before it are unsubscribed.
    pub(crate) async fn subscribe(
        listener: &ProcessListener,
        route_ids: &BTreeSet<i32>,
    ) -> Result<Self, ChannelSubscriptionRefused> {
        let channels = route_ids
            .iter()
            .map(|&route_id| route_doorbell_channel(route_id))
            .chain(std::iter::once(fixed_channel(QUEUE_PAUSE_NOTICE_CHANNEL)));
        let mut subscriptions = Vec::with_capacity(route_ids.len().saturating_add(1));
        for channel in channels {
            match listener
                .subscribe_wake(channel.clone(), PayloadFilter::AnyPayload)
                .await
            {
                Ok(subscription) => subscriptions.push(subscription),
                Err(cause) => return Err(ChannelSubscriptionRefused { channel, cause }),
            }
        }
        Ok(Self::Listening(subscriptions))
    }

    /// Waits for the next claim wake of any channel. Cancel-safe: a wait that
    /// is dropped before it returns leaves each pending signal pending. Once
    /// the listener stopped it never returns.
    pub(crate) async fn next(&self) -> ClaimWake {
        match self {
            Self::Listening(subscriptions) => next_of(subscriptions).await,
            Self::ListenerStopped => std::future::pending().await,
        }
    }

    /// Takes at most `bound` signals that are already pending, with no wait,
    /// and returns how many it took: the doorbells that rang, and the gaps of
    /// a reconnect, that the next claim turn answers too.
    pub(crate) fn take_pending(&self, bound: NonZeroUsize) -> usize {
        match self {
            Self::Listening(subscriptions) => take_pending_of(subscriptions, bound),
            Self::ListenerStopped => 0,
        }
    }

    /// The listener stopped: drops every subscription; the claim wakes ring
    /// no more.
    pub(crate) fn note_listener_stopped(&mut self) {
        *self = Self::ListenerStopped;
    }
}

/// The first event of any of `subscriptions`. With none it never returns.
async fn next_of(subscriptions: &[WakeSubscription]) -> ClaimWake {
    let mut waits: Vec<ChannelWait<'_>> = subscriptions
        .iter()
        .map(|subscription| Box::pin(subscription.recv()) as ChannelWait<'_>)
        .collect();
    let event = std::future::poll_fn(|context| {
        for wait in &mut waits {
            if let Poll::Ready(event) = wait.as_mut().poll(context) {
                return Poll::Ready(event);
            }
        }
        Poll::Pending
    })
    .await;
    ClaimWake::of_event(event)
}

/// Takes at most `bound` pending signals of `subscriptions`, in their
/// order, with no wait; a stopped subscription counts none.
fn take_pending_of(subscriptions: &[WakeSubscription], bound: NonZeroUsize) -> usize {
    let mut taken = 0_usize;
    for subscription in subscriptions {
        if taken >= bound.get() {
            break;
        }
        match subscription.take_pending() {
            PendingWake::Taken(WakeEvent::Notified | WakeEvent::Gap) => taken += 1,
            PendingWake::Taken(WakeEvent::Stopped) | PendingWake::NothingPending => {}
        }
    }
    taken
}
