//! The claim wakes of a worker: the doorbell of each claim route that it
//! serves and the queue pause notice, each one wake subscription on the
//! process listener.
//!
//! - A doorbell is the notice channel of one claim route,
//!   `perennial_route_<route_id>` ([`route_doorbell_channel`]). Each write that
//!   makes an entry of the route claimable owes a notice on it: a send, a
//!   retry, a workflow start, an armed wake-up, a queue resume. The payload
//!   names the entry or the cause; the claim loop reads none of it.
//! - The same channel carries the notice for a wake-up that a worker holds
//!   claimed ([`HELD_WAKE_UP_PAYLOAD`]). No claim can take that entry, so the
//!   notice rings no claim loop; the linger wake router reads it
//!   ([`crate::worker::linger_wakes`]).
//! - Each subscription knows which claim turns its ring asks for
//!   ([`RingDemand`]): the doorbell of a route tells that an attempt or a
//!   wake-up of the budget that claims the route waits. The claim loop keeps
//!   what rang ([`RungTurns`]) and runs those turns. A budget with no free
//!   seat whose attempts rang asks its lingering wake-ups to suspend at once.
//! - The permit notices: `perennial_permits_queue_<queue_id>` and
//!   `perennial_permits_cluster` ([`PermitOwner`]). A permit of the queue or of
//!   the cluster became free, by the end of an attempt or a wake-up of any
//!   route and any worker. A worker hears the queues of its routes and the
//!   cluster, also when none has a cap: a later deploy can set one.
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

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::Poll;

use crate::broker::process_listener::{fixed_channel, ChannelSubscriptionRefused, ProcessListener};
use crate::broker::queue_pauses::QUEUE_PAUSE_NOTICE_CHANNEL;
use crate::db::{ChannelName, PayloadFilter, PendingWake, WakeEvent, WakeSubscription};
use crate::worker::executor::slots::ExecutionMode;

#[cfg(test)]
mod tests;

/// The prefix of the doorbell channel of a claim route; the route id
/// follows it.
pub const ROUTE_DOORBELL_PREFIX: &str = "perennial_route_";

/// The prefix of the permit channel of a queue; the queue id follows it.
pub const QUEUE_PERMITS_CHANNEL_PREFIX: &str = "perennial_permits_queue_";

/// The permit channel of the cluster.
pub const CLUSTER_PERMITS_CHANNEL: &str = "perennial_permits_cluster";

/// What a permit belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PermitOwner {
    Queue { queue_id: i16 },
    Cluster,
}

impl PermitOwner {
    /// The channel on which a free permit of this owner is told. Pure.
    fn channel(self) -> ChannelName {
        match self {
            Self::Queue { queue_id } => {
                fixed_channel(&format!("{QUEUE_PERMITS_CHANNEL_PREFIX}{queue_id}"))
            }
            Self::Cluster => fixed_channel(CLUSTER_PERMITS_CHANNEL),
        }
    }
}

/// The start of the payload of the notice for a wake-up that a worker holds
/// claimed (`perennial_arm_wake_up`); the workflow run id follows it.
pub(crate) const HELD_WAKE_UP_PAYLOAD: &str = "held:";

/// The doorbell channel of claim route `route_id`: at most 25 bytes, within
/// the channel limit. Pure.
pub(crate) fn route_doorbell_channel(route_id: i32) -> ChannelName {
    fixed_channel(&format!("{ROUTE_DOORBELL_PREFIX}{route_id}"))
}

/// What the ring of one claim wake subscription tells the claim loop: the
/// claim turns that can find work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RingDemand {
    /// The doorbell of a task route that the budget claims: an attempt of
    /// that budget waits to be claimed (a send, a retry, a queue resume).
    AttemptOf(ExecutionMode),
    /// The doorbell of a wake-up route that the budget claims: a wake-up of
    /// that budget waits to be claimed.
    WakeUpOf(ExecutionMode),
    /// The queue pause notice: it names no route, so every turn can find work.
    EveryTurn,
}

/// The claim turns that can find work since the last claim step: the budgets
/// whose doorbells rang or whose attempts became due (at most the three
/// budgets of each kind), and whether every turn is asked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RungTurns {
    attempts: BTreeSet<ExecutionMode>,
    wake_ups: BTreeSet<ExecutionMode>,
    others: OtherTurns,
}

/// What a claim step does with the turns that no doorbell named.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum OtherTurns {
    /// They run only for what their last run left.
    #[default]
    NotAsked,
    /// They run: a wake came that names no route.
    Asked,
}

impl RungTurns {
    /// Notes the ring of a subscription of `demand`.
    fn note(&mut self, demand: RingDemand) {
        match demand {
            RingDemand::AttemptOf(budget) => self.note_attempt_of(budget),
            RingDemand::WakeUpOf(budget) => self.note_wake_up_of(budget),
            RingDemand::EveryTurn => self.note_every_turn(),
        }
    }

    /// Notes that an attempt of `budget` waits to be claimed: the doorbell of
    /// one of its task routes rang, or a later due time of its attempts came.
    pub(crate) fn note_attempt_of(&mut self, budget: ExecutionMode) {
        let _new: bool = self.attempts.insert(budget);
    }

    /// Notes that a wake-up of `budget` can wait to be claimed: the doorbell of
    /// one of its wake-up routes rang, or a forgotten run left an entry.
    pub(crate) fn note_wake_up_of(&mut self, budget: ExecutionMode) {
        let _new: bool = self.wake_ups.insert(budget);
    }

    /// Notes that any turn can find work.
    pub(crate) fn note_every_turn(&mut self) {
        self.others = OtherTurns::Asked;
    }

    /// Whether a doorbell of a task route of `budget` rang, or an attempt of it
    /// became due. Pure.
    pub(crate) fn attempt_rang(&self, budget: ExecutionMode) -> bool {
        self.attempts.contains(&budget)
    }

    /// Whether a doorbell of a wake-up route of `budget` rang. Pure.
    pub(crate) fn wake_up_rang(&self, budget: ExecutionMode) -> bool {
        self.wake_ups.contains(&budget)
    }

    /// Whether every turn is asked. Pure.
    pub(crate) fn asks_every_turn(&self) -> bool {
        matches!(self.others, OtherTurns::Asked)
    }
}

/// What woke the claim loop from its claim wakes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimWake {
    /// A doorbell of a served route, or a queue pause notice, rang; what
    /// its ring tells.
    Rang(RingDemand),
    /// The listener reconnected: notices may have been lost.
    Reconnected,
    /// The listener stopped: no claim wake comes again.
    ListenerStopped,
}

impl ClaimWake {
    /// The claim wake of a listener event on a subscription of `demand`.
    /// Pure.
    const fn of_event(event: WakeEvent, demand: RingDemand) -> Self {
        match event {
            WakeEvent::Notified => Self::Rang(demand),
            WakeEvent::Gap => Self::Reconnected,
            WakeEvent::Stopped => Self::ListenerStopped,
        }
    }
}

/// One pending wait of [`ClaimWakes::next`], with what its ring tells.
type ChannelWait<'a> = Pin<Box<dyn Future<Output = (WakeEvent, RingDemand)> + Send + 'a>>;

/// One wake subscription of the claim wakes and what its ring tells.
pub(crate) struct ClaimWakeSubscription {
    subscription: WakeSubscription,
    demand: RingDemand,
}

/// The claim wakes of a worker.
pub(crate) enum ClaimWakes {
    /// One wake subscription per channel: the doorbells of the served
    /// routes, then the queue pause notice.
    Listening(Vec<ClaimWakeSubscription>),
    /// The listener stopped: the claim loop claims at its safety poll alone.
    ListenerStopped,
}

impl ClaimWakes {
    /// Subscribes, on `listener`, to the doorbell of each route of `routes`
    /// (by route id, with what its ring tells), to the permit channel of each
    /// owner in `permits`, once for each turn that a free permit can serve,
    /// and to the queue pause notice.
    ///
    /// Errors: [`ChannelSubscriptionRefused`] of the first channel that the
    /// listener refuses (for example past its subscription limit); the
    /// channels subscribed before it are unsubscribed.
    pub(crate) async fn subscribe(
        listener: &ProcessListener,
        routes: &BTreeMap<i32, RingDemand>,
        permits: &[(PermitOwner, RingDemand)],
    ) -> Result<Self, ChannelSubscriptionRefused> {
        let channels = routes
            .iter()
            .map(|(&route_id, &demand)| (route_doorbell_channel(route_id), demand))
            .chain(
                permits
                    .iter()
                    .map(|&(owner, demand)| (owner.channel(), demand)),
            )
            .chain(std::iter::once((
                fixed_channel(QUEUE_PAUSE_NOTICE_CHANNEL),
                RingDemand::EveryTurn,
            )));
        let mut subscriptions =
            Vec::with_capacity(routes.len().saturating_add(permits.len()).saturating_add(1));
        for (channel, demand) in channels {
            match listener
                .subscribe_wake(
                    channel.clone(),
                    PayloadFilter::NotWithPrefix(HELD_WAKE_UP_PAYLOAD),
                )
                .await
            {
                Ok(subscription) => subscriptions.push(ClaimWakeSubscription {
                    subscription,
                    demand,
                }),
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
    /// notes the budgets of the task route doorbells among them in `rung`
    /// and a gap of a reconnect among them in `gap`, and returns how many
    /// it took: the doorbells that rang, and the gaps of a reconnect, that
    /// the next claim turn answers too.
    pub(crate) fn take_pending(
        &self,
        bound: NonZeroUsize,
        rung: &mut RungTurns,
        gap: &mut ListenerGap,
    ) -> usize {
        match self {
            Self::Listening(subscriptions) => take_pending_of(subscriptions, bound, rung, gap),
            Self::ListenerStopped => 0,
        }
    }

    /// The listener stopped: drops every subscription; the claim wakes ring
    /// no more.
    pub(crate) fn note_listener_stopped(&mut self) {
        *self = Self::ListenerStopped;
    }
}

/// Whether the listener reconnected since the last claim step: notices may
/// have been lost, and the worker reconciles the wake-ups that it claimed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ListenerGap {
    /// No gap of a reconnect was taken.
    #[default]
    NoGap,
    /// A gap of a reconnect was taken.
    Reconnected,
}

impl ListenerGap {
    /// The gap that `wake` tells. Pure.
    pub(crate) const fn of(wake: ClaimWake) -> Self {
        match wake {
            ClaimWake::Reconnected => Self::Reconnected,
            ClaimWake::Rang(_) | ClaimWake::ListenerStopped => Self::NoGap,
        }
    }
}

/// Notes in `rung` the demand of `wake`. Pure.
pub(crate) fn note_wake(rung: &mut RungTurns, wake: ClaimWake) {
    match wake {
        ClaimWake::Rang(demand) => rung.note(demand),
        ClaimWake::Reconnected | ClaimWake::ListenerStopped => {}
    }
}

/// The first event of any of `subscriptions`. With none it never returns.
async fn next_of(subscriptions: &[ClaimWakeSubscription]) -> ClaimWake {
    let mut waits: Vec<ChannelWait<'_>> = subscriptions
        .iter()
        .map(|wake| {
            let demand = wake.demand;
            Box::pin(async move { (wake.subscription.recv().await, demand) }) as ChannelWait<'_>
        })
        .collect();
    let (event, demand) = std::future::poll_fn(|context| {
        for wait in &mut waits {
            if let Poll::Ready(ready) = wait.as_mut().poll(context) {
                return Poll::Ready(ready);
            }
        }
        Poll::Pending
    })
    .await;
    ClaimWake::of_event(event, demand)
}

/// Takes at most `bound` pending signals of `subscriptions`, in their
/// order, with no wait, noting in `rung` the budget of each doorbell of a
/// task route; a stopped subscription counts none.
fn take_pending_of(
    subscriptions: &[ClaimWakeSubscription],
    bound: NonZeroUsize,
    rung: &mut RungTurns,
    gap: &mut ListenerGap,
) -> usize {
    let mut taken = 0_usize;
    for wake in subscriptions {
        if taken >= bound.get() {
            break;
        }
        match wake.subscription.take_pending() {
            PendingWake::Taken(WakeEvent::Notified) => {
                rung.note(wake.demand);
                taken += 1;
            }
            PendingWake::Taken(WakeEvent::Gap) => {
                *gap = ListenerGap::Reconnected;
                taken += 1;
            }
            PendingWake::Taken(WakeEvent::Stopped) | PendingWake::NothingPending => {}
        }
    }
    taken
}
