//! The points of the feed and of the pinned ranges: what the feed sequencer
//! loop of the worker moved, and what it read of the pending groups and of
//! the ranges that open runs pin.
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::feed_moved`] | `horsies.feed.events{kind}`, `horsies.feed.sequencer.groups` |
//! | [`WorkerTelemetry::feed_pending_read`] | `horsies.feed.pending.groups`, `horsies.feed.sequencer.stalled_for` |
//! | [`WorkerTelemetry::pinned_ranges_read`] | `horsies.retention.pinned.ranges`, `horsies.retention.pinned.oldest_open_age` |
//!
//! No point reads the payload of an event: the kind is the first field of
//! a packed event.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{TelemetryOn, WorkerTelemetry};
use crate::core::history::identity::uuid7::uuid_time_birth_at;
use crate::core::history::purge::PinnedRange;
use crate::feed::health::PendingGroups;
use crate::feed::packed::FeedEventKind;

/// How many events of each kind one sequencer pass moved: one entry per
/// kind that has one or more events, in the order of
/// [`FeedEventKind::ALL`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FeedKindCounts(Vec<(FeedEventKind, u64)>);

impl FeedKindCounts {
    /// The counts of `counted`, a count for each kind that appears; a kind
    /// with a count of 0 is dropped and a kind given twice is summed. Pure.
    pub(crate) fn of(counted: impl IntoIterator<Item = (FeedEventKind, u64)>) -> Self {
        let mut sums = [0_u64; FeedEventKind::ALL.len()];
        for (kind, events) in counted {
            if let Some(index) = FeedEventKind::ALL.iter().position(|each| *each == kind) {
                sums[index] = sums[index].saturating_add(events);
            }
        }
        Self(
            FeedEventKind::ALL
                .into_iter()
                .zip(sums)
                .filter(|(_, events)| *events > 0)
                .collect(),
        )
    }

    /// The counts, in the order of [`FeedEventKind::ALL`].
    pub(crate) fn entries(&self) -> &[(FeedEventKind, u64)] {
        &self.0
    }
}

/// What one read of the pinned ranges gave. Pure form of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PinnedReading {
    /// The ranges that a run keeps open past the period of their class.
    pub ranges: u64,
    /// The age of the oldest open run that pins a range, from the time in
    /// its id. `Duration::ZERO` when no pinned range has an open run, or
    /// the id of the run holds no time.
    pub oldest_open_age: Duration,
}

impl PinnedReading {
    /// The reading of `ranges` at `now`. Pure.
    pub(crate) fn of(ranges: &[PinnedRange], now: DateTime<Utc>) -> Self {
        let oldest_open_age = ranges
            .iter()
            .filter_map(|range| range.oldest_open_run)
            .filter_map(uuid_time_birth_at)
            .map(|born| (now - born).to_std().unwrap_or(Duration::ZERO))
            .max()
            .unwrap_or(Duration::ZERO);
        Self {
            ranges: u64::try_from(ranges.len()).unwrap_or(u64::MAX),
            oldest_open_age,
        }
    }
}

/// The pending count of a read, as the gauge holds it: a count that stopped
/// at its bound reads as the bound. Pure.
pub(crate) fn pending_gauge_of(pending: PendingGroups) -> u64 {
    match pending {
        PendingGroups::Exactly(groups) | PendingGroups::AtLeast(groups) => {
            u64::try_from(groups).unwrap_or(0)
        }
    }
}

impl WorkerTelemetry {
    /// The sequencer of this worker moved `groups` groups, with the events
    /// of `kinds`.
    pub(crate) fn feed_moved(&self, groups: u64, kinds: &FeedKindCounts) {
        match self {
            Self::Off => {}
            Self::On(on) => on.feed_moved(groups, kinds),
        }
    }

    /// A read found `pending` groups waiting, and the oldest one has waited
    /// `stalled_for` without moving.
    pub(crate) fn feed_pending_read(&self, pending: PendingGroups, stalled_for: Duration) {
        match self {
            Self::Off => {}
            Self::On(on) => on.feed_pending_read(pending, stalled_for),
        }
    }

    /// A read of the pinned ranges gave `reading`.
    pub(crate) fn pinned_ranges_read(&self, reading: PinnedReading) {
        match self {
            Self::Off => {}
            Self::On(on) => on.pinned_ranges_read(reading),
        }
    }
}

impl TelemetryOn {
    fn feed_moved(&self, groups: u64, kinds: &FeedKindCounts) {
        let _groups = self.metrics.feed_sequencer_groups.add((), groups);
        for (kind, events) in kinds.entries() {
            let _events = self.metrics.feed_events.add((*kind,), *events);
        }
    }

    fn feed_pending_read(&self, pending: PendingGroups, stalled_for: Duration) {
        // A gauge holds an `f64`: exact up to 2^53, above the pending bound.
        let _pending = self
            .metrics
            .feed_pending_groups
            .set((), pending_gauge_of(pending) as f64);
        let _stalled = self
            .metrics
            .feed_sequencer_stalled_for
            .set((), stalled_for.as_secs_f64());
    }

    fn pinned_ranges_read(&self, reading: PinnedReading) {
        let _ranges = self
            .metrics
            .retention_pinned_ranges
            .set((), reading.ranges as f64);
        let _age = self
            .metrics
            .retention_pinned_oldest_open_age
            .set((), reading.oldest_open_age.as_secs_f64());
    }
}
