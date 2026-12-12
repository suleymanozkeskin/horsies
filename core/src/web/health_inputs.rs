//! The facts that the health read takes from the feed and from the retention
//! ranges: the pending groups of the sequencer, the lag of each feed reader,
//! the pinned ranges and the ranges ahead of each retention class. This is
//! the one place of the web that builds [`HealthInputs`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

use crate::broker::core_rows::StatementLog;
use crate::broker::ops::database_time;
use crate::broker::ops::health::{
    ClassHorizonFacts, FeedHealthFacts, FeedReaderFacts, FeedSequencerFacts, HealthInputs,
    PinnedRangeFacts, RetentionHealthFacts,
};
use crate::broker::BrokerError;
use crate::core::defaults::LEAF_LEAD_TIME_LEAVES;
use crate::core::history::errors::HistoryError;
use crate::core::history::periods::uuid_utc_datetime;
use crate::core::history::purge::{read_leaf_horizon, read_pinned_ranges, PinnedRange};
use crate::db::CorePool;
use crate::feed::health::{
    read_lag_facts, FeedHealthError, FeedLagFacts, PendingGroups, PendingSnapshot, ReaderLagFact,
};

/// The oldest pending group that a health read saw, and when it first saw it.
/// The pending table has no time column: the wait of a group is the time
/// since a read first saw it as the oldest.
#[derive(Debug, Default)]
pub(crate) struct PendingWatch(Mutex<Option<Watched>>);

#[derive(Debug, Clone, Copy)]
struct Watched {
    oldest_xact_id: i64,
    first_seen: Instant,
}

impl PendingWatch {
    /// The sequencer facts of `snapshot` read at `now`; the watch keeps the
    /// oldest pending group for the next read.
    pub(crate) fn sequencer_facts(
        &self,
        snapshot: &PendingSnapshot,
        now: Instant,
    ) -> FeedSequencerFacts {
        let mut watched = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(oldest) = snapshot.oldest_pending_xact_id else {
            *watched = None;
            return FeedSequencerFacts::NothingPending;
        };
        let first_seen = match *watched {
            Some(kept) if kept.oldest_xact_id == oldest => kept.first_seen,
            Some(_) | None => now,
        };
        *watched = Some(Watched {
            oldest_xact_id: oldest,
            first_seen,
        });
        let groups = match snapshot.groups {
            PendingGroups::Exactly(count) | PendingGroups::AtLeast(count) => {
                u64::try_from(count).unwrap_or(0)
            }
        };
        FeedSequencerFacts::Pending {
            groups,
            oldest_waited: now.saturating_duration_since(first_seen),
        }
    }
}

/// How far behind the feed head a reader is: the groups between its saved
/// position and the head. Pure.
pub(crate) fn positions_behind(head: i64, reader_next_position: i64) -> u64 {
    u64::try_from(head.saturating_sub(reader_next_position.saturating_sub(1))).unwrap_or(0)
}

fn reader_facts(facts: &FeedLagFacts, reader: &ReaderLagFact) -> FeedReaderFacts {
    FeedReaderFacts {
        name: reader.name.clone(),
        positions_behind: positions_behind(facts.current_position.get(), reader.next_position),
        position_age: reader.position_age,
        max_lag: reader.max_lag,
    }
}

/// The retention facts of the pinned ranges at `now`. Pure.
pub(crate) fn pinned_facts(pinned: &[PinnedRange], now: DateTime<Utc>) -> PinnedRangeFacts {
    match pinned.len() {
        0 => PinnedRangeFacts::NonePinned,
        count => {
            let oldest_birth = pinned
                .iter()
                .filter_map(|range| range.oldest_open_run)
                .filter_map(uuid_utc_datetime)
                .min();
            PinnedRangeFacts::Pinned {
                ranges: u32::try_from(count).unwrap_or(u32::MAX),
                oldest_open_run_age: oldest_birth
                    .and_then(|birth| (now - birth).to_std().ok())
                    .unwrap_or(Duration::ZERO),
            }
        }
    }
}

/// Why the inputs of the health read cannot be read.
#[derive(Debug, thiserror::Error)]
pub(crate) enum HealthInputsError {
    #[error(transparent)]
    Feed(#[from] FeedHealthError),
    #[error(transparent)]
    Retention(#[from] HistoryError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// Reads the feed facts and the retention facts of the health read.
///
/// Errors: [`HealthInputsError`]. Writes nothing.
pub(crate) async fn read_health_inputs(
    pool: &CorePool,
    log: StatementLog,
    watch: &PendingWatch,
) -> Result<HealthInputs, HealthInputsError> {
    let lag = read_lag_facts(pool, log).await?;
    let sequencer = watch.sequencer_facts(&lag.pending, Instant::now());
    let readers = lag
        .readers
        .iter()
        .map(|reader| reader_facts(&lag, reader))
        .collect();
    let now = database_time(pool, log).await?;
    let pinned = pinned_facts(&read_pinned_ranges(pool, log).await?, now);
    let horizon = read_leaf_horizon(pool, log)
        .await?
        .iter()
        .map(|class| ClassHorizonFacts {
            retention_class_id: class.retention_class_id,
            ranges_ahead: u32::try_from(class.ranges_ahead).unwrap_or(0),
            ranges_required: u32::from(LEAF_LEAD_TIME_LEAVES),
        })
        .collect();
    Ok(HealthInputs {
        feed: FeedHealthFacts { sequencer, readers },
        retention: RetentionHealthFacts { pinned, horizon },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending(oldest: Option<i64>, groups: i64) -> PendingSnapshot {
        PendingSnapshot {
            groups: PendingGroups::Exactly(groups),
            oldest_pending_xact_id: oldest,
        }
    }

    #[test]
    fn nothing_pending_clears_the_watch() {
        let watch = PendingWatch::default();
        let start = Instant::now();
        let _first = watch.sequencer_facts(&pending(Some(7), 1), start);
        assert_eq!(
            watch.sequencer_facts(&pending(None, 0), start),
            FeedSequencerFacts::NothingPending
        );
        let again = watch.sequencer_facts(&pending(Some(7), 1), start + Duration::from_secs(5));
        assert_eq!(
            again,
            FeedSequencerFacts::Pending {
                groups: 1,
                oldest_waited: Duration::ZERO
            }
        );
    }

    #[test]
    fn the_same_oldest_group_keeps_its_first_seen_time() {
        let watch = PendingWatch::default();
        let start = Instant::now();
        let _first = watch.sequencer_facts(&pending(Some(7), 3), start);
        let later = watch.sequencer_facts(&pending(Some(7), 4), start + Duration::from_secs(12));
        assert_eq!(
            later,
            FeedSequencerFacts::Pending {
                groups: 4,
                oldest_waited: Duration::from_secs(12)
            }
        );
    }

    #[test]
    fn a_newer_oldest_group_starts_its_wait_again() {
        let watch = PendingWatch::default();
        let start = Instant::now();
        let _first = watch.sequencer_facts(&pending(Some(7), 3), start);
        let moved = watch.sequencer_facts(&pending(Some(9), 2), start + Duration::from_secs(30));
        assert_eq!(
            moved,
            FeedSequencerFacts::Pending {
                groups: 2,
                oldest_waited: Duration::ZERO
            }
        );
    }

    #[test]
    fn a_reader_at_the_head_is_zero_positions_behind() {
        assert_eq!(positions_behind(10, 11), 0);
        assert_eq!(positions_behind(10, 4), 7);
        assert_eq!(positions_behind(0, 1), 0);
    }

    #[test]
    fn no_pinned_range_is_none_pinned() {
        assert_eq!(pinned_facts(&[], Utc::now()), PinnedRangeFacts::NonePinned);
    }
}
