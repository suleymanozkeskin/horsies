//! The reads of the health report that belong to other tables: the event
//! feed (the sequencer and the readers) and the retention ranges (the pinned
//! ranges and the leaf horizon). Each fact comes from the module that owns
//! the table; this module turns it into the fact types of the checks.
//!
//! The feed's pending table has no time column, so the age of a pending group
//! is kept in process: [`FeedSequencerWatch`] remembers the oldest pending
//! group and the instant a read first saw it.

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

use super::health::{
    ClassHorizonFacts, FeedHealthFacts, FeedReaderFacts, FeedSequencerFacts, HealthInputs,
    HealthReadSettings, OldestOpenRun, PinnedRangeFacts, RetentionHealthFacts,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::ops::database_time::read_database_time;
use crate::feed::health::{
    read_lag_facts, FeedHealthError, FeedLagFacts, PendingGroups, PendingSnapshot, ReaderLagFact,
};
use crate::history::errors::HistoryError;
use crate::history::periods::uuid_utc_datetime;
use crate::history::purge::{
    read_leaf_horizon, read_pinned_ranges, LeafHorizon, PinnedRange, ReadyPartitions,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, StatementFailure};

/// An earlier read and its moment. While a group of a transaction that had ended at that read is
/// pending, the group has waited since the moment.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Mark {
    snapshot: PendingSnapshot,
    at: Instant,
}

/// The process memory of the sequencer check. One per reader of health.
#[derive(Debug, Default)]
pub struct FeedSequencerWatch {
    mark: Mutex<Option<Mark>>,
}

impl FeedSequencerWatch {
    /// A watch that has seen no group.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records `snapshot` read at `at` and answers the sequencer facts.
    /// The remembered moment stays while a group from before it is pending, also
    /// when the sequencer moves other groups meanwhile. When every such group has
    /// moved, this read is the new moment.
    pub fn observe(&self, snapshot: &PendingSnapshot, at: Instant) -> FeedSequencerFacts {
        let mut remembered = self.mark.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(oldest_xact_id) = snapshot.oldest_pending_xact_id else {
            *remembered = None;
            return FeedSequencerFacts::NothingPending;
        };
        let oldest_waited = match &*remembered {
            Some(mark) if mark.snapshot.had_ended(oldest_xact_id) => {
                at.saturating_duration_since(mark.at)
            }
            Some(_) | None => {
                *remembered = Some(Mark {
                    snapshot: snapshot.clone(),
                    at,
                });
                Duration::ZERO
            }
        };
        FeedSequencerFacts::Pending {
            groups: pending_count(snapshot.groups),
            oldest_waited,
        }
    }
}

fn pending_count(groups: PendingGroups) -> u64 {
    match groups {
        PendingGroups::Exactly(count) | PendingGroups::AtLeast(count) => count,
    }
}

/// Why the feed lag read failed. A read has no effect.
#[derive(Debug, thiserror::Error)]
pub enum FeedLagFailure {
    /// A statement of the read failed.
    #[error("the feed lag read failed: {0}")]
    Statement(#[source] StatementFailure),
    /// A row of the read does not decode.
    #[error(transparent)]
    Unreadable(#[from] RowDecodeError),
    /// A stored feed position is negative.
    #[error("a stored feed position is negative: {0}")]
    StoredPositionNegative(String),
}

/// Why the feed or retention facts cannot be read.
#[derive(Debug, thiserror::Error)]
pub enum HealthInputsError {
    /// The feed lag read failed.
    #[error("the feed facts of the health read failed: {failure}")]
    Feed { failure: FeedLagFailure },
    #[error("the retention facts of the health read failed: {0}")]
    Retention(#[from] HistoryError),
    #[error("the database time of the health read failed: {0}")]
    DatabaseTime(#[from] BrokerError),
}

/// Reads the feed facts and the retention facts.
///
/// Errors: [`HealthInputsError`]. Writes nothing.
pub(crate) async fn read_health_inputs(
    pool: &CorePool,
    log: StatementLog,
    settings: &HealthReadSettings<'_>,
) -> Result<HealthInputs, HealthInputsError> {
    let lag = read_lag_facts(pool, log)
        .await
        .map_err(|cause| HealthInputsError::Feed {
            failure: match cause {
                FeedHealthError::Statement(failure) => FeedLagFailure::Statement(failure),
                FeedHealthError::Unreadable(error) => FeedLagFailure::Unreadable(error),
                FeedHealthError::StoredPositionNegative(error) => {
                    FeedLagFailure::StoredPositionNegative(error.to_string())
                }
            },
        })?;
    let feed = feed_facts(&lag, settings.sequencer_watch, Instant::now());
    let pinned = read_pinned_ranges(pool, log).await?;
    let horizon = read_leaf_horizon(pool, log).await?;
    let now = read_database_time(pool, log).await?;
    let oldest_open_run = oldest_open_run(&pinned, now);
    Ok(HealthInputs {
        feed,
        retention: RetentionHealthFacts {
            pinned: pinned_facts(&pinned, oldest_open_run),
            horizon: horizon_facts(&horizon, settings.ranges_required),
        },
    })
}

/// The feed facts of one lag read.
pub(crate) fn feed_facts(
    lag: &FeedLagFacts,
    watch: &FeedSequencerWatch,
    at: Instant,
) -> FeedHealthFacts {
    FeedHealthFacts {
        sequencer: watch.observe(&lag.pending, at),
        readers: lag
            .readers
            .iter()
            .map(|reader| reader_facts(reader, lag))
            .collect(),
    }
}

/// A reader's saved position is the next position it reads, so it has read
/// every group below it; the groups it still has to read are those from its
/// saved position up to the last group the feed gave.
fn reader_facts(reader: &ReaderLagFact, lag: &FeedLagFacts) -> FeedReaderFacts {
    let behind = lag
        .current_position
        .group()
        .saturating_add(1)
        .saturating_sub(reader.next_position);
    FeedReaderFacts {
        name: reader.name.clone(),
        positions_behind: u64::try_from(behind).unwrap_or(0),
        position_age: reader.position_age,
        max_lag: reader.max_lag,
    }
}

/// The age of the oldest open run that pins a range, at `now`.
fn oldest_open_run(pinned: &[PinnedRange], now: chrono::DateTime<chrono::Utc>) -> OldestOpenRun {
    let oldest = pinned
        .iter()
        .filter_map(|range| range.oldest_open_run)
        .filter_map(uuid_utc_datetime)
        .min();
    match oldest {
        None => OldestOpenRun::NoneOpen,
        Some(born) => OldestOpenRun::Age((now - born).to_std().unwrap_or(Duration::ZERO)),
    }
}

fn pinned_facts(pinned: &[PinnedRange], oldest_open_run: OldestOpenRun) -> PinnedRangeFacts {
    match pinned.is_empty() {
        true => PinnedRangeFacts::NonePinned,
        false => PinnedRangeFacts::Pinned {
            ranges: u32::try_from(pinned.len()).unwrap_or(u32::MAX),
            oldest_open_run,
        },
    }
}

/// The horizon of each class. A period class needs `ranges_required` ranges
/// ahead. A forever class needs its permanent partitions: one range that never
/// ends.
fn horizon_facts(horizon: &[LeafHorizon], ranges_required: u32) -> Vec<ClassHorizonFacts> {
    horizon
        .iter()
        .map(|class| {
            let (ranges_ahead, ranges_required) = match class.ready {
                ReadyPartitions::RangesAhead(ahead) => (ahead, ranges_required),
                ReadyPartitions::Permanent => (1, 1),
                ReadyPartitions::PermanentMissing(_) => (0, 1),
            };
            ClassHorizonFacts {
                retention_class_id: class.retention_class_id,
                ranges_ahead,
                ranges_required,
            }
        })
        .collect()
}
