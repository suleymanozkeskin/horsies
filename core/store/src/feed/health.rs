//! The lag facts of the feed, for the health read.
//!
//! The pending table has no time column, and the packed `at` is the fact time
//! (for a refused fire, the fire time, which can be days old): neither gives
//! the age of a pending group. So a reader keeps an earlier read: a group whose
//! transaction had ended at that read and that is still pending has waited since
//! then. [`PendingAge`] is this rule, for the health check and for the gauge of
//! the worker.
//!
//! The reader lag is the age of the stored reader position against the
//! reader's declared maximum lag.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{column, count_column, one_row, read_on, StatementLog};
use crate::feed::position::{FeedPosition, NegativePosition};
use perennial_core_db::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use perennial_core_model::core::defaults::FEED_WHOLE_TABLE_INTERVAL_SECS;

/// The most pending groups that a health read counts.
pub(crate) const PENDING_COUNT_CAP: i32 = 100_000;

/// The most readers that a health read lists.
pub(crate) const READER_LIST_CAP: i64 = 1_000;

/// How many groups are pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingGroups {
    Exactly(u64),
    /// At least [`PENDING_COUNT_CAP`]: the count stopped there.
    AtLeast(u64),
}

/// The pending state of the feed at one read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSnapshot {
    pub groups: PendingGroups,
    /// The oldest writing transaction that has a pending group.
    pub oldest_pending_xact_id: Option<i64>,
    /// An id above every transaction that wrote before the read.
    pub next_xact_id: i64,
    /// The ids below `next_xact_id` whose transactions were open at the read.
    pub open_xact_ids: Vec<i64>,
    /// Whether a look at the whole table is due in this cluster.
    pub whole_look_due: bool,
}

impl PendingSnapshot {
    /// Whether a group of the transaction `xact_id`, which a later read finds pending, has waited
    /// since this read: the transaction had ended, or this read saw its group. The second holds
    /// for a group that came with the dump of another server, whose id can be above
    /// `next_xact_id`. Pure.
    fn has_seen(&self, xact_id: i64) -> bool {
        self.oldest_pending_xact_id == Some(xact_id)
            || (xact_id < self.next_xact_id && !self.open_xact_ids.contains(&xact_id))
    }
}

/// One registered reader and how far it lags.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ReaderLagFact {
    pub name: String,
    /// The stored next position (it has read every group below it).
    pub next_position: i64,
    pub moved_at: DateTime<Utc>,
    /// The age of the stored position at the read.
    pub position_age: Duration,
    pub max_lag: Duration,
}

impl ReaderLagFact {
    #[cfg(any(test, feature = "test-support"))]
    /// Whether the stored position is older than the reader's maximum lag.
    /// Pure.
    pub(crate) fn is_past_max_lag(&self) -> bool {
        self.position_age > self.max_lag
    }
}

/// The lag facts of the feed at one read.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FeedLagFacts {
    pub pending: PendingSnapshot,
    /// The position of the last group; 0: none was ever given.
    pub current_position: FeedPosition,
    pub newest_sequenced_at: Option<DateTime<Utc>>,
    pub readers: Vec<ReaderLagFact>,
    /// More readers exist than [`READER_LIST_CAP`].
    pub readers_truncated: bool,
}

/// How long a pending group has waited at least, from the reads of one process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PendingAge {
    since: Option<EarlierRead>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EarlierRead {
    snapshot: PendingSnapshot,
    at: Instant,
}

impl PendingAge {
    /// Takes the read `snapshot`, made at `at`: the time that a pending group has waited at least;
    /// zero when none is pending.
    ///
    /// The earlier read stays while a group from before it is pending, also when the sequencer
    /// moves other groups meanwhile. When every such group has moved, this read takes its place.
    pub fn observe(&mut self, snapshot: &PendingSnapshot, at: Instant) -> Duration {
        let Some(oldest_xact_id) = snapshot.oldest_pending_xact_id else {
            self.since = None;
            return Duration::ZERO;
        };
        match &self.since {
            Some(earlier) if earlier.snapshot.has_seen(oldest_xact_id) => {
                at.saturating_duration_since(earlier.at)
            }
            Some(_) | None => {
                self.since = Some(EarlierRead {
                    snapshot: snapshot.clone(),
                    at,
                });
                Duration::ZERO
            }
        }
    }
}

/// Why a lag read failed. A read has no effect.
#[derive(Debug, thiserror::Error)]
pub enum FeedHealthError {
    #[error("the feed lag read failed: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] perennial_core_db::db::row_decode::RowDecodeError),
    #[error(transparent)]
    StoredPositionNegative(#[from] NegativePosition),
}

static READ_PENDING: TypedStatement = TypedStatement::new(
    "feed_health_read_pending",
    "SELECT groups, oldest_xact_id, next_xact_id, open_xact_ids, whole_look_due \
     FROM perennial.perennial_feed_waiting($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

static READ_COUNTER_FACTS: TypedStatement = TypedStatement::new(
    "feed_health_read_counter",
    "SELECT coalesce((SELECT next_position - 1 FROM perennial.perennial_feed_counter), 0) AS position, \
            (SELECT e.sequenced_at FROM perennial.perennial_feed_events e \
             WHERE e.position = (SELECT next_position - 1 FROM perennial.perennial_feed_counter)) \
                AS newest_sequenced_at",
    &[],
);

static READ_READERS: TypedStatement = TypedStatement::new(
    "feed_health_read_readers",
    "SELECT name, position, moved_at, \
            extract(epoch FROM perennial.perennial_now() - moved_at)::float8 AS age_seconds, \
            round(extract(epoch FROM max_lag)::numeric * 1000000::numeric)::int8 AS max_lag_micros \
     FROM perennial.perennial_feed_readers ORDER BY name LIMIT $1",
    &[ParameterType::Int8],
);

async fn connection_for(
    pool: &CorePool,
    statement: &TypedStatement,
) -> Result<
    (
        perennial_core_db::db::PooledConnection,
        perennial_core_db::db::WorkDeadline,
    ),
    FeedHealthError,
> {
    let deadline = pool.caller_work_deadline();
    let connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FeedHealthError::Statement(StatementFailure::NotSent {
                statement: statement.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    Ok((connection, deadline))
}

/// Reads the pending state of the feed. The counting is bounded by
/// [`PENDING_COUNT_CAP`].
///
/// Errors: [`FeedHealthError`].
pub async fn read_pending(
    pool: &CorePool,
    log: StatementLog,
) -> Result<PendingSnapshot, FeedHealthError> {
    let (mut connection, deadline) = connection_for(pool, &READ_PENDING).await?;
    let bound = READ_PENDING
        .bind()
        .value(&PENDING_COUNT_CAP)
        .value(&(FEED_WHOLE_TABLE_INTERVAL_SECS as i32))
        .finish();
    let rows = read_on(&mut connection, log, &bound, deadline)
        .await
        .map_err(FeedHealthError::Statement)?;
    let row = one_row(rows, &READ_PENDING)?;
    let groups: i64 = column(&row, &READ_PENDING, "groups")?;
    let counted: u64 = count_column(READ_PENDING.name(), "groups", groups)?;
    let oldest_pending_xact_id: Option<i64> = column(&row, &READ_PENDING, "oldest_xact_id")?;
    Ok(PendingSnapshot {
        groups: match groups >= i64::from(PENDING_COUNT_CAP) {
            true => PendingGroups::AtLeast(u64::from(PENDING_COUNT_CAP.unsigned_abs())),
            false => PendingGroups::Exactly(counted),
        },
        oldest_pending_xact_id,
        next_xact_id: column(&row, &READ_PENDING, "next_xact_id")?,
        open_xact_ids: column(&row, &READ_PENDING, "open_xact_ids")?,
        whole_look_due: column(&row, &READ_PENDING, "whole_look_due")?,
    })
}

/// A stored `max_lag` in whole microseconds; a negative count is no lag.
fn micros(value: i64) -> Duration {
    Duration::from_micros(u64::try_from(value).unwrap_or(0))
}

fn seconds(value: f64) -> Duration {
    Duration::try_from_secs_f64(value.max(0.0)).unwrap_or(Duration::MAX)
}

/// Reads the lag facts of the feed: the pending state, the current position
/// and the lag of every registered reader.
///
/// Errors: [`FeedHealthError`].
pub(crate) async fn read_lag_facts(
    pool: &CorePool,
    log: StatementLog,
) -> Result<FeedLagFacts, FeedHealthError> {
    let pending = read_pending(pool, log).await?;
    let (mut connection, deadline) = connection_for(pool, &READ_COUNTER_FACTS).await?;
    let rows = read_on(
        &mut connection,
        log,
        &READ_COUNTER_FACTS.bind().finish(),
        deadline,
    )
    .await
    .map_err(FeedHealthError::Statement)?;
    let row = one_row(rows, &READ_COUNTER_FACTS)?;
    let position: i64 = column(&row, &READ_COUNTER_FACTS, "position")?;
    let newest_sequenced_at: Option<DateTime<Utc>> =
        column(&row, &READ_COUNTER_FACTS, "newest_sequenced_at")?;
    let listed = READER_LIST_CAP + 1;
    let bound = READ_READERS.bind().value(&listed).finish();
    let reader_rows = read_on(&mut connection, log, &bound, deadline)
        .await
        .map_err(FeedHealthError::Statement)?;
    let mut readers = Vec::with_capacity(reader_rows.len());
    for reader in &reader_rows {
        readers.push(ReaderLagFact {
            name: column(reader, &READ_READERS, "name")?,
            next_position: column(reader, &READ_READERS, "position")?,
            moved_at: column(reader, &READ_READERS, "moved_at")?,
            position_age: seconds(column(reader, &READ_READERS, "age_seconds")?),
            max_lag: micros(column(reader, &READ_READERS, "max_lag_micros")?),
        });
    }
    let readers_truncated = i64::try_from(readers.len()).is_ok_and(|count| count > READER_LIST_CAP);
    readers.truncate(usize::try_from(READER_LIST_CAP).unwrap_or(usize::MAX));
    Ok(FeedLagFacts {
        pending,
        current_position: FeedPosition::end_of_group(position)?,
        newest_sequenced_at,
        readers,
        readers_truncated,
    })
}
