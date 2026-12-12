//! The readers of the feed: register, unregister, read and the current
//! position (API v9 FED-1 to FED-4).
//!
//! A read is one prepared statement in one snapshot, read only: no xid, no WAL,
//! no fsync. It reads whole groups, at most [`FEED_PAGE_EVENTS_MAXIMUM`]
//! events and at most [`FEED_PAGE_ROWS`] groups per window; the first group
//! always fits, because a group holds at most that many events.
//!
//! A reader stores its acknowledged position at most every
//! [`FEED_POSITION_SAVE_INTERVAL_SECS`] seconds, with an asynchronous commit.
//! A lost save leaves an older stored position: a leaf drop waits longer and
//! the reader reads some groups again. Nothing is lost.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::time::Instant;

use crate::broker::core_rows::{
    column, execute_in, first_row, one_row, query_in, query_on, StatementLog,
};
use crate::catalog::InvalidCallCode;
use crate::core::defaults::FEED_PAGE_EVENTS_MAXIMUM;
use crate::core::defaults::{
    FEED_PAGE_ROWS, FEED_POSITION_SAVE_INTERVAL_SECS, FEED_READER_MIN_LAG_SECS,
    FEED_SEQUENCE_INTERVAL_MS, LOCK_NS_FEED_REGISTRY,
};
use crate::db::{
    CheckoutClass, CorePool, FailedTransactionOutcome, IsolationLevel, NotSentCause, ParameterType,
    StatementFailure, TypedStatement, WakeEvent, WakeSubscription,
};
use crate::feed::packed::{decode_group, PackedDecodeError, PackedEvent};
use crate::feed::position::{FeedPosition, NegativePosition};

/// The most bytes of a reader name (the table CHECK).
pub(crate) const READER_NAME_MAX_BYTES: usize = 255;

/// The longest `max_lag`, in seconds. A real constraint of the storage: the
/// `interval` that the registration builds holds microseconds in 64 bits.
pub(crate) const MAX_LAG_STORAGE_LIMIT_SECS: u64 = 9_000_000_000_000;

/// The name of a feed reader: 1 to [`READER_NAME_MAX_BYTES`] UTF-8 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FeedReaderName(String);

/// Why a reader name is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FeedReaderNameError {
    #[error("a feed reader name is not empty")]
    Empty,
    #[error("a feed reader name is at most {READER_NAME_MAX_BYTES} bytes, not {bytes}")]
    TooLong { bytes: usize },
}

impl FeedReaderNameError {
    /// The closed invalid-call code of the refusal. Pure.
    pub(crate) const fn invalid_call_code(self) -> InvalidCallCode {
        InvalidCallCode::TextSizeOutOfRange
    }
}

impl FeedReaderName {
    /// The name of a text. Pure.
    pub(crate) fn parse(text: &str) -> Result<FeedReaderName, FeedReaderNameError> {
        match text.len() {
            0 => Err(FeedReaderNameError::Empty),
            bytes if bytes > READER_NAME_MAX_BYTES => Err(FeedReaderNameError::TooLong { bytes }),
            _ => Ok(FeedReaderName(text.to_owned())),
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// The maximum lag that a reader declares: how long retention keeps the events
/// that the reader has not read. At least one minute; no maximum except the
/// storage limit [`MAX_LAG_STORAGE_LIMIT_SECS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FeedMaxLag(Duration);

/// Why a maximum lag is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FeedMaxLagError {
    #[error("a feed reader declares a maximum lag of at least {FEED_READER_MIN_LAG_SECS} seconds, not {given:?}")]
    BelowMinimum { given: Duration },
    #[error("a feed reader maximum lag is at most {MAX_LAG_STORAGE_LIMIT_SECS} seconds (the interval storage), not {given:?}")]
    OverStorageLimit { given: Duration },
}

impl FeedMaxLagError {
    /// The closed invalid-call code of the refusal. Pure.
    pub(crate) const fn invalid_call_code(self) -> InvalidCallCode {
        InvalidCallCode::DurationOutOfRange
    }
}

impl FeedMaxLag {
    /// The maximum lag of a duration. Pure.
    pub(crate) fn new(given: Duration) -> Result<FeedMaxLag, FeedMaxLagError> {
        if given < Duration::from_secs(FEED_READER_MIN_LAG_SECS) {
            return Err(FeedMaxLagError::BelowMinimum { given });
        }
        if given > Duration::from_secs(MAX_LAG_STORAGE_LIMIT_SECS) {
            return Err(FeedMaxLagError::OverStorageLimit { given });
        }
        Ok(FeedMaxLag(given))
    }

    fn seconds(self) -> f64 {
        self.0.as_secs_f64()
    }
}

/// Where a new reader starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FeedStart {
    /// After the last group that exists now.
    Now,
    /// At the oldest group that is still readable.
    Oldest,
    /// After a position the reader names (it has read up to it).
    After(FeedPosition),
}

/// The answer of a registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReaderRegistered {
    /// The position that the reader stands at: it passes this as `after`.
    pub position: FeedPosition,
    /// The name was registered before; `position` is its stored position and
    /// its declared lag is unchanged.
    pub already_registered: bool,
}

/// The answer of an unregistration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReaderRemoved {
    /// No reader had this name.
    pub already_absent: bool,
}

/// Why a registration or an unregistration did not finish.
///
/// After every variant but [`FeedRegisterError::OutcomeUnknown`], nothing
/// changed. After that one the reader may exist: the same call repairs it.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FeedRegisterError {
    /// The start position is above the last group that exists, or below the
    /// oldest readable position minus one.
    #[error(
        "the start position {start} is outside {lowest} to {highest} (the positions that can be read from)"
    )]
    StartPositionOutOfRange {
        start: i64,
        lowest: i64,
        highest: i64,
    },
    #[error("the feed registration did not commit: {0}")]
    NotCommitted(#[source] StatementFailure),
    #[error("the commit of the feed registration has an unknown outcome: {0}")]
    OutcomeUnknown(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] crate::broker::core_rows::RowDecodeError),
    #[error(transparent)]
    StoredPositionNegative(#[from] NegativePosition),
}

impl FeedRegisterError {
    /// The closed invalid-call code when the caller's input caused the refusal.
    /// The start position has no code of its own yet (a request to the
    /// catalog); the nearest is `InputRefused`. Pure.
    pub(crate) const fn invalid_call_code(&self) -> Option<InvalidCallCode> {
        match self {
            FeedRegisterError::StartPositionOutOfRange { .. } => {
                Some(InvalidCallCode::InputRefused)
            }
            FeedRegisterError::NotCommitted(_)
            | FeedRegisterError::OutcomeUnknown(_)
            | FeedRegisterError::Unreadable(_)
            | FeedRegisterError::StoredPositionNegative(_) => None,
        }
    }
}

static LOCK_REGISTRY: TypedStatement = TypedStatement::new(
    "feed_registry_lock_exclusive",
    "SELECT pg_advisory_xact_lock($1, 0)",
    &[ParameterType::Int4],
);

static READ_COUNTER_FOR_REGISTRATION: TypedStatement = TypedStatement::new(
    "feed_register_read_counter",
    "SELECT next_position, dropped_below FROM horsies.horsies_feed_counter",
    &[],
);

static INSERT_READER: TypedStatement = TypedStatement::new(
    "feed_register_insert_reader",
    "INSERT INTO horsies.horsies_feed_readers (reader_id, position, moved_at, max_lag, name) \
     SELECT coalesce(max(reader_id), 0) + 1, $2, horsies.horsies_now(), make_interval(secs => $3), $1 \
     FROM horsies.horsies_feed_readers \
     ON CONFLICT (name) DO NOTHING \
     RETURNING position",
    &[ParameterType::Text, ParameterType::Int8, ParameterType::Float8],
);

static READ_STORED_POSITION: TypedStatement = TypedStatement::new(
    "feed_register_read_stored_position",
    "SELECT position FROM horsies.horsies_feed_readers WHERE name = $1",
    &[ParameterType::Text],
);

static DELETE_READER: TypedStatement = TypedStatement::new(
    "feed_unregister_delete_reader",
    "DELETE FROM horsies.horsies_feed_readers WHERE name = $1 RETURNING reader_id",
    &[ParameterType::Text],
);

/// The counter facts a registration reads: the next position and the lowest
/// readable position. `None` of the row: no counter row yet, so no group was
/// ever given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CounterFacts {
    next_position: i64,
    dropped_below: i64,
}

/// The facts when no counter row exists: the first group will be position 1.
const COUNTER_NOT_STARTED: CounterFacts = CounterFacts {
    next_position: 1,
    dropped_below: 1,
};

/// The next position that a reader row stores for a start. Pure.
fn stored_next_position(start: FeedStart, counter: CounterFacts) -> Result<i64, FeedRegisterError> {
    let lowest_after = counter.dropped_below - 1;
    let highest_after = counter.next_position - 1;
    match start {
        FeedStart::Now => Ok(counter.next_position),
        FeedStart::Oldest => Ok(counter.dropped_below),
        FeedStart::After(position) if (lowest_after..=highest_after).contains(&position.get()) => {
            Ok(position.next_group())
        }
        FeedStart::After(position) => Err(FeedRegisterError::StartPositionOutOfRange {
            start: position.get(),
            lowest: lowest_after,
            highest: highest_after,
        }),
    }
}

/// Registers a reader (FED-1).
///
/// Effects: under the feed registry lock in exclusive mode, inserts the row of
/// `name` with the position of `start` and the declared lag; commits. A name
/// that exists is left unchanged and answered with its stored position
/// (`already_registered`). It writes no feed group.
///
/// Errors: [`FeedRegisterError`].
pub(crate) async fn register_reader(
    pool: &CorePool,
    log: StatementLog,
    name: &FeedReaderName,
    start: FeedStart,
    max_lag: FeedMaxLag,
) -> Result<ReaderRegistered, FeedRegisterError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FeedRegisterError::NotCommitted(StatementFailure::NotSent {
                statement: INSERT_READER.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(FeedRegisterError::NotCommitted)?;
    let lock = LOCK_REGISTRY.bind().value(&LOCK_NS_FEED_REGISTRY).finish();
    let _locked = query_in(&mut tx, log, &lock, deadline)
        .await
        .map_err(FeedRegisterError::NotCommitted)?;
    let counter_rows = query_in(
        &mut tx,
        log,
        &READ_COUNTER_FOR_REGISTRATION.bind().finish(),
        deadline,
    )
    .await
    .map_err(FeedRegisterError::NotCommitted)?;
    let counter = match first_row(counter_rows) {
        Some(row) => CounterFacts {
            next_position: column(&row, &READ_COUNTER_FOR_REGISTRATION, "next_position")?,
            dropped_below: column(&row, &READ_COUNTER_FOR_REGISTRATION, "dropped_below")?,
        },
        None => COUNTER_NOT_STARTED,
    };
    let next = stored_next_position(start, counter)?;
    let name_text = name.as_str();
    let lag_seconds = max_lag.seconds();
    let insert = INSERT_READER
        .bind()
        .value(&name_text)
        .value(&next)
        .value(&lag_seconds)
        .finish();
    let inserted = query_in(&mut tx, log, &insert, deadline)
        .await
        .map_err(FeedRegisterError::NotCommitted)?;
    let (stored_next, already_registered) = match first_row(inserted) {
        Some(row) => (column::<i64>(&row, &INSERT_READER, "position")?, false),
        None => {
            let existing = READ_STORED_POSITION.bind().value(&name_text).finish();
            let rows = query_in(&mut tx, log, &existing, deadline)
                .await
                .map_err(FeedRegisterError::NotCommitted)?;
            let row = one_row(rows, &READ_STORED_POSITION)?;
            (
                column::<i64>(&row, &READ_STORED_POSITION, "position")?,
                true,
            )
        }
    };
    commit_registration(tx, deadline).await?;
    Ok(ReaderRegistered {
        position: FeedPosition::from_stored(stored_next - 1)?,
        already_registered,
    })
}

async fn commit_registration(
    tx: crate::db::Transaction<'_>,
    deadline: crate::db::WorkDeadline,
) -> Result<(), FeedRegisterError> {
    tx.commit(deadline)
        .await
        .map_err(|failure| match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => FeedRegisterError::OutcomeUnknown(failure),
            FailedTransactionOutcome::NotCommitted => FeedRegisterError::NotCommitted(failure),
        })
}

/// Unregisters a reader (FED-2).
///
/// Effects: under the feed registry lock in exclusive mode, deletes the row of
/// `name`; commits. The leaf drop decision takes the same lock, so no drop
/// decision runs between the delete and the commit. An unknown name answers
/// `already_absent`.
///
/// Errors: [`FeedRegisterError`] (the start position variant never occurs).
pub(crate) async fn unregister_reader(
    pool: &CorePool,
    log: StatementLog,
    name: &FeedReaderName,
) -> Result<ReaderRemoved, FeedRegisterError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FeedRegisterError::NotCommitted(StatementFailure::NotSent {
                statement: DELETE_READER.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(FeedRegisterError::NotCommitted)?;
    let lock = LOCK_REGISTRY.bind().value(&LOCK_NS_FEED_REGISTRY).finish();
    let _locked = query_in(&mut tx, log, &lock, deadline)
        .await
        .map_err(FeedRegisterError::NotCommitted)?;
    let name_text = name.as_str();
    let delete = DELETE_READER.bind().value(&name_text).finish();
    let deleted = query_in(&mut tx, log, &delete, deadline)
        .await
        .map_err(FeedRegisterError::NotCommitted)?;
    commit_registration(tx, deadline).await?;
    Ok(ReaderRemoved {
        already_absent: deleted.is_empty(),
    })
}

static READ_CURRENT_POSITION: TypedStatement = TypedStatement::new(
    "feed_current_position",
    "SELECT coalesce((SELECT next_position - 1 FROM horsies.horsies_feed_counter), 0) AS position",
    &[],
);

/// Why a read of facts failed. Nothing changed; a read has no effect.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FeedFactsError {
    #[error("the feed read failed: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] crate::broker::core_rows::RowDecodeError),
    #[error(transparent)]
    StoredPositionNegative(#[from] NegativePosition),
}

/// The position of the last group that exists (FED-4): `next_position - 1`;
/// 0 when no group was ever given (also before the counter row exists).
///
/// Errors: [`FeedFactsError`].
pub(crate) async fn current_position(
    pool: &CorePool,
    log: StatementLog,
) -> Result<FeedPosition, FeedFactsError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FeedFactsError::Statement(StatementFailure::NotSent {
                statement: READ_CURRENT_POSITION.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let rows = query_on(
        &mut connection,
        log,
        &READ_CURRENT_POSITION.bind().finish(),
        deadline,
    )
    .await
    .map_err(FeedFactsError::Statement)?;
    let row = one_row(rows, &READ_CURRENT_POSITION)?;
    let position: i64 = column(&row, &READ_CURRENT_POSITION, "position")?;
    Ok(FeedPosition::from_stored(position)?)
}

// ---------------------------------------------------------------------------
// The read
// ---------------------------------------------------------------------------

/// One group of a window: the events of one write statement, in statement
/// order, with the position of the group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FeedGroup {
    pub position: FeedPosition,
    pub sequenced_at: DateTime<Utc>,
    pub events: Vec<PackedEvent>,
}

/// The answer of a read that did not refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FeedRead {
    /// Whole groups after `after`, at least one, at most
    /// [`FEED_PAGE_EVENTS_MAXIMUM`] events.
    Window {
        groups: Vec<FeedGroup>,
        last_position: FeedPosition,
    },
    /// No group after `after` within the wait. `position` is `after`.
    Empty { position: FeedPosition },
}

/// What a read refuses with.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FeedReadError {
    /// No reader has this name.
    #[error("no feed reader is named {name:?}")]
    ReaderNotRegistered { name: String },
    /// `after` is above the last group that exists: it names a position that
    /// no group has.
    #[error("the position {after} is above the last position of the feed, {current}")]
    PositionAheadOfFeed { after: i64, current: i64 },
    /// Groups after `after` were dropped. `resume_after`: the position to pass
    /// as `after` to read from the oldest group that remains.
    #[error("the groups after position {after} were dropped; the oldest readable group follows {resume_after}")]
    Gap {
        after: i64,
        resume_after: FeedPosition,
    },
    /// A stored group does not decode. The group is refused as a whole.
    #[error("the group at position {position} does not decode: {source}")]
    GroupUndecodable {
        position: i64,
        #[source]
        source: PackedDecodeError,
    },
    #[error("the feed read failed: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] crate::broker::core_rows::RowDecodeError),
    #[error(transparent)]
    StoredPositionNegative(#[from] NegativePosition),
}

/// How a waiting read hears of a new group before its next poll.
pub(crate) enum Doorbell<'subscription> {
    /// No subscription: the read polls every `FEED_SEQUENCE_INTERVAL_MS`.
    PollOnly,
    /// A subscription to the feed doorbell: the read wakes at a notice, and
    /// polls at the interval too.
    Subscribed(&'subscription WakeSubscription),
}

/// The saves of the reader positions of one process: at most one save per
/// reader every `interval`.
pub(crate) struct FeedPositionSaves {
    interval: Duration,
    last_save: Mutex<HashMap<String, Instant>>,
}

impl FeedPositionSaves {
    /// The saves at the interval of the design.
    pub(crate) fn of_design() -> FeedPositionSaves {
        FeedPositionSaves::every(Duration::from_secs(FEED_POSITION_SAVE_INTERVAL_SECS))
    }

    /// The saves at `interval`.
    pub(crate) fn every(interval: Duration) -> FeedPositionSaves {
        FeedPositionSaves {
            interval,
            last_save: Mutex::new(HashMap::new()),
        }
    }

    /// Whether a save of `name` is due now; records the save when it is.
    fn due(&self, name: &str) -> bool {
        let now = Instant::now();
        let mut saved = self
            .last_save
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match saved.get(name) {
            Some(at) if now.saturating_duration_since(*at) < self.interval => false,
            Some(_) | None => {
                saved.insert(name.to_owned(), now);
                true
            }
        }
    }
}

/// What a read needs besides its request.
pub(crate) struct FeedReadContext<'context> {
    pub pool: &'context CorePool,
    pub log: StatementLog,
    pub saves: &'context FeedPositionSaves,
    pub doorbell: Doorbell<'context>,
}

/// One read: the reader, the position it has read up to, how long to wait.
pub(crate) struct FeedReadRequest<'request> {
    pub name: &'request FeedReaderName,
    pub after: FeedPosition,
    /// The longest wait for a first group. No maximum: the caller's choice.
    pub max_wait: Duration,
}

static READ_WINDOW: TypedStatement = TypedStatement::new(
    "feed_read_window",
    "WITH c AS MATERIALIZED ( \
         SELECT dropped_below, next_position FROM horsies.horsies_feed_counter), \
     rd AS MATERIALIZED ( \
         SELECT reader_id FROM horsies.horsies_feed_readers WHERE name = $1), \
     w AS MATERIALIZED ( \
         SELECT e.position, sum(e.event_count) OVER (ORDER BY e.position) AS running \
         FROM c CROSS JOIN LATERAL ( \
             SELECT position, event_count FROM horsies.horsies_feed_events \
             WHERE position >= $2 AND NOT (c.dropped_below > $2) \
             ORDER BY position LIMIT $3) e) \
     SELECT (SELECT reader_id FROM rd) AS reader_id, c.dropped_below, c.next_position, \
            g.position, g.sequenced_at, g.event_count, g.events \
     FROM (SELECT 1) AS one \
     LEFT JOIN c ON true \
     LEFT JOIN LATERAL ( \
         SELECT e.position, e.sequenced_at, e.event_count, e.events \
         FROM w JOIN horsies.horsies_feed_events e ON e.position = w.position \
         WHERE w.running <= $4) g ON true \
     ORDER BY g.position",
    &[
        ParameterType::Text,
        ParameterType::Int8,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static SAVE_POSITION: TypedStatement = TypedStatement::new(
    "feed_save_reader_position",
    "UPDATE horsies.horsies_feed_readers \
     SET position = $2, moved_at = horsies.horsies_now() \
     WHERE reader_id = $1 AND position < $2",
    &[ParameterType::Int4, ParameterType::Int8],
);

static SET_ASYNCHRONOUS_COMMIT: TypedStatement = TypedStatement::new(
    "feed_save_set_asynchronous_commit",
    "SET LOCAL synchronous_commit = off",
    &[],
);

/// What one poll of the feed found.
enum Poll {
    Groups {
        reader_id: i32,
        groups: Vec<FeedGroup>,
    },
    NoGroups {
        reader_id: i32,
    },
}

/// Reads one window now, in one snapshot.
async fn poll_once(
    context: &FeedReadContext<'_>,
    request: &FeedReadRequest<'_>,
) -> Result<Poll, FeedReadError> {
    let deadline = context.pool.caller_work_deadline();
    let mut connection = context
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FeedReadError::Statement(StatementFailure::NotSent {
                statement: READ_WINDOW.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let next = request.after.next_group();
    let page_rows = i64::try_from(FEED_PAGE_ROWS).unwrap_or(i64::MAX);
    let page_events = i64::try_from(FEED_PAGE_EVENTS_MAXIMUM).unwrap_or(i64::MAX);
    let name_text = request.name.as_str();
    let bound = READ_WINDOW
        .bind()
        .value(&name_text)
        .value(&next)
        .value(&page_rows)
        .value(&page_events)
        .finish();
    let rows = query_on(&mut connection, context.log, &bound, deadline)
        .await
        .map_err(FeedReadError::Statement)?;
    let first = rows
        .first()
        .ok_or(crate::broker::core_rows::RowDecodeError::NoRow {
            statement: READ_WINDOW.name(),
        })?;
    let reader_id: Option<i32> = column(first, &READ_WINDOW, "reader_id")?;
    let dropped_below: Option<i64> = column(first, &READ_WINDOW, "dropped_below")?;
    let next_position: Option<i64> = column(first, &READ_WINDOW, "next_position")?;
    let Some(reader_id) = reader_id else {
        return Err(FeedReadError::ReaderNotRegistered {
            name: request.name.as_str().to_owned(),
        });
    };
    let current = next_position.map_or(0, |next_position| next_position - 1);
    if request.after.get() > current {
        return Err(FeedReadError::PositionAheadOfFeed {
            after: request.after.get(),
            current,
        });
    }
    if let Some(dropped_below) = dropped_below.filter(|dropped| *dropped > next) {
        return Err(FeedReadError::Gap {
            after: request.after.get(),
            resume_after: FeedPosition::from_stored(dropped_below - 1)?,
        });
    }
    let groups = decode_groups(&rows)?;
    Ok(match groups.is_empty() {
        true => Poll::NoGroups { reader_id },
        false => Poll::Groups { reader_id, groups },
    })
}

fn decode_groups(rows: &[tokio_postgres::Row]) -> Result<Vec<FeedGroup>, FeedReadError> {
    let mut groups = Vec::with_capacity(rows.len());
    for row in rows {
        let position: Option<i64> = column(row, &READ_WINDOW, "position")?;
        let Some(position) = position else {
            continue;
        };
        let sequenced_at: DateTime<Utc> = column(row, &READ_WINDOW, "sequenced_at")?;
        let event_count: i16 = column(row, &READ_WINDOW, "event_count")?;
        let bytes: Vec<u8> = column(row, &READ_WINDOW, "events")?;
        let events = decode_group(&bytes, event_count)
            .map_err(|source| FeedReadError::GroupUndecodable { position, source })?;
        groups.push(FeedGroup {
            position: FeedPosition::from_stored(position)?,
            sequenced_at,
            events,
        });
    }
    Ok(groups)
}

/// Saves the acknowledged position when a save is due. A failed save changes
/// nothing: the reader reads again from an older stored position.
async fn save_position_if_due(
    context: &FeedReadContext<'_>,
    request: &FeedReadRequest<'_>,
    reader_id: i32,
) -> SaveOutcome {
    if !context.saves.due(request.name.as_str()) {
        return SaveOutcome::NotDue;
    }
    match save_position(context, reader_id, request.after.next_group()).await {
        Ok(()) => SaveOutcome::Saved,
        Err(failure) => SaveOutcome::Failed(failure),
    }
}

/// What a position save did.
#[derive(Debug)]
pub(crate) enum SaveOutcome {
    NotDue,
    Saved,
    /// The save failed; the stored position stays older.
    Failed(StatementFailure),
}

async fn save_position(
    context: &FeedReadContext<'_>,
    reader_id: i32,
    next: i64,
) -> Result<(), StatementFailure> {
    let deadline = context.pool.caller_work_deadline();
    let mut connection = context
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| StatementFailure::NotSent {
            statement: SAVE_POSITION.name(),
            cause: NotSentCause::Checkout(cause),
        })?;
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let _set = execute_in(
        &mut tx,
        context.log,
        &SET_ASYNCHRONOUS_COMMIT.bind().finish(),
        deadline,
    )
    .await?;
    let save = SAVE_POSITION.bind().value(&reader_id).value(&next).finish();
    let _updated = execute_in(&mut tx, context.log, &save, deadline).await?;
    tx.commit(deadline).await
}

/// Reads the groups after `after` (FED-3), waiting up to `max_wait` for the
/// first one.
///
/// Effects: acknowledges `after` (a save at most every save interval). It
/// writes no feed row. A refused read acknowledges nothing.
///
/// Errors: [`FeedReadError`].
pub(crate) async fn read_feed(
    context: &FeedReadContext<'_>,
    request: &FeedReadRequest<'_>,
) -> Result<FeedRead, FeedReadError> {
    let interval = Duration::from_millis(FEED_SEQUENCE_INTERVAL_MS);
    read_feed_polling(context, request, interval).await
}

/// [`read_feed`] with its own poll interval: a waiting read polls every
/// `interval` and wakes at the doorbell notice before that.
///
/// Errors: [`FeedReadError`].
pub(crate) async fn read_feed_polling(
    context: &FeedReadContext<'_>,
    request: &FeedReadRequest<'_>,
    interval: Duration,
) -> Result<FeedRead, FeedReadError> {
    let wait_until = Instant::now().checked_add(request.max_wait);
    let mut doorbell_alive = matches!(context.doorbell, Doorbell::Subscribed(_));
    loop {
        match poll_once(context, request).await? {
            Poll::Groups { reader_id, groups } => {
                let last = groups.last().map(|group| group.position);
                let _save = save_position_if_due(context, request, reader_id).await;
                return Ok(FeedRead::Window {
                    groups,
                    last_position: last.unwrap_or(request.after),
                });
            }
            Poll::NoGroups { reader_id } => {
                let left = wait_until.map(|until| until.saturating_duration_since(Instant::now()));
                if left.is_some_and(|left| left.is_zero()) {
                    let _save = save_position_if_due(context, request, reader_id).await;
                    return Ok(FeedRead::Empty {
                        position: request.after,
                    });
                }
                let pause = left.map_or(interval, |left| left.min(interval));
                doorbell_alive = wait_for_doorbell(&context.doorbell, doorbell_alive, pause).await;
            }
        }
    }
}

/// Waits `pause`, or until the doorbell rings. Returns whether the doorbell
/// can still ring (a stopped listener rings no more).
async fn wait_for_doorbell(doorbell: &Doorbell<'_>, alive: bool, pause: Duration) -> bool {
    match (doorbell, alive) {
        (Doorbell::Subscribed(subscription), true) => {
            match tokio::time::timeout(pause, subscription.recv()).await {
                Ok(WakeEvent::Stopped) => false,
                Ok(WakeEvent::Notified | WakeEvent::Gap) | Err(_) => true,
            }
        }
        (Doorbell::Subscribed(_) | Doorbell::PollOnly, _) => {
            tokio::time::sleep(pause).await;
            alive
        }
    }
}
