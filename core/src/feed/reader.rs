//! The readers of the feed: register, unregister, read and the current
//! position (API v9 FED-1 to FED-4).
//!
//! A read is one prepared statement in one snapshot, read only: no xid, no WAL,
//! no fsync. It reads at most [`FEED_PAGE_EVENTS_MAXIMUM`] events from at most
//! [`FEED_PAGE_ROWS`] groups per window. Every event has its own position
//! (its group and its place in the group), so a window may start and end in
//! the middle of a group. A reader that saves the position of an event and
//! crashes passes it as `after` and resumes at the next event.
//!
//! A reader stores a group watermark at most every
//! [`FEED_POSITION_SAVE_INTERVAL_SECS`] seconds, with an asynchronous commit:
//! the first group that still holds an event after its acknowledged position
//! (`FeedPosition::first_group_still_needed`). Retention keeps every group
//! from the watermark. A lost save leaves an older watermark: a leaf drop
//! waits longer and a reader that starts from the stored watermark reads some
//! events again. Nothing is lost.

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
    column, execute_in, first_row, one_row, query_in, read_on, StatementLog,
};
use crate::broker::good_reads::GoodReads;
use crate::broker::process_listener::{fixed_channel, ProcessListener};
use crate::feed::packed::{decode_group, PackedDecodeError, PackedEvent};
use crate::feed::position::{FeedPosition, NegativePosition};
use perennial_core_db::db::{
    CheckoutClass, CorePool, FailedTransactionOutcome, IsolationLevel, NotSentCause, ParameterType,
    PayloadFilter, StatementFailure, TypedStatement, WakeEvent, WakeSubscription,
};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::defaults::FEED_PAGE_EVENTS_MAXIMUM;
use perennial_core_model::core::defaults::{
    FEED_DOORBELL_CHANNEL, FEED_PAGE_ROWS, FEED_POSITION_SAVE_INTERVAL_SECS,
    FEED_READER_MIN_LAG_SECS, FEED_SEQUENCE_INTERVAL_MS, LOCK_NS_FEED_REGISTRY,
};
use perennial_core_model::core::id_texts::FeedPositionWithin;
use perennial_core_model::refusal::TextHasNul;

/// The most bytes of a reader name (the table CHECK).
pub(crate) const READER_NAME_MAX_BYTES: usize = 255;

/// The longest `max_lag`, in seconds. A real constraint of the storage: the
/// registration builds the `interval` from whole hours (`make_interval`
/// takes them as a 32-bit integer), whole minutes and the seconds with
/// their microseconds, so every whole microsecond below this limit is
/// stored exactly.
pub(crate) const MAX_LAG_STORAGE_LIMIT_SECS: u64 = 2_147_483_647 * 3_600;

/// The name of a feed reader: 1 to [`READER_NAME_MAX_BYTES`] UTF-8 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FeedReaderName(String);

/// Why a reader name is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FeedReaderNameError {
    #[error("a feed reader name is not empty")]
    Empty,
    #[error("a feed reader name is at most {READER_NAME_MAX_BYTES} bytes, not {bytes}")]
    TooLong { bytes: usize },
    #[error(transparent)]
    HasNul(TextHasNul),
}

impl FeedReaderNameError {
    /// The `InvalidCall` code of the refusal: `NAME_INVALID` for the length,
    /// `TEXT_HAS_NUL` for a NUL character. Pure.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::Empty | Self::TooLong { .. } => InvalidCallCode::NameInvalid,
            Self::HasNul(refused) => refused.invalid_call(),
        }
    }
}

impl FeedReaderName {
    /// The name of a text. Pure.
    pub fn parse(text: &str) -> Result<FeedReaderName, FeedReaderNameError> {
        match text.len() {
            0 => Err(FeedReaderNameError::Empty),
            bytes if bytes > READER_NAME_MAX_BYTES => Err(FeedReaderNameError::TooLong { bytes }),
            _ => match TextHasNul::check(text) {
                Ok(()) => Ok(FeedReaderName(text.to_owned())),
                Err(refused) => Err(FeedReaderNameError::HasNul(refused)),
            },
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The maximum lag that a reader declares: how long retention keeps the events
/// that the reader has not read. At least one minute; no maximum except the
/// storage limit [`MAX_LAG_STORAGE_LIMIT_SECS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedMaxLag(Duration);

/// Why a maximum lag is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FeedMaxLagError {
    #[error("a feed reader declares a maximum lag of at least {FEED_READER_MIN_LAG_SECS} seconds, not {given:?}")]
    BelowMinimum { given: Duration },
    #[error("a feed reader maximum lag is at most {MAX_LAG_STORAGE_LIMIT_SECS} seconds (the interval storage), not {given:?}")]
    OverStorageLimit { given: Duration },
    #[error("a feed reader maximum lag is a whole number of microseconds, not {given:?}")]
    NotWholeMicroseconds { given: Duration },
}

impl FeedMaxLag {
    /// The maximum lag of a duration. Pure.
    pub fn new(given: Duration) -> Result<FeedMaxLag, FeedMaxLagError> {
        if given < Duration::from_secs(FEED_READER_MIN_LAG_SECS) {
            return Err(FeedMaxLagError::BelowMinimum { given });
        }
        if given > Duration::from_secs(MAX_LAG_STORAGE_LIMIT_SECS) {
            return Err(FeedMaxLagError::OverStorageLimit { given });
        }
        if !given.subsec_nanos().is_multiple_of(1_000) {
            return Err(FeedMaxLagError::NotWholeMicroseconds { given });
        }
        Ok(FeedMaxLag(given))
    }

    /// The lag as a duration.
    pub const fn get(self) -> Duration {
        self.0
    }

    /// The lag in whole microseconds. The limit of [`FeedMaxLag::new`]
    /// keeps it inside 63 bits. Pure.
    fn micros(self) -> i64 {
        i64::try_from(self.0.as_micros()).unwrap_or(i64::MAX)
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
    /// The start position names no place of the feed: its group is above the
    /// last group that exists, or below the oldest readable group, or it
    /// names an event that its group does not hold.
    #[error(
        "the start position {start} is outside {lowest} to {highest} (the positions that can be read from)"
    )]
    StartPositionOutOfRange {
        start: FeedPosition,
        lowest: FeedPosition,
        highest: FeedPosition,
    },
    #[error("the feed registration did not commit: {0}")]
    NotCommitted(#[source] StatementFailure),
    #[error("the commit of the feed registration has an unknown outcome: {0}")]
    OutcomeUnknown(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] perennial_core_db::db::row_decode::RowDecodeError),
    #[error(transparent)]
    StoredPositionNegative(#[from] NegativePosition),
}

static LOCK_REGISTRY: TypedStatement = TypedStatement::new(
    "feed_registry_lock_exclusive",
    "SELECT pg_advisory_xact_lock($1, 0)",
    &[ParameterType::Int4],
);

static READ_COUNTER_FOR_REGISTRATION: TypedStatement = TypedStatement::new(
    "feed_register_read_counter",
    "SELECT next_position, dropped_below FROM perennial.perennial_feed_counter",
    &[],
);

static INSERT_READER: TypedStatement = TypedStatement::new(
    "feed_register_insert_reader",
    "INSERT INTO perennial.perennial_feed_readers (reader_id, position, moved_at, max_lag, name) \
     SELECT coalesce(max(reader_id), 0) + 1, $2, perennial.perennial_now(), make_interval(hours => ($3 / 3600000000)::int4, \
     mins => (($3 % 3600000000) / 60000000)::int4, \
     secs => ($3 % 60000000)::float8 / 1000000.0), $1 \
     FROM perennial.perennial_feed_readers \
     ON CONFLICT (name) DO NOTHING \
     RETURNING position",
    &[ParameterType::Text, ParameterType::Int8, ParameterType::Int8],
);

static READ_STORED_POSITION: TypedStatement = TypedStatement::new(
    "feed_register_read_stored_position",
    "SELECT position FROM perennial.perennial_feed_readers WHERE name = $1",
    &[ParameterType::Text],
);

static DELETE_READER: TypedStatement = TypedStatement::new(
    "feed_unregister_delete_reader",
    "DELETE FROM perennial.perennial_feed_readers WHERE name = $1 RETURNING reader_id",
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

static READ_GROUP_EVENT_COUNT: TypedStatement = TypedStatement::new(
    "feed_register_read_group_event_count",
    "SELECT event_count FROM perennial.perennial_feed_events WHERE position = $1",
    &[ParameterType::Int8],
);

impl CounterFacts {
    /// The position after the last group that exists now.
    fn newest(self) -> Result<FeedPosition, NegativePosition> {
        FeedPosition::end_of_group(self.next_position - 1)
    }

    /// The position before the oldest group that is still readable.
    fn before_oldest(self) -> Result<FeedPosition, NegativePosition> {
        FeedPosition::end_of_group(self.dropped_below - 1)
    }
}

/// The position that a start stands at, before the range check. Pure.
fn start_position(
    start: FeedStart,
    counter: CounterFacts,
) -> Result<FeedPosition, NegativePosition> {
    match start {
        FeedStart::Now => counter.newest(),
        FeedStart::Oldest => counter.before_oldest(),
        FeedStart::After(position) => Ok(position),
    }
}

/// What the range check of a start position needs to read next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartCheck {
    /// The position is in range.
    InRange,
    /// The position is outside the groups that exist.
    OutOfRange,
    /// The position is an event inside `group`: it is in range when the group
    /// holds an event after it.
    NeedsEventCount { group: i64, index: u16 },
}

/// Checks the group of a start position against the counter. Pure.
fn check_start(position: FeedPosition, counter: CounterFacts) -> StartCheck {
    let highest = counter.next_position - 1;
    match position.within() {
        FeedPositionWithin::EndOfGroup => {
            match (counter.dropped_below - 1..=highest).contains(&position.group()) {
                true => StartCheck::InRange,
                false => StartCheck::OutOfRange,
            }
        }
        FeedPositionWithin::Event { index } => {
            match (counter.dropped_below..=highest).contains(&position.group()) {
                true => StartCheck::NeedsEventCount {
                    group: position.group(),
                    index,
                },
                false => StartCheck::OutOfRange,
            }
        }
    }
}

fn out_of_range(
    start: FeedPosition,
    counter: CounterFacts,
) -> Result<FeedRegisterError, NegativePosition> {
    Ok(FeedRegisterError::StartPositionOutOfRange {
        start,
        lowest: counter.before_oldest()?,
        highest: counter.newest()?,
    })
}

/// The start position of a registration, checked against the groups that
/// exist. An event position is in range when its group holds a later event.
async fn checked_start_position(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    start: FeedStart,
    counter: CounterFacts,
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<FeedPosition, FeedRegisterError> {
    let position = start_position(start, counter)?;
    match check_start(position, counter) {
        StartCheck::InRange => Ok(position),
        StartCheck::OutOfRange => Err(out_of_range(position, counter)?),
        StartCheck::NeedsEventCount { group, index } => {
            let statement = READ_GROUP_EVENT_COUNT.bind().value(&group).finish();
            let rows = query_in(tx, log, &statement, deadline)
                .await
                .map_err(FeedRegisterError::NotCommitted)?;
            let event_count: Option<i16> = match first_row(rows) {
                Some(row) => Some(column(&row, &READ_GROUP_EVENT_COUNT, "event_count")?),
                None => None,
            };
            match event_count.is_some_and(|count| i32::from(index) + 1 < i32::from(count)) {
                true => Ok(position),
                false => Err(out_of_range(position, counter)?),
            }
        }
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
    let position = checked_start_position(&mut tx, log, start, counter, deadline).await?;
    let next = position.first_group_still_needed();
    let name_text = name.as_str();
    let lag_micros = max_lag.micros();
    let insert = INSERT_READER
        .bind()
        .value(&name_text)
        .value(&next)
        .value(&lag_micros)
        .finish();
    let inserted = query_in(&mut tx, log, &insert, deadline)
        .await
        .map_err(FeedRegisterError::NotCommitted)?;
    let (standing, already_registered) = match first_row(inserted) {
        Some(_) => (position, false),
        None => {
            let existing = READ_STORED_POSITION.bind().value(&name_text).finish();
            let rows = query_in(&mut tx, log, &existing, deadline)
                .await
                .map_err(FeedRegisterError::NotCommitted)?;
            let row = one_row(rows, &READ_STORED_POSITION)?;
            let stored_next: i64 = column(&row, &READ_STORED_POSITION, "position")?;
            (FeedPosition::end_of_group(stored_next - 1)?, true)
        }
    };
    commit_registration(tx, deadline).await?;
    Ok(ReaderRegistered {
        position: standing,
        already_registered,
    })
}

async fn commit_registration(
    tx: perennial_core_db::db::Transaction<'_>,
    deadline: perennial_core_db::db::WorkDeadline,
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
    "SELECT coalesce((SELECT next_position - 1 FROM perennial.perennial_feed_counter), 0) AS position",
    &[],
);

/// Why a read of facts failed. Nothing changed; a read has no effect.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FeedFactsError {
    #[error("the feed read failed: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] perennial_core_db::db::row_decode::RowDecodeError),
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
    let rows = read_on(
        &mut connection,
        log,
        &READ_CURRENT_POSITION.bind().finish(),
        deadline,
    )
    .await
    .map_err(FeedFactsError::Statement)?;
    let row = one_row(rows, &READ_CURRENT_POSITION)?;
    let position: i64 = column(&row, &READ_CURRENT_POSITION, "position")?;
    Ok(FeedPosition::end_of_group(position)?)
}

// ---------------------------------------------------------------------------
// The read
// ---------------------------------------------------------------------------

/// One event of a window with its own position and the time its group was
/// sequenced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PositionedEvent {
    /// The position of this event: a reader that saves it and passes it as
    /// `after` resumes at the next event.
    pub position: FeedPosition,
    pub sequenced_at: DateTime<Utc>,
    pub event: PackedEvent,
}

/// The answer of a read that did not refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FeedRead {
    /// The events after `after` in feed order, at least one, at most
    /// [`FEED_PAGE_EVENTS_MAXIMUM`]. The window may start and end inside a
    /// group. `last_position` is the position of its last event.
    Window {
        events: Vec<PositionedEvent>,
        last_position: FeedPosition,
    },
    /// No event after `after` within the wait. `position` is `after`.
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
    #[error("the position {after} is above the last group of the feed, {current}")]
    PositionAheadOfFeed { after: FeedPosition, current: i64 },
    /// `after` names an event inside a group, and the group holds no event
    /// after it (no read gives such a position).
    #[error("the position {after} names a place after the last event of its group, which holds {event_count} events")]
    PositionPastGroupEnd {
        after: FeedPosition,
        event_count: i16,
    },
    /// Groups after `after` were dropped. `resume_after`: the position to pass
    /// as `after` to read from the oldest group that remains.
    #[error("the groups after position {after} were dropped; the oldest readable group follows {resume_after}")]
    Gap {
        after: FeedPosition,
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
    Unreadable(#[from] perennial_core_db::db::row_decode::RowDecodeError),
    #[error(transparent)]
    StoredPositionNegative(#[from] NegativePosition),
}

/// How a waiting read hears of a new group before its next poll.
pub(crate) enum Doorbell<'listener> {
    /// The caller has no listener (a process with no session URL, or a test
    /// that reads on a fixed cadence): the read polls every interval.
    PollOnly,
    /// The process listener of the caller. A waiting read subscribes to the
    /// feed doorbell [`FEED_DOORBELL_CHANNEL`] on it, so every reader of the
    /// process shares the one listener connection. The read wakes at a
    /// notice, and polls at the interval too. When the subscription is
    /// refused or the listener stops, the read polls only.
    ProcessListener(&'listener ProcessListener),
}

/// The longest that a waiting read waits for its doorbell subscription. A
/// read that does not get it in this time polls only.
pub(crate) const DOORBELL_SUBSCRIBE_BOUND: Duration = Duration::from_secs(2);

/// The doorbell of one waiting read.
pub(crate) enum DoorbellWatch {
    /// A live subscription to the feed doorbell.
    Ringing(WakeSubscription),
    /// No doorbell: the read polls every interval. The cause is one of: the
    /// caller gave no listener, the read does not wait, the subscription was
    /// refused or late, or the listener stopped.
    PollingOnly,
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
    /// Where the read notes each look that answered.
    pub good_reads: GoodReads,
}

static READ_WINDOW: TypedStatement = TypedStatement::new(
    "feed_read_window",
    "WITH c AS MATERIALIZED ( \
         SELECT dropped_below, next_position FROM perennial.perennial_feed_counter), \
     rd AS MATERIALIZED ( \
         SELECT reader_id FROM perennial.perennial_feed_readers WHERE name = $1), \
     w AS MATERIALIZED ( \
         SELECT e.position, e.event_count, \
                sum(e.event_count) OVER (ORDER BY e.position) AS running \
         FROM c CROSS JOIN LATERAL ( \
             SELECT position, event_count FROM perennial.perennial_feed_events \
             WHERE position >= $2 AND NOT (c.dropped_below > $2) \
             ORDER BY position LIMIT $3) e) \
     SELECT (SELECT reader_id FROM rd) AS reader_id, c.dropped_below, c.next_position, \
            g.position, g.sequenced_at, g.event_count, g.events \
     FROM (SELECT 1) AS one \
     LEFT JOIN c ON true \
     LEFT JOIN LATERAL ( \
         SELECT e.position, e.sequenced_at, e.event_count, e.events \
         FROM w JOIN perennial.perennial_feed_events e ON e.position = w.position \
         WHERE w.running - w.event_count < $4) g ON true \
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
    "UPDATE perennial.perennial_feed_readers \
     SET position = $2, moved_at = perennial.perennial_now() \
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
    Events {
        reader_id: i32,
        events: Vec<PositionedEvent>,
    },
    NoEvents {
        reader_id: i32,
    },
}

/// The groups of one window read, with the facts of the counter.
struct WindowRows {
    reader_id: Option<i32>,
    dropped_below: Option<i64>,
    current: i64,
    groups: Vec<StoredGroup>,
}

/// One stored group, decoded.
pub(crate) struct StoredGroup {
    group: i64,
    sequenced_at: DateTime<Utc>,
    event_count: i16,
    events: Vec<PackedEvent>,
}

/// The bounds of the statement of one window read after `after`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WindowBounds {
    /// The first group that can hold an event after the position.
    pub first_group: i64,
    /// The most groups of one window.
    pub page_rows: i64,
    /// The events that the groups must reach: the page of events and the
    /// events of the first group that the position has read already.
    pub events_wanted: i64,
}

impl WindowBounds {
    /// The bounds of a window after `after`. Pure.
    pub(crate) fn after(position: FeedPosition) -> WindowBounds {
        let events_wanted = FEED_PAGE_EVENTS_MAXIMUM + position.events_read_in_first_group();
        WindowBounds {
            first_group: position.first_group_still_needed(),
            page_rows: i64::try_from(FEED_PAGE_ROWS).unwrap_or(i64::MAX),
            events_wanted: i64::try_from(events_wanted).unwrap_or(i64::MAX),
        }
    }
}

/// Checks `after` against the counter that a window read saw: `dropped_below`
/// (the oldest readable group; `None` before the counter row) and `current`
/// (the last group that exists). Pure.
///
/// Errors: [`FeedReadError::PositionAheadOfFeed`], [`FeedReadError::Gap`].
pub(crate) fn check_window_position(
    after: FeedPosition,
    dropped_below: Option<i64>,
    current: i64,
) -> Result<(), FeedReadError> {
    if after.group() > current {
        return Err(FeedReadError::PositionAheadOfFeed { after, current });
    }
    match dropped_below.filter(|dropped| *dropped > after.first_group_still_needed()) {
        Some(dropped_below) => Err(FeedReadError::Gap {
            after,
            resume_after: FeedPosition::end_of_group(dropped_below - 1)?,
        }),
        None => Ok(()),
    }
}

/// Reads one window now, in one snapshot.
async fn poll_once(
    context: &FeedReadContext<'_>,
    request: &FeedReadRequest<'_>,
) -> Result<Poll, FeedReadError> {
    let rows = read_window_rows(context, request).await?;
    let Some(reader_id) = rows.reader_id else {
        return Err(FeedReadError::ReaderNotRegistered {
            name: request.name.as_str().to_owned(),
        });
    };
    check_window_position(request.after, rows.dropped_below, rows.current)?;
    let events = window_events(request.after, rows.groups)?;
    Ok(match events.is_empty() {
        true => Poll::NoEvents { reader_id },
        false => Poll::Events { reader_id, events },
    })
}

async fn read_window_rows(
    context: &FeedReadContext<'_>,
    request: &FeedReadRequest<'_>,
) -> Result<WindowRows, FeedReadError> {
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
    let window = WindowBounds::after(request.after);
    let name_text = request.name.as_str();
    let bound = READ_WINDOW
        .bind()
        .value(&name_text)
        .value(&window.first_group)
        .value(&window.page_rows)
        .value(&window.events_wanted)
        .finish();
    let rows = read_on(&mut connection, context.log, &bound, deadline)
        .await
        .map_err(FeedReadError::Statement)?;
    let first = rows
        .first()
        .ok_or(perennial_core_db::db::row_decode::RowDecodeError::NoRow {
            statement: READ_WINDOW.name(),
        })?;
    let next_position: Option<i64> = column(first, &READ_WINDOW, "next_position")?;
    Ok(WindowRows {
        reader_id: column(first, &READ_WINDOW, "reader_id")?,
        dropped_below: column(first, &READ_WINDOW, "dropped_below")?,
        current: next_position.map_or(0, |next_position| next_position - 1),
        groups: decode_groups(&rows, &READ_WINDOW)?,
    })
}

/// The groups of the rows of a window statement (the columns `position`,
/// `sequenced_at`, `event_count` and `events`), decoded. A row with no
/// position is the row of an empty window.
pub(crate) fn decode_groups(
    rows: &[tokio_postgres::Row],
    statement: &TypedStatement,
) -> Result<Vec<StoredGroup>, FeedReadError> {
    let mut groups = Vec::with_capacity(rows.len());
    for row in rows {
        let position: Option<i64> = column(row, statement, "position")?;
        let Some(position) = position else {
            continue;
        };
        let event_count: i16 = column(row, statement, "event_count")?;
        let bytes: &[u8] = column(row, statement, "events")?;
        let events = decode_group(bytes, event_count)
            .map_err(|source| FeedReadError::GroupUndecodable { position, source })?;
        groups.push(StoredGroup {
            group: position,
            sequenced_at: column(row, statement, "sequenced_at")?,
            event_count,
            events,
        });
    }
    Ok(groups)
}

/// The events of `groups` after `after`, each with its own position, cut at
/// [`FEED_PAGE_EVENTS_MAXIMUM`]. The last event of a group has the position
/// at the end of its group. Pure.
///
/// Errors: [`FeedReadError::PositionPastGroupEnd`] when `after` names an event
/// of its group that is the last one or later.
pub(crate) fn window_events(
    after: FeedPosition,
    groups: Vec<StoredGroup>,
) -> Result<Vec<PositionedEvent>, FeedReadError> {
    let mut events = Vec::new();
    for group in groups {
        let already_read = match group.group == after.first_group_still_needed() {
            true => after.events_read_in_first_group(),
            false => 0,
        };
        if already_read >= group.events.len() && already_read > 0 {
            return Err(FeedReadError::PositionPastGroupEnd {
                after,
                event_count: group.event_count,
            });
        }
        let last_index = group.events.len().saturating_sub(1);
        for (index, event) in group.events.into_iter().enumerate().skip(already_read) {
            if events.len() == FEED_PAGE_EVENTS_MAXIMUM {
                return Ok(events);
            }
            let position = match index == last_index {
                true => FeedPosition::end_of_group(group.group)?,
                false => {
                    FeedPosition::of_event(group.group, u16::try_from(index).unwrap_or(u16::MAX))?
                }
            };
            events.push(PositionedEvent {
                position,
                sequenced_at: group.sequenced_at,
                event,
            });
        }
    }
    Ok(events)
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
    match save_position(context, reader_id, request.after.first_group_still_needed()).await {
        Ok(()) => SaveOutcome::Saved,
        Err(_failure) => SaveOutcome::Failed,
    }
}

/// What a position save did.
#[derive(Debug)]
pub(crate) enum SaveOutcome {
    NotDue,
    Saved,
    /// The save failed; the stored position stays older.
    Failed,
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

/// Reads the events after `after` (FED-3), waiting up to `max_wait` for the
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
    let mut doorbell = DoorbellWatch::subscribe(&context.doorbell, request.max_wait).await;
    loop {
        let polled = poll_once(context, request).await?;
        request.good_reads.note();
        match polled {
            Poll::Events { reader_id, events } => {
                let last = events.last().map(|event| event.position);
                let _save = save_position_if_due(context, request, reader_id).await;
                return Ok(FeedRead::Window {
                    events,
                    last_position: last.unwrap_or(request.after),
                });
            }
            Poll::NoEvents { reader_id } => {
                let left = wait_until.map(|until| until.saturating_duration_since(Instant::now()));
                if left.is_some_and(|left| left.is_zero()) {
                    let _save = save_position_if_due(context, request, reader_id).await;
                    return Ok(FeedRead::Empty {
                        position: request.after,
                    });
                }
                let pause = left.map_or(interval, |left| left.min(interval));
                doorbell = doorbell.wait(pause).await;
            }
        }
    }
}

impl DoorbellWatch {
    /// Subscribes to the feed doorbell on the process listener of `doorbell`,
    /// before the first poll, so a notice between a poll and the wait is
    /// kept. A read that does not wait (`max_wait` zero) subscribes to
    /// nothing.
    pub(crate) async fn subscribe(doorbell: &Doorbell<'_>, max_wait: Duration) -> DoorbellWatch {
        match doorbell {
            Doorbell::PollOnly => DoorbellWatch::PollingOnly,
            Doorbell::ProcessListener(_) if max_wait.is_zero() => DoorbellWatch::PollingOnly,
            Doorbell::ProcessListener(listener) => {
                let subscribe = listener.subscribe_wake(
                    fixed_channel(FEED_DOORBELL_CHANNEL),
                    PayloadFilter::AnyPayload,
                );
                match tokio::time::timeout(max_wait.min(DOORBELL_SUBSCRIBE_BOUND), subscribe).await
                {
                    Ok(Ok(subscription)) => DoorbellWatch::Ringing(subscription),
                    Ok(Err(_)) | Err(_) => DoorbellWatch::PollingOnly,
                }
            }
        }
    }

    /// Waits `pause`, or until the doorbell rings. Returns the doorbell for
    /// the next wait: a stopped listener rings no more, so it becomes
    /// polling only.
    pub(crate) async fn wait(self, pause: Duration) -> DoorbellWatch {
        match self {
            DoorbellWatch::Ringing(subscription) => {
                match tokio::time::timeout(pause, subscription.recv()).await {
                    Ok(WakeEvent::Stopped) => DoorbellWatch::PollingOnly,
                    Ok(WakeEvent::Notified | WakeEvent::Gap) | Err(_) => {
                        DoorbellWatch::Ringing(subscription)
                    }
                }
            }
            DoorbellWatch::PollingOnly => {
                tokio::time::sleep(pause).await;
                DoorbellWatch::PollingOnly
            }
        }
    }
}
