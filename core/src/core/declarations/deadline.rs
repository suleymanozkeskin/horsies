//! The deadline of a hook task run and of a workflow run: its declared length and its
//! stored form.

use std::time::Duration;

use chrono::{DateTime, Utc};

/// The longest deadline length that a definition stores (a hook deadline or a
/// run deadline): 100,000 years of 365.25 days. Reason: a deadline is a
/// `timestamptz` (last day 294276 AD) and the engine adds the length to a time
/// in `chrono` (last year 262143); with this maximum every start before the
/// year 160,000 stays inside both.
pub const DEADLINE_LENGTH_MAXIMUM: Duration = Duration::from_secs(100_000 * 31_557_600);

/// Why a declared hook deadline or run deadline length cannot be stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StoredLengthError {
    #[error("the length is not above zero")]
    NotPositive,
    #[error("the length is not a whole number of microseconds")]
    NotWholeMicroseconds,
    #[error("the length is above {maximum:?}")]
    AboveMaximum { maximum: Duration },
}

/// A stored deadline that no definition stores: its kind and its length do not
/// match the column CHECK, or its length is above [`DEADLINE_LENGTH_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("stored deadline kind {kind} with length {micros:?} µs")]
pub struct StoredDeadlineError {
    pub kind: i16,
    pub micros: Option<i64>,
}

/// The stored microseconds of a positive length of at most `maximum`.
pub(crate) fn stored_length_micros(
    length: Duration,
    maximum: Duration,
) -> Result<i64, StoredLengthError> {
    if length.is_zero() {
        return Err(StoredLengthError::NotPositive);
    }
    if !length.subsec_nanos().is_multiple_of(1_000) {
        return Err(StoredLengthError::NotWholeMicroseconds);
    }
    if length > maximum {
        return Err(StoredLengthError::AboveMaximum { maximum });
    }
    i64::try_from(length.as_micros()).map_err(|_| StoredLengthError::AboveMaximum { maximum })
}

/// The length of a stored deadline of `micros` microseconds; `None` for one that
/// no definition stores: not above 0, or above [`DEADLINE_LENGTH_MAXIMUM`]. Pure.
fn stored_deadline_length(micros: i64) -> Option<Duration> {
    let length = Duration::from_micros(u64::try_from(micros).ok()?);
    (!length.is_zero() && length <= DEADLINE_LENGTH_MAXIMUM).then_some(length)
}

/// `start` plus `length`.
///
/// # Panics
///
/// When the sum leaves the `chrono` range: every declared length and every one
/// that a row gives is at most [`DEADLINE_LENGTH_MAXIMUM`], so this is a defect.
fn instant_after_length(start: DateTime<Utc>, length: Duration) -> DateTime<Utc> {
    let sum = chrono::Duration::from_std(length)
        .ok()
        .and_then(|delta| start.checked_add_signed(delta));
    match sum {
        Some(instant) => instant,
        None => panic!(
            "deadline length {length:?} after {start} leaves the time range; every stored \
             length is at most {DEADLINE_LENGTH_MAXIMUM:?}"
        ),
    }
}

/// The written deadline of a hook task run, as a hook declaration names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndHookDeadline {
    /// The hook task run's deadline is its subject's end time plus this length
    /// (`deadline_kind` 1; more than 0, whole microseconds).
    AfterEnd(Duration),
    /// The hook task run has no deadline (`deadline_kind` 2).
    NoDeadline,
}

impl EndHookDeadline {
    /// The stored `(deadline_kind, deadline_length in microseconds)`.
    pub(crate) fn stored(self) -> Result<(i16, Option<i64>), StoredLengthError> {
        match self {
            Self::AfterEnd(length) => Ok((
                1,
                Some(stored_length_micros(length, DEADLINE_LENGTH_MAXIMUM)?),
            )),
            Self::NoDeadline => Ok((2, None)),
        }
    }

    /// The deadline of a stored `(deadline_kind, length in microseconds)`.
    pub(crate) fn from_stored(kind: i16, micros: Option<i64>) -> Result<Self, StoredDeadlineError> {
        match (kind, micros) {
            (1, Some(stored)) => stored_deadline_length(stored)
                .map(Self::AfterEnd)
                .ok_or(StoredDeadlineError { kind, micros }),
            (2, None) => Ok(Self::NoDeadline),
            (kind, micros) => Err(StoredDeadlineError { kind, micros }),
        }
    }

    /// The deadline instant of a hook task run whose subject ended at `ended_at`.
    pub(crate) fn instant_after(self, ended_at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::NoDeadline => None,
            Self::AfterEnd(length) => Some(instant_after_length(ended_at, length)),
        }
    }
}

/// The run deadline of a workflow definition, written on its version row:
/// the deadline of every run that the engine starts of the version and of a
/// start that names no deadline of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowRunDeadline {
    /// The run's deadline is its due time plus this length (`run_deadline_kind`
    /// 1; more than 0, whole microseconds, at most
    /// [`DEADLINE_LENGTH_MAXIMUM`]).
    AfterDue(Duration),
    /// The run has no deadline (`run_deadline_kind` 2).
    NoDeadline,
}

impl WorkflowRunDeadline {
    /// The stored `(run_deadline_kind, run_deadline_length in microseconds)`.
    pub(crate) fn stored(self) -> Result<(i16, Option<i64>), StoredLengthError> {
        match self {
            Self::AfterDue(length) => Ok((
                1,
                Some(stored_length_micros(length, DEADLINE_LENGTH_MAXIMUM)?),
            )),
            Self::NoDeadline => Ok((2, None)),
        }
    }

    /// The deadline of a stored `(run_deadline_kind, length in microseconds)`.
    pub(crate) fn from_stored(kind: i16, micros: Option<i64>) -> Result<Self, StoredDeadlineError> {
        match (kind, micros) {
            (1, Some(stored)) => stored_deadline_length(stored)
                .map(Self::AfterDue)
                .ok_or(StoredDeadlineError { kind, micros }),
            (2, None) => Ok(Self::NoDeadline),
            (kind, micros) => Err(StoredDeadlineError { kind, micros }),
        }
    }

    /// The deadline instant of a run due at `due_at`, or none.
    pub(crate) fn instant_after(self, due_at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::NoDeadline => None,
            Self::AfterDue(length) => Some(instant_after_length(due_at, length)),
        }
    }
}
