//! The held calls that were refused at their apply in a recent window, counted
//! by refusal code.
//!
//! A refused call has its answer in `perennial_caller_commands` until the sweep
//! of the request records. The caller committed, and a program that never reads
//! the answer does not learn of the refusal: the health report and the live
//! check show it to an operator.
//!
//! Reads only, over the index of the refused calls alone.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::outbox::{
    decode_command_answer, CallAnswerOutcome, CallerCommandAnswerCode, CallerCommandKind,
    OutboxError,
};
use crate::feed::held_call_refused::notice_of;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::events::held_call_codes::code_text;
use perennial_core_model::events::HeldCallRefusalNotice;

/// The window of the counts. Engine tuning: a longer window shows an older
/// refusal; a shorter one forgets a refusal of the last deploy sooner. No
/// decision of the engine reads it.
pub const REFUSED_CALLS_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

/// The most refused calls of one read, newest first. Engine tuning: the web UI
/// repeats this read while a page is open, and it takes one row of about 100
/// bytes for each refusal, so 10,000 rows stay near 1 MB. A higher bound covers
/// the whole window at a higher rate of refusals; a lower one makes the read
/// cheaper. The counts stay correct in both cases: when the window has more
/// refusals, the report names the shorter window that the counts cover.
pub const REFUSED_CALLS_MAXIMUM: usize = 10_000;

/// The calls of one refusal code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusedCallCount {
    pub refusal: HeldCallRefusalNotice,
    pub calls: u64,
}

/// The refused held calls of the time `window` before the read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedHeldCalls {
    /// How far back the counts go: [`REFUSED_CALLS_WINDOW`], or less when that
    /// time has more than [`REFUSED_CALLS_MAXIMUM`] refused calls.
    pub window: Duration,
    /// Each code that refused a call, the most frequent first.
    pub by_code: Vec<RefusedCallCount>,
}

/// Why the refused calls cannot be read.
#[derive(Debug, thiserror::Error)]
pub enum RefusedCallsError {
    /// A stored refusal does not read.
    #[error("the stored refusal of a held call is not valid: {cause}")]
    StoredRefusal { cause: String },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<OutboxError> for RefusedCallsError {
    fn from(error: OutboxError) -> Self {
        Self::StoredRefusal {
            cause: error.to_string(),
        }
    }
}

/// `answer = 3` is the predicate of the index
/// `perennial_caller_commands_refused`: written out, so that a prepared statement
/// can use it.
pub(crate) static READ_REFUSED_CALLS: TypedStatement = TypedStatement::new(
    "ops_read_refused_calls",
    "SELECT c.kind, c.answer_detail, c.applied_at, perennial.perennial_now() AS read_at \
     FROM perennial.perennial_caller_commands c \
     WHERE c.answer = 3 \
       AND c.applied_at >= perennial.perennial_now() - ($1::bigint::float8 * interval '1 second') \
     ORDER BY c.applied_at DESC \
     LIMIT $2",
    &[ParameterType::Int8, ParameterType::Int8],
);

/// One refused call, as its row tells it (used by pure count tests).
#[cfg(any(test, feature = "test-support"))]
struct RefusedRow {
    refusal: HeldCallRefusalNotice,
    applied_at: DateTime<Utc>,
    read_at: DateTime<Utc>,
}

/// Counts refused calls inline by refusal code without building a row vector.
struct RefusedCallCounter {
    index: HashMap<&'static str, usize>,
    by_code: Vec<RefusedCallCount>,
}

impl RefusedCallCounter {
    fn new() -> Self {
        Self {
            index: HashMap::new(),
            by_code: Vec::new(),
        }
    }

    fn record(&mut self, refusal: HeldCallRefusalNotice) {
        let key = code_text(refusal);
        match self.index.get(key).copied() {
            Some(pos) => {
                self.by_code[pos].calls = self.by_code[pos].calls.saturating_add(1);
            }
            None => {
                let pos = self.by_code.len();
                let _prev = self.index.insert(key, pos);
                self.by_code.push(RefusedCallCount { refusal, calls: 1 });
            }
        }
    }

    fn finish(mut self, window: Duration) -> RefusedHeldCalls {
        self.by_code.sort_by(|left, right| {
            let texts = || code_text(left.refusal).cmp(code_text(right.refusal));
            right.calls.cmp(&left.calls).then_with(texts)
        });
        RefusedHeldCalls {
            window,
            by_code: self.by_code,
        }
    }
}

/// Reads the refused held calls of the last [`REFUSED_CALLS_WINDOW`].
///
/// Errors: [`RefusedCallsError`]. Writes nothing.
pub async fn read_refused_calls(
    pool: &CorePool,
    log: StatementLog,
) -> Result<RefusedHeldCalls, RefusedCallsError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_REFUSED_CALLS, deadline).await?;
    let window = i64::try_from(REFUSED_CALLS_WINDOW.as_secs())
        .unwrap_or_else(|_| panic!("the window {REFUSED_CALLS_WINDOW:?} passes i64 seconds"));
    let limit = i64::try_from(REFUSED_CALLS_MAXIMUM)
        .unwrap_or_else(|_| panic!("the row bound {REFUSED_CALLS_MAXIMUM} passes i64"));
    let bound = READ_REFUSED_CALLS
        .bind()
        .value(&window)
        .value(&limit)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let mut counter = RefusedCallCounter::new();
    for row in &rows {
        counter.record(decode_refusal(row)?);
    }
    let window = match rows.last() {
        Some(oldest) if rows.len() >= REFUSED_CALLS_MAXIMUM => {
            let statement = &READ_REFUSED_CALLS;
            let shape = |cause: RowDecodeError| RefusedCallsError::Broker(BrokerError::from(cause));
            let applied_at: DateTime<Utc> =
                column(oldest, statement, "applied_at").map_err(shape)?;
            let read_at: DateTime<Utc> = column(oldest, statement, "read_at").map_err(shape)?;
            (read_at - applied_at).to_std().unwrap_or(Duration::ZERO)
        }
        Some(_) | None => REFUSED_CALLS_WINDOW,
    };
    Ok(counter.finish(window))
}

fn decode_refusal(
    row: &perennial_core_db::db::Row,
) -> Result<HeldCallRefusalNotice, RefusedCallsError> {
    let statement = &READ_REFUSED_CALLS;
    let shape = |cause: RowDecodeError| RefusedCallsError::Broker(BrokerError::from(cause));
    let kind_code: i16 = column(row, statement, "kind").map_err(shape)?;
    let detail: Option<&[u8]> = column(row, statement, "answer_detail").map_err(shape)?;
    let kind = CallerCommandKind::from_db_code(kind_code).ok_or_else(|| {
        RefusedCallsError::StoredRefusal {
            cause: format!("unknown caller command kind {kind_code}"),
        }
    })?;
    let answer = CallerCommandAnswerCode::Refused.to_db_code();
    match decode_command_answer(kind, answer, detail)? {
        CallAnswerOutcome::RefusedAtApply(refusal) => Ok(notice_of(&refusal)),
        other @ (CallAnswerOutcome::Applied(_)
        | CallAnswerOutcome::NotYetApplied
        | CallAnswerOutcome::NotCommittedYet
        | CallAnswerOutcome::NotCommitted
        | CallAnswerOutcome::OutcomeUnknowable(_)) => Err(RefusedCallsError::StoredRefusal {
            cause: format!("the answer of a refused call reads as {other:?}"),
        }),
    }
}

/// The counts of `newest`, the refused calls of the window from the newest on,
/// of which a read takes at most `maximum`. Pure.
#[cfg(any(test, feature = "test-support"))]
fn counted(newest: &[RefusedRow], maximum: usize) -> RefusedHeldCalls {
    let mut counter = RefusedCallCounter::new();
    for row in newest {
        counter.record(row.refusal);
    }
    let window = match newest.last() {
        Some(oldest) if newest.len() >= maximum => (oldest.read_at - oldest.applied_at)
            .to_std()
            .unwrap_or(Duration::ZERO),
        Some(_) | None => REFUSED_CALLS_WINDOW,
    };
    counter.finish(window)
}

#[cfg(test)]
#[path = "refused_calls_tests.rs"]
mod tests;
