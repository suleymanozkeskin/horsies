//! Group commit of the plain-success writes of one worker.
//!
//! The outcome writer hands each plain success to [`FinalizeBatcher::submit`]
//! and waits for the answer of its own row. The batcher writes the queued
//! rows with one statement per batch: one round trip for up to
//! [`FUSED_BATCH_MAX_ROWS`] rows whose statement encodes up to
//! `FUSED_BATCH_MAX_BYTES` of parameters: the result envelopes with the ids
//! and the framing of each row (`statement::encoded_statement_bytes`). A row
//! too large to share a statement within `FUSED_BATCH_MAX_BYTES` is written
//! alone; the batcher never refuses it and never splits it.
//!
//! Flush rule, with no timer:
//!
//! - A submit starts a steady flusher while fewer than
//!   [`FINALIZE_BATCH_FLUSHERS`] run. A steady flusher takes every queued
//!   row, up to [`FUSED_BATCH_MAX_ROWS`], writes them, and takes again. It
//!   ends when the queue is empty.
//! - A submit that leaves a full batch waiting starts a surge flusher, while
//!   fewer flushers than the [`FlusherBound`] run in all. A surge flusher
//!   writes full batches only, and ends when less than a full batch waits.
//!
//! So a lone row is written at once, and the rows that arrive while the
//! steady flushers write form the next batch.
//!
//! For `RECONNECT_RAMP` after a confirmation of the liveness lock after a
//! loss (`LockRegains`), no surge flusher starts and a running surge
//! flusher takes no new batch: the held ends that the confirmation woke
//! reach the database through the steady flushers only.
//!
//! Connections: no flusher holds a connection. Each write checks out one
//! connection of the worker pool for its statement, through the reserve gate
//! of the pool, and gives it back when the statement ends. The flusher bound
//! is the batch connections of the pool less the connection of the claim
//! pass, so the flushers and the claim pass leave the reserve of the pool
//! free for the reaper and the per-task writes.
//!
//! An answer resolves only after the statement of its batch returned: an
//! `Applied` row is committed when its writer reads it.
//!
//! Each row comes with the end of the end-write span of its send. At each
//! take, a flusher first answers each queued row whose span ended, with
//! [`RowNotWritten::SpanEndedInQueue`] and no statement. Then a row with at
//! least the statement bound `I` of its span left, less
//! [`SHORT_SPAN_SLACK`], joins a batch of such rows, whose statement has the
//! deadline of the earliest span end of its rows: at least `I` less the
//! slack. A row with less left is written alone, with the time it has left.
//! So no row's send runs past its own span, and no row cuts the deadline of
//! another row by more than the slack. The slack lets a row whose span is
//! `I` from its read (the one send of an end that is not held) join a batch
//! when a flusher takes it within the slack of its read.
//!
//! Each row also comes with its [`RowBatching`]. When the statement of a
//! batch of several rows is cancelled at its end-write deadline
//! ([`BatchFailure::CancelledAtDeadline`]), each of its rows is written
//! alone at once, and the answer of each row that failed names
//! [`RowBatching::AloneAfterDeadline`] for its next send. A row with that
//! batching is written alone, as a short row is, and never joins a batch
//! again: a statement of one row carries fewer bytes than the batch that
//! met the deadline, so it is less work for the server. Every other
//! failure, and a cancel of a statement of one row, keeps the batching of
//! its rows.
//!
//! The queue holds at most `max_queued_rows` rows. A submit on a full queue
//! is answered at once with [`RowNotWritten::QueueFull`]: the row is not
//! sent and does not change.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
use uuid::Uuid;

use crate::core::config::child_sizing::{FINALIZE_BATCH_FLUSHERS, PARENT_POOL_CLAIM_CONNECTIONS};
use crate::core::config::ByteSize;
use crate::core::history::errors::HistoryLeafRefusal;
use crate::core::lifecycle::{AttemptPlacement, TerminalizationOutcome};
use crate::db::{PoolSizing, RefusalCause, StatementFailure, Transience, WORST_END_AFTER_DEADLINE};
use crate::failure_cause::{FailureCause, ServerErrorFacts};
use crate::worker::reconnect_flush::{LockRegains, SurgeFlushers};

#[cfg(test)]
mod encoded_cap_tests;
pub mod statement;
pub mod stop;
#[cfg(test)]
mod tests;

/// The most rows of one batched plain-success statement. Each row holds its
/// task's advisory lock and row lock until the statement ends, so this
/// bounds the locks and the server time of one statement.
pub const FUSED_BATCH_MAX_ROWS: usize = 64;

/// The most bytes of parameters that one batched plain-success statement
/// encodes, unless it carries one row: 8 MiB, the result envelopes with the
/// ids and the framing of each row and the statement
/// ([`statement::encoded_statement_bytes`]). So 63 rows of 128 KiB, or 7
/// rows of the 1 MiB warn size of one result, share one statement. Each
/// statement in flight holds one copy of its rows, so the flushers hold at
/// most the flusher bound times this, plus the rows larger than it, each
/// written alone. The payload limit of a pooled connection is the same
/// size, so a batch of several rows never closes its connection.
pub(crate) const FUSED_BATCH_MAX_BYTES: ByteSize = ByteSize::from_mebibytes(8);

/// How long the worker stop lets the flushers write the queued rows before
/// it cancels them (Python `FINALIZE_BATCH_CLOSE_TIMEOUT_S`): the longest end
/// of a statement after its deadline (`E`, 10 s).
///
/// The close runs after the outcome write drain. Each row's statement ends
/// by the end of its row's span plus `E`, and the drain waits for the
/// longest span plus `E` of the worker, so after a drain in which every
/// write ended no row is queued and no statement runs. A row is left only
/// by a write that the drain cancelled (a defect of the drain bound): a
/// statement of such a row that started before its span ended ends within
/// `E`.
pub const FINALIZE_BATCH_CLOSE_TIMEOUT: Duration = WORST_END_AFTER_DEADLINE;

/// [`FINALIZE_BATCH_FLUSHERS`] as a count of tasks.
const STEADY_FLUSHERS: usize = FINALIZE_BATCH_FLUSHERS as usize;

/// One plain success to write: the task, the claim generation that fences
/// the write, the result envelope text that history stores, and the
/// placement of the attempt that the phase record of its attempt row keeps.
/// The envelope is shared: a send again clones the pointer, not the text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainSuccess {
    pub task_id: Uuid,
    pub claimed_at: DateTime<Utc>,
    pub result_json: Arc<str>,
    pub placement: AttemptPlacement,
}

/// The rows of one statement, in input order: 1 to [`FUSED_BATCH_MAX_ROWS`]
/// rows with distinct task ids. Only [`SuccessBatch::new`] builds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuccessBatch {
    rows: Vec<PlainSuccess>,
}

/// Rows that cannot form one statement.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SuccessBatchError {
    /// No row, or more than [`FUSED_BATCH_MAX_ROWS`].
    #[error("a plain-success batch holds 1 to {FUSED_BATCH_MAX_ROWS} rows, got {size}")]
    SizeOutOfBound { size: usize },
    /// The statement refuses a repeated task id: a repeat would write one
    /// row twice in one statement.
    #[error("a plain-success batch names task {task_id} twice")]
    TaskIdTwice { task_id: Uuid },
}

impl SuccessBatch {
    /// Checks the size and that no task id repeats. Pure.
    pub fn new(rows: Vec<PlainSuccess>) -> Result<SuccessBatch, SuccessBatchError> {
        match rows.len() {
            1..=FUSED_BATCH_MAX_ROWS => {}
            size => return Err(SuccessBatchError::SizeOutOfBound { size }),
        }
        let mut seen = HashSet::with_capacity(rows.len());
        for row in &rows {
            if !seen.insert(row.task_id) {
                return Err(SuccessBatchError::TaskIdTwice {
                    task_id: row.task_id,
                });
            }
        }
        Ok(SuccessBatch { rows })
    }

    pub fn rows(&self) -> &[PlainSuccess] {
        &self.rows
    }
}

/// The end of the end-write span of one row's send: the statement that
/// carries the row ends by then (and by its deadline plus the cancel end).
pub type SpanEnd = Instant;

/// Why the statement of a batch gave no outcome per row. The same error is
/// the answer of every row of the batch.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BatchWriteError {
    /// Nothing reached the server: no row changed.
    #[error("the plain-success batch was not sent: {detail}")]
    NotSent {
        transience: Transience,
        detail: String,
        cause: FailureCause,
    },
    /// The server refused the statement: no row changed. One row of the
    /// batch can be the cause.
    #[error("the plain-success batch was refused: {detail}")]
    Refused {
        transience: Transience,
        detail: String,
        server_error: ServerErrorFacts,
    },
    /// The statement was sent and its reply was lost: each row may have
    /// committed or not. A replay of a row finds it `AlreadyApplied` when it
    /// committed. A success reply after the server cancelled the wait for
    /// synchronous replication is this error too: the rows committed on the
    /// primary and may not be on a standby. The commit of every replay answer
    /// waits for synchronous replication (an `AlreadyApplied` row writes one
    /// WAL record), so a replay answer with no such warning confirms the
    /// earlier commit on the standbys.
    #[error("the plain-success batch has an unknown outcome: {detail}")]
    CommitUnknown { detail: String, cause: FailureCause },
    /// The statement returned rows that break its contract: a row that does
    /// not decode, a count other than the batch, or an outcome of another
    /// task at the position of a row. The statement completed, so what it
    /// wrote is committed; its rows do not say which rows it wrote.
    #[error("the plain-success batch statement broke its row contract: {detail}")]
    ContractBroken { detail: String },
}

impl BatchWriteError {
    /// Whether the cause may clear. An unknown outcome is transient: a
    /// replay classifies each row. A broken contract is permanent.
    pub fn transience(&self) -> Transience {
        match self {
            Self::NotSent { transience, .. } | Self::Refused { transience, .. } => *transience,
            Self::CommitUnknown { .. } => Transience::Transient,
            Self::ContractBroken { .. } => Transience::Permanent,
        }
    }

    /// Whether the server refused the batch because a history leaf that a
    /// row needs is missing (SQLSTATE `55H01`). Every other error is
    /// [`HistoryLeafRefusal::OtherCause`]. Pure.
    pub(crate) fn history_leaf_refusal(&self) -> HistoryLeafRefusal {
        match self {
            Self::Refused { server_error, .. } => {
                HistoryLeafRefusal::of_sqlstate(server_error.sqlstate().code())
            }
            Self::NotSent { .. } | Self::CommitUnknown { .. } | Self::ContractBroken { .. } => {
                HistoryLeafRefusal::OtherCause
            }
        }
    }
}

impl From<&StatementFailure> for BatchWriteError {
    fn from(failure: &StatementFailure) -> BatchWriteError {
        let detail = failure.to_string();
        let transience = failure.transience();
        match failure {
            StatementFailure::NotSent { .. } => BatchWriteError::NotSent {
                transience,
                detail,
                cause: failure.failure_cause(),
            },
            StatementFailure::StatementRefused { cause, .. } => BatchWriteError::Refused {
                transience,
                detail,
                server_error: ServerErrorFacts::of(cause.server_error()),
            },
            StatementFailure::OutcomeUnknown { .. } => BatchWriteError::CommitUnknown {
                detail,
                cause: failure.failure_cause(),
            },
        }
    }
}

/// A failed write of one batch, as the batcher reads it: whether the
/// statement was cancelled at its end-write deadline, and the error that
/// each row of the batch gets ([`BatchFailure::into_error`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchFailure {
    /// The statement ran past its end-write deadline: the core sent a
    /// cancel request and the server answered `query_canceled` (57014)
    /// ([`RefusalCause::CancelledAfterBound`]). Nothing of the statement
    /// committed.
    CancelledAtDeadline(DeadlineCancel),
    /// Every other failure, a `query_canceled` that the core did not ask
    /// for included (a role-level `statement_timeout`, an operator cancel).
    Failed(BatchWriteError),
}

/// The refusal of a statement that the core cancelled at its end-write
/// deadline: the fields of its [`BatchWriteError::Refused`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadlineCancel {
    pub transience: Transience,
    pub detail: String,
    pub server_error: ServerErrorFacts,
}

impl BatchFailure {
    /// The failure of a batch whose statement failed with `failure`. Pure.
    pub fn of_statement(failure: &StatementFailure) -> BatchFailure {
        match failure {
            StatementFailure::StatementRefused {
                cause: cause @ RefusalCause::CancelledAfterBound { .. },
                ..
            } => BatchFailure::CancelledAtDeadline(DeadlineCancel {
                transience: failure.transience(),
                detail: failure.to_string(),
                server_error: ServerErrorFacts::of(cause.server_error()),
            }),
            StatementFailure::StatementRefused {
                cause: RefusalCause::Server(_),
                ..
            }
            | StatementFailure::NotSent { .. }
            | StatementFailure::OutcomeUnknown { .. } => {
                BatchFailure::Failed(BatchWriteError::from(failure))
            }
        }
    }

    /// The error that each row of the batch gets: a cancel at the deadline
    /// is a refusal.
    pub fn into_error(self) -> BatchWriteError {
        match self {
            BatchFailure::CancelledAtDeadline(DeadlineCancel {
                transience,
                detail,
                server_error,
            }) => BatchWriteError::Refused {
                transience,
                detail,
                server_error,
            },
            BatchFailure::Failed(error) => error,
        }
    }
}

/// One outcome per row of a batch, in input order: the outcome at a
/// position is the outcome of the task at that position. Only
/// [`BatchOutcomes::for_batch`] builds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchOutcomes {
    outcomes: Vec<TerminalizationOutcome>,
}

impl BatchOutcomes {
    /// Checks that `outcomes` holds one outcome per row of `batch`, each of
    /// the task at its position. Pure.
    ///
    /// Errors: [`BatchWriteError::ContractBroken`] naming the first
    /// difference.
    pub fn for_batch(
        batch: &SuccessBatch,
        outcomes: Vec<TerminalizationOutcome>,
    ) -> Result<BatchOutcomes, BatchWriteError> {
        if outcomes.len() != batch.rows.len() {
            return Err(BatchWriteError::ContractBroken {
                detail: format!(
                    "{} outcomes for a batch of {} rows",
                    outcomes.len(),
                    batch.rows.len()
                ),
            });
        }
        for (row, outcome) in batch.rows.iter().zip(&outcomes) {
            if outcome.task_id() != row.task_id {
                return Err(BatchWriteError::ContractBroken {
                    detail: format!(
                        "an outcome of task {} at the position of task {}",
                        outcome.task_id(),
                        row.task_id
                    ),
                });
            }
        }
        Ok(BatchOutcomes { outcomes })
    }

    pub fn into_outcomes(self) -> Vec<TerminalizationOutcome> {
        self.outcomes
    }
}

/// Writes one batch as one statement: the batched success statement on the
/// worker pool, or a scripted write in a test.
pub trait SuccessBatchWrite: Send + Sync + 'static {
    /// The bytes that the worker id of this write encodes in each statement
    /// (its text length). The byte cap of a batch counts them.
    fn worker_id_bytes(&self) -> ByteSize;

    /// Write `batch` in one statement, on one checkout of the worker pool,
    /// with the end-write deadline of `span_end`, the earliest span end of
    /// its rows.
    ///
    /// Outcomes: `Ok` with one outcome per row; `Err` with the failure of
    /// the statement, whose error every row of the batch gets.
    fn write(
        &self,
        batch: &SuccessBatch,
        span_end: SpanEnd,
    ) -> impl Future<Output = Result<BatchOutcomes, BatchFailure>> + Send;
}

/// The answer for one row: the outcome of its task, or why it has none.
pub type RowAnswer = Result<TerminalizationOutcome, RowNotWritten>;

/// How a row joins a statement. The writer of an end keeps it across the
/// sends of the end and gives it with each submit
/// ([`FinalizeBatcher::submit`]); the answer of a failed write names it for
/// the next send ([`RowNotWritten::WriteFailed`], [`RowBatching::after_answer`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowBatching {
    /// The row joins a batch of other rows by the take rule.
    Batchable,
    /// A statement of several rows that carried the row was cancelled at
    /// its end-write deadline: each later send of the row is a statement of
    /// its own, for the rest of its span.
    AloneAfterDeadline,
}

impl RowBatching {
    /// The batching of the next send of a row after `answer` of a send with
    /// this batching: a failed write names it; every other answer keeps it.
    /// Pure.
    pub fn after_answer(self, answer: &RowAnswer) -> RowBatching {
        match answer {
            Err(RowNotWritten::WriteFailed { next_send, .. }) => *next_send,
            Ok(_)
            | Err(
                RowNotWritten::StatementCancelledAtStop
                | RowNotWritten::NotSentAtStop
                | RowNotWritten::SpanEndedInQueue
                | RowNotWritten::QueueFull { .. },
            ) => self,
        }
    }

    /// The batching of the later sends of a row with this batching, after
    /// a failed statement that carried it left `later`. Pure.
    fn after_failure(self, later: LaterSends) -> RowBatching {
        match later {
            LaterSends::KeepBatching => self,
            LaterSends::Alone => RowBatching::AloneAfterDeadline,
        }
    }
}

/// What a failed statement leaves for the later sends of its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LaterSends {
    /// Each row keeps its batching.
    KeepBatching,
    /// Each row is sent alone for the rest of its span.
    Alone,
}

/// A statement of several rows that was cancelled at its end-write
/// deadline sends each of its rows alone afterwards. Every other failure,
/// and a statement of one row, keeps the batching of its rows. Pure.
fn later_sends(failure: &BatchFailure, rows: usize) -> LaterSends {
    match (failure, rows) {
        (BatchFailure::CancelledAtDeadline(_), 0 | 1) | (BatchFailure::Failed(_), _) => {
            LaterSends::KeepBatching
        }
        (BatchFailure::CancelledAtDeadline(_), _) => LaterSends::Alone,
    }
}

/// Why a row has no outcome of its own.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RowNotWritten {
    /// The statement of the row's batch failed; `error` says whether the
    /// row changed, and `next_send` how the next send of the row joins a
    /// statement.
    #[error("{error}")]
    WriteFailed {
        error: BatchWriteError,
        next_send: RowBatching,
    },
    /// The worker stop cancelled the flushers at the close timeout while
    /// the statement of the row ran: its commit is unknown.
    #[error("the worker stop cancelled the statement of the row; its commit is unknown")]
    StatementCancelledAtStop,
    /// The worker stop cancelled the flushers before the row was sent: the
    /// row stays RUNNING, and stale RUNNING recovery fails it.
    #[error("the worker stop cancelled the batch writes before the row was sent")]
    NotSentAtStop,
    /// The end-write span of the row's send ended while the row waited in
    /// the queue: the row was not sent and did not change.
    #[error("the end-write span of the row ended before its batch was sent; the row was not sent")]
    SpanEndedInQueue,
    /// The queue held `bound` rows, its bound, at the submit: the row was not
    /// queued, not sent, and did not change. Only ends whose rows recovery
    /// or a cancel moved away while their send ran can fill the queue.
    #[error(
        "the finalize batch queue held {bound} rows, its bound; the row was not queued and not \
         sent"
    )]
    QueueFull { bound: NonZeroUsize },
}

/// What [`FinalizeBatcher::close`] saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReport {
    /// Every queued row was written.
    FlushersDrained,
    /// The close timeout cancelled the flushers. `rows_in_flight` were in a
    /// statement that the cancel ended: their commit is unknown.
    /// `rows_unsent` were never sent: they stay RUNNING for stale recovery.
    FlushersCancelled {
        rows_in_flight: usize,
        rows_unsent: usize,
    },
}

/// Whether the batcher takes rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatcherState {
    /// Takes rows.
    Open,
    /// Refuses rows: the worker stops.
    Closed,
}

/// The most flushers that write at once, steady and surge together: the
/// batch connections of the worker pool ([`PoolSizing::batch_limit`]) less
/// the connection of the claim pass. Each flusher checks out at most one
/// connection, for the statement of one batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlusherBound(NonZeroUsize);

/// The worker pool has no batch connection for a flusher after the claim
/// pass. AppConfig validation refuses a worker pool below the minimum, so a
/// validated profile never meets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "a worker pool with {batch_limit} batch connections leaves none for the batched success \
     writes after the claim pass"
)]
pub struct NoFlusherConnection {
    pub batch_limit: u32,
}

impl FlusherBound {
    /// The flusher bound of a worker pool. Pure.
    ///
    /// Errors: [`NoFlusherConnection`] when the claim pass takes every batch
    /// connection.
    pub fn of_worker_pool(sizing: &PoolSizing) -> Result<FlusherBound, NoFlusherConnection> {
        let batch_limit = sizing.batch_limit();
        let flushers = batch_limit
            .checked_sub(PARENT_POOL_CLAIM_CONNECTIONS)
            .and_then(|count| usize::try_from(count).ok())
            .and_then(NonZeroUsize::new);
        match flushers {
            Some(flushers) => Ok(FlusherBound(flushers)),
            None => Err(NoFlusherConnection { batch_limit }),
        }
    }

    #[cfg(test)]
    pub fn get(self) -> NonZeroUsize {
        self.0
    }

    /// The steady flushers: [`FINALIZE_BATCH_FLUSHERS`], or the bound when
    /// it is smaller. The rest of the bound is for surge flushers.
    fn split(self) -> FlusherBounds {
        let steady = STEADY_FLUSHERS.min(self.0.get());
        FlusherBounds {
            steady,
            surge: self.0.get() - steady,
        }
    }
}

/// The bound of each role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FlusherBounds {
    steady: usize,
    surge: usize,
}

/// The flushers that run now, by role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RunningFlushers {
    pub steady: usize,
    pub surge: usize,
}

/// A steady flusher writes whenever rows wait. A surge flusher writes only
/// while a full batch waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlusherRole {
    Steady,
    Surge,
}

impl FlusherRole {
    fn as_str(self) -> &'static str {
        match self {
            Self::Steady => "steady",
            Self::Surge => "surge",
        }
    }
}

/// The key of one submitted row; a task id can be queued twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct RowKey(u64);

/// A row in the queue or in a statement. Its answer channel stays in
/// [`State::answers`] until the row is answered.
#[derive(Debug, Clone)]
struct QueuedRow {
    key: RowKey,
    row: PlainSuccess,
    span_end: SpanEnd,
    batching: RowBatching,
}

/// One send of a row as a submit gives it, before the queue gives it its
/// key.
struct SubmittedRow {
    row: PlainSuccess,
    span_end: SpanEnd,
    batching: RowBatching,
}

/// Why a submit is not queued.
enum SubmitRefusal {
    /// The batcher closed: a defect of the caller.
    Closed,
    /// The queue holds its bound: the row is answered at once through
    /// `answer` with [`RowNotWritten::QueueFull`].
    QueueFull { answer: oneshot::Sender<RowAnswer> },
}

/// How much of its span a queued row may lack against the statement bound
/// `I` and still join a batch of rows with `I` left: the time between the
/// read of an end and the take of its row, when a flusher takes it at once
/// or after one statement of normal latency. A batch statement's deadline
/// is cut by at most this much.
pub(crate) const SHORT_SPAN_SLACK: Duration = Duration::from_millis(250);

/// How much of its span a queued row has left at a take, against the
/// statement bound `I` of the batcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpanLeft {
    /// At least `I` less [`SHORT_SPAN_SLACK`]: it joins a batch of such
    /// rows, whose deadline is cut by at most the slack.
    Full,
    /// Less than `I` less the slack: its send has the time left, so it is
    /// written alone.
    Short,
}

/// How much of its span a row whose span ends at `span_end` has left at
/// `now`, against `statement_bound` less [`SHORT_SPAN_SLACK`]. Pure.
fn span_left_at(span_end: SpanEnd, now: Instant, statement_bound: Duration) -> SpanLeft {
    match span_end.saturating_duration_since(now)
        >= statement_bound.saturating_sub(SHORT_SPAN_SLACK)
    {
        true => SpanLeft::Full,
        false => SpanLeft::Short,
    }
}

/// Whether one more row keeps the statement of a batch within
/// [`FUSED_BATCH_MAX_BYTES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ByteFit {
    /// The batch with the row is at most the cap.
    WithinCap,
    /// The batch with the row is above the cap.
    AboveCap,
}

/// Whether the statement of a batch whose rows encode `taken` bytes keeps
/// within [`FUSED_BATCH_MAX_BYTES`] with one more row that encodes `row`
/// bytes ([`statement::encoded_row_bytes`]), for a worker id of `worker_id`
/// bytes. Pure.
fn byte_fit(taken: ByteSize, row: ByteSize, worker_id: ByteSize) -> ByteFit {
    let rows = ByteSize::from_bytes(taken.size_bytes().saturating_add(row.size_bytes()));
    match statement::encoded_statement_bytes(rows, worker_id) <= FUSED_BATCH_MAX_BYTES {
        true => ByteFit::WithinCap,
        false => ByteFit::AboveCap,
    }
}

/// What a take does with the next queued row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextRow {
    /// The row joins the batch; the take goes on.
    Take,
    /// The row is the batch: the take ends with it.
    TakeAlone,
    /// The row stays queued, first in line, and the take goes on.
    LeaveQueued,
    /// The row stays queued, first in line, and the take ends.
    EndBatch,
}

/// The rule of [`take_rows`] for the next queued row. Pure.
///
/// The first row is always taken: alone when its span left is short or
/// when its batching is [`RowBatching::AloneAfterDeadline`]. A later row
/// stays queued when its span left is short, when its batching is alone, or
/// when the batch holds its task id; so a batchable row behind such a row
/// still joins the batch. A later row that would take the batch above
/// [`FUSED_BATCH_MAX_BYTES`] ends the batch. So a first row larger than the
/// cap is written alone.
fn next_row(
    first: bool,
    left: SpanLeft,
    batching: RowBatching,
    repeated: bool,
    fit: ByteFit,
) -> NextRow {
    match (first, left, batching, repeated, fit) {
        (true, SpanLeft::Short, _, _, _) | (true, _, RowBatching::AloneAfterDeadline, _, _) => {
            NextRow::TakeAlone
        }
        (true, SpanLeft::Full, RowBatching::Batchable, _, _)
        | (false, SpanLeft::Full, RowBatching::Batchable, false, ByteFit::WithinCap) => {
            NextRow::Take
        }
        (false, SpanLeft::Short, _, _, _)
        | (false, _, RowBatching::AloneAfterDeadline, _, _)
        | (false, SpanLeft::Full, RowBatching::Batchable, true, _) => NextRow::LeaveQueued,
        (false, SpanLeft::Full, RowBatching::Batchable, false, ByteFit::AboveCap) => {
            NextRow::EndBatch
        }
    }
}

/// Take the rows of one statement from the front of `queue` at `now`,
/// oldest first, by [`next_row`]: up to [`FUSED_BATCH_MAX_ROWS`] rows and
/// up to [`FUSED_BATCH_MAX_BYTES`], or one row. The rows left keep their
/// order. Takes nothing from an empty queue.
fn take_rows(
    queue: &mut VecDeque<QueuedRow>,
    now: Instant,
    statement_bound: Duration,
    worker_id: ByteSize,
) -> Vec<QueuedRow> {
    let mut taken: Vec<QueuedRow> = Vec::new();
    let mut taken_bytes = ByteSize::from_bytes(0);
    let mut task_ids = HashSet::new();
    let mut left_queued: Vec<QueuedRow> = Vec::new();
    while taken.len() < FUSED_BATCH_MAX_ROWS {
        let Some(queued) = queue.pop_front() else {
            break;
        };
        let bytes = statement::encoded_row_bytes(&queued.row);
        let rule = next_row(
            taken.is_empty(),
            span_left_at(queued.span_end, now, statement_bound),
            queued.batching,
            task_ids.contains(&queued.row.task_id),
            byte_fit(taken_bytes, bytes, worker_id),
        );
        match rule {
            NextRow::Take => {
                let _new = task_ids.insert(queued.row.task_id);
                taken_bytes = ByteSize::from_bytes(
                    taken_bytes.size_bytes().saturating_add(bytes.size_bytes()),
                );
                taken.push(queued);
            }
            NextRow::TakeAlone => {
                taken.push(queued);
                break;
            }
            NextRow::LeaveQueued => left_queued.push(queued),
            NextRow::EndBatch => {
                left_queued.push(queued);
                break;
            }
        }
    }
    for queued in left_queued.into_iter().rev() {
        queue.push_front(queued);
    }
    taken
}

/// A shape of taken rows that no statement may carry: a defect of the take.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum FusedBatchDefect {
    #[error("a fused batch with no row")]
    NoRow,
    #[error("a fused batch of {rows} rows, above {FUSED_BATCH_MAX_ROWS}")]
    RowsAboveMax { rows: usize },
    #[error(
        "a fused batch of {rows} rows and {bytes} bytes, above {} bytes",
        FUSED_BATCH_MAX_BYTES.size_bytes()
    )]
    BytesAboveCap { rows: usize, bytes: u64 },
}

/// The rows that one flusher took for one statement: 1 to
/// [`FUSED_BATCH_MAX_ROWS`] rows whose statement encodes at most
/// [`FUSED_BATCH_MAX_BYTES`], or exactly one row. Built only by
/// [`FusedBatch::of_taken`].
#[derive(Debug)]
struct FusedBatch {
    rows: Vec<QueuedRow>,
}

impl FusedBatch {
    /// The shape check of [`FusedBatch`]. Pure.
    fn shape_of(rows: &[QueuedRow], worker_id: ByteSize) -> Result<(), FusedBatchDefect> {
        let encoded_rows = rows
            .iter()
            .map(|queued| statement::encoded_row_bytes(&queued.row).size_bytes())
            .fold(0_u64, u64::saturating_add);
        let bytes =
            statement::encoded_statement_bytes(ByteSize::from_bytes(encoded_rows), worker_id)
                .size_bytes();
        match rows.len() {
            0 => Err(FusedBatchDefect::NoRow),
            1 => Ok(()),
            count if count > FUSED_BATCH_MAX_ROWS => {
                Err(FusedBatchDefect::RowsAboveMax { rows: count })
            }
            count if bytes > FUSED_BATCH_MAX_BYTES.size_bytes() => {
                Err(FusedBatchDefect::BytesAboveCap { rows: count, bytes })
            }
            _ => Ok(()),
        }
    }

    /// The batch of `rows`, which [`take_rows`] took.
    ///
    /// Panics on any other shape: a defect of the take.
    fn of_taken(rows: Vec<QueuedRow>, worker_id: ByteSize) -> FusedBatch {
        match FusedBatch::shape_of(&rows, worker_id) {
            Ok(()) => FusedBatch { rows },
            Err(defect) => panic!("the finalize batcher took {defect}"),
        }
    }

    fn rows(&self) -> &[QueuedRow] {
        &self.rows
    }
}

/// What a flusher takes from the queue.
enum Taken {
    /// Rows for one statement, by [`take_rows`]. The flusher checks their
    /// shape ([`FusedBatch::of_taken`]) after it leaves the lock.
    Batch(Vec<QueuedRow>),
    /// Nothing for this role: the flusher ends, and its count is already
    /// lowered.
    Ended,
}

/// The state behind the lock. Every critical section is free of panics, so
/// the lock is never poisoned.
struct State {
    phase: BatcherState,
    queue: VecDeque<QueuedRow>,
    /// The answer channel of every row not answered yet: queued or in a
    /// statement. At most the queue bound plus one batch per flusher.
    answers: HashMap<RowKey, oneshot::Sender<RowAnswer>>,
    running: RunningFlushers,
    rows_in_flight: usize,
    next_key: u64,
    flushers: JoinSet<()>,
}

impl State {
    /// Queue `submitted` and say which flusher the flush rule starts, if
    /// any. The count of that role is raised here, in the same critical
    /// section. A surge flusher starts only when `surge` allows it.
    fn admit(
        &mut self,
        submitted: SubmittedRow,
        answer: oneshot::Sender<RowAnswer>,
        max_queued_rows: NonZeroUsize,
        bounds: FlusherBounds,
        surge: SurgeFlushers,
    ) -> Result<Option<FlusherRole>, SubmitRefusal> {
        match self.phase {
            BatcherState::Open => {}
            BatcherState::Closed => return Err(SubmitRefusal::Closed),
        }
        if self.queue.len() >= max_queued_rows.get() {
            return Err(SubmitRefusal::QueueFull { answer });
        }
        let key = RowKey(self.next_key);
        self.next_key = self.next_key.wrapping_add(1);
        let SubmittedRow {
            row,
            span_end,
            batching,
        } = submitted;
        self.queue.push_back(QueuedRow {
            key,
            row,
            span_end,
            batching,
        });
        let _absent = self.answers.insert(key, answer);
        let role = match (
            self.running.steady < bounds.steady,
            self.running.surge < bounds.surge && self.queue.len() >= FUSED_BATCH_MAX_ROWS,
            surge,
        ) {
            (true, _, _) => Some(FlusherRole::Steady),
            (false, true, SurgeFlushers::Allowed) => Some(FlusherRole::Surge),
            (false, false, _) | (false, true, SurgeFlushers::HeldInRamp) => None,
        };
        match role {
            Some(FlusherRole::Steady) => self.running.steady += 1,
            Some(FlusherRole::Surge) => self.running.surge += 1,
            None => {}
        }
        Ok(role)
    }

    /// Answer each queued row whose span ended by `now` with
    /// [`RowNotWritten::SpanEndedInQueue`]: it is never sent. The rows left
    /// keep their order.
    fn answer_span_ended(&mut self, now: Instant) {
        let (ended, waiting): (VecDeque<QueuedRow>, VecDeque<QueuedRow>) = self
            .queue
            .drain(..)
            .partition(|queued| queued.span_end <= now);
        self.queue = waiting;
        for queued in ended {
            // Every queued row keeps its answer channel until it is answered;
            // a caller that left does not read the answer.
            if let Some(sender) = self.answers.remove(&queued.key) {
                let _unread = sender.send(Err(RowNotWritten::SpanEndedInQueue));
            }
        }
    }

    /// Take the queued rows for one statement at `now` ([`take_rows`]),
    /// after the rows whose span ended are answered
    /// ([`State::answer_span_ended`]).
    ///
    /// The oldest row decides the batch: a row with less than
    /// `statement_bound` of its span left ([`SpanLeft::Short`]), or a row
    /// sent alone after a deadline cancel
    /// ([`RowBatching::AloneAfterDeadline`]), is taken alone; else the batch
    /// takes the batchable rows with at least that much left, and the other
    /// rows stay queued, first in line. A row whose task id
    /// the batch already holds stays queued, first in line, for the next
    /// batch. A row that would take the batch above
    /// [`FUSED_BATCH_MAX_BYTES`] ends the batch and stays first in line. A
    /// surge flusher takes nothing while less than a full batch waits, and
    /// nothing while `surge` holds it back. Taking nothing ends the flusher:
    /// its count is lowered here, so a submit never sees a flusher that
    /// ended.
    fn take_batch(
        &mut self,
        role: FlusherRole,
        now: Instant,
        statement_bound: Duration,
        worker_id: ByteSize,
        surge: SurgeFlushers,
    ) -> Taken {
        self.answer_span_ended(now);
        let full_batch_waits = self.queue.len() >= FUSED_BATCH_MAX_ROWS;
        let taken = match (role, full_batch_waits, surge) {
            (FlusherRole::Surge, false, _) | (FlusherRole::Surge, _, SurgeFlushers::HeldInRamp) => {
                Vec::new()
            }
            (FlusherRole::Steady, _, _) | (FlusherRole::Surge, true, SurgeFlushers::Allowed) => {
                take_rows(&mut self.queue, now, statement_bound, worker_id)
            }
        };
        match taken.is_empty() {
            true => {
                self.lower_count(role);
                Taken::Ended
            }
            false => {
                self.rows_in_flight += taken.len();
                Taken::Batch(taken)
            }
        }
    }

    fn lower_count(&mut self, role: FlusherRole) {
        match role {
            FlusherRole::Steady => self.running.steady = self.running.steady.saturating_sub(1),
            FlusherRole::Surge => self.running.surge = self.running.surge.saturating_sub(1),
        }
    }

    /// Joined flushers that ended. A flusher that panicked gives its panic,
    /// for the caller to raise after it leaves the lock.
    fn reap_finished(&mut self) -> Option<Box<dyn std::any::Any + Send>> {
        let mut panic = None;
        while let Some(joined) = self.flushers.try_join_next() {
            if let Err(error) = joined {
                if let Ok(payload) = error.try_into_panic() {
                    panic = Some(payload);
                }
            }
        }
        panic
    }
}

/// What the flushers share.
struct Shared<W: SuccessBatchWrite> {
    write: W,
    /// `I`: the end-write deadline of a statement whose rows each have at
    /// least this much of their span left.
    statement_bound: Duration,
    max_queued_rows: NonZeroUsize,
    bounds: FlusherBounds,
    /// The confirmations of the liveness lock after a loss: the ramp of the
    /// surge flushers.
    regains: LockRegains,
    state: Mutex<State>,
}

impl<W: SuccessBatchWrite> Shared<W> {
    fn lock_state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect(
            "no critical section of the finalize batcher panics, so its lock is not poisoned",
        )
    }

    /// Whether surge flushers may run now.
    fn surge_flushers_now(&self) -> SurgeFlushers {
        self.regains.surge_flushers_at(Instant::now())
    }

    /// Send `answer` to the caller of `key`. A caller that left (its future
    /// was dropped) does not read it; its row is written all the same.
    fn answer(&self, key: RowKey, answer: RowAnswer) {
        let sender = self.lock_state().answers.remove(&key);
        let sender = sender
            .expect("a row in a statement keeps its answer channel until its flusher answers it");
        let _unread = sender.send(answer);
    }

    /// Write `rows` as one batch and answer each row.
    ///
    /// When the server refuses a batch of several rows, one row can be the
    /// cause: each row is then written alone, once, and gets the answer of
    /// its own write. A failure that is not about one row (not sent, an
    /// unknown outcome, a broken contract) is the answer of every row. A
    /// failed answer names the batching of the row's next send: after a
    /// cancel at the end-write deadline of a batch of several rows, each row
    /// is sent alone for the rest of its span ([`later_sends`]).
    async fn write_and_answer(&self, fused: &FusedBatch) {
        let rows = fused.rows();
        let batch = batch_of(fused);
        let failure = match self.write.write(&batch, earliest_span_end(rows)).await {
            Ok(outcomes) => {
                tracing::debug!(rows = rows.len(), "the finalize batch wrote its rows");
                for (queued, outcome) in rows.iter().zip(outcomes.into_outcomes()) {
                    self.answer(queued.key, Ok(outcome));
                }
                return;
            }
            Err(failure) => failure,
        };
        let later = later_sends(&failure, rows.len());
        let error = failure.into_error();
        let after = after_failure(&error, rows.len());
        log_failed_batch(after, later, &error, rows.len());
        match after {
            AfterFailure::WriteEachAlone => {
                for queued in rows {
                    let answer = self
                        .write_alone(queued, queued.batching.after_failure(later))
                        .await;
                    self.answer(queued.key, answer);
                }
            }
            AfterFailure::AnswerEveryRow => {
                for queued in rows {
                    self.answer(
                        queued.key,
                        Err(RowNotWritten::WriteFailed {
                            error: error.clone(),
                            next_send: queued.batching.after_failure(later),
                        }),
                    );
                }
            }
        }
    }

    /// Write one row as a batch of one. A failed write answers `next_send`
    /// as the batching of the row's next send: a statement of one row keeps
    /// the batching of its row.
    async fn write_alone(&self, queued: &QueuedRow, next_send: RowBatching) -> RowAnswer {
        let batch = SuccessBatch::new(vec![queued.row.clone()])
            .expect("one row is a batch inside its bound");
        match self.write.write(&batch, queued.span_end).await {
            Ok(outcomes) => Ok(outcomes
                .into_outcomes()
                .into_iter()
                .next()
                .expect("BatchOutcomes holds one outcome per row of its batch")),
            Err(failure) => Err(RowNotWritten::WriteFailed {
                error: failure.into_error(),
                next_send,
            }),
        }
    }
}

/// What follows a failed batch write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterFailure {
    WriteEachAlone,
    AnswerEveryRow,
}

/// Log a failed write of a batch of `rows` rows that `after` and `later`
/// follow.
fn log_failed_batch(after: AfterFailure, later: LaterSends, error: &BatchWriteError, rows: usize) {
    match (after, later) {
        (AfterFailure::WriteEachAlone, LaterSends::KeepBatching) => {
            tracing::warn!(
                rows,
                %error,
                "Finalize batch of {rows} rows refused ({error}); writing each row alone",
            );
        }
        (AfterFailure::WriteEachAlone, LaterSends::Alone) => {
            tracing::warn!(
                rows,
                %error,
                "Finalize batch of {rows} rows cancelled at its end-write deadline ({error}); \
                 writing each row alone, now and on each later send within its span",
            );
        }
        (AfterFailure::AnswerEveryRow, LaterSends::KeepBatching | LaterSends::Alone) => {
            tracing::error!(
                rows,
                %error,
                "the finalize batch write failed: {error}; every row of it gets the error",
            );
        }
    }
}

/// A refused batch of several rows is split; any other failure is the
/// answer of every row. Pure.
fn after_failure(error: &BatchWriteError, rows: usize) -> AfterFailure {
    match (error, rows) {
        (BatchWriteError::Refused { .. }, 0 | 1)
        | (
            BatchWriteError::NotSent { .. }
            | BatchWriteError::CommitUnknown { .. }
            | BatchWriteError::ContractBroken { .. },
            _,
        ) => AfterFailure::AnswerEveryRow,
        (BatchWriteError::Refused { .. }, _) => AfterFailure::WriteEachAlone,
    }
}

/// The earliest span end of `rows`, which [`State::take_batch`] took: one
/// row at least. For a batch of rows with the full statement bound left, it
/// is at least that bound away; a short row is alone. Pure.
fn earliest_span_end(rows: &[QueuedRow]) -> SpanEnd {
    rows.iter()
        .map(|queued| queued.span_end)
        .min()
        .expect("take_batch takes at least one row")
}

/// The statement rows of a checked fused batch: 1 to the maximum, no task
/// id twice.
fn batch_of(fused: &FusedBatch) -> SuccessBatch {
    SuccessBatch::new(
        fused
            .rows()
            .iter()
            .map(|queued| queued.row.clone())
            .collect(),
    )
    .expect("take_batch takes 1 to FUSED_BATCH_MAX_ROWS rows with distinct task ids")
}

/// The count and the rows of one running flusher. It lowers the count when
/// the flusher future is dropped before the flusher ended: an abort at the
/// close timeout, or a panic.
struct RunningFlusher<W: SuccessBatchWrite> {
    shared: Arc<Shared<W>>,
    role: FlusherRole,
    in_flight: Vec<RowKey>,
    ended: bool,
}

impl<W: SuccessBatchWrite> RunningFlusher<W> {
    /// The statement of the held rows returned and every row is answered.
    fn finish_batch(&mut self) {
        let mut state = self.shared.lock_state();
        state.rows_in_flight = state.rows_in_flight.saturating_sub(self.in_flight.len());
        self.in_flight.clear();
    }
}

impl<W: SuccessBatchWrite> Drop for RunningFlusher<W> {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        let mut guard = self.shared.lock_state();
        let state = &mut *guard;
        state.lower_count(self.role);
        state.rows_in_flight = state.rows_in_flight.saturating_sub(self.in_flight.len());
        match state.phase {
            // The close aborted this flusher and answers what is left.
            BatcherState::Closed => {}
            // Only a panic ends a flusher early while the batcher is open.
            // The answers of its rows are dropped, so each caller fails
            // loud; with no other flusher left, the queued rows fail too.
            BatcherState::Open => {
                for key in &self.in_flight {
                    let _dropped = state.answers.remove(key);
                }
                if state.running.steady + state.running.surge == 0 {
                    for queued in state.queue.drain(..) {
                        let _dropped = state.answers.remove(&queued.key);
                    }
                }
            }
        }
    }
}

/// One flusher: write batches while the flush rule of `role` finds one.
async fn flush<W: SuccessBatchWrite>(shared: Arc<Shared<W>>, role: FlusherRole) {
    let mut running = RunningFlusher {
        shared: Arc::clone(&shared),
        role,
        in_flight: Vec::new(),
        ended: false,
    };
    loop {
        let surge = shared.surge_flushers_now();
        let taken = shared.lock_state().take_batch(
            role,
            Instant::now(),
            shared.statement_bound,
            shared.write.worker_id_bytes(),
            surge,
        );
        let rows = match taken {
            Taken::Batch(rows) => rows,
            Taken::Ended => {
                running.ended = true;
                tracing::trace!(role = role.as_str(), "a finalize batch flusher ended");
                return;
            }
        };
        running.in_flight = rows.iter().map(|queued| queued.key).collect();
        // A shape defect panics here, outside the lock: the drop of `running`
        // drops the answers of its rows, so each caller fails loud.
        let batch = FusedBatch::of_taken(rows, shared.write.worker_id_bytes());
        shared.write_and_answer(&batch).await;
        running.finish_batch();
    }
}

/// Raise the panic of a joined flusher; a cancel (the close) is expected.
fn raise_panic_of(joined: Result<(), JoinError>) {
    if let Err(error) = joined {
        if let Ok(payload) = error.try_into_panic() {
            std::panic::resume_unwind(payload);
        }
    }
}

/// The answer of one submitted row.
///
/// Dropping it leaves the row queued or in its statement: its batch is
/// still written, and nobody reads the answer.
#[must_use = "a dropped answer leaves the row written with nobody reading its outcome"]
pub struct PendingRow {
    task_id: Uuid,
    receiver: oneshot::Receiver<RowAnswer>,
}

impl PendingRow {
    /// Wait for the answer. It comes only after the statement of the row's
    /// batch returned, or at the close.
    ///
    /// Panics when the answer channel closed with no answer: the flusher
    /// that held the row panicked (a defect, raised to every row it held).
    pub async fn answer(self) -> RowAnswer {
        let PendingRow { task_id, receiver } = self;
        match receiver.await {
            Ok(answer) => answer,
            Err(_closed) => panic!(
                "task {task_id}: the finalize batcher dropped the answer of its row; the flusher \
                 that held it panicked"
            ),
        }
    }
}

/// Group commit of plain-success writes; see the module documentation.
///
/// Each end submits one row at a time, so the queue holds at most one row
/// per end in a plain-success send. `max_queued_rows` bounds it (on a
/// worker: `finalize_queue_bound`, strictly above the held ends plus the
/// tasks in flight); a submit on a full queue is answered
/// [`RowNotWritten::QueueFull`].
pub struct FinalizeBatcher<W: SuccessBatchWrite> {
    shared: Arc<Shared<W>>,
}

impl<W: SuccessBatchWrite> Clone for FinalizeBatcher<W> {
    fn clone(&self) -> Self {
        FinalizeBatcher {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<W: SuccessBatchWrite> FinalizeBatcher<W> {
    /// A batcher that writes with `write`. `statement_bound` is the
    /// end-write deadline of a statement with no span cut (`I`, the runner
    /// heartbeat interval on a worker pool): a row with less of its span
    /// left is written alone. Starts no flusher. The batcher keeps the
    /// record of the confirmations of the liveness lock after a loss, which
    /// the held ends of its worker share (`FinalizeBatcher::lock_regains`).
    pub fn new(
        write: W,
        statement_bound: Duration,
        max_queued_rows: NonZeroUsize,
        flushers: FlusherBound,
    ) -> FinalizeBatcher<W> {
        FinalizeBatcher {
            shared: Arc::new(Shared {
                write,
                statement_bound,
                max_queued_rows,
                bounds: flushers.split(),
                regains: LockRegains::new(),
                state: Mutex::new(State {
                    phase: BatcherState::Open,
                    queue: VecDeque::new(),
                    answers: HashMap::new(),
                    running: RunningFlushers::default(),
                    rows_in_flight: 0,
                    next_key: 0,
                    flushers: JoinSet::new(),
                }),
            }),
        }
    }

    /// `I`: the end-write deadline of a statement with no span cut.
    pub(crate) fn statement_bound(&self) -> Duration {
        self.shared.statement_bound
    }

    /// The record of the confirmations of the liveness lock after a loss
    /// that this batcher reads for its reconnect ramp. The held ends of the
    /// worker write it ([`crate::worker::held_ends::HeldEnds::new`]).
    pub(crate) fn lock_regains(&self) -> LockRegains {
        self.shared.regains.clone()
    }

    #[cfg(test)]
    pub fn state(&self) -> BatcherState {
        self.shared.lock_state().phase
    }

    /// The most flushers of both roles that run at once.
    #[cfg(test)]
    pub fn max_flushers(&self) -> usize {
        self.shared.bounds.steady + self.shared.bounds.surge
    }

    #[cfg(test)]
    pub fn running_flushers(&self) -> RunningFlushers {
        self.shared.lock_state().running
    }

    /// Queue `row`, whose send ends by `span_end` and joins a statement by
    /// `batching`, and start the flusher that the flush rule asks for.
    /// Returns at once; the row is queued when this returns.
    ///
    /// Must run inside a tokio runtime: a flusher is a task.
    ///
    /// A queue that holds `max_queued_rows` rows does not take the row: its
    /// answer is [`RowNotWritten::QueueFull`] at once.
    ///
    /// Panics (a defect of the caller): the batcher is closed. Also raises
    /// the panic of a flusher that ended with one.
    pub fn submit(
        &self,
        row: PlainSuccess,
        span_end: SpanEnd,
        batching: RowBatching,
    ) -> PendingRow {
        let task_id = row.task_id;
        let (sender, receiver) = oneshot::channel();
        let surge = self.shared.surge_flushers_now();
        let (admitted, flusher_panic) = {
            let mut state = self.shared.lock_state();
            let admitted = state.admit(
                SubmittedRow {
                    row,
                    span_end,
                    batching,
                },
                sender,
                self.shared.max_queued_rows,
                self.shared.bounds,
                surge,
            );
            if let Ok(Some(role)) = admitted {
                let _abort = state.flushers.spawn(flush(Arc::clone(&self.shared), role));
            }
            (admitted, state.reap_finished())
        };
        if let Some(payload) = flusher_panic {
            std::panic::resume_unwind(payload);
        }
        match admitted {
            Ok(_role) => PendingRow { task_id, receiver },
            Err(SubmitRefusal::Closed) => {
                panic!("task {task_id}: a plain-success write after the finalize batcher closed")
            }
            Err(SubmitRefusal::QueueFull { answer }) => {
                // The receiver is held below, so the answer is read.
                let _sent = answer.send(Err(RowNotWritten::QueueFull {
                    bound: self.shared.max_queued_rows,
                }));
                PendingRow { task_id, receiver }
            }
        }
    }

    /// Queue `row`, whose send ends by `span_end` and joins a statement by
    /// `batching`, and wait for its answer ([`FinalizeBatcher::submit`],
    /// then [`PendingRow::answer`]).
    pub async fn complete(
        &self,
        row: PlainSuccess,
        span_end: SpanEnd,
        batching: RowBatching,
    ) -> RowAnswer {
        self.submit(row, span_end, batching).answer().await
    }

    /// Refuse new rows, and wait up to `timeout` for the flushers to write
    /// every queued row.
    ///
    /// Past the timeout the flushers are cancelled. The rows not answered
    /// then get [`RowNotWritten::StatementCancelledAtStop`] (in a statement
    /// that the cancel ended) or [`RowNotWritten::NotSentAtStop`] (still
    /// queued). Idempotent. Raises the panic of a flusher that panicked.
    pub async fn close(&self, timeout: Duration) -> CloseReport {
        let mut flushers = {
            let mut state = self.shared.lock_state();
            state.phase = BatcherState::Closed;
            std::mem::take(&mut state.flushers)
        };
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match tokio::time::timeout_at(deadline, flushers.join_next()).await {
                Ok(None) => return CloseReport::FlushersDrained,
                Ok(Some(joined)) => raise_panic_of(joined),
                Err(_elapsed) => break,
            }
        }
        let rows_in_flight = self.shared.lock_state().rows_in_flight;
        flushers.abort_all();
        while let Some(joined) = flushers.join_next().await {
            raise_panic_of(joined);
        }
        let (unsent, in_statement) = {
            let mut guard = self.shared.lock_state();
            let state = &mut *guard;
            let unsent: Vec<oneshot::Sender<RowAnswer>> = state
                .queue
                .drain(..)
                .filter_map(|queued| state.answers.remove(&queued.key))
                .collect();
            let in_statement: Vec<oneshot::Sender<RowAnswer>> =
                state.answers.drain().map(|(_key, sender)| sender).collect();
            (unsent, in_statement)
        };
        let rows_unsent = unsent.len();
        for sender in unsent {
            let _unread = sender.send(Err(RowNotWritten::NotSentAtStop));
        }
        for sender in in_statement {
            let _unread = sender.send(Err(RowNotWritten::StatementCancelledAtStop));
        }
        CloseReport::FlushersCancelled {
            rows_in_flight,
            rows_unsent,
        }
    }
}
