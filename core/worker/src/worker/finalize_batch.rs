//! Unified 64-item group-commit end batcher for a worker process.
//!
//! All attempt outcomes — completed, failed, retried, solo-probation reroutes,
//! and cancel-override settlements — enter [`FinalizeBatcher::submit`] and
//! flush in batches of up to [`END_BATCH_MAX_ROWS`] (64) items through a single
//! synchronous `READ COMMITTED` transaction via
//! [`perennial_core_store::broker::terminalization::end_task_run_batch`] (`perennial_end_task_run`).
//!
//! Flush policy (timer-free):
//! - Up to `FINALIZE_BATCH_FLUSHERS` steady flushers take queued items up to
//!   [`END_BATCH_MAX_ROWS`] and [`END_BATCH_MAX_BYTES`] (8 MiB; a single item
//!   exceeding 8 MiB is written alone and never refused).
//! - When a submit leaves a full batch (`>= END_BATCH_MAX_ROWS`) waiting and
//!   [`LockRegains::surge_flushers_at`] permits surge flushing (i.e. outside
//!   [`crate::worker::reconnect_flush::RECONNECT_RAMP`]), surge flushers scale
//!   up to `flusher_bound` and flush full batches until fewer than a full batch
//!   remains.
//! - Each item carries its `span_end` deadline; expired items are given back
//!   immediately with [`SubmitOutcome::SpanEndedInQueue`] without sending SQL,
//!   and with the last answer that the database gave to a batch
//!   ([`LastAnswer`]): the submitter can tell a silent database from a queue
//!   that waited behind other ends.
//! - The deadline of a batch is the first span end of its rows, so a row
//!   shares a batch only when each row of it keeps at least half of the time
//!   that a send of its own would have ([`SendTimes`]). A row near its span
//!   end waits, first in line, for the next batch, and does not cut the send
//!   of the rows that have time.
//! - A flusher that finds no batch to send leaves the count of the running
//!   flushers in the same critical section, so a submit either meets a flusher
//!   that looks at the queue once more, or starts one.
//! - If a multi-row batch fails with [`EndBatchWriteError::CancelledAtDeadline`],
//!   its rows are marked [`RowBatching::Alone`] so their retry flushes
//!   individually.
//! - No row fails the other rows of its batch. A batch that wrote nothing and
//!   that one of its several rows can have failed (a row that cannot be
//!   stored, a refusal for good) goes back to the front of the queue, each row
//!   marked [`RowBatching::Alone`]: the other rows are written, and only a row
//!   that fails alone is answered with the error.
//! - A row whose workflow run or limit key another transaction holds does not
//!   hold up the other rows: the writer waits a short time, and what is still
//!   held then comes back to its submitter ([`SubmitOutcome::LockHeld`]). The
//!   other rows are written. A row that came back once is sent again only with
//!   rows of its kind ([`RowBatching::AfterHeldLock`]), and that batch waits for
//!   no lock: a run that is held for long costs the other rows one wait.
//! - A failed write and a full queue give each item back to its submitter
//!   ([`SubmitOutcome::Failed`], [`SubmitOutcome::QueueFull`]), so a resend
//!   of a held end needs no copy of its payload.
//! - A write that panics is a defect. Its flusher goes on with the next batch,
//!   and the submit of each of its rows panics ([`FinalizeBatcher::submit`]).

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::worker::reconnect_flush::{LockRegains, SurgeFlushers};
use perennial_core_db::db::failure_cause::FailureCause;
use perennial_core_db::db::{Transience, WorkDeadline, WORST_END_AFTER_DEADLINE};
use perennial_core_model::caught_future::{caught, Panicked};
use perennial_core_model::core::config::child_sizing::FINALIZE_BATCH_FLUSHERS;
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::core::defaults::{END_BATCH_MAXIMUM, PAYLOAD_LIMIT};
use perennial_core_store::broker::terminalization::{
    EndTaskRunBatchOutcome, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunKind,
};

#[cfg(test)]
pub(super) mod row_fault_tests;
pub mod statement;
#[cfg(test)]
mod tests;

pub use statement::CoreEndBatchWriter;

/// Maximum items in one unified end batch (`END_BATCH_MAXIMUM` = 64).
pub const END_BATCH_MAX_ROWS: usize = END_BATCH_MAXIMUM;

/// Soft payload byte cap per multi-row batch: [`PAYLOAD_LIMIT`], because a batch
/// is one statement, and a larger statement costs its connection. A single item
/// whose payload exceeds this cap is flushed alone without refusal.
pub const END_BATCH_MAX_BYTES: ByteSize = PAYLOAD_LIMIT;

/// The part of the time for a send of its own that a row keeps at least in a
/// batch that it shares: one half. Engine tuning: a smaller part lets a row
/// near its span end cut the send of the other rows further, a larger part
/// writes the ends of a long outage in more batches. With each part no send
/// runs past the span of one of its rows.
const PART_OF_OWN_SEND_TIME: u32 = 2;

/// Grace period given to in-flight flushers when closing the batcher at worker stop.
pub const FINALIZE_BATCH_CLOSE_TIMEOUT: Duration = WORST_END_AFTER_DEADLINE;

const STEADY_FLUSHERS: usize = FINALIZE_BATCH_FLUSHERS as usize;

/// Validated batch of 1..=[`END_BATCH_MAX_ROWS`] distinct `EndTaskRunItem`s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndBatch {
    items: Vec<EndTaskRunItem>,
    locks: BatchLocks,
}

/// Validation failure constructing [`EndBatch`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndBatchError {
    #[error("an end batch holds 1 to {END_BATCH_MAX_ROWS} items, got {size}")]
    SizeOutOfBound { size: usize },
    #[error("an end batch names task_run_id {task_run_id} twice")]
    DuplicateTaskRunId { task_run_id: Uuid },
}

impl EndBatch {
    /// Validates batch size (`1..=64`) and unique `task_run_id`s.
    pub fn new(items: Vec<EndTaskRunItem>) -> Result<Self, EndBatchError> {
        check_batch(&items)?;
        Ok(Self {
            items,
            locks: BatchLocks::WaitShortly,
        })
    }

    pub fn locks(&self) -> BatchLocks {
        self.locks
    }

    pub fn items(&self) -> &[EndTaskRunItem] {
        &self.items
    }

    pub fn into_items(self) -> Vec<EndTaskRunItem> {
        self.items
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

/// Checks the batch size (`1..=64`) and the unique `task_run_id`s of
/// `items`. Pure.
fn check_batch(items: &[EndTaskRunItem]) -> Result<(), EndBatchError> {
    if items.is_empty() || items.len() > END_BATCH_MAX_ROWS {
        return Err(EndBatchError::SizeOutOfBound { size: items.len() });
    }
    let mut seen = HashSet::with_capacity(items.len());
    for item in items {
        if !seen.insert(item.task_run_id) {
            return Err(EndBatchError::DuplicateTaskRunId {
                task_run_id: item.task_run_id,
            });
        }
    }
    Ok(())
}

/// Whether a queued row may share a batch or must flush alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RowBatching {
    /// Normal batching: may share a batch of up to 64 items and 8 MiB.
    #[default]
    Batchable,
    /// Sent with no other row: a multi-row batch that held it hit its
    /// deadline, or failed for what may be one of its rows.
    Alone,
    /// Shares a batch only with rows of its kind: its last send found a lock
    /// that another transaction holds. The batch only tries its locks.
    AfterHeldLock,
}

/// What a batch does at a lock that another transaction holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchLocks {
    /// It waits a short time for all of them together.
    WaitShortly,
    /// It waits for none: each of its rows waited before.
    OnlyTry,
}

impl BatchLocks {
    /// What a batch of rows that are batched by `batching` does. Pure.
    const fn of(batching: RowBatching) -> Self {
        match batching {
            RowBatching::Batchable | RowBatching::Alone => Self::WaitShortly,
            RowBatching::AfterHeldLock => Self::OnlyTry,
        }
    }
}

/// What of one row the server or the core refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowFault {
    /// A value of the row: the value codec of the app refused it.
    ValueRefusedByCodec,
    /// The error code of the row: no registered definition declares it.
    ErrorCodeNotRegistered,
    /// Another field of the row: a data or constraint check of the server
    /// (SQLSTATE class 22 or 23).
    ContentRefused,
}

impl RowFault {
    /// Whether a later send can store the same row: only a codec can answer
    /// in another way (it can call a key service). Pure.
    pub const fn may_clear(self) -> bool {
        match self {
            Self::ValueRefusedByCodec => true,
            Self::ErrorCodeNotRegistered | Self::ContentRefused => false,
        }
    }
}

/// The last batch that the database wrote, or whose send failed with an answer
/// after which the same send can work
/// ([`EndBatchWriteError::database_answered_and_same_send_can_work`]): the
/// database worked at that time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LastAnswer {
    /// No batch of this batcher had such an answer yet.
    NoneYet,
    At(Instant),
}

/// Failure executing a batch write transaction.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndBatchWriteError {
    #[error("end batch was not sent: {detail}")]
    NotSent {
        transience: Transience,
        detail: String,
        cause: FailureCause,
    },
    #[error("end batch was refused by server: {detail}")]
    Refused {
        transience: Transience,
        detail: String,
        sqlstate: Option<String>,
        cause: FailureCause,
    },
    #[error("end batch completion outcome unknown: {detail}")]
    OutcomeUnknown { detail: String, cause: FailureCause },
    #[error("end batch cancelled at work deadline")]
    CancelledAtDeadline,
    /// One row of the batch cannot be stored as it is. Nothing of the batch
    /// was written, and a batch of several rows does not tell which row it
    /// was.
    #[error("a row of the end batch cannot be stored: {detail}")]
    RowUnstorable { fault: RowFault, detail: String },
    #[error("end batch validation failed: {0}")]
    Validation(String),
    #[error("end batch writer broke its answer contract for {subject}: {cause}")]
    ContractBroken { subject: String, cause: String },
}

impl EndBatchWriteError {
    /// Whether retrying the exact same items (idempotently via `perennial_end_task_run`)
    /// is safe and worthwhile.
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::NotSent { transience, .. } | Self::Refused { transience, .. } => {
                matches!(transience, Transience::Transient)
            }
            Self::OutcomeUnknown { .. } | Self::CancelledAtDeadline => true,
            Self::RowUnstorable { fault, .. } => fault.may_clear(),
            Self::Validation(_) | Self::ContractBroken { .. } => false,
        }
    }

    /// Whether the server said that the send waited until it was cancelled, or
    /// gave up its wait for a lock (`55P03`): the database works, and a lock or a
    /// slow statement holds the rows back. Pure.
    pub fn send_waited(&self) -> bool {
        match self {
            Self::CancelledAtDeadline => true,
            Self::Refused { sqlstate, .. } => {
                sqlstate.as_deref() == Some(SqlState::LOCK_NOT_AVAILABLE.code())
            }
            Self::NotSent { .. }
            | Self::OutcomeUnknown { .. }
            | Self::RowUnstorable { .. }
            | Self::Validation(_)
            | Self::ContractBroken { .. } => false,
        }
    }

    /// Whether the database answered and the same send can work: the send
    /// waited in the server ([`Self::send_waited`]), or PostgreSQL ended its
    /// transaction to break a deadlock (`40P01`) or for a serialization failure
    /// (`40001`). No other code of class 40 is in the answer: after `40003` the
    /// outcome of the send is unknown. Pure.
    pub fn database_answered_and_same_send_can_work(&self) -> bool {
        match self {
            Self::Refused { sqlstate, .. } => {
                self.send_waited()
                    || sqlstate.as_deref() == Some(SqlState::T_R_DEADLOCK_DETECTED.code())
                    || sqlstate.as_deref() == Some(SqlState::T_R_SERIALIZATION_FAILURE.code())
            }
            Self::CancelledAtDeadline
            | Self::NotSent { .. }
            | Self::OutcomeUnknown { .. }
            | Self::RowUnstorable { .. }
            | Self::Validation(_)
            | Self::ContractBroken { .. } => self.send_waited(),
        }
    }

    /// Whether the rows of a batch of `rows` rows that failed with this error
    /// are sent again one by one: nothing of the batch was written, and one of
    /// its several rows can be the only cause. Pure.
    const fn splits_a_batch_of(&self, rows: usize) -> bool {
        rows > 1
            && match self {
                Self::RowUnstorable { .. } | Self::Validation(_) => true,
                Self::Refused { transience, .. } => matches!(transience, Transience::Permanent),
                Self::NotSent { .. }
                | Self::OutcomeUnknown { .. }
                | Self::CancelledAtDeadline
                | Self::ContractBroken { .. } => false,
            }
    }
}

/// Answer delivered to the caller of [`FinalizeBatcher::submit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitOutcome {
    /// The batch transaction committed and returned this item's outcome.
    Written(EndTaskRunItemOutcome),
    /// The batch write failed. The item comes back for a resend, which
    /// uses `next_batching` when the error may clear.
    Failed {
        error: EndBatchWriteError,
        next_batching: RowBatching,
        item: EndTaskRunItem,
    },
    /// The batch transaction committed without this item: another transaction
    /// still held the lock of its workflow run or of its limit key. The item
    /// comes back for a resend.
    LockHeld { item: EndTaskRunItem },
    /// The queue held `max_queued_rows`: the item was not queued and comes
    /// back.
    QueueFull { item: EndTaskRunItem },
    /// The row's `span_end` came before it was sent: at the submit, or while it
    /// waited in the queue. The item comes back.
    SpanEndedInQueue {
        item: EndTaskRunItem,
        last_answer: LastAnswer,
    },
    /// The batcher was closed before the item could be sent.
    Closed,
}

/// Report returned by [`FinalizeBatcher::close`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReport {
    /// Every flusher finished cleanly within the close timeout.
    FlushersDrained,
    /// Close timed out and cancelled remaining flushers.
    FlushersCancelled {
        rows_in_flight: usize,
        rows_unsent: usize,
    },
}

/// Abstraction over the database writer executing one unified [`EndBatch`].
pub trait EndBatchWriter: Send + Sync + 'static {
    /// Returns the deadline for one send of the durable end path given
    /// `span_left`.
    ///
    /// [`CoreEndBatchWriter`] derives this from its pool's `LoopWork` beat
    /// interval (single source of truth), bounded by `span_left`.
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline;

    /// The longest that one send may take: its bound when the span of its rows
    /// does not cut it.
    fn longest_send(&self) -> Duration {
        self.end_write_deadline(Duration::MAX).bound()
    }

    fn write_batch(
        &self,
        batch: &EndBatch,
        deadline: WorkDeadline,
    ) -> impl Future<Output = Result<EndTaskRunBatchOutcome, EndBatchWriteError>> + Send;
}

/// Approximate byte footprint of an [`EndTaskRunItem`] used for the 8 MiB batch cap.
pub fn estimated_item_bytes(item: &EndTaskRunItem) -> usize {
    const BASE_OVERHEAD: usize = 256;
    match &item.kind {
        EndTaskRunKind::Completed { result } => {
            BASE_OVERHEAD + result.as_ref().map_or(0, |value| value.plain().len())
        }
        EndTaskRunKind::Failed {
            error_code,
            error_message,
            error_data,
            ..
        }
        | EndTaskRunKind::Cancelled {
            error_code,
            error_message,
            error_data,
        } => {
            BASE_OVERHEAD
                + error_code.len()
                + error_message.as_ref().map_or(0, String::len)
                + error_data.as_ref().map_or(0, Vec::len)
        }
        EndTaskRunKind::DeadlinePassed {
            error_code,
            error_message,
        } => BASE_OVERHEAD + error_code.len() + error_message.as_ref().map_or(0, String::len),
    }
}

struct QueuedRow {
    item: EndTaskRunItem,
    span_end: Instant,
    batching: RowBatching,
    estimated_bytes: usize,
    reply: oneshot::Sender<SubmitOutcome>,
}

/// A row whose item is in the batch that is being sent.
struct SentRow {
    span_end: Instant,
    batching: RowBatching,
    estimated_bytes: usize,
    reply: oneshot::Sender<SubmitOutcome>,
}

impl QueuedRow {
    /// How long a send of this row alone may take at `now`: the time left to
    /// its span end, at most `longest_send`. Pure.
    fn own_send_time(&self, now: Instant, longest_send: Duration) -> Duration {
        self.span_end
            .saturating_duration_since(now)
            .min(longest_send)
    }

    /// Gives the row back, whose span ended before a send.
    fn answer_span_ended(self, last_answer: LastAnswer) {
        // The submitter may have gone away; its answer is then not needed.
        let _ = self.reply.send(SubmitOutcome::SpanEndedInQueue {
            item: self.item,
            last_answer,
        });
    }

    /// The item for the batch, and the rest of the row. Pure.
    fn into_sent(self) -> (EndTaskRunItem, SentRow) {
        let sent = SentRow {
            span_end: self.span_end,
            batching: self.batching,
            estimated_bytes: self.estimated_bytes,
            reply: self.reply,
        };
        (self.item, sent)
    }
}

impl SentRow {
    /// The row with its item again, to be sent with no other row. Pure.
    fn into_queued_alone(self, item: EndTaskRunItem) -> QueuedRow {
        QueuedRow {
            item,
            span_end: self.span_end,
            batching: RowBatching::Alone,
            estimated_bytes: self.estimated_bytes,
            reply: self.reply,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlusherKind {
    Steady,
    Surge,
}

struct State {
    /// Rows wait here only while a steady flusher runs: each steady flusher
    /// that `steady_running` counts takes from the queue once more before it
    /// ends.
    queue: VecDeque<QueuedRow>,
    steady_running: usize,
    surge_running: usize,
    in_flight_rows: usize,
    last_answer: LastAnswer,
    closed: bool,
    handles: Vec<JoinHandle<()>>,
}

impl State {
    /// One flusher of `kind` ends: it takes no further batch.
    fn flusher_ended(&mut self, kind: FlusherKind) {
        match kind {
            FlusherKind::Steady => self.steady_running = self.steady_running.saturating_sub(1),
            FlusherKind::Surge => self.surge_running = self.surge_running.saturating_sub(1),
        }
    }

    /// The batch of `rows` rows left the flight: it is answered, or its rows
    /// go back to the queue.
    fn left_flight(&mut self, rows: usize) {
        self.in_flight_rows = self.in_flight_rows.saturating_sub(rows);
    }
}

struct Shared<W> {
    writer: W,
    flusher_bound: usize,
    max_queued_rows: usize,
    regains: LockRegains,
    state: Mutex<State>,
}

/// Group-commit unified end batcher for one worker.
pub struct FinalizeBatcher<W> {
    shared: Arc<Shared<W>>,
}

impl<W> Clone for FinalizeBatcher<W> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<W: EndBatchWriter> FinalizeBatcher<W> {
    /// Constructs a new unified [`FinalizeBatcher`].
    pub fn new(
        writer: W,
        flusher_bound: NonZeroUsize,
        max_queued_rows: usize,
        regains: LockRegains,
    ) -> Self {
        let bound = flusher_bound.get().max(1);
        let max_q = max_queued_rows.max(END_BATCH_MAX_ROWS);
        Self {
            shared: Arc::new(Shared {
                writer,
                flusher_bound: bound,
                max_queued_rows: max_q,
                regains,
                state: Mutex::new(State {
                    queue: VecDeque::new(),
                    steady_running: 0,
                    surge_running: 0,
                    in_flight_rows: 0,
                    last_answer: LastAnswer::NoneYet,
                    closed: false,
                    handles: Vec::new(),
                }),
            }),
        }
    }

    /// Returns `(in_flight_rows, queued_rows)`.
    pub fn counts(&self) -> (usize, usize) {
        let guard = lock_state(&self.shared.state);
        (guard.in_flight_rows, guard.queue.len())
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Returns `(steady_running, surge_running)`.
    pub(crate) fn running_flushers(&self) -> (usize, usize) {
        let guard = lock_state(&self.shared.state);
        (guard.steady_running, guard.surge_running)
    }

    /// Returns the shared [`LockRegains`] tracker used to gate surge flushers
    /// during [`crate::worker::reconnect_flush::RECONNECT_RAMP`].
    pub fn regains(&self) -> &LockRegains {
        &self.shared.regains
    }

    /// Submits one [`EndTaskRunItem`] and awaits its committed outcome or failure.
    ///
    /// # Panics
    ///
    /// When the write of its batch panicked: a defect of the writer. The item
    /// is gone with the batch, and it may be written.
    pub async fn submit(
        &self,
        item: EndTaskRunItem,
        span_end: Instant,
        batching: RowBatching,
    ) -> SubmitOutcome {
        let now = Instant::now();
        if now >= span_end {
            let last_answer = lock_state(&self.shared.state).last_answer;
            return SubmitOutcome::SpanEndedInQueue { item, last_answer };
        }

        let estimated_bytes = estimated_item_bytes(&item);
        let task_run_id = item.task_run_id;
        let (tx, rx) = oneshot::channel();

        {
            let mut guard = lock_state(&self.shared.state);
            if guard.closed {
                return SubmitOutcome::Closed;
            }
            if guard.queue.len() >= self.shared.max_queued_rows {
                return SubmitOutcome::QueueFull { item };
            }
            guard.queue.push_back(QueuedRow {
                item,
                span_end,
                batching,
                estimated_bytes,
                reply: tx,
            });
            maybe_spawn_flushers(&self.shared, &mut guard, now);
        }

        match rx.await {
            Ok(outcome) => outcome,
            Err(_dropped) => self.outcome_of_dropped_row(task_run_id),
        }
    }

    /// The outcome of the row of `task_run_id`, which was dropped with no
    /// answer: the close aborts the flushers at its timeout.
    ///
    /// # Panics
    ///
    /// When the batcher is open: only a write that panicked drops a row then.
    fn outcome_of_dropped_row(&self, task_run_id: Uuid) -> SubmitOutcome {
        let closed = lock_state(&self.shared.state).closed;
        match closed {
            true => SubmitOutcome::Closed,
            false => panic!(
                "the end batch that held the end of task run {task_run_id} was dropped with no \
                 answer: its write panicked"
            ),
        }
    }

    /// Prevents new submissions and drains queued and in-flight batches up to `timeout`.
    pub async fn close(&self, timeout: Duration) -> CloseReport {
        let handles = {
            let mut guard = lock_state(&self.shared.state);
            guard.closed = true;
            // Ensure at least one steady flusher drains any leftover queued items.
            if !guard.queue.is_empty() && guard.steady_running == 0 {
                spawn_flusher(&self.shared, &mut guard, FlusherKind::Steady);
            }
            std::mem::take(&mut guard.handles)
        };

        let deadline = Instant::now() + timeout;
        let mut remaining = handles;
        let mut all_finished = true;

        for handle in &mut remaining {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                all_finished = false;
                break;
            }
            if tokio::time::timeout(left, handle).await.is_err() {
                all_finished = false;
                break;
            }
        }

        if all_finished {
            // Drain any additional handles spawned during drain.
            loop {
                let more = {
                    let mut guard = lock_state(&self.shared.state);
                    std::mem::take(&mut guard.handles)
                };
                if more.is_empty() {
                    break;
                }
                for handle in more {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() || tokio::time::timeout(left, handle).await.is_err() {
                        all_finished = false;
                        break;
                    }
                }
                if !all_finished {
                    break;
                }
            }
        }

        if all_finished {
            return CloseReport::FlushersDrained;
        }

        // Timed out: abort remaining flushers and answer any unsent rows as Closed.
        for handle in remaining {
            handle.abort();
        }
        let (rows_in_flight, rows_unsent) = {
            let mut guard = lock_state(&self.shared.state);
            for handle in guard.handles.drain(..) {
                handle.abort();
            }
            let unsent = guard.queue.len();
            while let Some(row) = guard.queue.pop_front() {
                let _ = row.reply.send(SubmitOutcome::Closed);
            }
            (guard.in_flight_rows, unsent)
        };

        CloseReport::FlushersCancelled {
            rows_in_flight,
            rows_unsent,
        }
    }
}

fn lock_state(mutex: &Mutex<State>) -> MutexGuard<'_, State> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn maybe_spawn_flushers<W: EndBatchWriter>(
    shared: &Arc<Shared<W>>,
    state: &mut State,
    now: Instant,
) {
    let total_running = state.steady_running + state.surge_running;
    if total_running >= shared.flusher_bound {
        return;
    }

    let steady_target = STEADY_FLUSHERS.min(shared.flusher_bound);
    if state.steady_running < steady_target {
        spawn_flusher(shared, state, FlusherKind::Steady);
        return;
    }

    if state.queue.len() >= END_BATCH_MAX_ROWS
        && shared.regains.surge_flushers_at(now) == SurgeFlushers::Allowed
    {
        spawn_flusher(shared, state, FlusherKind::Surge);
    }
}

fn spawn_flusher<W: EndBatchWriter>(shared: &Arc<Shared<W>>, state: &mut State, kind: FlusherKind) {
    match kind {
        FlusherKind::Steady => state.steady_running += 1,
        FlusherKind::Surge => state.surge_running += 1,
    }
    let shared_clone = Arc::clone(shared);
    let handle = tokio::spawn(async move {
        flusher_loop(shared_clone, kind).await;
    });
    // Prune completed handles opportunistically so the vector stays small.
    state.handles.retain(|h| !h.is_finished());
    state.handles.push(handle);
}

/// One flusher: it sends batches until it finds none ([`take_next_batch`]). A
/// batch whose write panics leaves the flight with no answer, which each of
/// its submits reports ([`FinalizeBatcher::submit`]); the flusher goes on, so
/// the rows that wait still get their send.
async fn flusher_loop<W: EndBatchWriter>(shared: Arc<Shared<W>>, kind: FlusherKind) {
    while let Some(rows) = take_next_batch(&shared, kind) {
        let in_flight = rows.len();
        match caught(flush_rows(&shared, rows)).await {
            Ok(()) => {}
            Err(Panicked(text)) => {
                lock_state(&shared.state).left_flight(in_flight);
                tracing::error!(
                    rows = in_flight,
                    cause = text.as_str(),
                    "the write of an end batch panicked ({text}); its rows have no answer",
                );
            }
        }
    }
}

/// Sends `rows` as one batch. Each row is answered with its outcome or with
/// the error of the batch; the rows of a batch that one of its several rows
/// can have failed go back to the queue, to be sent one by one
/// ([`put_back_alone`]).
async fn flush_rows<W: EndBatchWriter>(shared: &Arc<Shared<W>>, rows: Vec<QueuedRow>) {
    let deadline = batch_deadline(&shared.writer, &rows);
    let (items, sent): (Vec<EndTaskRunItem>, Vec<SentRow>) =
        rows.into_iter().map(QueuedRow::into_sent).unzip();
    let locks = sent
        .first()
        .map_or(BatchLocks::WaitShortly, |row| BatchLocks::of(row.batching));
    let (written, items) = write_items(&shared.writer, items, locks, deadline).await;
    match written {
        Ok(answers) => {
            let mut guard = lock_state(&shared.state);
            guard.left_flight(sent.len());
            guard.last_answer = LastAnswer::At(Instant::now());
            drop(guard);
            for ((row, item), answer) in sent.into_iter().zip(items).zip(answers) {
                // The submitter may have gone away; its answer is then not needed.
                let _ = row.reply.send(match answer {
                    RowAnswer::Ended(outcome) => SubmitOutcome::Written(outcome),
                    RowAnswer::LockHeld => SubmitOutcome::LockHeld { item },
                });
            }
        }
        Err(error) if error.splits_a_batch_of(sent.len()) => {
            put_back_alone(shared, &error, sent, items);
        }
        Err(error) => {
            let mut guard = lock_state(&shared.state);
            guard.left_flight(sent.len());
            if error.database_answered_and_same_send_can_work() {
                guard.last_answer = LastAnswer::At(Instant::now());
            }
            drop(guard);
            answer_failed_batch(&error, sent, items);
        }
    }
}

/// The deadline of a send of `rows`: the writer's own for the time left to
/// the first span end of the rows, at least one millisecond.
fn batch_deadline<W: EndBatchWriter>(writer: &W, rows: &[QueuedRow]) -> WorkDeadline {
    let now = Instant::now();
    let earliest_span_end = rows.iter().map(|row| row.span_end).min().unwrap_or(now);
    let remaining = earliest_span_end.saturating_duration_since(now);
    writer.end_write_deadline(remaining.max(Duration::from_millis(1)))
}

/// What the writer says of one row of a batch that it committed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RowAnswer {
    Ended(EndTaskRunItemOutcome),
    /// Not written: another transaction still holds a lock that its end needs.
    LockHeld,
}

/// Sends `items` as one batch and checks the answers of the writer: one
/// answer per item, in their order. Gives the items back in each case.
async fn write_items<W: EndBatchWriter>(
    writer: &W,
    items: Vec<EndTaskRunItem>,
    locks: BatchLocks,
    deadline: WorkDeadline,
) -> (
    Result<Vec<RowAnswer>, EndBatchWriteError>,
    Vec<EndTaskRunItem>,
) {
    if let Err(refused) = check_batch(&items) {
        return (
            Err(EndBatchWriteError::Validation(refused.to_string())),
            items,
        );
    }
    let batch = EndBatch { items, locks };
    let written = writer.write_batch(&batch, deadline).await;
    let items = batch.into_items();
    let checked = match written {
        Ok(outcome) => check_batch_answers(&items, outcome).inspect_err(|error| {
            tracing::error!(
                rows = items.len(),
                error = %error,
                "result batch writer answer contract broken: {error}",
            );
        }),
        Err(error) => Err(error),
    };
    (checked, items)
}

/// Verifies that the writer answered every item in `items` once: with its outcome, in the order of
/// the items, or among the held ones. A mismatch is a non-retryable contract defect naming its
/// subject and cause.
fn check_batch_answers(
    items: &[EndTaskRunItem],
    outcome: EndTaskRunBatchOutcome,
) -> Result<Vec<RowAnswer>, EndBatchWriteError> {
    let answered = outcome.results.len().saturating_add(outcome.held.len());
    if answered != items.len() {
        let first_task = items
            .first()
            .map(|item| item.task_run_id.to_string())
            .unwrap_or_else(|| "empty".to_owned());
        return Err(EndBatchWriteError::ContractBroken {
            subject: format!(
                "end batch of {} items (first task {first_task})",
                items.len()
            ),
            cause: format!(
                "writer returned {answered} answers, expected {}",
                items.len()
            ),
        });
    }
    let held: HashSet<Uuid> = outcome.held.into_iter().collect();
    let mut ended = outcome.results.into_iter();
    let mut checked = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        if held.contains(&item.task_run_id) {
            checked.push(RowAnswer::LockHeld);
            continue;
        }
        match ended.next() {
            Some((answered_id, item_outcome)) if answered_id == item.task_run_id => {
                checked.push(RowAnswer::Ended(item_outcome));
            }
            other => {
                return Err(EndBatchWriteError::ContractBroken {
                    subject: format!("task {} at batch position {index}", item.task_run_id),
                    cause: match other {
                        Some((answered_id, _)) => format!(
                            "writer answered task {answered_id} instead of task {}",
                            item.task_run_id
                        ),
                        None => "writer gave no answer for it".to_owned(),
                    },
                });
            }
        }
    }
    Ok(checked)
}

/// Answer each row of a batch whose write failed with `error`, giving each
/// its item back. A multi-row batch cancelled at its deadline sends its rows
/// alone next time.
fn answer_failed_batch(error: &EndBatchWriteError, sent: Vec<SentRow>, items: Vec<EndTaskRunItem>) {
    let batch_len = sent.len();
    tracing::warn!(
        rows = batch_len,
        error = %error,
        "the finalize batch write failed: {error}",
    );
    let demote = batch_len > 1 && matches!(error, EndBatchWriteError::CancelledAtDeadline);
    for (row, item) in sent.into_iter().zip(items) {
        let next_batching = if demote {
            RowBatching::Alone
        } else {
            row.batching
        };
        // The submitter may have gone away; its item is then not needed.
        let _ = row.reply.send(SubmitOutcome::Failed {
            error: error.clone(),
            next_batching,
            item,
        });
    }
}

/// Puts the rows of a batch that failed with `error`, for what may be one of
/// them, back at the front of the queue, in their order, each to be sent
/// alone. A row that is sent alone never comes back here, so each row comes
/// back at most once.
///
/// The queue can pass `max_queued_rows` by the rows of the batches in
/// flight: that bound admits a row once, at its submit. Starts a flusher
/// when none would take the rows.
fn put_back_alone<W: EndBatchWriter>(
    shared: &Arc<Shared<W>>,
    error: &EndBatchWriteError,
    sent: Vec<SentRow>,
    items: Vec<EndTaskRunItem>,
) {
    let batch_len = sent.len();
    tracing::warn!(
        rows = batch_len,
        error = %error,
        "the finalize batch write failed ({error}); one of its rows can be the cause, so each row \
         is sent alone",
    );
    let mut guard = lock_state(&shared.state);
    guard.left_flight(batch_len);
    for (row, item) in sent.into_iter().zip(items).rev() {
        guard.queue.push_front(row.into_queued_alone(item));
    }
    maybe_spawn_flushers(shared, &mut guard, Instant::now());
}

/// The next batch for a flusher of `kind`. `None` ends the flusher: it no
/// longer counts as running, from the critical section in which it found no
/// batch.
fn take_next_batch<W: EndBatchWriter>(
    shared: &Shared<W>,
    kind: FlusherKind,
) -> Option<Vec<QueuedRow>> {
    let longest_send = shared.writer.longest_send();
    let mut guard = lock_state(&shared.state);
    let batch = next_batch_of(
        &mut guard,
        &shared.regains,
        kind,
        Instant::now(),
        longest_send,
    );
    match &batch {
        Some(rows) => guard.in_flight_rows += rows.len(),
        None => guard.flusher_ended(kind),
    }
    batch
}

/// Takes the next batch for a flusher of `kind` out of the queue of `state`
/// at `now`, and answers the rows in front of it whose span ended. `None`:
/// the queue is empty, or a surge flusher may not flush what it holds.
fn next_batch_of(
    state: &mut State,
    regains: &LockRegains,
    kind: FlusherKind,
    now: Instant,
    longest_send: Duration,
) -> Option<Vec<QueuedRow>> {
    while state
        .queue
        .front()
        .is_some_and(|front| now >= front.span_end)
    {
        if let Some(expired) = state.queue.pop_front() {
            expired.answer_span_ended(state.last_answer);
        }
    }

    let may_flush = match kind {
        FlusherKind::Steady => true,
        FlusherKind::Surge => {
            regains.surge_flushers_at(now) == SurgeFlushers::Allowed
                && state.queue.len() >= END_BATCH_MAX_ROWS
        }
    };
    match may_flush {
        true => take_rows(&mut state.queue, now, longest_send, state.last_answer),
        false => None,
    }
}

/// Takes the rows of one batch out of `queue` at `now`, oldest first, by the
/// rule of [`TakenRows::rule_for`], and answers the rows on its way whose span
/// ended. The first row is always taken; it is a batch of its own when it is
/// sent alone or fills the byte cap. The rows that stay keep their order.
/// `None`: the queue is empty.
fn take_rows(
    queue: &mut VecDeque<QueuedRow>,
    now: Instant,
    longest_send: Duration,
    last_answer: LastAnswer,
) -> Option<Vec<QueuedRow>> {
    let first = queue.pop_front()?;
    let alone = first.batching == RowBatching::Alone || first.estimated_bytes >= batch_byte_cap();
    let own = first.own_send_time(now, longest_send);
    let mut taken = TakenRows::starting_with(first, own);
    let mut left_queued = Vec::new();
    while !alone && taken.rows.len() < END_BATCH_MAX_ROWS {
        let Some(row) = queue.pop_front() else {
            break;
        };
        if now >= row.span_end {
            row.answer_span_ended(last_answer);
            continue;
        }
        let own = row.own_send_time(now, longest_send);
        match taken.rule_for(&row, own) {
            NextRow::Take => taken.take(row, own),
            NextRow::LeaveQueued => {
                let _new = taken.task_run_ids.insert(row.item.task_run_id);
                left_queued.push(row);
            }
            NextRow::EndBatch => {
                left_queued.push(row);
                break;
            }
        }
    }
    for row in left_queued.into_iter().rev() {
        queue.push_front(row);
    }
    Some(taken.rows)
}

/// The most estimated bytes of a batch of several rows. Pure.
fn batch_byte_cap() -> usize {
    usize::try_from(END_BATCH_MAX_BYTES.size_bytes()).unwrap_or(usize::MAX)
}

/// What a take does with the next queued row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextRow {
    /// The row joins the batch; the take goes on.
    Take,
    /// The row stays queued, and the take goes on with the row after it.
    LeaveQueued,
    /// The row stays queued, and the take ends.
    EndBatch,
}

/// The rows that a flusher took for one batch: one row at least.
struct TakenRows {
    rows: Vec<QueuedRow>,
    /// How every row of the batch is batched.
    batching: RowBatching,
    /// The task runs of `rows`, and of the rows that the take left queued: an
    /// end of one of them that comes later in the queue is not sent before it.
    task_run_ids: HashSet<Uuid>,
    bytes: usize,
    times: SendTimes,
}

impl TakenRows {
    /// The batch that starts with `first`, whose send alone may take `own`.
    fn starting_with(first: QueuedRow, own: Duration) -> Self {
        Self {
            task_run_ids: HashSet::from([first.item.task_run_id]),
            batching: first.batching,
            bytes: first.estimated_bytes,
            times: SendTimes::of(own),
            rows: vec![first],
        }
    }

    /// What the take does with `row`, the next one in the queue, whose send
    /// alone may take `own`. A row that is sent alone, a second end of one
    /// task run, and a row that takes the batch above the byte cap end the
    /// batch. A row that cannot share the send, or that is batched in another
    /// way than the rows of this batch, stays queued, and the rows after it
    /// still join. Pure.
    fn rule_for(&self, row: &QueuedRow, own: Duration) -> NextRow {
        let repeated = self.task_run_ids.contains(&row.item.task_run_id);
        let shares_send = row.batching == self.batching && self.times.with(own).share_one_send();
        let fits = self.bytes.saturating_add(row.estimated_bytes) <= batch_byte_cap();
        match (row.batching, repeated, shares_send, fits) {
            (RowBatching::Alone, _, _, _)
            | (RowBatching::Batchable | RowBatching::AfterHeldLock, true, _, _)
            | (RowBatching::Batchable | RowBatching::AfterHeldLock, false, true, false) => {
                NextRow::EndBatch
            }
            (RowBatching::Batchable | RowBatching::AfterHeldLock, false, false, _) => {
                NextRow::LeaveQueued
            }
            (RowBatching::Batchable | RowBatching::AfterHeldLock, false, true, true) => {
                NextRow::Take
            }
        }
    }

    /// Adds `row`, whose send alone may take `own`, to the batch.
    fn take(&mut self, row: QueuedRow, own: Duration) {
        let _new = self.task_run_ids.insert(row.item.task_run_id);
        self.bytes = self.bytes.saturating_add(row.estimated_bytes);
        self.times = self.times.with(own);
        self.rows.push(row);
    }
}

/// The least and the most time that a send of its own would have, among the
/// rows of one batch. The send of the batch has the least.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SendTimes {
    least: Duration,
    most: Duration,
}

impl SendTimes {
    /// The times of one row whose send alone may take `own`. Pure.
    fn of(own: Duration) -> Self {
        Self {
            least: own,
            most: own,
        }
    }

    /// These times with one more row, whose send alone may take `own`. Pure.
    fn with(self, own: Duration) -> Self {
        Self {
            least: self.least.min(own),
            most: self.most.max(own),
        }
    }

    /// Whether one send can carry these rows: each keeps at least the part
    /// [`PART_OF_OWN_SEND_TIME`] of the time for a send of its own. Pure.
    fn share_one_send(self) -> bool {
        self.least >= self.most / PART_OF_OWN_SEND_TIME
    }
}
