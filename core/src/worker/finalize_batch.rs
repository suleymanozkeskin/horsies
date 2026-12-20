//! Unified 64-item group-commit end batcher for a worker process.
//!
//! All attempt outcomes — completed, failed, retried, solo-probation reroutes,
//! and cancel-override settlements — enter [`FinalizeBatcher::submit`] and
//! flush in batches of up to [`END_BATCH_MAX_ROWS`] (64) items through a single
//! synchronous `READ COMMITTED` transaction via
//! [`crate::broker::terminalization::end_task_run_batch`] (`horsies_end_task_run`).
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
//! - Each item carries its `span_end` deadline; expired items are answered
//!   immediately with [`RowNotWritten::SpanEndedInQueue`] without sending SQL.
//! - If a multi-row batch fails with [`EndBatchWriteError::CancelledAtDeadline`],
//!   its rows are marked [`RowBatching::AloneAfterDeadline`] so their retry
//!   flushes individually.
//! - A failed write and a full queue give each item back to its submitter
//!   ([`SubmitOutcome::Failed`], [`SubmitOutcome::QueueFull`]), so a resend
//!   of a held end needs no copy of its payload.

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::terminalization::{
    EndTaskRunBatchOutcome, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunKind,
};
use crate::core::config::child_sizing::FINALIZE_BATCH_FLUSHERS;
use crate::core::config::ByteSize;
use crate::core::defaults::END_BATCH_MAXIMUM;
use crate::db::{Transience, WorkDeadline, WORST_END_AFTER_DEADLINE};
use crate::failure_cause::FailureCause;
use crate::worker::reconnect_flush::{LockRegains, SurgeFlushers};

pub mod statement;
#[cfg(test)]
mod tests;

pub use statement::CoreEndBatchWriter;

/// Maximum items in one unified end batch (`END_BATCH_MAXIMUM` = 64).
pub const END_BATCH_MAX_ROWS: usize = END_BATCH_MAXIMUM;

/// Soft payload byte cap per multi-row batch (8 MiB). A single item whose
/// payload exceeds this cap is flushed alone without refusal.
pub const END_BATCH_MAX_BYTES: ByteSize = ByteSize::from_mebibytes(8);

/// Grace period given to in-flight flushers when closing the batcher at worker stop.
pub const FINALIZE_BATCH_CLOSE_TIMEOUT: Duration = WORST_END_AFTER_DEADLINE;

const STEADY_FLUSHERS: usize = FINALIZE_BATCH_FLUSHERS as usize;

/// Validated batch of 1..=[`END_BATCH_MAX_ROWS`] distinct `EndTaskRunItem`s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndBatch {
    items: Vec<EndTaskRunItem>,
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
        Ok(Self { items })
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
    /// Previous multi-row batch hit its deadline; flush alone on next try.
    AloneAfterDeadline,
}

/// Why a submitted row was not sent to PostgreSQL, and is not given back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowNotWritten {
    /// The row's `span_end` came before it was sent: at the submit, or
    /// while it waited in the queue.
    SpanEndedInQueue,
    /// The batcher was closed before the item could be sent.
    Closed,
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
    #[error("end batch validation failed: {0}")]
    Validation(String),
    #[error("end batch writer broke its answer contract for {subject}: {cause}")]
    ContractBroken { subject: String, cause: String },
}

impl EndBatchWriteError {
    /// Whether retrying the exact same items (idempotently via `horsies_end_task_run`)
    /// is safe and worthwhile.
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::NotSent { transience, .. } | Self::Refused { transience, .. } => {
                matches!(transience, Transience::Transient)
            }
            Self::OutcomeUnknown { .. } | Self::CancelledAtDeadline => true,
            Self::Validation(_) | Self::ContractBroken { .. } => false,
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
    /// The queue held `max_queued_rows`: the item was not queued and comes
    /// back.
    QueueFull { item: EndTaskRunItem },
    /// The item was never sent to PostgreSQL.
    NotWritten(RowNotWritten),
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
        EndTaskRunKind::Completed { result } => BASE_OVERHEAD + result.as_ref().map_or(0, Vec::len),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlusherKind {
    Steady,
    Surge,
}

struct State {
    queue: VecDeque<QueuedRow>,
    steady_running: usize,
    surge_running: usize,
    in_flight_rows: usize,
    closed: bool,
    handles: Vec<JoinHandle<()>>,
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

    #[cfg(test)]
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
    pub async fn submit(
        &self,
        item: EndTaskRunItem,
        span_end: Instant,
        batching: RowBatching,
    ) -> SubmitOutcome {
        let now = Instant::now();
        if now >= span_end {
            return SubmitOutcome::NotWritten(RowNotWritten::SpanEndedInQueue);
        }

        let estimated_bytes = estimated_item_bytes(&item);
        let (tx, rx) = oneshot::channel();

        {
            let mut guard = lock_state(&self.shared.state);
            if guard.closed {
                return SubmitOutcome::NotWritten(RowNotWritten::Closed);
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
            Err(_) => SubmitOutcome::NotWritten(RowNotWritten::Closed),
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
                let _ = row
                    .reply
                    .send(SubmitOutcome::NotWritten(RowNotWritten::Closed));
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

async fn flusher_loop<W: EndBatchWriter>(shared: Arc<Shared<W>>, kind: FlusherKind) {
    loop {
        let taken = take_next_batch(&shared, kind);
        let Some(rows) = taken else {
            break;
        };

        let batch_len = rows.len();
        let earliest_span_end = rows
            .iter()
            .map(|r| r.span_end)
            .min()
            .unwrap_or_else(Instant::now);
        let remaining = earliest_span_end.saturating_duration_since(Instant::now());
        let deadline = shared
            .writer
            .end_write_deadline(remaining.max(Duration::from_millis(1)));

        let mut items = Vec::with_capacity(batch_len);
        let mut replies = Vec::with_capacity(batch_len);
        let mut batchings = Vec::with_capacity(batch_len);

        for row in rows {
            items.push(row.item);
            replies.push(row.reply);
            batchings.push(row.batching);
        }

        let (batch_result, items) = match check_batch(&items) {
            Ok(()) => {
                let batch = EndBatch { items };
                let written = shared.writer.write_batch(&batch, deadline).await;
                (written, batch.into_items())
            }
            Err(err) => (Err(EndBatchWriteError::Validation(err.to_string())), items),
        };

        {
            let mut guard = lock_state(&shared.state);
            guard.in_flight_rows = guard.in_flight_rows.saturating_sub(batch_len);
        }

        match batch_result {
            Ok(outcome) => match check_batch_answers(&items, outcome) {
                Ok(checked) => {
                    for (reply, item_outcome) in replies.into_iter().zip(checked) {
                        let _ = reply.send(SubmitOutcome::Written(item_outcome));
                    }
                }
                Err(error) => {
                    tracing::error!(
                        rows = batch_len,
                        error = %error,
                        "result batch writer answer contract broken: {error}",
                    );
                    answer_failed_batch(&error, replies, batchings, items);
                }
            },
            Err(error) => answer_failed_batch(&error, replies, batchings, items),
        }
    }

    let mut guard = lock_state(&shared.state);
    match kind {
        FlusherKind::Steady => guard.steady_running = guard.steady_running.saturating_sub(1),
        FlusherKind::Surge => guard.surge_running = guard.surge_running.saturating_sub(1),
    }
}

/// Verifies that the writer answered every item in `items` in order, with exact
/// count and matching `task_run_id` at every slot. A mismatch is a non-retryable
/// contract defect naming its subject and cause.
fn check_batch_answers(
    items: &[EndTaskRunItem],
    outcome: EndTaskRunBatchOutcome,
) -> Result<Vec<EndTaskRunItemOutcome>, EndBatchWriteError> {
    if outcome.results.len() != items.len() {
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
                "writer returned {} answers, expected {}",
                outcome.results.len(),
                items.len()
            ),
        });
    }
    let mut checked = Vec::with_capacity(items.len());
    for (index, (item, (answered_id, item_outcome))) in
        items.iter().zip(outcome.results).enumerate()
    {
        if answered_id != item.task_run_id {
            return Err(EndBatchWriteError::ContractBroken {
                subject: format!("task {} at batch position {index}", item.task_run_id),
                cause: format!(
                    "writer answered task {answered_id} instead of task {}",
                    item.task_run_id
                ),
            });
        }
        checked.push(item_outcome);
    }
    Ok(checked)
}

/// Answer each row of a batch whose write failed with `error`, giving each
/// its item back. A multi-row batch cancelled at its deadline sends its rows
/// alone next time.
fn answer_failed_batch(
    error: &EndBatchWriteError,
    replies: Vec<oneshot::Sender<SubmitOutcome>>,
    batchings: Vec<RowBatching>,
    items: Vec<EndTaskRunItem>,
) {
    let batch_len = replies.len();
    tracing::warn!(
        rows = batch_len,
        error = %error,
        "the finalize batch write failed: {error}",
    );
    let demote = batch_len > 1 && matches!(error, EndBatchWriteError::CancelledAtDeadline);
    for ((reply, prev_batching), item) in replies.into_iter().zip(batchings).zip(items) {
        let next_batching = if demote {
            RowBatching::AloneAfterDeadline
        } else {
            prev_batching
        };
        // The submitter may have gone away; its item is then not needed.
        let _ = reply.send(SubmitOutcome::Failed {
            error: error.clone(),
            next_batching,
            item,
        });
    }
}

fn take_next_batch<W>(shared: &Shared<W>, kind: FlusherKind) -> Option<Vec<QueuedRow>> {
    let now = Instant::now();
    let max_bytes = END_BATCH_MAX_BYTES.size_bytes() as usize;
    let mut guard = lock_state(&shared.state);

    // Expire any queued rows whose span_end already passed.
    while let Some(front) = guard.queue.front() {
        if now >= front.span_end {
            if let Some(expired) = guard.queue.pop_front() {
                let _ = expired
                    .reply
                    .send(SubmitOutcome::NotWritten(RowNotWritten::SpanEndedInQueue));
            }
        } else {
            break;
        }
    }

    if guard.queue.is_empty() {
        return None;
    }

    if kind == FlusherKind::Surge
        && (shared.regains.surge_flushers_at(now) == SurgeFlushers::HeldInRamp
            || guard.queue.len() < END_BATCH_MAX_ROWS)
    {
        return None;
    }

    let mut batch = Vec::with_capacity(guard.queue.len().min(END_BATCH_MAX_ROWS));
    let mut seen_ids = HashSet::with_capacity(END_BATCH_MAX_ROWS);

    // First item is always taken (even if AloneAfterDeadline or > 8 MiB).
    let first = guard.queue.pop_front()?;
    let first_alone =
        first.batching == RowBatching::AloneAfterDeadline || first.estimated_bytes >= max_bytes;
    seen_ids.insert(first.item.task_run_id);
    let mut bytes_used = first.estimated_bytes;
    batch.push(first);

    if !first_alone {
        while batch.len() < END_BATCH_MAX_ROWS {
            let Some(next) = guard.queue.front() else {
                break;
            };
            if now >= next.span_end {
                if let Some(expired) = guard.queue.pop_front() {
                    let _ = expired
                        .reply
                        .send(SubmitOutcome::NotWritten(RowNotWritten::SpanEndedInQueue));
                }
                continue;
            }
            if next.batching == RowBatching::AloneAfterDeadline {
                break;
            }
            if seen_ids.contains(&next.item.task_run_id) {
                break;
            }
            if bytes_used.saturating_add(next.estimated_bytes) > max_bytes {
                break;
            }
            if let Some(row) = guard.queue.pop_front() {
                seen_ids.insert(row.item.task_run_id);
                bytes_used = bytes_used.saturating_add(row.estimated_bytes);
                batch.push(row);
            }
        }
    }

    guard.in_flight_rows += batch.len();
    Some(batch)
}
