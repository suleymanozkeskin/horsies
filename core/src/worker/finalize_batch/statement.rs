//! The statement of one batch: `horsies_complete_tasks_fused` of the 0004
//! lifecycle functions, on the worker pool.
//!
//! - One statement in autocommit for 1 to 64 rows of one worker: the task
//!   ids, the claim generations and the result texts as arrays, the worker
//!   id once, the wake as the constant TRUE, and the placement of each
//!   attempt as two arrays (kinds, slot waits). The function calls
//!   `horsies_complete_task_fused` once per row in task id order; each row
//!   keeps its own fence and outcome, and the rows of one queue send one
//!   capacity wake.
//! - The checkout passes the reserve gate of the worker pool
//!   ([`CheckoutClass::Batch`]) and ends with the statement: no flusher holds
//!   a connection between batches.
//! - The function returns one row per input row with its 1-based position
//!   (`ordinality`). The outcomes are put back in input order by that
//!   position; SQL result order is not read.

use std::sync::Arc;

use uuid::Uuid;

use super::{
    BatchFailure, BatchOutcomes, BatchWriteError, SpanEnd, SuccessBatch, SuccessBatchWrite,
};
use crate::broker::core_rows::{column, RowDecodeError, StatementLog};
use crate::broker::terminalization::log_terminalization_outcome;
use crate::broker::PostgresBroker;
use crate::core::config::ByteSize;
use crate::core::lifecycle::outcomes::{decode_raw, RawOutcomeRow};
use crate::core::lifecycle::TerminalizationOutcome;
use crate::db::{
    CheckoutClass, CorePool, ParameterType, Row, Transience, TypedStatement, WorkDeadline,
};

/// `horsies_complete_tasks_fused`. Parameters in order: task ids, claim
/// generations, result texts (one element per row, in input order), worker
/// id, placement kinds and slot waits in microseconds (one element per row,
/// in input order). The wake argument is the constant TRUE (as Python).
pub(crate) static COMPLETE_PLAIN_SUCCESSES: TypedStatement = TypedStatement::new(
    "complete_plain_successes",
    "SELECT * FROM horsies_complete_tasks_fused($1, $2, $3, $4, TRUE, $5, $6)",
    &[
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::TextArray,
        ParameterType::Text,
        ParameterType::TextArray,
        ParameterType::Int8Array,
    ],
);

/// The header of a one-dimensional array in the binary format of
/// PostgreSQL: the count of dimensions, the null flag, the element type, and
/// the length and the lower bound of the dimension, 4 bytes each.
const ARRAY_HEADER_BYTES: u64 = 20;

/// The length that precedes each element of an array in the binary format.
/// A NULL element is this length alone.
const ELEMENT_LENGTH_BYTES: u64 = 4;

/// The arrays of [`COMPLETE_PLAIN_SUCCESSES`], each with one element per
/// row: the task ids, the claim generations, the result texts, the placement
/// kinds and the slot waits.
const ARRAYS: u64 = 5;

/// A task id (`uuid`) in the binary format.
const UUID_BYTES: u64 = 16;

/// A claim generation (`timestamptz`) or a slot wait (`int8`) in the binary
/// format.
const EIGHT_BYTE_VALUE: u64 = 8;

/// The bytes that the driver encodes for the parameters of one statement of
/// [`COMPLETE_PLAIN_SUCCESSES`] beside its rows and its worker id: the
/// header of each array.
const STATEMENT_FRAMING_BYTES: u64 = ARRAYS * ARRAY_HEADER_BYTES;

/// The bytes that the driver encodes for each row beside its result text,
/// its placement kind and its slot wait: the length of each of its five
/// elements, its task id and its claim generation.
const ROW_FRAMING_BYTES: u64 = ARRAYS * ELEMENT_LENGTH_BYTES + UUID_BYTES + EIGHT_BYTE_VALUE;

/// The bytes that the driver encodes for `row` in a statement of
/// [`COMPLETE_PLAIN_SUCCESSES`]: one element in each array, each with its
/// length. A `NOT_OBSERVED` placement sends a NULL slot wait. Pure.
pub(crate) fn encoded_row_bytes(row: &super::PlainSuccess) -> ByteSize {
    let result = u64::try_from(row.result_json.len()).unwrap_or(u64::MAX);
    let kind = u64::try_from(row.placement.kind_sql().len()).unwrap_or(u64::MAX);
    let slot_wait = match row.placement.slot_wait_us() {
        Some(_) => EIGHT_BYTE_VALUE,
        None => 0,
    };
    ByteSize::from_bytes(
        ROW_FRAMING_BYTES
            .saturating_add(result)
            .saturating_add(kind)
            .saturating_add(slot_wait),
    )
}

/// The bytes that the driver encodes for the parameters of one statement of
/// [`COMPLETE_PLAIN_SUCCESSES`] whose rows encode `rows` bytes in all
/// ([`encoded_row_bytes`]), for a worker id that encodes `worker_id` bytes
/// (its text length). The payload meter of the pooled connection counts the
/// same bytes. Pure.
pub(crate) fn encoded_statement_bytes(rows: ByteSize, worker_id: ByteSize) -> ByteSize {
    ByteSize::from_bytes(
        STATEMENT_FRAMING_BYTES
            .saturating_add(worker_id.size_bytes())
            .saturating_add(rows.size_bytes()),
    )
}

/// The columns of each returned row, in the order of the function's result.
const OUTCOME_COLUMNS: [&str; 10] = [
    "task_id",
    "ordinality",
    "outcome",
    "terminal_at",
    "terminalization_kind",
    "observed_status",
    "observed_worker_id",
    "observed_claimed_at",
    "guard_kind",
    "observed_guard",
];

/// Write `batch` for `worker_id` in one statement on `pool`, within
/// `deadline`.
///
/// Outcomes: `Ok` with one outcome per row in input order. `Applied` rows
/// committed with the statement; a refused row (`AlreadyApplied`,
/// `LostClaim`, `SourceStateConflict`, `TaskAbsent`) wrote no row. Each
/// answer writes WAL (the row, its row lock, or one WAL record of
/// `horsies_commit_waits_for_replication`), so the commit of the statement
/// waits for synchronous replication whatever the rows answer.
///
/// Errors: [`BatchWriteError::NotSent`] and [`BatchWriteError::Refused`]
/// (no row changed), [`BatchWriteError::CommitUnknown`] (the reply was
/// lost; a replay classifies each row), [`BatchWriteError::ContractBroken`]
/// (rows that do not read, a position missing or repeated, an outcome of
/// another task). Does not retry.
pub(crate) async fn complete_plain_successes(
    pool: &CorePool,
    log: StatementLog,
    worker_id: &str,
    batch: &SuccessBatch,
    deadline: WorkDeadline,
) -> Result<BatchOutcomes, BatchWriteError> {
    write_plain_successes(pool, log, worker_id, batch, deadline)
        .await
        .map_err(BatchFailure::into_error)
}

/// [`complete_plain_successes`], with the failure as the finalize batcher
/// reads it: a statement that the core cancelled at its end-write deadline
/// is [`BatchFailure::CancelledAtDeadline`]; every other error is
/// [`BatchFailure::Failed`].
pub(crate) async fn write_plain_successes(
    pool: &CorePool,
    log: StatementLog,
    worker_id: &str,
    batch: &SuccessBatch,
    deadline: WorkDeadline,
) -> Result<BatchOutcomes, BatchFailure> {
    let task_ids: Vec<Uuid> = batch.rows().iter().map(|row| row.task_id).collect();
    let claimed_ats: Vec<chrono::DateTime<chrono::Utc>> =
        batch.rows().iter().map(|row| row.claimed_at).collect();
    let results: Vec<&str> = batch.rows().iter().map(|row| &*row.result_json).collect();
    let placement_kinds: Vec<&str> = batch
        .rows()
        .iter()
        .map(|row| row.placement.kind_sql())
        .collect();
    let slot_waits_us: Vec<Option<i64>> = batch
        .rows()
        .iter()
        .map(|row| row.placement.slot_wait_us())
        .collect();
    let statement = &COMPLETE_PLAIN_SUCCESSES;
    let bound = statement
        .bind()
        .value(&task_ids)
        .value(&claimed_ats)
        .value(&results)
        .value(&worker_id)
        .value(&placement_kinds)
        .value(&slot_waits_us)
        .finish();
    log.log(statement);
    let rows = pool
        .query(CheckoutClass::Batch, &bound, deadline)
        .await
        .map_err(|failure| BatchFailure::of_statement(&failure))?;
    let outcomes =
        outcomes_in_input_order(&rows, batch.rows().len()).map_err(BatchFailure::Failed)?;
    for outcome in &outcomes {
        log_terminalization_outcome("horsies_complete_tasks_fused", outcome);
    }
    BatchOutcomes::for_batch(batch, outcomes).map_err(BatchFailure::Failed)
}

/// Decode every row and put it at its position. Pure.
///
/// Errors: [`BatchWriteError::ContractBroken`] for a row that does not read,
/// a position outside `1..=expected`, a repeated position, or a missing one.
fn outcomes_in_input_order(
    rows: &[Row],
    expected: usize,
) -> Result<Vec<TerminalizationOutcome>, BatchWriteError> {
    let mut by_position: Vec<Option<TerminalizationOutcome>> = vec![None; expected];
    for row in rows {
        let outcome = decode_outcome(row)?;
        let position = outcome
            .ordinality()
            .and_then(|ordinality| usize::try_from(ordinality).ok())
            .filter(|position| (1..=expected).contains(position))
            .ok_or_else(|| BatchWriteError::ContractBroken {
                detail: format!(
                    "{}: task {} at ordinality {:?}, outside 1..={expected}",
                    COMPLETE_PLAIN_SUCCESSES.name(),
                    outcome.task_id(),
                    outcome.ordinality()
                ),
            })?;
        let slot = &mut by_position[position - 1];
        if slot.is_some() {
            return Err(BatchWriteError::ContractBroken {
                detail: format!(
                    "{}: ordinality {position} returned twice",
                    COMPLETE_PLAIN_SUCCESSES.name()
                ),
            });
        }
        *slot = Some(outcome);
    }
    by_position
        .into_iter()
        .enumerate()
        .map(|(index, outcome)| {
            outcome.ok_or_else(|| BatchWriteError::ContractBroken {
                detail: format!(
                    "{}: no row for ordinality {}",
                    COMPLETE_PLAIN_SUCCESSES.name(),
                    index + 1
                ),
            })
        })
        .collect()
}

/// One returned row as its typed outcome. Fails closed on a column that is
/// missing, unexpected or of another type, and on an outcome the decoder
/// does not know.
fn decode_outcome(row: &Row) -> Result<TerminalizationOutcome, BatchWriteError> {
    let names: Vec<&str> = row.columns().iter().map(|column| column.name()).collect();
    if names != OUTCOME_COLUMNS {
        return Err(BatchWriteError::ContractBroken {
            detail: format!(
                "{}: the row has the columns {names:?}, not {OUTCOME_COLUMNS:?}",
                COMPLETE_PLAIN_SUCCESSES.name()
            ),
        });
    }
    let raw = raw_outcome(row).map_err(|error| BatchWriteError::ContractBroken {
        detail: error.to_string(),
    })?;
    decode_raw(&raw).map_err(|error| BatchWriteError::ContractBroken {
        detail: format!("{}: {error}", COMPLETE_PLAIN_SUCCESSES.name()),
    })
}

fn raw_outcome(row: &Row) -> Result<RawOutcomeRow, RowDecodeError> {
    let statement = &COMPLETE_PLAIN_SUCCESSES;
    Ok(RawOutcomeRow {
        task_id: column(row, statement, "task_id")?,
        ordinality: column(row, statement, "ordinality")?,
        outcome: column(row, statement, "outcome")?,
        terminal_at: column(row, statement, "terminal_at")?,
        terminalization_kind: column(row, statement, "terminalization_kind")?,
        observed_status: column(row, statement, "observed_status")?,
        observed_worker_id: column(row, statement, "observed_worker_id")?,
        observed_claimed_at: column(row, statement, "observed_claimed_at")?,
        guard_kind: column(row, statement, "guard_kind")?,
        observed_guard: column(row, statement, "observed_guard")?,
    })
}

/// The batch write of a worker: [`complete_plain_successes`] on the worker
/// pool of its broker, for its worker id.
pub(crate) struct WorkerPoolSuccessWrite {
    broker: Arc<PostgresBroker>,
    worker_id: String,
}

impl WorkerPoolSuccessWrite {
    pub(crate) fn new(broker: Arc<PostgresBroker>, worker_id: String) -> WorkerPoolSuccessWrite {
        WorkerPoolSuccessWrite { broker, worker_id }
    }
}

impl SuccessBatchWrite for WorkerPoolSuccessWrite {
    /// The text length of the worker id that the statement sends.
    fn worker_id_bytes(&self) -> ByteSize {
        ByteSize::from_bytes(u64::try_from(self.worker_id.len()).unwrap_or(u64::MAX))
    }

    /// The deadline is the end-write deadline of the worker pool with the
    /// time left to `span_end` (none left: the statement is not sent).
    ///
    /// Errors: as [`write_plain_successes`]; the core pools that cannot be
    /// built are [`BatchWriteError::NotSent`], with nothing sent.
    async fn write(
        &self,
        batch: &SuccessBatch,
        span_end: SpanEnd,
    ) -> Result<BatchOutcomes, BatchFailure> {
        let (open, _write) = self.broker.core_pools_for_write().map_err(|error| {
            BatchFailure::Failed(BatchWriteError::NotSent {
                transience: match error.is_retryable() {
                    true => Transience::Transient,
                    false => Transience::Permanent,
                },
                detail: error.to_string(),
                cause: error.failure_cause(),
            })
        })?;
        let span_left = span_end.saturating_duration_since(tokio::time::Instant::now());
        write_plain_successes(
            open.main(),
            self.broker.statement_log(),
            &self.worker_id,
            batch,
            open.main().end_write_deadline_within(span_left),
        )
        .await
    }
}
