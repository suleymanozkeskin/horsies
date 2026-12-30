//! The one statement that ends a batch of task runs, the columns that it
//! takes and the reading of its answer.
//!
//! `perennial_end_task_run_batch` takes the locks of the workflow runs and of
//! the run limits itself, checks the leaves, and waits for the standbys when
//! an earlier call had written an end. So a batch is one statement.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{
    attempt_end_of_row, EndBatchOptions, EndTaskRunBatchOutcome, EndTaskRunItemOutcome,
    PreparedEndItem, TerminalizationError,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::column;
use perennial_core_db::db::{BoundStatement, ParameterType, TypedStatement};
use perennial_core_model::core::lifecycle::AttemptEndOutcome;

/// The name of the function in the message of a broken answer.
const FUNCTION: &str = "perennial_end_task_run_batch";

/// The status of an item whose leaf is not made yet (maintenance covers its
/// window): nothing of it is written, and the caller can try again later.
const LEAF_NOT_MADE: &str = "LEAF_NOT_MADE";

/// The status of an item whose leaf is gone (maintenance does not cover its
/// window): nothing of it is written.
const LEAF_GONE: &str = "LEAF_GONE";

/// The status of an item whose workflow run or limit key another transaction
/// still held after the wait of the batch: nothing of it is written.
const LOCK_HELD: &str = "LOCK_HELD";

pub(super) static CALL_END_TASK_RUN_BATCH: TypedStatement = TypedStatement::new(
    "terminalization_call_end_task_run_batch",
    "SELECT task_run_id, write_status, ended_at, next_attempt, retry_due_at, missing_leaf \
     FROM perennial.perennial_end_task_run_batch( \
         p_task_run_ids => $1, \
         p_retention_class_ids => $2, \
         p_ended_bys => $3, \
         p_outcomes => $4, \
         p_worker_ids => $5, \
         p_claim_generations => $6, \
         p_attempts => $7, \
         p_ended_hows => $8, \
         p_exit_kinds => $9, \
         p_exit_values => $10, \
         p_error_codes => $11, \
         p_error_messages => $12, \
         p_results => $13, \
         p_error_datas => $14, \
         p_retries => $15, \
         p_retry_delay_us => $16, \
         p_retry_route_ids => $17, \
         p_next_suspect_counts => $18, \
         p_key_digests => $19, \
         p_lookup_key_digests => $20, \
         p_run_locked_at => $21, \
         p_held_lock_wait_ms => $22 \
     )",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::Int8Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::ByteaArray,
        ParameterType::ByteaArray,
        ParameterType::BoolArray,
        ParameterType::Int8Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::BoolArray,
        ParameterType::Timestamptz,
        ParameterType::Int4,
    ],
);

/// The status of every item when the session is not at READ COMMITTED:
/// nothing is written, and the batch needs a transaction of its own.
const NEEDS_TRANSACTION: &str = "NEEDS_TRANSACTION";

/// What the statement did.
pub(super) enum BatchAnswer {
    Ended(EndTaskRunBatchOutcome),
    /// Nothing is written and no lock is taken. It can come only from a
    /// statement in autocommit: every transaction of the core that ends a run
    /// is READ COMMITTED.
    NeedsTransaction,
}

/// The arguments of a batch that are one value for all items.
pub(super) struct BatchArguments {
    /// The time that a caller read under the lock of the run that owns every item.
    run_locked_at: Option<DateTime<Utc>>,
    /// The wait for the locks that other transactions hold. `None`: until they are free.
    held_lock_wait_ms: Option<i32>,
}

impl BatchArguments {
    pub(super) fn of(options: &EndBatchOptions) -> Self {
        Self {
            run_locked_at: options.time.run_locked_at(),
            held_lock_wait_ms: options.held_locks.wait_milliseconds(),
        }
    }
}

/// The columns of a batch, one value for each item, in the order of the items.
pub(super) struct EndColumns<'a> {
    task_run_ids: Vec<Uuid>,
    retention_class_ids: Vec<i16>,
    ended_bys: Vec<i16>,
    outcomes: Vec<i16>,
    worker_ids: Vec<Option<i32>>,
    claim_generations: Vec<Option<i64>>,
    attempts: Vec<Option<i16>>,
    ended_hows: Vec<Option<i16>>,
    exit_kinds: Vec<Option<i16>>,
    exit_values: Vec<Option<i32>>,
    error_codes: Vec<Option<&'a str>>,
    error_messages: Vec<Option<&'a str>>,
    results: Vec<Option<&'a [u8]>>,
    error_datas: Vec<Option<&'a [u8]>>,
    retries: Vec<bool>,
    retry_delay_us: Vec<Option<i64>>,
    retry_route_ids: Vec<Option<i32>>,
    next_suspect_counts: Vec<Option<i16>>,
    key_digests: Vec<Option<Uuid>>,
    lookup_key_digests: Vec<bool>,
}

impl<'a> EndColumns<'a> {
    pub(super) fn of(items: &'a [PreparedEndItem<'a>]) -> Self {
        Self {
            task_run_ids: items.iter().map(|item| item.task_run_id).collect(),
            retention_class_ids: items.iter().map(|item| item.retention_class_id).collect(),
            ended_bys: items.iter().map(|item| item.ended_by).collect(),
            outcomes: items.iter().map(|item| item.outcome).collect(),
            worker_ids: items.iter().map(|item| item.worker_id).collect(),
            claim_generations: items.iter().map(|item| item.claim_generation).collect(),
            attempts: items.iter().map(|item| item.attempt).collect(),
            ended_hows: items.iter().map(|item| item.ended_how).collect(),
            exit_kinds: items.iter().map(|item| item.exit_kind).collect(),
            exit_values: items.iter().map(|item| item.exit_value).collect(),
            error_codes: items
                .iter()
                .map(|item| item.error_code.as_deref())
                .collect(),
            error_messages: items
                .iter()
                .map(|item| item.error_message.as_deref())
                .collect(),
            results: items.iter().map(|item| item.result.as_deref()).collect(),
            error_datas: items
                .iter()
                .map(|item| item.error_data.as_deref())
                .collect(),
            retries: items.iter().map(|item| item.retry).collect(),
            retry_delay_us: items.iter().map(|item| item.retry_delay_us).collect(),
            retry_route_ids: items.iter().map(|item| item.retry_route_id).collect(),
            next_suspect_counts: items.iter().map(|item| item.next_suspect_count).collect(),
            key_digests: items.iter().map(|item| item.key_digest).collect(),
            lookup_key_digests: items.iter().map(|item| item.lookup_key_digest).collect(),
        }
    }

    /// The statement that ends the items.
    pub(super) fn statement<'b>(&'b self, arguments: &'b BatchArguments) -> BoundStatement<'b> {
        CALL_END_TASK_RUN_BATCH
            .bind()
            .value(&self.task_run_ids)
            .value(&self.retention_class_ids)
            .value(&self.ended_bys)
            .value(&self.outcomes)
            .value(&self.worker_ids)
            .value(&self.claim_generations)
            .value(&self.attempts)
            .value(&self.ended_hows)
            .value(&self.exit_kinds)
            .value(&self.exit_values)
            .value(&self.error_codes)
            .value(&self.error_messages)
            .value(&self.results)
            .value(&self.error_datas)
            .value(&self.retries)
            .value(&self.retry_delay_us)
            .value(&self.retry_route_ids)
            .value(&self.next_suspect_counts)
            .value(&self.key_digests)
            .value(&self.lookup_key_digests)
            .value(&arguments.run_locked_at)
            .value(&arguments.held_lock_wait_ms)
            .finish()
    }
}

/// Reads the answer: one row for each item, in any order. The outcomes are in
/// the order in which the caller gave the items.
///
/// Errors: [`TerminalizationError::Decode`] for a row that breaks the form of
/// the answer; a contract breach when the rows are not one for each item.
pub(super) fn answer_of_rows(
    rows: &[tokio_postgres::Row],
    items: &[PreparedEndItem<'_>],
) -> Result<BatchAnswer, TerminalizationError> {
    if let Some(first) = rows.first() {
        let status: &str = column(first, &CALL_END_TASK_RUN_BATCH, "write_status")?;
        if status == NEEDS_TRANSACTION {
            return Ok(BatchAnswer::NeedsTransaction);
        }
    }
    let by_id: Option<HashMap<Uuid, (usize, &PreparedEndItem<'_>)>> = if items.len() > 8 {
        Some(
            items
                .iter()
                .enumerate()
                .map(|(pos, item)| (item.task_run_id, (pos, item)))
                .collect(),
        )
    } else {
        None
    };
    let mut seen_mask: u64 = 0;
    let mut seen_overflow: Vec<bool> = if items.len() > 64 {
        vec![false; items.len()]
    } else {
        Vec::new()
    };
    let mut outcomes: Vec<(usize, Uuid, RowAnswer)> = Vec::with_capacity(items.len());
    for row in rows {
        let task_run_id: Uuid = column(row, &CALL_END_TASK_RUN_BATCH, "task_run_id")?;
        let (pos, item) = match &by_id {
            Some(map) => map.get(&task_run_id).copied(),
            None => items
                .iter()
                .enumerate()
                .find(|(_, item)| item.task_run_id == task_run_id),
        }
        .ok_or_else(|| {
            broken_answer(format!(
                "it answered task run {task_run_id}, which no item names"
            ))
        })?;
        let already_seen = if items.len() <= 64 {
            let bit = 1_u64 << pos;
            let was = (seen_mask & bit) != 0;
            seen_mask |= bit;
            was
        } else {
            std::mem::replace(&mut seen_overflow[pos], true)
        };
        if already_seen {
            return Err(broken_answer(format!(
                "it answered task run {task_run_id} twice"
            )));
        }
        let outcome = outcome_of_row(row, item)?;
        outcomes.push((item.input_index, task_run_id, outcome));
    }
    if outcomes.len() != items.len() {
        return Err(broken_answer(format!(
            "it answered {} distinct items of {}",
            outcomes.len(),
            items.len()
        )));
    }
    outcomes.sort_unstable_by_key(|(input_index, _, _)| *input_index);
    let mut results = Vec::with_capacity(items.len());
    let mut held = Vec::new();
    for (_, task_run_id, answer) in outcomes {
        match answer {
            RowAnswer::Ended(outcome) => results.push((task_run_id, outcome)),
            RowAnswer::LockHeld => held.push(task_run_id),
        }
    }
    Ok(BatchAnswer::Ended(EndTaskRunBatchOutcome {
        emitted_notices: results
            .iter()
            .any(|(_, outcome)| matches!(outcome, EndTaskRunItemOutcome::Applied { .. })),
        waited_for_replication: results
            .iter()
            .any(|(_, outcome)| matches!(outcome, EndTaskRunItemOutcome::AlreadyApplied { .. })),
        results,
        held,
    }))
}

/// What the function says of one item.
enum RowAnswer {
    Ended(EndTaskRunItemOutcome),
    LockHeld,
}

pub(super) fn broken_answer(reason: String) -> TerminalizationError {
    ContractBreach::impossible(FUNCTION, reason).into()
}

fn outcome_of_row(
    row: &tokio_postgres::Row,
    item: &PreparedEndItem<'_>,
) -> Result<RowAnswer, TerminalizationError> {
    let status: &str = column(row, &CALL_END_TASK_RUN_BATCH, "write_status")?;
    if status == LOCK_HELD {
        return Ok(RowAnswer::LockHeld);
    }
    if status == LEAF_NOT_MADE {
        let leaf_name: String = column(row, &CALL_END_TASK_RUN_BATCH, "missing_leaf")?;
        return Ok(RowAnswer::Ended(EndTaskRunItemOutcome::LeafNotMade {
            leaf_name,
        }));
    }
    if status == LEAF_GONE {
        let leaf_name: String = column(row, &CALL_END_TASK_RUN_BATCH, "missing_leaf")?;
        return Ok(RowAnswer::Ended(EndTaskRunItemOutcome::LeafGone {
            leaf_name,
        }));
    }
    let ended = attempt_end_of_row(row).map_err(|source| TerminalizationError::Decode {
        task_run_id: item.task_run_id,
        source,
    })?;
    Ok(RowAnswer::Ended(match ended {
        AttemptEndOutcome::Applied {
            ended_at,
            next_attempt,
            retry_due_at,
        } => EndTaskRunItemOutcome::Applied {
            ended_at,
            next_attempt,
            retry_due_at,
            converted_to_result_too_large: item.converted_to_result_too_large,
        },
        AttemptEndOutcome::AlreadyApplied {
            ended_at,
            next_attempt,
            retry_due_at,
        } => EndTaskRunItemOutcome::AlreadyApplied {
            ended_at,
            next_attempt,
            retry_due_at,
        },
        AttemptEndOutcome::LostClaim { ended_at } => EndTaskRunItemOutcome::LostClaim { ended_at },
        AttemptEndOutcome::SourceStateConflict { ended_at } => {
            EndTaskRunItemOutcome::SourceStateConflict { ended_at }
        }
        AttemptEndOutcome::TaskAbsent => EndTaskRunItemOutcome::TaskAbsent,
    }))
}
