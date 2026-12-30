//! The live attempt of an inline step task run.
//!
//! An inline step task run runs inside a wake-up of its workflow run. It has
//! no row in the attempt queue. While an attempt runs, the step row holds its
//! facts (`inline_attempt_*`); the superseded attempts hold the earlier
//! attempts. Between an attempt that a retry superseded and the next attempt,
//! the step holds no live facts, and the last superseded attempt holds the
//! time of the next attempt. An attempt that a worker gave back at its stop
//! leaves no facts at all: the next wake-up of the workflow run runs it.
//!
//! One statement reads these parts ([`inline_attempt_sql`]), so they fit each
//! other also in a `READ COMMITTED` transaction. It also tells whether the run
//! ended: the caller read no end row before it, in an older snapshot.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::step_values::StepOwner;
use super::{decode_col, live_attempt_entry, probe_with_savepoint, AttemptClaim, LeafQueryOutcome};
use crate::broker::claims::retention_leaf_name;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::history::partitions::drop_order::leaves_in_drop_order;
use crate::history::reads::{LiveAttemptFacts, TaskRunAttemptEntry};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::{ParameterType, Row, Transaction, WorkDeadline};
use perennial_core_model::core::lifecycle::AttemptQueueState;

/// The name of the statement that reads the parts of an inline attempt.
pub(crate) const INLINE_ATTEMPT_STATEMENT: &str = "history_reads_inline_attempt";

/// Where the attempt of an inline step task run is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InlinePhase {
    /// The attempt runs inside a wake-up. `worker_id` is the worker of that
    /// wake-up, when the wake-up that began the attempt still holds its claim.
    Running {
        claimed_at: DateTime<Utc>,
        began_at: DateTime<Utc>,
        claim_generation: i64,
        worker_id: Option<i32>,
    },
    /// A retry superseded the last attempt; the next attempt is due at
    /// `due_at`.
    WaitingForRetry { due_at: DateTime<Utc> },
    /// A worker that stopped gave the first attempt back. The next wake-up of
    /// the workflow run begins it again.
    GivenBack,
}

/// The live attempt of an inline step task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct InlineAttempt {
    pub attempt: i16,
    pub phase: InlinePhase,
}

/// What an inline step task run shows, after a look that found no end of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InlineLook {
    /// An attempt runs, or waits for its retry. The run has no end.
    Attempt(InlineAttempt),
    /// The run ended after that look: its end row is there now, and stays.
    Ended,
}

impl InlineAttempt {
    /// The live facts of the attempt, for a run that was due at `run_due_at`
    /// and has the deadline `deadline`. An inline run holds no run limit.
    pub(super) fn live_facts(
        &self,
        run_due_at: DateTime<Utc>,
        deadline: Option<DateTime<Utc>>,
    ) -> LiveAttemptFacts {
        let (state, due_at, claimed_at, begun_at, worker_id, claim_generation) = match self.phase {
            InlinePhase::Running {
                claimed_at,
                began_at,
                claim_generation,
                worker_id,
            } => (
                AttemptQueueState::Begun,
                run_due_at,
                Some(claimed_at),
                Some(began_at),
                worker_id,
                Some(claim_generation),
            ),
            InlinePhase::WaitingForRetry { due_at } => {
                (AttemptQueueState::Waiting, due_at, None, None, None, None)
            }
            InlinePhase::GivenBack => (
                AttemptQueueState::Waiting,
                run_due_at,
                None,
                None,
                None,
                None,
            ),
        };
        LiveAttemptFacts {
            state,
            state_code: state.public_state_code(),
            limit_place: LiveAttemptFacts::derive_limit_place(None, state),
            attempt: self.attempt,
            claims: match self.phase {
                InlinePhase::Running { .. } => 1,
                InlinePhase::WaitingForRetry { .. } | InlinePhase::GivenBack => 0,
            },
            suspect_count: 0,
            due_at,
            arrives_at: None,
            parked_at: None,
            claimed_at,
            begun_at,
            lease_until: None,
            stop_requested_at: None,
            stop_cause: None,
            worker_id,
            claim_generation,
            limit_wait_seq: None,
            deadline,
        }
    }

    /// The entry of the attempt in the attempt history of its run. Only an
    /// attempt that runs in a wake-up of a known worker is an entry.
    pub(super) fn claimed_entry(&self) -> Option<TaskRunAttemptEntry> {
        match self.phase {
            InlinePhase::Running {
                claimed_at,
                began_at,
                claim_generation,
                worker_id: Some(worker_id),
            } => Some(live_attempt_entry(
                self.attempt,
                AttemptQueueState::Begun,
                1,
                AttemptClaim {
                    worker_id,
                    claim_generation: Some(claim_generation),
                    claimed_at,
                    began_at: Some(began_at),
                },
            )),
            InlinePhase::Running {
                worker_id: None, ..
            }
            | InlinePhase::WaitingForRetry { .. }
            | InlinePhase::GivenBack => None,
        }
    }
}

/// The leaves that hold the parts of an inline attempt.
struct InlineAttemptLeaves {
    steps: String,
    superseded: String,
    ends: String,
}

/// The live facts of the step `$2` of the workflow run `$1`, the last
/// superseded attempt of its task run `$4`, the worker of the wake-up that
/// began the live attempt while that wake-up holds its claim, whether the task
/// run ended, and whether the step is open (state 3, started).
fn inline_attempt_sql(leaves: &InlineAttemptLeaves) -> String {
    // The unused WITH part takes the locks of the leaves in the order of their drop
    // (`leaves_in_drop_order`): without it the joins below take them in another order. The
    // scan `core/tests/leaf_lock_order.rs` accepts this statement because of it.
    format!(
        "{in_drop_order}\
         SELECT s.inline_attempt_claimed_at, s.inline_attempt_began_at, \
                s.inline_attempt_claim_generation, \
                a.attempt AS last_superseded_attempt, a.retry_due_at, \
                w.worker_id AS wake_up_worker_id, \
                EXISTS ( \
                    SELECT 1 FROM perennial.{ends} e \
                    WHERE e.task_run_id = $4 AND e.retention_class_id = $3 \
                ) AS ended, \
                s.state = 3 AS step_is_open \
         FROM perennial.{steps} s \
         LEFT JOIN LATERAL ( \
             SELECT l.attempt, l.retry_due_at FROM perennial.{superseded} l \
             WHERE l.task_run_id = $4 AND l.retention_class_id = $3 \
             ORDER BY l.attempt DESC LIMIT 1 \
         ) a ON true \
         LEFT JOIN perennial.perennial_wake_up_queue w \
           ON w.workflow_run_id = s.workflow_run_id \
          AND w.claim_generation = s.inline_attempt_claim_generation \
         WHERE s.workflow_run_id = $1 AND s.step_seq = $2 AND s.retention_class_id = $3",
        in_drop_order = leaves_in_drop_order(&[
            ("perennial_task_run_ends", &leaves.ends),
            ("perennial_task_run_superseded_attempts", &leaves.superseded),
            ("perennial_workflow_run_steps", &leaves.steps),
        ]),
        steps = leaves.steps,
        superseded = leaves.superseded,
        ends = leaves.ends,
    )
}

/// The breach of a task run that has no queue row, no end row and no attempt of
/// an inline step, for `reason`. Pure.
fn no_attempt_of(task_run_id: Uuid, reason: &str) -> ContractBreach {
    ContractBreach::impossible(
        format!("task run {task_run_id}"),
        format!("it has no attempt queue row and no end row, and {reason}"),
    )
}

/// Looks for the live attempt of the inline step task run `task_run_id`, the
/// work of `owner`, in `tx`. The caller read no queue row and no end row of the
/// run before. Reads only.
///
/// Errors: [`BrokerError::ReadContract`] when the run has neither a live attempt
/// nor an end. In a `REPEATABLE READ` transaction this is a defect of the stored
/// data. In a `READ COMMITTED` one the purge can also have deleted the run since
/// the reads of the caller.
pub(super) async fn read_inline_attempt_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    owner: StepOwner,
    class_id: i16,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<InlineLook, BrokerError> {
    let step_leaf = |table: &str| retention_leaf_name(table, owner.workflow_run_id, class_id, meta);
    let run_leaf = |table: &str| retention_leaf_name(table, task_run_id, class_id, meta);
    let leaves = InlineAttemptLeaves {
        steps: step_leaf("perennial_workflow_run_steps")?,
        superseded: run_leaf("perennial_task_run_superseded_attempts")?,
        ends: run_leaf("perennial_task_run_ends")?,
    };
    let rows = match probe_with_savepoint(
        tx,
        log,
        INLINE_ATTEMPT_STATEMENT,
        &inline_attempt_sql(&leaves),
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Uuid,
        ],
        &[
            &owner.workflow_run_id,
            &owner.step_seq,
            &class_id,
            &task_run_id,
        ],
        deadline,
    )
    .await?
    {
        LeafQueryOutcome::Rows(rows) => rows,
        LeafQueryOutcome::MissingLeaf => {
            let reason = "a leaf of its step or of its attempts does not exist";
            return Err(no_attempt_of(task_run_id, reason).into());
        }
    };
    match rows.first() {
        Some(row) => inline_attempt_of(task_run_id, row),
        None => Err(no_attempt_of(task_run_id, "its step has no row").into()),
    }
}

/// What the row `row` of [`inline_attempt_sql`] shows. Pure.
///
/// Errors: as [`read_inline_attempt_in`].
fn inline_attempt_of(task_run_id: Uuid, row: &Row) -> Result<InlineLook, BrokerError> {
    let ended: bool = decode_col(row, INLINE_ATTEMPT_STATEMENT, "ended")?;
    if ended {
        return Ok(InlineLook::Ended);
    }
    let last_attempt: Option<i16> =
        decode_col(row, INLINE_ATTEMPT_STATEMENT, "last_superseded_attempt")?;
    let attempt = last_attempt
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| no_attempt_of(task_run_id, "its attempt number is past the range"))?;
    let claim_generation: Option<i64> = decode_col(
        row,
        INLINE_ATTEMPT_STATEMENT,
        "inline_attempt_claim_generation",
    )?;
    let retry_due_at: Option<DateTime<Utc>> =
        decode_col(row, INLINE_ATTEMPT_STATEMENT, "retry_due_at")?;
    match claim_generation {
        Some(generation) => {
            let claimed_at: Option<DateTime<Utc>> =
                decode_col(row, INLINE_ATTEMPT_STATEMENT, "inline_attempt_claimed_at")?;
            let began_at: Option<DateTime<Utc>> =
                decode_col(row, INLINE_ATTEMPT_STATEMENT, "inline_attempt_began_at")?;
            let (Some(claimed_at), Some(began_at)) = (claimed_at, began_at) else {
                let reason = "its live attempt facts are partial";
                return Err(no_attempt_of(task_run_id, reason).into());
            };
            let worker_id: Option<i32> =
                decode_col(row, INLINE_ATTEMPT_STATEMENT, "wake_up_worker_id")?;
            Ok(InlineLook::Attempt(InlineAttempt {
                attempt,
                phase: InlinePhase::Running {
                    claimed_at,
                    began_at,
                    claim_generation: generation,
                    worker_id,
                },
            }))
        }
        // The step ended, and its task run shows no end: the purge deleted the run.
        None if !decode_col::<bool>(row, INLINE_ATTEMPT_STATEMENT, "step_is_open")? => {
            Err(no_attempt_of(task_run_id, "its step has ended").into())
        }
        None => Ok(InlineLook::Attempt(InlineAttempt {
            attempt,
            phase: match retry_due_at {
                Some(due_at) => InlinePhase::WaitingForRetry { due_at },
                None => InlinePhase::GivenBack,
            },
        })),
    }
}
