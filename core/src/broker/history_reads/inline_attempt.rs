//! The live attempt of an inline step task run.
//!
//! An inline step task run runs inside a wake-up of its workflow run. It has
//! no row in the attempt queue. While an attempt runs, the step row holds its
//! facts (`inline_attempt_*`); the superseded attempts hold the earlier
//! attempts. Between an attempt that a retry superseded and the next attempt,
//! the step holds no live facts, and the last superseded attempt holds the
//! time of the next attempt. An attempt that a worker gave back at its stop
//! leaves no facts at all: the next wake-up of the workflow run runs it.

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
use super::TaskReadError;
use super::{
    decode_col, live_attempt_entry, probe_leaf_with_savepoint, probe_with_savepoint, AttemptClaim,
    LeafQueryOutcome,
};
use crate::broker::claims::{retention_leaf_name, RetentionClassMeta};
use crate::broker::core_rows::{first_row, query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::core::history::reads::{LiveAttemptFacts, TaskRunAttemptEntry};
use crate::core::lifecycle::AttemptQueueState;
use crate::db::{ParameterType, Transaction, WorkDeadline};

const STEP_LIVE_STATEMENT: &str = "history_reads_inline_attempt_step";
const SUPERSEDED_LAST_STATEMENT: &str = "history_reads_inline_attempt_last_superseded";
const WAKE_UP_WORKER_STATEMENT: &str = "history_reads_inline_attempt_wake_up_worker";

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

/// What the step and the superseded attempts of an inline step task run show
/// after a look that found no end of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InlineLook {
    /// An attempt runs, or waits for its retry.
    Attempt(InlineAttempt),
    /// The step holds no live attempt, and no attempt waits for a retry. The
    /// run ended after the look for its end, or its attempt `attempt` was given
    /// back.
    NoAttempt { attempt: i16 },
}

impl InlineLook {
    /// Whether an attempt runs. An attempt that waits for its retry does not
    /// run, and the step shows it also while a later attempt just ended. Pure.
    pub(super) fn shows_a_running_attempt(&self) -> bool {
        match self {
            Self::Attempt(attempt) => match attempt.phase {
                InlinePhase::Running { .. } => true,
                InlinePhase::WaitingForRetry { .. } | InlinePhase::GivenBack => false,
            },
            Self::NoAttempt { .. } => false,
        }
    }

    /// The attempt of a run that has no end. Pure.
    pub(super) const fn attempt_of_run_with_no_end(self) -> InlineAttempt {
        match self {
            Self::Attempt(attempt) => attempt,
            Self::NoAttempt { attempt } => InlineAttempt {
                attempt,
                phase: InlinePhase::GivenBack,
            },
        }
    }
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

fn step_live_sql(steps_leaf: &str) -> String {
    format!(
        "SELECT s.inline_attempt_claimed_at, s.inline_attempt_began_at, \
                s.inline_attempt_claim_generation \
         FROM horsies.{steps_leaf} s \
         WHERE s.workflow_run_id = $1 AND s.step_seq = $2 AND s.retention_class_id = $3"
    )
}

fn last_superseded_sql(superseded_leaf: &str) -> String {
    format!(
        "SELECT s.attempt, s.retry_due_at \
         FROM horsies.{superseded_leaf} s \
         WHERE s.task_run_id = $1 AND s.retention_class_id = $2 \
         ORDER BY s.attempt DESC LIMIT 1"
    )
}

const WAKE_UP_WORKER_SQL: &str = "SELECT worker_id, claim_generation \
     FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1";

fn contract(task_run_id: Uuid, reason: &str) -> TaskReadError {
    BrokerError::HistoryReadContract(format!(
        "task run {task_run_id} has no attempt queue row and no end row, and {reason}"
    ))
    .into()
}

/// Looks for the live attempt of the inline step task run `task_run_id`, the
/// work of `owner`, in `tx`. Reads only.
///
/// Errors: a step with no leaf or no row, or with a part of the facts of a live
/// attempt, is a defect of the stored data (`HistoryReadContract`).
pub(super) async fn read_inline_attempt_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    owner: StepOwner,
    class_id: i16,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<InlineLook, TaskReadError> {
    let steps_leaf = retention_leaf_name(
        "horsies_workflow_run_steps",
        owner.workflow_run_id,
        class_id,
        meta,
    )?;
    let step_rows = match probe_with_savepoint(
        tx,
        log,
        STEP_LIVE_STATEMENT,
        &step_live_sql(&steps_leaf),
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[&owner.workflow_run_id, &owner.step_seq, &class_id],
        deadline,
    )
    .await?
    {
        LeafQueryOutcome::Rows(rows) => rows,
        LeafQueryOutcome::MissingLeaf => {
            return Err(contract(task_run_id, "the leaf of its step does not exist"));
        }
    };
    let Some(step) = step_rows.first() else {
        return Err(contract(task_run_id, "its step has no row"));
    };
    let claim_generation: Option<i64> =
        decode_col(step, STEP_LIVE_STATEMENT, "inline_attempt_claim_generation")?;
    let superseded = last_superseded_in(tx, log, task_run_id, class_id, meta, deadline).await?;
    let (last_attempt, retry_due_at) = superseded.unwrap_or((0, None));
    let attempt = last_attempt
        .checked_add(1)
        .ok_or_else(|| contract(task_run_id, "its attempt number is past the range"))?;
    match claim_generation {
        Some(generation) => {
            let claimed_at: Option<DateTime<Utc>> =
                decode_col(step, STEP_LIVE_STATEMENT, "inline_attempt_claimed_at")?;
            let began_at: Option<DateTime<Utc>> =
                decode_col(step, STEP_LIVE_STATEMENT, "inline_attempt_began_at")?;
            let (Some(claimed_at), Some(began_at)) = (claimed_at, began_at) else {
                return Err(contract(task_run_id, "its live attempt facts are partial"));
            };
            let worker_id = wake_up_worker_in(tx, log, owner, generation, deadline).await?;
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
        None => Ok(match retry_due_at {
            Some(due_at) => InlineLook::Attempt(InlineAttempt {
                attempt,
                phase: InlinePhase::WaitingForRetry { due_at },
            }),
            None => InlineLook::NoAttempt { attempt },
        }),
    }
}

/// The last superseded attempt of the run: its attempt number and the time of
/// the next attempt.
async fn last_superseded_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    class_id: i16,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<Option<(i16, Option<DateTime<Utc>>)>, TaskReadError> {
    let leaf = retention_leaf_name(
        "horsies_task_run_superseded_attempts",
        task_run_id,
        class_id,
        meta,
    )?;
    let outcome = probe_leaf_with_savepoint(
        tx,
        log,
        SUPERSEDED_LAST_STATEMENT,
        &last_superseded_sql(&leaf),
        task_run_id,
        class_id,
        deadline,
    )
    .await?;
    let rows = match outcome {
        LeafQueryOutcome::Rows(rows) => rows,
        LeafQueryOutcome::MissingLeaf => {
            return Err(contract(
                task_run_id,
                "its superseded attempts have no leaf",
            ));
        }
    };
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let attempt: i16 = decode_col(row, SUPERSEDED_LAST_STATEMENT, "attempt")?;
    let retry_due_at: Option<DateTime<Utc>> =
        decode_col(row, SUPERSEDED_LAST_STATEMENT, "retry_due_at")?;
    Ok(Some((attempt, retry_due_at)))
}

/// The worker of the wake-up of the step's workflow run, when that wake-up is
/// the one (`generation`) that began the attempt.
async fn wake_up_worker_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    owner: StepOwner,
    generation: i64,
    deadline: WorkDeadline,
) -> Result<Option<i32>, TaskReadError> {
    let rows = query_unnamed_in(
        tx,
        log,
        WAKE_UP_WORKER_STATEMENT,
        WAKE_UP_WORKER_SQL,
        &[ParameterType::Uuid],
        &[&owner.workflow_run_id],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let held: Option<i64> = decode_col(&row, WAKE_UP_WORKER_STATEMENT, "claim_generation")?;
    match held == Some(generation) {
        true => Ok(decode_col(&row, WAKE_UP_WORKER_STATEMENT, "worker_id")?),
        false => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A later attempt that just ended leaves the superseded attempt before it
    /// with the time of a retry, so only an attempt that runs proves that the
    /// run has no end.
    #[test]
    fn only_a_running_attempt_shows_that_the_run_has_no_end() {
        let at = DateTime::<Utc>::UNIX_EPOCH;
        let running = InlinePhase::Running {
            claimed_at: at,
            began_at: at,
            claim_generation: 1,
            worker_id: None,
        };
        let waits = InlinePhase::WaitingForRetry { due_at: at };
        let look = |phase| InlineLook::Attempt(InlineAttempt { attempt: 2, phase });
        assert!(look(running).shows_a_running_attempt());
        assert!(!look(waits).shows_a_running_attempt());
        let no_attempt = InlineLook::NoAttempt { attempt: 1 };
        assert!(!no_attempt.shows_a_running_attempt());
    }

    /// The step of a run with no end and no attempt gave its attempt back: the
    /// run waits, due as it was sent.
    #[test]
    fn a_run_with_no_end_and_no_attempt_gave_its_attempt_back() {
        let at = DateTime::<Utc>::UNIX_EPOCH;
        let given_back = InlineLook::NoAttempt { attempt: 1 }.attempt_of_run_with_no_end();
        assert_eq!(
            given_back,
            InlineAttempt {
                attempt: 1,
                phase: InlinePhase::GivenBack,
            }
        );
        let live = given_back.live_facts(at, None);
        assert_eq!((live.state, live.claims), (AttemptQueueState::Waiting, 0));
        assert!(given_back.claimed_entry().is_none());
    }
}
