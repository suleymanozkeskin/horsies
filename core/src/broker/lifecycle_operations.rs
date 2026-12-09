//! Task-run lifecycle operations against the 0.9.0 PostgreSQL schema.
//!
//! Provides:
//! - [`cancel_task_run`]: operator (`TaskRunCancel`) and run-triggered
//!   (`TaskRunCancelByRun`) cancellation across every queue state (`1..=7`);
//!   a step task run of a workflow run (origin 4) is refused with
//!   [`CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun`] and nothing locked:
//!   - states `1, 2, 4, 6, 7` end directly via `horsies_end_task_run`;
//!   - state `3` (`Begun`) transitions atomically to state `5` (`StopRequested`),
//!     recording `stop_cause` and `stop_requested_at`, and owes a cancel notice on
//!     [`CANCEL_CHANNEL`] (`horsies_task_cancel`) so the owning worker's
//!     `CancelRouter` stops the running child;
//!   - state `5` reports [`CancelTaskRunOutcome::AlreadyCancelling`];
//!   - ended runs report [`CancelTaskRunOutcome::AlreadyEnded`];
//!   - unknown runs report [`CancelTaskRunOutcome::TaskAbsent`].
//! - Re-exports of unified end-batch, claim release/renewal, and background
//!   maintenance passes (`run_lease_expiry_pass`, `run_deadline_pass`,
//!   `run_arrival_pass`, `run_grow_pass`).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{
    load_retention_classes_in, retention_leaf_name, ReleaseAttemptOutcome,
};
use crate::broker::core_rows::{
    checkout_batch, column, one_row, query_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::run_limits::acquire_limit_key_locks;
use crate::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
    TerminalizationError,
};
use crate::catalog::{AttemptEndedBy, RunEndKind};
use crate::core::lifecycle::AttemptQueueState;
use crate::core::task::info::TaskRunOrigin;
use crate::db::{
    CorePool, IsolationLevel, ParameterType, StatementFailure, Transaction, TypedStatement,
};
use crate::worker::cancel_router::CANCEL_CHANNEL;

pub use crate::broker::claims::{release_attempt, renew_attempt_leases};
pub use crate::broker::expiry_and_orphans::{
    run_arrival_pass, run_deadline_pass, run_grow_pass, run_lease_expiry_pass, ArrivalPassReport,
    DeadlinePassReport, GrowPassReport,
};
pub use crate::broker::terminalization::{
    end_task_run, end_task_run_batch, EndTaskRunBatchOutcome, EndTaskRunKind, EndTaskRunRetry,
};

static PEEK_CANCEL_LOCKS: TypedStatement = TypedStatement::new(
    "lifecycle_peek_cancel_locks",
    "SELECT origin, workflow_run_id, \
         CASE WHEN run_limit_id IS NOT NULL AND limit_key_digest IS NOT NULL \
              THEN horsies_run_limit_lock_key(run_limit_id, limit_key_digest) \
              ELSE NULL \
         END AS limit_lock_key \
     FROM horsies_attempt_queue \
     WHERE task_run_id = $1",
    &[ParameterType::Uuid],
);

static LOCK_ATTEMPT_FOR_CANCEL: TypedStatement = TypedStatement::new(
    "lifecycle_lock_attempt_for_cancel",
    "SELECT state, retention_class_id, worker_id, claim_generation, \
            stop_cause, stop_requested_at \
     FROM horsies_attempt_queue \
     WHERE task_run_id = $1 \
     FOR UPDATE",
    &[ParameterType::Uuid],
);

static REQUEST_STOP_RUNNING_ATTEMPT: TypedStatement = TypedStatement::new(
    "lifecycle_request_stop_running_attempt",
    "UPDATE horsies_attempt_queue \
     SET state = 5, \
         stop_cause = $2, \
         stop_requested_at = greatest(horsies_clock_timestamp(), begun_at) \
     WHERE task_run_id = $1 \
       AND state = 3 \
     RETURNING worker_id, claim_generation, stop_requested_at",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static OWE_CANCEL_NOTICE: TypedStatement = TypedStatement::new(
    "lifecycle_owe_cancel_notice",
    "SELECT horsies_owe_notice($1, $2)",
    &[ParameterType::Text, ParameterType::Text],
);

static CHECK_LEAF_EXISTS: TypedStatement = TypedStatement::new(
    "lifecycle_check_leaf_exists",
    "SELECT to_regclass($1) IS NOT NULL AS exists",
    &[ParameterType::Text],
);

static PROBE_ENDED_WITH_CLASS: TypedStatement = TypedStatement::new(
    "lifecycle_probe_ended_with_class",
    "SELECT outcome, ended_at \
     FROM horsies_task_run_ends \
     WHERE task_run_id = $1 \
       AND retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static PROBE_ENDED_ANY_CLASS: TypedStatement = TypedStatement::new(
    "lifecycle_probe_ended_any_class",
    "SELECT outcome, ended_at \
     FROM horsies_task_run_ends \
     WHERE task_run_id = $1 \
     LIMIT 1",
    &[ParameterType::Uuid],
);

/// Who requested cancellation of a task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelTaskRunCause {
    /// Administrative / operator cancellation (`ended_by = 3`, `TASK_CANCELLED`).
    Operator,
    /// Cancellation initiated by another task/workflow run (`ended_by = 7`, `CANCELLED_BY_RUN`).
    ByRun,
}

impl CancelTaskRunCause {
    pub const fn ended_by(self) -> AttemptEndedBy {
        match self {
            Self::Operator => AttemptEndedBy::TaskRunCancel,
            Self::ByRun => AttemptEndedBy::TaskRunCancelByRun,
        }
    }

    pub const fn error_code(self) -> &'static str {
        match self {
            Self::Operator => "TASK_CANCELLED",
            Self::ByRun => "CANCELLED_BY_RUN",
        }
    }
}

/// Outcome of [`cancel_task_run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelTaskRunOutcome {
    /// Non-running entry (`state IN (1, 2, 4, 6, 7)`) ended immediately as Cancelled.
    Cancelled {
        ended_at: DateTime<Utc>,
        prior_state: AttemptQueueState,
    },
    /// Running attempt (`state = 3`) moved to `StopRequested` (`state = 5`) and
    /// owed a cancel notice to the owning worker.
    CancelRequested {
        worker_id: i32,
        claim_generation: i64,
        stop_requested_at: DateTime<Utc>,
    },
    /// Attempt was already in `StopRequested` (`state = 5`).
    AlreadyCancelling {
        stop_requested_at: DateTime<Utc>,
        stop_cause: AttemptEndedBy,
    },
    /// Task run had already reached a terminal end in `horsies_task_run_ends`.
    AlreadyEnded {
        outcome: RunEndKind,
        ended_at: DateTime<Utc>,
    },
    /// No live entry or end record exists for this `task_run_id`.
    TaskAbsent,
    /// The task run is a step of a workflow run (origin 4): its commands go
    /// through its workflow run. Nothing was locked or written.
    TaskRunIsStepOfWorkflowRun { workflow_run_id: Uuid },
    /// Required `horsies_task_run_ends` leaf partition does not exist yet.
    MissingLeaf { leaf_name: String },
}

/// Errors executing [`cancel_task_run`].
#[derive(Debug, thiserror::Error)]
pub enum CancelTaskRunError {
    #[error(transparent)]
    Terminalization(#[from] TerminalizationError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<StatementFailure> for CancelTaskRunError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::Statement(failure))
    }
}

impl From<RowDecodeError> for CancelTaskRunError {
    fn from(error: RowDecodeError) -> Self {
        Self::Broker(BrokerError::RowDecode(error))
    }
}

/// Cancels a task run according to its live state in `horsies_attempt_queue`.
///
/// A step task run of a workflow run (origin 4) is refused before any lock: it
/// is cancelled through its workflow run. A hook task run (origins 5, 6) and a
/// task run that a durable function sent (origin 7) cancel as plain task runs.
/// A limited task run takes its limit key lock (`LOCK_NS_LIMIT_KEY`) before
/// the queue row lock `FOR UPDATE`.
pub async fn cancel_task_run(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: Option<i16>,
    cause: CancelTaskRunCause,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<CancelTaskRunOutcome, CancelTaskRunError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_ATTEMPT_FOR_CANCEL, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::Statement)?;

    let result = cancel_task_run_in_tx(
        &mut tx,
        log,
        task_run_id,
        retention_class_id,
        cause,
        deadline,
    )
    .await;

    let (outcome, emitted_notices) = match result {
        Ok(pair) => pair,
        Err(err) => {
            let _ = tx.rollback(deadline).await;
            return Err(err);
        }
    };

    tx.commit(deadline).await?;

    if emitted_notices {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    Ok(outcome)
}

async fn cancel_task_run_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_hint: Option<i16>,
    cause: CancelTaskRunCause,
    deadline: crate::db::WorkDeadline,
) -> Result<(CancelTaskRunOutcome, bool), CancelTaskRunError> {
    // Step 1: read the entry with no lock (its origin and its limit facts never
    // change). A step task run of a workflow run is refused before any lock;
    // a limited task run takes its limit key lock before the entry lock.
    let peek_stmt = PEEK_CANCEL_LOCKS.bind().value(&task_run_id).finish();
    let peek_rows = query_in(tx, log, &peek_stmt, deadline).await?;
    if let Some(row) = peek_rows.first() {
        let origin_code: i16 = column(row, &PEEK_CANCEL_LOCKS, "origin")?;
        let workflow_run_id: Option<Uuid> = column(row, &PEEK_CANCEL_LOCKS, "workflow_run_id")?;
        let origin = TaskRunOrigin::from_db_code(origin_code).unwrap_or_else(|| {
            panic!(
                "task run {task_run_id}: entry origin {origin_code} is no task run origin, \
                 outside the entry's CHECK"
            )
        });
        match origin {
            TaskRunOrigin::WorkflowStep => {
                let workflow_run_id = workflow_run_id.unwrap_or_else(|| {
                    panic!(
                        "task run {task_run_id}: a step entry has no workflow run, \
                         outside the entry's CHECK"
                    )
                });
                return Ok((
                    CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { workflow_run_id },
                    false,
                ));
            }
            TaskRunOrigin::Send
            | TaskRunOrigin::ScheduleFire
            | TaskRunOrigin::Rerun
            | TaskRunOrigin::StepHook
            | TaskRunOrigin::RunHook
            | TaskRunOrigin::SentByDurableFunction => {}
        }
        let limit_key: Option<i32> = column(row, &PEEK_CANCEL_LOCKS, "limit_lock_key")?;
        if let Some(k) = limit_key {
            acquire_limit_key_locks(tx, log, &[k], deadline).await?;
        }
    }

    // Step 2: Lock live attempt row FOR UPDATE.
    let lock_stmt = LOCK_ATTEMPT_FOR_CANCEL.bind().value(&task_run_id).finish();
    let locked_rows = query_in(tx, log, &lock_stmt, deadline).await?;

    if let Some(row) = locked_rows.first() {
        let state_code: i16 = column(row, &LOCK_ATTEMPT_FOR_CANCEL, "state")?;
        let row_rc: i16 = column(row, &LOCK_ATTEMPT_FOR_CANCEL, "retention_class_id")?;
        let prior_state = AttemptQueueState::from_db_code(state_code).ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "unknown horsies_attempt_queue.state {state_code} for task_run_id {task_run_id}"
            ))
        })?;

        match prior_state {
            AttemptQueueState::Begun => {
                let stop_cause_code = cause.ended_by().to_db_code();
                let upd_stmt = REQUEST_STOP_RUNNING_ATTEMPT
                    .bind()
                    .value(&task_run_id)
                    .value(&stop_cause_code)
                    .finish();
                let upd_rows = query_in(tx, log, &upd_stmt, deadline).await?;
                let upd = one_row(upd_rows, &REQUEST_STOP_RUNNING_ATTEMPT)?;
                let worker_id: i32 = column(&upd, &REQUEST_STOP_RUNNING_ATTEMPT, "worker_id")?;
                let claim_generation: i64 =
                    column(&upd, &REQUEST_STOP_RUNNING_ATTEMPT, "claim_generation")?;
                let stop_requested_at: DateTime<Utc> =
                    column(&upd, &REQUEST_STOP_RUNNING_ATTEMPT, "stop_requested_at")?;

                // Notify CancelRouter on horsies_task_cancel: "<task_run_id> <claim_generation> <stop_cause>".
                let payload = format!("{task_run_id} {claim_generation} {stop_cause_code}");
                let notice_stmt = OWE_CANCEL_NOTICE
                    .bind()
                    .value(&CANCEL_CHANNEL)
                    .value(&payload)
                    .finish();
                let _ = query_in(tx, log, &notice_stmt, deadline).await?;

                return Ok((
                    CancelTaskRunOutcome::CancelRequested {
                        worker_id,
                        claim_generation,
                        stop_requested_at,
                    },
                    true,
                ));
            }
            AttemptQueueState::StopRequested => {
                let stop_cause_code: Option<i16> =
                    column(row, &LOCK_ATTEMPT_FOR_CANCEL, "stop_cause")?;
                let stop_requested_at: Option<DateTime<Utc>> =
                    column(row, &LOCK_ATTEMPT_FOR_CANCEL, "stop_requested_at")?;
                let (Some(code), Some(at)) = (stop_cause_code, stop_requested_at) else {
                    return Err(BrokerError::HistoryReadContract(format!(
                        "state-5 entry {task_run_id} missing stop_cause or stop_requested_at"
                    ))
                    .into());
                };
                let stop_cause = AttemptEndedBy::from_db_code(code).ok_or_else(|| {
                    BrokerError::HistoryReadContract(format!(
                        "unknown stop_cause {code} for task_run_id {task_run_id}"
                    ))
                })?;
                return Ok((
                    CancelTaskRunOutcome::AlreadyCancelling {
                        stop_requested_at: at,
                        stop_cause,
                    },
                    false,
                ));
            }
            AttemptQueueState::Waiting
            | AttemptQueueState::Claimed
            | AttemptQueueState::Parked
            | AttemptQueueState::WaitsForLimitPlace
            | AttemptQueueState::ArrivesWhenDue => {
                let class_meta = load_retention_classes_in(tx, log, &[row_rc], deadline).await?;
                if let Some(&meta) = class_meta.get(&row_rc) {
                    let leaf_name =
                        retention_leaf_name("horsies_task_run_ends", task_run_id, row_rc, meta)?;
                    let exists_stmt = CHECK_LEAF_EXISTS.bind().value(&leaf_name).finish();
                    let exists_rows = query_in(tx, log, &exists_stmt, deadline).await?;
                    let exists_row = one_row(exists_rows, &CHECK_LEAF_EXISTS)?;
                    let exists: bool = column(&exists_row, &CHECK_LEAF_EXISTS, "exists")?;
                    if !exists {
                        return Ok((CancelTaskRunOutcome::MissingLeaf { leaf_name }, false));
                    }
                }

                let item = EndTaskRunItem::cancelled(
                    task_run_id,
                    row_rc,
                    cause.ended_by(),
                    cause.error_code(),
                );
                let mut batch = end_task_run_batch_in_tx(
                    tx,
                    log,
                    None,
                    std::slice::from_ref(&item),
                    EndBatchOptions::default(),
                    deadline,
                )
                .await?;
                let (_, item_out) = batch.results.pop().ok_or_else(|| {
                    BrokerError::HistoryReadContract(
                        "end_task_run_batch_in_tx returned empty outcome for cancel".to_owned(),
                    )
                })?;
                return match item_out {
                    EndTaskRunItemOutcome::Applied { ended_at, .. }
                    | EndTaskRunItemOutcome::AlreadyApplied { ended_at, .. } => Ok((
                        CancelTaskRunOutcome::Cancelled {
                            ended_at,
                            prior_state,
                        },
                        batch.emitted_notices,
                    )),
                    EndTaskRunItemOutcome::MissingLeaf { leaf_name } => {
                        Ok((CancelTaskRunOutcome::MissingLeaf { leaf_name }, false))
                    }
                    EndTaskRunItemOutcome::TaskAbsent => {
                        Ok((CancelTaskRunOutcome::TaskAbsent, false))
                    }
                    EndTaskRunItemOutcome::LostClaim { .. }
                    | EndTaskRunItemOutcome::SourceStateConflict { .. } => {
                        probe_ended_outcome(tx, log, task_run_id, Some(row_rc), deadline).await
                    }
                };
            }
        }
    }

    // Step 3: Not in horsies_attempt_queue -> probe horsies_task_run_ends.
    probe_ended_outcome(tx, log, task_run_id, retention_class_hint, deadline).await
}

async fn probe_ended_outcome(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_hint: Option<i16>,
    deadline: crate::db::WorkDeadline,
) -> Result<(CancelTaskRunOutcome, bool), CancelTaskRunError> {
    let rows = match retention_class_hint {
        Some(rc) => {
            let stmt = PROBE_ENDED_WITH_CLASS
                .bind()
                .value(&task_run_id)
                .value(&rc)
                .finish();
            query_in(tx, log, &stmt, deadline).await?
        }
        None => {
            let stmt = PROBE_ENDED_ANY_CLASS.bind().value(&task_run_id).finish();
            query_in(tx, log, &stmt, deadline).await?
        }
    };
    let probe_stmt = if retention_class_hint.is_some() {
        &PROBE_ENDED_WITH_CLASS
    } else {
        &PROBE_ENDED_ANY_CLASS
    };
    if let Some(row) = rows.first() {
        let outcome_code: i16 = column(row, probe_stmt, "outcome")?;
        let ended_at: DateTime<Utc> = column(row, probe_stmt, "ended_at")?;
        let outcome = RunEndKind::from_db_code(outcome_code).ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "unknown horsies_task_run_ends.outcome {outcome_code} for task_run_id {task_run_id}"
            ))
        })?;
        return Ok((
            CancelTaskRunOutcome::AlreadyEnded { outcome, ended_at },
            false,
        ));
    }

    Ok((CancelTaskRunOutcome::TaskAbsent, false))
}

/// Convenience helper for releasing a claimed attempt through [`release_attempt`].
pub async fn release_claimed(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    release_attempt(
        pool,
        log,
        task_run_id,
        worker_id,
        claim_generation,
        None,
        notice_pump,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::enqueue_task::{send_task, SendItemOutcome, SendMode};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::core::history::identity::uuid7::mint_task_id;
    use crate::core::lifecycle::AttemptFence;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    async fn seed_cancel_codes(fx: &TaskSendFixture) {
        for (id, code) in [(3001_i32, "TASK_CANCELLED"), (3002_i32, "CANCELLED_BY_RUN")] {
            sql::query(
                "INSERT INTO horsies_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(id)
            .bind(code)
            .execute(&fx.pool)
            .await
            .unwrap();
        }
    }

    async fn send_plain(fx: &TaskSendFixture, tag: &str) -> Uuid {
        let cfg = PrepareSendConfig::default();
        let item = TaskSendItem::new("plain_task", fx.period_14d_class, tag.as_bytes().to_vec());
        let prepared = prepare_task_send(&item, &cfg).unwrap();
        match send_task(
            &fx.core,
            StatementLog::Off,
            None,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancel_task_run_covers_waiting_claimed_running_cancelling_ended_and_absent() {
        let fx = TaskSendFixture::new().await;
        seed_cancel_codes(&fx).await;

        // 1. Absent task -> TaskAbsent.
        let absent_out = cancel_task_run(
            &fx.core,
            StatementLog::Off,
            mint_task_id().unwrap(),
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            None,
        )
        .await
        .unwrap();
        assert_eq!(absent_out, CancelTaskRunOutcome::TaskAbsent);

        // 2. Waiting (state = 1) -> Cancelled directly; second call -> AlreadyEnded(Cancelled).
        let waiting_id = send_plain(&fx, "cancel-waiting").await;
        let wait_out = cancel_task_run(
            &fx.core,
            StatementLog::Off,
            waiting_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            wait_out,
            CancelTaskRunOutcome::Cancelled {
                prior_state: AttemptQueueState::Waiting,
                ..
            }
        ));

        let wait_again = cancel_task_run(
            &fx.core,
            StatementLog::Off,
            waiting_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            wait_again,
            CancelTaskRunOutcome::AlreadyEnded {
                outcome: RunEndKind::Cancelled,
                ..
            }
        ));

        // 3. Claimed (state = 2) -> Cancelled directly (ByRun -> CANCELLED_BY_RUN).
        let claimed_id = send_plain(&fx, "cancel-claimed").await;
        sql::query(
            "UPDATE horsies_attempt_queue \
             SET state = 2, worker_id = $2, \
                 claim_generation = nextval('horsies_claim_generation'), \
                 claimed_at = horsies_now(), \
                 lease_until = horsies_now() + interval '30 seconds', claims = 1 \
             WHERE task_run_id = $1",
        )
        .bind(claimed_id)
        .bind(fx.ids.worker_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        let claimed_out = cancel_task_run(
            &fx.core,
            StatementLog::Off,
            claimed_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::ByRun,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            claimed_out,
            CancelTaskRunOutcome::Cancelled {
                prior_state: AttemptQueueState::Claimed,
                ..
            }
        ));

        let claimed_code: String = sql::query_scalar(
            "SELECT c.code FROM horsies_task_run_ends e \
             JOIN horsies_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
        )
        .bind(claimed_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(claimed_code, "CANCELLED_BY_RUN");

        // 4. Begun (state = 3) -> CancelRequested (state = 5 + notice owed);
        //    second cancel -> AlreadyCancelling; worker end overrides to Cancelled!
        let running_id = send_plain(&fx, "cancel-running").await;
        let gen: i64 = sql::query_scalar(
            "UPDATE horsies_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('horsies_claim_generation'), \
                 claimed_at = horsies_now(), begun_at = horsies_now(), \
                 lease_until = horsies_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
        )
        .bind(running_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let req_out = cancel_task_run(
            &fx.core,
            StatementLog::Off,
            running_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            req_out,
            CancelTaskRunOutcome::CancelRequested {
                worker_id,
                claim_generation,
                ..
            } if worker_id == fx.ids.worker_id && claim_generation == gen
        ));

        // Verify cancel notice was owed on horsies_task_cancel with exact payload!
        let expected_payload = format!(
            "{running_id} {gen} {}",
            AttemptEndedBy::TaskRunCancel.to_db_code()
        );
        let notice_count: i64 = sql::query_scalar(
            "SELECT count(*) FROM horsies_notice_outbox \
             WHERE channel = $1 AND payload = $2",
        )
        .bind(CANCEL_CHANNEL)
        .bind(&expected_payload)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(notice_count, 1);

        // Repeat cancel while state = 5 -> AlreadyCancelling.
        let again_out = cancel_task_run(
            &fx.core,
            StatementLog::Off,
            running_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            again_out,
            CancelTaskRunOutcome::AlreadyCancelling {
                stop_cause: AttemptEndedBy::TaskRunCancel,
                ..
            }
        ));

        // Worker submits Completed, state-5 override records Cancelled!
        let fence = AttemptFence::new(running_id, gen, fx.ids.worker_id, 1).unwrap();
        let end_item = EndTaskRunItem::worker_completed(
            fence,
            fx.period_14d_class,
            Some(b"should-be-dropped".to_vec()),
        );
        let end_out = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &end_item,
            EndBatchOptions::default(),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(end_out, EndTaskRunItemOutcome::Applied { .. }));

        let after_end = cancel_task_run(
            &fx.core,
            StatementLog::Off,
            running_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::Operator,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            after_end,
            CancelTaskRunOutcome::AlreadyEnded {
                outcome: RunEndKind::Cancelled,
                ..
            }
        ));
    }
}
