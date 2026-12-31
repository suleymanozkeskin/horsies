//! Queue claim-gate pause and resume operations (`perennial_queue_pauses`).
//!
//! Each queue pause (operator command kind `17`) and queue resume (operator
//! command kind `18`) executes in a single synchronous `READ COMMITTED`
//! transaction:
//! 1. Lock the target `perennial_queues` row `FOR UPDATE` (serializing concurrent
//!    pause/resume commands on the same queue and guaranteeing the repeat probe
//!    observes any command that committed while waiting).
//! 2. Probe `perennial_operator_commands` and `perennial_sweep_marks (record_kind = 2)`
//!    by `command_id` (returning `AlreadyApplied` after
//!    `perennial_commit_waits_for_replication()`, `CommandIdReused` on kind/subject
//!    mismatch, or `RequestRecordLostToRetention` if the command timestamp minus
//!    `MAX_CLIENT_CLOCK_SKEW_SECS` is below `deleted_below`).
//! 3. Apply the compare-and-swap on `perennial_queue_pauses` (`INSERT ... ON
//!    CONFLICT DO NOTHING` for pause; `DELETE ... RETURNING` for resume). A
//!    no-op returns `AlreadyInTargetState` and writes NO `perennial_operator_commands`
//!    row.
//! 4. On state change, insert the `perennial_operator_commands` row (`answer = 1`),
//!    emit owed notices via `perennial_owe_notice` (on resume, waking every
//!    `perennial_route_<route_id>` of the queue; on pause, emitting a queue-pause
//!    notice), commit synchronously, and poke [`NoticePump`] when supplied.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, column, count_column, execute_in, first_row, one_row, query_in, read_on,
    required_column, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::history::identity::uuid7::is_client_uuid7;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::{
    MAX_CLIENT_CLOCK_SKEW_SECS, OPERATOR_REASON_MAXIMUM, QUEUE_NAME_MAX_BYTES,
};

/// Operator command kind (`perennial_operator_commands.kind`) for pausing a queue.
pub const OPERATOR_COMMAND_QUEUE_PAUSE: i16 = 17;

/// Operator command kind (`perennial_operator_commands.kind`) for resuming a queue.
pub const OPERATOR_COMMAND_QUEUE_RESUME: i16 = 18;

/// Operator command answer (`perennial_operator_commands.answer`) for applied pause/resume.
pub const OPERATOR_COMMAND_ANSWER_APPLIED: i16 = 1;

/// Owed-notice channel emitted when a queue enters paused state.
pub const QUEUE_PAUSE_NOTICE_CHANNEL: &str = "perennial_queue_pause";

static LOCK_QUEUE_BY_NAME: TypedStatement = TypedStatement::new(
    "queue_pause_lock_queue_by_name",
    "SELECT queue_id \
     FROM perennial.perennial_queues \
     WHERE name = $1 \
     FOR UPDATE",
    &[ParameterType::Text],
);

static PROBE_QUEUE_OPERATOR_COMMAND: TypedStatement = TypedStatement::new(
    "queue_pause_probe_operator_command",
    "SELECT \
         c.command_id, \
         c.kind, \
         c.subject_number, \
         c.applied_at, \
         CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
              THEN m.deleted_below \
              ELSE NULL \
         END AS deleted_below, \
         coalesce( \
             perennial.perennial_uuid_time($1) - ($2::bigint::float8 * interval '1 second') < m.deleted_below, \
             false \
         ) AS lost_to_retention \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN perennial.perennial_operator_commands c ON c.command_id = $1 \
     LEFT JOIN perennial.perennial_sweep_marks m ON m.record_kind = 2",
    &[ParameterType::Uuid, ParameterType::Int8],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "queue_pause_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

static INSERT_QUEUE_PAUSE: TypedStatement = TypedStatement::new(
    "queue_pause_insert",
    "INSERT INTO perennial.perennial_queue_pauses (command_id, paused_at, queue_id) \
     VALUES ($1, perennial.perennial_now(), $2) \
     ON CONFLICT (queue_id) DO NOTHING \
     RETURNING paused_at",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static READ_EXISTING_PAUSE_TIME: TypedStatement = TypedStatement::new(
    "queue_pause_read_existing_paused_at",
    "SELECT paused_at \
     FROM perennial.perennial_queue_pauses \
     WHERE queue_id = $1",
    &[ParameterType::Int2],
);

static DELETE_QUEUE_PAUSE: TypedStatement = TypedStatement::new(
    "queue_pause_delete",
    "DELETE FROM perennial.perennial_queue_pauses \
     WHERE queue_id = $1 \
     RETURNING perennial.perennial_now() AS resumed_at",
    &[ParameterType::Int2],
);

static INSERT_QUEUE_OPERATOR_COMMAND: TypedStatement = TypedStatement::new(
    "queue_pause_insert_operator_command",
    "INSERT INTO perennial.perennial_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, subject_number, \
         issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) \
     VALUES ( \
         $1, NULL, NULL, $2, $3, \
         NULL, $4, 1::smallint, NULL, $5 \
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Text,
    ],
);

static OWE_QUEUE_PAUSE_NOTICE: TypedStatement = TypedStatement::new(
    "queue_pause_owe_pause_notice",
    "SELECT perennial.perennial_owe_notice($1, $2)",
    &[ParameterType::Text, ParameterType::Text],
);

static OWE_QUEUE_RESUME_ROUTE_NOTICES: TypedStatement = TypedStatement::new(
    "queue_pause_owe_resume_route_notices",
    "SELECT perennial.perennial_owe_notice('perennial_route_' || r.route_id::text, 'queue_resumed') \
     FROM perennial.perennial_claim_routes r \
     WHERE r.queue_id = $1 \
     ORDER BY r.route_id",
    &[ParameterType::Int2],
);

static READ_QUEUE_PAUSE_STATE: TypedStatement = TypedStatement::new(
    "queue_pause_read_state",
    "SELECT \
         q.queue_id, \
         qp.paused_at, \
         qp.command_id \
     FROM perennial.perennial_queues q \
     LEFT JOIN perennial.perennial_queue_pauses qp ON qp.queue_id = q.queue_id \
     WHERE q.name = $1",
    &[ParameterType::Text],
);

static LIST_PAUSED_QUEUES: TypedStatement = TypedStatement::new(
    "queue_pause_list_paused",
    "SELECT \
         q.queue_id, \
         q.name AS queue_name, \
         qp.paused_at, \
         qp.command_id \
     FROM perennial.perennial_queue_pauses qp \
     JOIN perennial.perennial_queues q ON q.queue_id = qp.queue_id \
     ORDER BY q.name",
    &[],
);

/// Request to pause claiming on a registered queue (operator command kind `17`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuePauseRequest {
    pub queue_name: String,
    pub command_id: Uuid,
    pub operator_reason: String,
}

/// Request to resume claiming on a paused queue (operator command kind `18`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueResumeRequest {
    pub queue_name: String,
    pub command_id: Uuid,
    pub operator_reason: String,
}

/// Compare-and-swap outcome of [`pause_queue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuePauseOutcome {
    /// The queue transitioned from active to paused in this transaction.
    Applied {
        queue_id: i16,
        paused_at: DateTime<Utc>,
    },
    /// This `command_id` had already applied the pause earlier.
    AlreadyApplied {
        queue_id: i16,
        applied_at: DateTime<Utc>,
    },
    /// Another command already paused the queue; no operator command row was written.
    AlreadyInTargetState {
        queue_id: i16,
        paused_at: DateTime<Utc>,
    },
}

/// Compare-and-swap outcome of [`resume_queue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueResumeOutcome {
    /// The queue transitioned from paused to active in this transaction.
    Applied {
        queue_id: i16,
        resumed_at: DateTime<Utc>,
    },
    /// This `command_id` had already applied the resume earlier.
    AlreadyApplied {
        queue_id: i16,
        applied_at: DateTime<Utc>,
    },
    /// The queue was not paused; no operator command row was written.
    AlreadyInTargetState { queue_id: i16 },
}

/// Current claim-gate state of a registered queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuePauseState {
    Active {
        queue_id: i16,
    },
    Paused {
        queue_id: i16,
        paused_at: DateTime<Utc>,
        command_id: Uuid,
    },
}

/// Summary row for a paused queue returned by [`list_paused_queues`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PausedQueueInfo {
    pub queue_id: i16,
    pub queue_name: String,
    pub paused_at: DateTime<Utc>,
    pub command_id: Uuid,
}

/// Failure or refusal returned by queue pause/resume operations.
#[derive(Debug, thiserror::Error)]
pub enum QueuePauseError {
    #[error("queue name {queue_name:?} must be 1..={QUEUE_NAME_MAX_BYTES} UTF-8 bytes")]
    InvalidQueueName { queue_name: String },

    #[error(
        "operator reason must be 1..={OPERATOR_REASON_MAXIMUM} UTF-8 bytes, got {actual_bytes}"
    )]
    InvalidOperatorReason { actual_bytes: usize },

    #[error("command_id {command_id} must be a valid client UUIDv7")]
    InvalidCommandId { command_id: Uuid },

    #[error("queue {queue_name:?} is not registered")]
    QueueNotRegistered { queue_name: String },

    #[error(
        "operator command_id {command_id} already recorded for kind {stored_kind} subject {stored_subject:?}"
    )]
    CommandIdReused {
        command_id: Uuid,
        stored_kind: i16,
        stored_subject: Option<i32>,
    },

    #[error(
        "operator command record for {command_id} was swept before {deleted_below} (request record lost to retention)"
    )]
    RequestRecordLostToRetention {
        command_id: Uuid,
        deleted_below: DateTime<Utc>,
    },

    #[error("transaction commit outcome unknown after `{statement}`: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        #[source]
        source: StatementFailure,
    },

    #[error(transparent)]
    Broker(#[from] BrokerError),
}

fn validate_queue_name(queue_name: &str) -> Result<(), QueuePauseError> {
    if queue_name.is_empty() || queue_name.len() > QUEUE_NAME_MAX_BYTES {
        return Err(QueuePauseError::InvalidQueueName {
            queue_name: queue_name.to_owned(),
        });
    }
    Ok(())
}

fn validate_command_inputs(
    queue_name: &str,
    command_id: Uuid,
    operator_reason: &str,
) -> Result<(), QueuePauseError> {
    validate_queue_name(queue_name)?;
    if operator_reason.is_empty() || operator_reason.len() > OPERATOR_REASON_MAXIMUM {
        return Err(QueuePauseError::InvalidOperatorReason {
            actual_bytes: operator_reason.len(),
        });
    }
    if !is_client_uuid7(command_id) {
        return Err(QueuePauseError::InvalidCommandId { command_id });
    }
    Ok(())
}

enum RepeatProbeResult {
    NotRecorded,
    AlreadyApplied { applied_at: DateTime<Utc> },
}

async fn probe_command_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command_id: Uuid,
    expected_kind: i16,
    queue_id: i16,
    deadline: WorkDeadline,
) -> Result<RepeatProbeResult, QueuePauseError> {
    let probe_stmt = PROBE_QUEUE_OPERATOR_COMMAND
        .bind()
        .value(&command_id)
        .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
        .finish();
    let probe_rows = query_in(tx, log, &probe_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let probe_row =
        one_row(probe_rows, &PROBE_QUEUE_OPERATOR_COMMAND).map_err(BrokerError::from)?;

    let found_command_id: Option<Uuid> =
        column(&probe_row, &PROBE_QUEUE_OPERATOR_COMMAND, "command_id")
            .map_err(BrokerError::from)?;
    if found_command_id.is_some() {
        let stored_kind: i16 =
            column(&probe_row, &PROBE_QUEUE_OPERATOR_COMMAND, "kind").map_err(BrokerError::from)?;
        let stored_subject: Option<i32> =
            column(&probe_row, &PROBE_QUEUE_OPERATOR_COMMAND, "subject_number")
                .map_err(BrokerError::from)?;
        let expected_subject = i32::from(queue_id);
        if stored_kind != expected_kind || stored_subject != Some(expected_subject) {
            return Err(QueuePauseError::CommandIdReused {
                command_id,
                stored_kind,
                stored_subject,
            });
        }
        let applied_at: DateTime<Utc> =
            column(&probe_row, &PROBE_QUEUE_OPERATOR_COMMAND, "applied_at")
                .map_err(BrokerError::from)?;
        return Ok(RepeatProbeResult::AlreadyApplied { applied_at });
    }

    let lost_to_retention: bool = column(
        &probe_row,
        &PROBE_QUEUE_OPERATOR_COMMAND,
        "lost_to_retention",
    )
    .map_err(BrokerError::from)?;
    if lost_to_retention {
        let deleted_below: Option<DateTime<Utc>> =
            column(&probe_row, &PROBE_QUEUE_OPERATOR_COMMAND, "deleted_below")
                .map_err(BrokerError::from)?;
        return Err(QueuePauseError::RequestRecordLostToRetention {
            command_id,
            deleted_below: required_column(
                PROBE_QUEUE_OPERATOR_COMMAND.name(),
                "deleted_below",
                deleted_below,
            )
            .map_err(BrokerError::RowDecode)?,
        });
    }

    Ok(RepeatProbeResult::NotRecorded)
}

async fn commit_or_outcome_unknown(
    tx: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), QueuePauseError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(QueuePauseError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(QueuePauseError::Broker(failure.into())),
        },
    }
}

/// Pauses claiming on a registered queue (operator command kind `17`).
///
/// Claim statements started after commit observe the pause row in
/// `perennial_queue_pauses` and claim nothing from that queue. Waiting entries
/// keep their order and due times; claimed/begun attempts finish normally.
pub async fn pause_queue(
    pool: &CorePool,
    log: StatementLog,
    request: &QueuePauseRequest,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<QueuePauseOutcome, QueuePauseError> {
    validate_command_inputs(
        &request.queue_name,
        request.command_id,
        &request.operator_reason,
    )?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_QUEUE_BY_NAME, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let lock_stmt = LOCK_QUEUE_BY_NAME
        .bind()
        .value(&request.queue_name)
        .finish();
    let queue_rows = query_in(&mut tx, log, &lock_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(queue_row) = first_row(queue_rows) else {
        roll_back(tx, deadline).await?;
        return Err(QueuePauseError::QueueNotRegistered {
            queue_name: request.queue_name.clone(),
        });
    };
    let queue_id: i16 =
        column(&queue_row, &LOCK_QUEUE_BY_NAME, "queue_id").map_err(BrokerError::from)?;

    match probe_command_in_tx(
        &mut tx,
        log,
        request.command_id,
        OPERATOR_COMMAND_QUEUE_PAUSE,
        queue_id,
        deadline,
    )
    .await
    {
        Ok(RepeatProbeResult::AlreadyApplied { applied_at }) => {
            let _ = query_in(
                &mut tx,
                log,
                &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
            commit_or_outcome_unknown(tx, deadline).await?;
            return Ok(QueuePauseOutcome::AlreadyApplied {
                queue_id,
                applied_at,
            });
        }
        Ok(RepeatProbeResult::NotRecorded) => {}
        Err(err) => {
            roll_back(tx, deadline).await?;
            return Err(err);
        }
    }

    let ins_pause = INSERT_QUEUE_PAUSE
        .bind()
        .value(&request.command_id)
        .value(&queue_id)
        .finish();
    let inserted_rows = query_in(&mut tx, log, &ins_pause, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(inserted_row) = first_row(inserted_rows) else {
        let existing_stmt = READ_EXISTING_PAUSE_TIME.bind().value(&queue_id).finish();
        let existing_rows = query_in(&mut tx, log, &existing_stmt, deadline)
            .await
            .map_err(BrokerError::from)?;
        let existing_row =
            one_row(existing_rows, &READ_EXISTING_PAUSE_TIME).map_err(BrokerError::from)?;
        let paused_at: DateTime<Utc> =
            column(&existing_row, &READ_EXISTING_PAUSE_TIME, "paused_at")
                .map_err(BrokerError::from)?;
        let _ = query_in(
            &mut tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        commit_or_outcome_unknown(tx, deadline).await?;
        return Ok(QueuePauseOutcome::AlreadyInTargetState {
            queue_id,
            paused_at,
        });
    };

    let paused_at: DateTime<Utc> =
        column(&inserted_row, &INSERT_QUEUE_PAUSE, "paused_at").map_err(BrokerError::from)?;
    let subject_number = i32::from(queue_id);
    let ins_cmd = INSERT_QUEUE_OPERATOR_COMMAND
        .bind()
        .value(&request.command_id)
        .value(&paused_at)
        .value(&subject_number)
        .value(&OPERATOR_COMMAND_QUEUE_PAUSE)
        .value(&request.operator_reason)
        .finish();
    let _ = execute_in(&mut tx, log, &ins_cmd, deadline)
        .await
        .map_err(BrokerError::from)?;

    let payload = format!("{queue_id}:paused");
    let notice_stmt = OWE_QUEUE_PAUSE_NOTICE
        .bind()
        .value(&QUEUE_PAUSE_NOTICE_CHANNEL)
        .value(&payload)
        .finish();
    let _ = query_in(&mut tx, log, &notice_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;

    commit_or_outcome_unknown(tx, deadline).await?;
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(QueuePauseOutcome::Applied {
        queue_id,
        paused_at,
    })
}

/// Resumes claiming on a paused queue (operator command kind `18`).
///
/// Deletes the queue's row in `perennial_queue_pauses`, records the operator
/// command, and emits owed route notices (`perennial_route_<route_id>`) for
/// every registered claim route of the queue so idle workers claim waiting work.
pub async fn resume_queue(
    pool: &CorePool,
    log: StatementLog,
    request: &QueueResumeRequest,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<QueueResumeOutcome, QueuePauseError> {
    validate_command_inputs(
        &request.queue_name,
        request.command_id,
        &request.operator_reason,
    )?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_QUEUE_BY_NAME, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let lock_stmt = LOCK_QUEUE_BY_NAME
        .bind()
        .value(&request.queue_name)
        .finish();
    let queue_rows = query_in(&mut tx, log, &lock_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(queue_row) = first_row(queue_rows) else {
        roll_back(tx, deadline).await?;
        return Err(QueuePauseError::QueueNotRegistered {
            queue_name: request.queue_name.clone(),
        });
    };
    let queue_id: i16 =
        column(&queue_row, &LOCK_QUEUE_BY_NAME, "queue_id").map_err(BrokerError::from)?;

    match probe_command_in_tx(
        &mut tx,
        log,
        request.command_id,
        OPERATOR_COMMAND_QUEUE_RESUME,
        queue_id,
        deadline,
    )
    .await
    {
        Ok(RepeatProbeResult::AlreadyApplied { applied_at }) => {
            let _ = query_in(
                &mut tx,
                log,
                &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
            commit_or_outcome_unknown(tx, deadline).await?;
            return Ok(QueueResumeOutcome::AlreadyApplied {
                queue_id,
                applied_at,
            });
        }
        Ok(RepeatProbeResult::NotRecorded) => {}
        Err(err) => {
            roll_back(tx, deadline).await?;
            return Err(err);
        }
    }

    let del_pause = DELETE_QUEUE_PAUSE.bind().value(&queue_id).finish();
    let deleted_rows = query_in(&mut tx, log, &del_pause, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(deleted_row) = first_row(deleted_rows) else {
        let _ = query_in(
            &mut tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        commit_or_outcome_unknown(tx, deadline).await?;
        return Ok(QueueResumeOutcome::AlreadyInTargetState { queue_id });
    };

    let resumed_at: DateTime<Utc> =
        column(&deleted_row, &DELETE_QUEUE_PAUSE, "resumed_at").map_err(BrokerError::from)?;
    let subject_number = i32::from(queue_id);
    let ins_cmd = INSERT_QUEUE_OPERATOR_COMMAND
        .bind()
        .value(&request.command_id)
        .value(&resumed_at)
        .value(&subject_number)
        .value(&OPERATOR_COMMAND_QUEUE_RESUME)
        .value(&request.operator_reason)
        .finish();
    let _ = execute_in(&mut tx, log, &ins_cmd, deadline)
        .await
        .map_err(BrokerError::from)?;

    let wake_routes = OWE_QUEUE_RESUME_ROUTE_NOTICES
        .bind()
        .value(&queue_id)
        .finish();
    let _ = query_in(&mut tx, log, &wake_routes, deadline)
        .await
        .map_err(BrokerError::from)?;

    let payload = format!("{queue_id}:resumed");
    let pause_notice = OWE_QUEUE_PAUSE_NOTICE
        .bind()
        .value(&QUEUE_PAUSE_NOTICE_CHANNEL)
        .value(&payload)
        .finish();
    let _ = query_in(&mut tx, log, &pause_notice, deadline)
        .await
        .map_err(BrokerError::from)?;

    commit_or_outcome_unknown(tx, deadline).await?;
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(QueueResumeOutcome::Applied {
        queue_id,
        resumed_at,
    })
}

/// Reads the current pause state of a registered queue.
pub async fn read_queue_pause_state(
    pool: &CorePool,
    log: StatementLog,
    queue_name: &str,
) -> Result<QueuePauseState, QueuePauseError> {
    validate_queue_name(queue_name)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_QUEUE_PAUSE_STATE, deadline).await?;
    let stmt = READ_QUEUE_PAUSE_STATE.bind().value(&queue_name).finish();
    let rows = read_on(&mut conn, log, &stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(QueuePauseError::QueueNotRegistered {
            queue_name: queue_name.to_owned(),
        });
    };
    let queue_id: i16 =
        column(&row, &READ_QUEUE_PAUSE_STATE, "queue_id").map_err(BrokerError::from)?;
    let paused_at: Option<DateTime<Utc>> =
        column(&row, &READ_QUEUE_PAUSE_STATE, "paused_at").map_err(BrokerError::from)?;
    let command_id: Option<Uuid> =
        column(&row, &READ_QUEUE_PAUSE_STATE, "command_id").map_err(BrokerError::from)?;
    pause_state_of(queue_id, paused_at, command_id)
        .map_err(|shape| QueuePauseError::from(BrokerError::from(shape)))
}

/// The pause state of queue `queue_id` from the columns of its pause row,
/// which the read joins (`LEFT JOIN`): both absent with no row, both present
/// with one (both are NOT NULL in `perennial_queue_pauses`). Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming the queue for one column without
/// the other: a row that the table cannot hold, never an active queue.
fn pause_state_of(
    queue_id: i16,
    paused_at: Option<DateTime<Utc>>,
    command_id: Option<Uuid>,
) -> Result<QueuePauseState, RowDecodeError> {
    match (paused_at, command_id) {
        (Some(paused_at), Some(command_id)) => Ok(QueuePauseState::Paused {
            queue_id,
            paused_at,
            command_id,
        }),
        (None, None) => Ok(QueuePauseState::Active { queue_id }),
        (Some(_), None) | (None, Some(_)) => Err(RowDecodeError::Shape {
            statement: READ_QUEUE_PAUSE_STATE.name(),
            reason: format!(
                "the pause of queue {queue_id} has only one of paused_at and command_id, which \
                 perennial_queue_pauses holds together"
            ),
        }),
    }
}

static COUNT_QUEUE_ENTRIES: TypedStatement = TypedStatement::new(
    "queue_pauses_count_entries",
    "SELECT count(*) FILTER (WHERE q.state = 1) AS waiting, \
            count(*) FILTER (WHERE q.state IN (2, 3, 5)) AS claimed \
     FROM perennial.perennial_attempt_queue q \
     JOIN perennial.perennial_claim_routes r ON r.route_id = q.route_id \
     WHERE r.queue_id = $1",
    &[ParameterType::Int2],
);

/// How many attempts a queue holds: those that wait for a claim and those
/// that a worker holds (claimed, begun or asked to stop).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueEntryCounts {
    pub waiting: u64,
    pub claimed: u64,
}

/// Counts the entries of the queue `queue_id`: one read of the entries of its
/// routes. Writes nothing. The count is as old as its statement, and not
/// atomic with [`read_queue_pause_state`].
///
/// Errors: [`QueuePauseError::Broker`] for a failed statement or a row that
/// does not decode.
pub async fn read_queue_entry_counts(
    pool: &CorePool,
    log: StatementLog,
    queue_id: i16,
) -> Result<QueueEntryCounts, QueuePauseError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &COUNT_QUEUE_ENTRIES, deadline).await?;
    let stmt = COUNT_QUEUE_ENTRIES.bind().value(&queue_id).finish();
    let rows = read_on(&mut conn, log, &stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = one_row(rows, &COUNT_QUEUE_ENTRIES).map_err(BrokerError::from)?;
    let waiting: i64 = column(&row, &COUNT_QUEUE_ENTRIES, "waiting").map_err(BrokerError::from)?;
    let claimed: i64 = column(&row, &COUNT_QUEUE_ENTRIES, "claimed").map_err(BrokerError::from)?;
    Ok(QueueEntryCounts {
        waiting: count_column(COUNT_QUEUE_ENTRIES.name(), "waiting", waiting)
            .map_err(BrokerError::from)?,
        claimed: count_column(COUNT_QUEUE_ENTRIES.name(), "claimed", claimed)
            .map_err(BrokerError::from)?,
    })
}

/// Lists all currently paused queues ordered by queue name.
pub async fn list_paused_queues(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<PausedQueueInfo>, QueuePauseError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_PAUSED_QUEUES, deadline).await?;
    let rows = read_on(
        &mut conn,
        log,
        &LIST_PAUSED_QUEUES.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(PausedQueueInfo {
            queue_id: column(row, &LIST_PAUSED_QUEUES, "queue_id").map_err(BrokerError::from)?,
            queue_name: column(row, &LIST_PAUSED_QUEUES, "queue_name")
                .map_err(BrokerError::from)?,
            paused_at: column(row, &LIST_PAUSED_QUEUES, "paused_at").map_err(BrokerError::from)?,
            command_id: column(row, &LIST_PAUSED_QUEUES, "command_id")
                .map_err(BrokerError::from)?,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The joined pause row gives a paused queue with both columns, an
    /// active queue with neither; one column without the other is a row of
    /// the wrong shape, never an active queue.
    #[test]
    fn a_pause_row_with_one_of_its_two_columns_is_a_shape_error_not_an_active_queue() {
        let at = Utc::now();
        let command = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0007);
        assert_eq!(
            pause_state_of(3, None, None).ok(),
            Some(QueuePauseState::Active { queue_id: 3 })
        );
        assert_eq!(
            pause_state_of(3, Some(at), Some(command)).ok(),
            Some(QueuePauseState::Paused {
                queue_id: 3,
                paused_at: at,
                command_id: command,
            })
        );
        for (paused_at, command_id) in [(Some(at), None), (None, Some(command))] {
            let refused = pause_state_of(3, paused_at, command_id);
            let Err(RowDecodeError::Shape { statement, reason }) = &refused else {
                panic!("a half pause row is refused, got {refused:?}");
            };
            assert_eq!(*statement, READ_QUEUE_PAUSE_STATE.name());
            assert!(reason.contains("queue 3"), "{reason}");
        }
    }
    use crate::broker::pools::session_core_pool_for_test_url;
    use crate::broker::registries::{
        register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
        TEST_SETTLE_SPAN,
    };
    use crate::history::identity::uuid7::mint_task_id;
    use crate::test_support::sql::TestPool;
    use chrono::Duration as ChronoDuration;
    use perennial_core_model::core::declarations::{
        ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
        RetentionKind, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement,
    };
    use perennial_core_model::core::task::execution::ExecutionMode;
    use perennial_core_model::core::value_codec::digest_plain_bytes;

    struct PauseTestDb {
        _test_pool: TestPool,
        pool: CorePool,
        client: tokio_postgres::Client,
        alpha_id: i16,
        beta_id: i16,
        alpha_route_id: i32,
    }

    async fn setup_queues() -> PauseTestDb {
        let test_pool = crate::test_support::migrated_pool().await;
        let pool = session_core_pool_for_test_url(test_pool.url(), 4);
        let mut client = crate::test_support::connect(test_pool.url()).await;
        let options_bytes = b"{}".to_vec();
        let options_digest = digest_plain_bytes(b"perennial.task_options", &[&options_bytes]);
        let reg = register_worker(
            &mut client,
            &RegistrationRequest {
                worker: WorkerIdentity {
                    pid: 4242,
                    hostname: "pause-test-host".to_owned(),
                    process_name: "pause-test".to_owned(),
                    capabilities: Vec::new(),
                    death_span: TEST_DEATH_SPAN,
                    settle_span: TEST_SETTLE_SPAN,
                    claim_lease: TEST_CLAIM_LEASE,
                    configuration: crate::broker::registries::StartedConfiguration::NoProfile,
                },
                prefetch_buffer: 0,
                retention_classes: vec![RetentionClassDeclaration {
                    family: RetentionFamily::Task,
                    kind: RetentionKind::Period { days: 7 },
                }],
                error_codes: Vec::new(),
                queues: vec![
                    QueueDeclaration {
                        name: "alpha".to_owned(),
                        priority: 10,
                        permit_limit: None,
                        stripe_count: None,
                    },
                    QueueDeclaration {
                        name: "beta".to_owned(),
                        priority: 20,
                        permit_limit: None,
                        stripe_count: None,
                    },
                ],
                run_limits: Vec::new(),
                tasks: vec![TaskDeclaration {
                    name: "jobs.alpha".to_owned(),
                    placement: TaskPlacement::Queued {
                        queue_name: "alpha".to_owned(),
                        execution_mode: ExecutionMode::Isolated,
                        run_limit: None,
                        retention: Some(RetentionKind::Period { days: 7 }),
                    },
                    options: TaskOptionsSpec::new(options_digest, options_bytes),
                    published_value_names: Vec::new(),
                }],
                workflows: Vec::new(),
                workflow_versions: Vec::new(),
                code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
                cluster_settings: ClusterSettingsDeclaration {
                    stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(8 * 1024 * 1024),
                    cluster_cap: None,
                    worker_snapshot_days: 7,
                    incident_record_days: 30,
                    request_record_days: 1,
                    batches_at_once: 4,
                    lock_entries_for_other_apps:
                        perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
                    suspected_tasks:
                        perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
                },
            },
        )
        .await
        .expect("register test worker and queues");

        let alpha_id = reg.queues["alpha"];
        let beta_id = reg.queues["beta"];
        let alpha_route_id: i32 = client
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
                &[&alpha_id],
            )
            .await
            .expect("alpha isolated route exists")
            .get(0);
        PauseTestDb {
            _test_pool: test_pool,
            pool,
            client,
            alpha_id,
            beta_id,
            alpha_route_id,
        }
    }

    #[tokio::test]
    async fn pause_and_resume_are_idempotent_record_commands_and_emit_notices() {
        let db = setup_queues().await;
        let pool = &db.pool;
        let alpha_id = db.alpha_id;
        let alpha_route_id = db.alpha_route_id;

        assert_eq!(
            read_queue_pause_state(pool, StatementLog::Off, "alpha")
                .await
                .unwrap(),
            QueuePauseState::Active { queue_id: alpha_id }
        );
        assert!(list_paused_queues(pool, StatementLog::Off)
            .await
            .unwrap()
            .is_empty());

        // 1. Pause alpha (kind 17).
        let pause_cmd = mint_task_id().unwrap();
        let pause_req = QueuePauseRequest {
            queue_name: "alpha".to_owned(),
            command_id: pause_cmd,
            operator_reason: "maintenance window".to_owned(),
        };
        let paused = pause_queue(pool, StatementLog::Off, &pause_req, None)
            .await
            .expect("pause succeeds");
        let paused_at = match paused {
            QueuePauseOutcome::Applied {
                queue_id,
                paused_at,
            } => {
                assert_eq!(queue_id, alpha_id);
                paused_at
            }
            other => panic!("expected Applied, got {other:?}"),
        };

        assert_eq!(
            read_queue_pause_state(pool, StatementLog::Off, "alpha")
                .await
                .unwrap(),
            QueuePauseState::Paused {
                queue_id: alpha_id,
                paused_at,
                command_id: pause_cmd,
            }
        );

        // Repeat with the exact same command_id -> AlreadyApplied.
        let repeat_pause = pause_queue(pool, StatementLog::Off, &pause_req, None)
            .await
            .expect("repeat pause succeeds");
        assert_eq!(
            repeat_pause,
            QueuePauseOutcome::AlreadyApplied {
                queue_id: alpha_id,
                applied_at: paused_at,
            }
        );

        // Second pause with a new command_id -> AlreadyInTargetState and NO command row written.
        let second_pause_cmd = mint_task_id().unwrap();
        let second_pause = pause_queue(
            pool,
            StatementLog::Off,
            &QueuePauseRequest {
                queue_name: "alpha".to_owned(),
                command_id: second_pause_cmd,
                operator_reason: "duplicate pause".to_owned(),
            },
            None,
        )
        .await
        .expect("already paused returns AlreadyInTargetState");
        assert_eq!(
            second_pause,
            QueuePauseOutcome::AlreadyInTargetState {
                queue_id: alpha_id,
                paused_at,
            }
        );

        let recorded_second: i64 = db
            .client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_operator_commands WHERE command_id = $1",
                &[&second_pause_cmd],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(recorded_second, 0);

        // Clear notice outbox so we can assert resume route notice emission cleanly.
        db.client
            .execute("DELETE FROM perennial.perennial_notice_outbox", &[])
            .await
            .unwrap();

        // 2. Resume alpha (kind 18).
        let resume_cmd = mint_task_id().unwrap();
        let resume_req = QueueResumeRequest {
            queue_name: "alpha".to_owned(),
            command_id: resume_cmd,
            operator_reason: "maintenance complete".to_owned(),
        };
        let resumed = resume_queue(pool, StatementLog::Off, &resume_req, None)
            .await
            .expect("resume succeeds");
        let resumed_at = match resumed {
            QueueResumeOutcome::Applied {
                queue_id,
                resumed_at,
            } => {
                assert_eq!(queue_id, alpha_id);
                resumed_at
            }
            other => panic!("expected Applied, got {other:?}"),
        };

        // Repeat with the exact same command_id -> AlreadyApplied.
        let repeat_resume = resume_queue(pool, StatementLog::Off, &resume_req, None)
            .await
            .expect("repeat resume succeeds");
        assert_eq!(
            repeat_resume,
            QueueResumeOutcome::AlreadyApplied {
                queue_id: alpha_id,
                applied_at: resumed_at,
            }
        );

        // Second resume with a new command_id -> AlreadyInTargetState and NO command row written.
        let second_resume_cmd = mint_task_id().unwrap();
        assert_eq!(
            resume_queue(
                pool,
                StatementLog::Off,
                &QueueResumeRequest {
                    queue_name: "alpha".to_owned(),
                    command_id: second_resume_cmd,
                    operator_reason: "extra resume".to_owned(),
                },
                None,
            )
            .await
            .unwrap(),
            QueueResumeOutcome::AlreadyInTargetState { queue_id: alpha_id }
        );

        // Verify perennial_operator_commands recorded kind 17 and kind 18 with answer = 1.
        let cmd_rows = db
            .client
            .query(
                "SELECT command_id, kind, subject_number, answer, operator_reason \
                 FROM perennial.perennial_operator_commands \
                 ORDER BY kind",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(cmd_rows.len(), 2);
        assert_eq!(cmd_rows[0].get::<_, Uuid>(0), pause_cmd);
        assert_eq!(cmd_rows[0].get::<_, i16>(1), OPERATOR_COMMAND_QUEUE_PAUSE);
        assert_eq!(cmd_rows[0].get::<_, i32>(2), i32::from(alpha_id));
        assert_eq!(
            cmd_rows[0].get::<_, i16>(3),
            OPERATOR_COMMAND_ANSWER_APPLIED
        );
        assert_eq!(cmd_rows[1].get::<_, Uuid>(0), resume_cmd);
        assert_eq!(cmd_rows[1].get::<_, i16>(1), OPERATOR_COMMAND_QUEUE_RESUME);
        assert_eq!(cmd_rows[1].get::<_, i32>(2), i32::from(alpha_id));
        assert_eq!(
            cmd_rows[1].get::<_, i16>(3),
            OPERATOR_COMMAND_ANSWER_APPLIED
        );

        // Verify owed route notice for alpha's claim route was emitted on resume.
        let expected_channel = format!("perennial_route_{alpha_route_id}");
        let route_notices: i64 = db
            .client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1 AND payload = 'queue_resumed'",
                &[&expected_channel],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(route_notices, 1);

        assert_eq!(
            read_queue_pause_state(pool, StatementLog::Off, "alpha")
                .await
                .unwrap(),
            QueuePauseState::Active { queue_id: alpha_id }
        );
    }

    #[tokio::test]
    async fn pause_rejects_invalid_inputs_unregistered_queue_and_command_id_reuse() {
        let db = setup_queues().await;
        let pool = &db.pool;
        let alpha_id = db.alpha_id;
        let beta_id = db.beta_id;

        // Invalid inputs rejected before hitting DB.
        assert!(matches!(
            pause_queue(
                pool,
                StatementLog::Off,
                &QueuePauseRequest {
                    queue_name: String::new(),
                    command_id: mint_task_id().unwrap(),
                    operator_reason: "ok".to_owned(),
                },
                None,
            )
            .await,
            Err(QueuePauseError::InvalidQueueName { .. })
        ));
        assert!(matches!(
            pause_queue(
                pool,
                StatementLog::Off,
                &QueuePauseRequest {
                    queue_name: "alpha".to_owned(),
                    command_id: mint_task_id().unwrap(),
                    operator_reason: String::new(),
                },
                None,
            )
            .await,
            Err(QueuePauseError::InvalidOperatorReason { actual_bytes: 0 })
        ));
        assert!(matches!(
            pause_queue(
                pool,
                StatementLog::Off,
                &QueuePauseRequest {
                    queue_name: "alpha".to_owned(),
                    command_id: Uuid::new_v4(),
                    operator_reason: "ok".to_owned(),
                },
                None,
            )
            .await,
            Err(QueuePauseError::InvalidCommandId { .. })
        ));

        // Unregistered queue rejected.
        let err = pause_queue(
            pool,
            StatementLog::Off,
            &QueuePauseRequest {
                queue_name: "does_not_exist".to_owned(),
                command_id: mint_task_id().unwrap(),
                operator_reason: "ok".to_owned(),
            },
            None,
        )
        .await
        .expect_err("unregistered queue refused");
        assert!(matches!(err, QueuePauseError::QueueNotRegistered { .. }));

        // Reusing a pause command_id on a different queue or for resume fails loud.
        let shared_cmd = mint_task_id().unwrap();
        let _ = pause_queue(
            pool,
            StatementLog::Off,
            &QueuePauseRequest {
                queue_name: "alpha".to_owned(),
                command_id: shared_cmd,
                operator_reason: "pause alpha".to_owned(),
            },
            None,
        )
        .await
        .unwrap();

        let reuse_other_queue = pause_queue(
            pool,
            StatementLog::Off,
            &QueuePauseRequest {
                queue_name: "beta".to_owned(),
                command_id: shared_cmd,
                operator_reason: "wrong queue".to_owned(),
            },
            None,
        )
        .await
        .expect_err("reuse across queues refused");
        assert!(matches!(
            reuse_other_queue,
            QueuePauseError::CommandIdReused {
                stored_kind: OPERATOR_COMMAND_QUEUE_PAUSE,
                stored_subject: Some(s),
                ..
            } if s == i32::from(alpha_id)
        ));

        let reuse_resume = resume_queue(
            pool,
            StatementLog::Off,
            &QueueResumeRequest {
                queue_name: "alpha".to_owned(),
                command_id: shared_cmd,
                operator_reason: "wrong kind".to_owned(),
            },
            None,
        )
        .await
        .expect_err("reuse across kind refused");
        assert!(matches!(
            reuse_resume,
            QueuePauseError::CommandIdReused {
                stored_kind: OPERATOR_COMMAND_QUEUE_PAUSE,
                ..
            }
        ));

        // Pause beta as well and verify list_paused_queues returns alphabetical order.
        let beta_cmd = mint_task_id().unwrap();
        let _ = pause_queue(
            pool,
            StatementLog::Off,
            &QueuePauseRequest {
                queue_name: "beta".to_owned(),
                command_id: beta_cmd,
                operator_reason: "pause beta".to_owned(),
            },
            None,
        )
        .await
        .unwrap();

        let list = list_paused_queues(pool, StatementLog::Off).await.unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].queue_name, "alpha");
        assert_eq!(list[0].queue_id, alpha_id);
        assert_eq!(list[1].queue_name, "beta");
        assert_eq!(list[1].queue_id, beta_id);
    }

    #[tokio::test]
    async fn repeat_past_sweep_mark_returns_request_record_lost_to_retention() {
        let db = setup_queues().await;
        let pool = &db.pool;

        let future_mark = Utc::now() + ChronoDuration::hours(2);
        db.client
            .execute(
                "UPDATE perennial.perennial_sweep_marks SET deleted_below = $1 WHERE record_kind = 2",
                &[&future_mark],
            )
            .await
            .unwrap();

        let err = pause_queue(
            pool,
            StatementLog::Off,
            &QueuePauseRequest {
                queue_name: "alpha".to_owned(),
                command_id: mint_task_id().unwrap(),
                operator_reason: "too old".to_owned(),
            },
            None,
        )
        .await
        .expect_err("swept command window refuses");
        assert!(matches!(
            err,
            QueuePauseError::RequestRecordLostToRetention { .. }
        ));
    }
}
