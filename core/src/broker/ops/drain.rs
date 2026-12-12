//! The operator drain request of a worker (`drain_worker`, operator command
//! kind 13).
//!
//! One `READ COMMITTED` transaction:
//! 1. lock the worker row `FOR UPDATE` (a command of another operator waits;
//!    the beat of the worker is a HOT update and never blocks on it);
//! 2. answer a repeat of the same command id from `horsies_operator_commands`
//!    (`AlreadyApplied`), refuse a command id of another kind or subject, and
//!    refuse a command whose record the sweep may have deleted;
//! 3. refuse a declared-dead worker; compare-and-swap `drain_requested_at` on
//!    a live worker with no request, and write the command row;
//! 4. commit with the replication wait.
//!
//! The command writes nothing else: the worker reads `drain_requested_at` from
//! its next beat, closes its claim gate and drains. A request on a worker that
//! already has one changes nothing and writes no command row.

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

use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, one_row, query_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::catalog::InvalidCallCode;
use crate::core::defaults::{MAX_CLIENT_CLOCK_SKEW_SECS, OPERATOR_REASON_MAXIMUM};
use crate::core::history::identity::uuid7::is_client_uuid7;
use crate::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};

/// Operator command kind (`horsies_operator_commands.kind`) of a worker
/// drain request.
pub const OPERATOR_COMMAND_WORKER_DRAIN: i16 = 13;

/// The answer of an applied command (`horsies_operator_commands.answer`).
const OPERATOR_COMMAND_ANSWER_APPLIED: i16 = 1;

/// The sweep mark record kind of operator commands.
const SWEEP_MARK_OPERATOR_COMMANDS: i16 = 2;

static LOCK_WORKER: TypedStatement = TypedStatement::new(
    "ops_drain_lock_worker",
    "SELECT dead_at, drain_requested_at \
     FROM horsies.horsies_workers \
     WHERE worker_id = $1 \
     FOR UPDATE",
    &[ParameterType::Int4],
);

static PROBE_COMMAND: TypedStatement = TypedStatement::new(
    "ops_drain_probe_command",
    "SELECT \
         c.command_id, c.kind, c.subject_number, c.applied_at, \
         CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
              THEN m.deleted_below ELSE NULL END AS deleted_below, \
         coalesce( \
             horsies.horsies_uuid_time($1) - ($2::bigint * interval '1 second') < m.deleted_below, \
             false \
         ) AS lost_to_retention \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN horsies.horsies_operator_commands c ON c.command_id = $1 \
     LEFT JOIN horsies.horsies_sweep_marks m ON m.record_kind = $3",
    &[
        ParameterType::Uuid,
        ParameterType::Int8,
        ParameterType::Int2,
    ],
);

static REQUEST_DRAIN: TypedStatement = TypedStatement::new(
    "ops_drain_request",
    "UPDATE horsies.horsies_workers \
     SET drain_requested_at = horsies.horsies_now(), drain_command_id = $2 \
     WHERE worker_id = $1 AND dead_at IS NULL AND drain_requested_at IS NULL \
     RETURNING drain_requested_at",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static INSERT_COMMAND: TypedStatement = TypedStatement::new(
    "ops_drain_insert_command",
    "INSERT INTO horsies.horsies_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, subject_number, \
         issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) VALUES ($1, NULL, NULL, $2, $3, NULL, $4, $5, NULL, $6)",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Text,
    ],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "ops_drain_commit_waits_for_replication",
    "SELECT horsies.horsies_commit_waits_for_replication()",
    &[],
);

/// A drain request of one worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainWorkerRequest {
    pub worker_id: i32,
    /// A client-made UUIDv7: a repeat of the same id after a lost reply is
    /// recognized and answered with the first answer.
    pub command_id: Uuid,
    /// 1 to `OPERATOR_REASON_MAXIMUM` bytes.
    pub operator_reason: String,
}

/// What a drain request did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainOutcome {
    /// This command set the request: the worker drains from its next beat.
    Applied { requested_at: DateTime<Utc> },
    /// This command id had applied the request earlier.
    AlreadyApplied { applied_at: DateTime<Utc> },
    /// Another command had asked the drain already. This command wrote
    /// nothing.
    AlreadyDraining { requested_at: DateTime<Utc> },
}

/// Why a drain request failed. Every variant but `OutcomeUnknown` and a
/// transient `Broker` cause left no change.
#[derive(Debug, thiserror::Error)]
pub enum DrainError {
    #[error(
        "operator reason must be 1..={OPERATOR_REASON_MAXIMUM} UTF-8 bytes, got {actual_bytes}"
    )]
    InvalidOperatorReason { actual_bytes: usize },
    #[error("command id {command_id} must be a valid client UUIDv7")]
    InvalidCommandId { command_id: Uuid },
    /// No worker row has this id. The worker never registered, or the id is
    /// wrong.
    #[error("worker {worker_id} is not registered")]
    WorkerNotFound { worker_id: i32 },
    /// The reaper declared the worker dead at `dead_at`: it drains no more.
    #[error("worker {worker_id} was declared dead at {dead_at}")]
    WorkerAlreadyDeclaredDead {
        worker_id: i32,
        dead_at: DateTime<Utc>,
    },
    #[error(
        "operator command {command_id} is recorded for kind {stored_kind} subject {stored_subject:?}"
    )]
    CommandIdReused {
        command_id: Uuid,
        stored_kind: i16,
        stored_subject: Option<i32>,
    },
    #[error("the record of command {command_id} was swept before {deleted_below}")]
    RequestRecordLostToRetention {
        command_id: Uuid,
        deleted_below: DateTime<Utc>,
    },
    /// The commit may or may not have happened.
    #[error("the commit outcome is unknown after `{statement}`: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        #[source]
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl DrainError {
    /// The closed invalid-call code of a refusal of the caller's input.
    pub const fn invalid_call_code(&self) -> Option<InvalidCallCode> {
        match self {
            Self::InvalidOperatorReason { .. } => Some(InvalidCallCode::TextSizeOutOfRange),
            Self::InvalidCommandId { .. } => Some(InvalidCallCode::TextFormMalformed),
            Self::WorkerNotFound { .. }
            | Self::WorkerAlreadyDeclaredDead { .. }
            | Self::CommandIdReused { .. }
            | Self::RequestRecordLostToRetention { .. }
            | Self::OutcomeUnknown { .. }
            | Self::Broker(_) => None,
        }
    }
}

/// What the probe found for the command id.
enum Probe {
    NotRecorded,
    Applied { applied_at: DateTime<Utc> },
}

fn validate(request: &DrainWorkerRequest) -> Result<(), DrainError> {
    let reason_bytes = request.operator_reason.len();
    if reason_bytes == 0 || reason_bytes > OPERATOR_REASON_MAXIMUM {
        return Err(DrainError::InvalidOperatorReason {
            actual_bytes: reason_bytes,
        });
    }
    if !is_client_uuid7(request.command_id) {
        return Err(DrainError::InvalidCommandId {
            command_id: request.command_id,
        });
    }
    Ok(())
}

/// Asks one worker to drain.
///
/// Effects: on `Applied`, one update of the worker row and one row of
/// `horsies_operator_commands`; nothing otherwise. It does not wait for the
/// worker to drain and does not signal it.
pub(crate) async fn drain_worker(
    pool: &CorePool,
    log: StatementLog,
    request: &DrainWorkerRequest,
) -> Result<DrainOutcome, DrainError> {
    validate(request)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKER, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    match decide_in(&mut tx, log, request, deadline).await {
        Ok(outcome) => {
            commit_with_replication_wait(tx, log, deadline).await?;
            Ok(outcome)
        }
        Err(error) => {
            if is_refusal(&error) {
                roll_back(tx, deadline).await?;
            }
            Err(error)
        }
    }
}

/// Whether `error` came from a decision made on a healthy transaction (it
/// is rolled back), not from a failed statement (the connection is dropped).
fn is_refusal(error: &DrainError) -> bool {
    match error {
        DrainError::WorkerNotFound { .. }
        | DrainError::WorkerAlreadyDeclaredDead { .. }
        | DrainError::CommandIdReused { .. }
        | DrainError::RequestRecordLostToRetention { .. } => true,
        DrainError::InvalidOperatorReason { .. }
        | DrainError::InvalidCommandId { .. }
        | DrainError::OutcomeUnknown { .. }
        | DrainError::Broker(_) => false,
    }
}

/// The transaction body: lock, probe, compare-and-swap, command row.
async fn decide_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &DrainWorkerRequest,
    deadline: WorkDeadline,
) -> Result<DrainOutcome, DrainError> {
    let worker_id = request.worker_id;
    let lock = LOCK_WORKER.bind().value(&worker_id).finish();
    let rows = query_in(tx, log, &lock, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(DrainError::WorkerNotFound { worker_id });
    };
    let dead_at: Option<DateTime<Utc>> =
        column(&row, &LOCK_WORKER, "dead_at").map_err(BrokerError::from)?;
    let requested_at: Option<DateTime<Utc>> =
        column(&row, &LOCK_WORKER, "drain_requested_at").map_err(BrokerError::from)?;
    if let Probe::Applied { applied_at } = probe_in(tx, log, request, deadline).await? {
        return Ok(DrainOutcome::AlreadyApplied { applied_at });
    }
    match (dead_at, requested_at) {
        (Some(dead_at), _) => Err(DrainError::WorkerAlreadyDeclaredDead { worker_id, dead_at }),
        (None, Some(requested_at)) => Ok(DrainOutcome::AlreadyDraining { requested_at }),
        (None, None) => request_in(tx, log, request, deadline).await,
    }
}

/// Sets the request on the locked, live worker and writes the command row.
async fn request_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &DrainWorkerRequest,
    deadline: WorkDeadline,
) -> Result<DrainOutcome, DrainError> {
    let set = REQUEST_DRAIN
        .bind()
        .value(&request.worker_id)
        .value(&request.command_id)
        .finish();
    let rows = query_in(tx, log, &set, deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = one_row(rows, &REQUEST_DRAIN).map_err(BrokerError::from)?;
    let requested_at: DateTime<Utc> =
        column(&row, &REQUEST_DRAIN, "drain_requested_at").map_err(BrokerError::from)?;
    let insert = INSERT_COMMAND
        .bind()
        .value(&request.command_id)
        .value(&requested_at)
        .value(&request.worker_id)
        .value(&OPERATOR_COMMAND_WORKER_DRAIN)
        .value(&OPERATOR_COMMAND_ANSWER_APPLIED)
        .value(&request.operator_reason)
        .finish();
    let written = execute_in(tx, log, &insert, deadline)
        .await
        .map_err(BrokerError::from)?;
    assert_eq!(
        written, 1,
        "the command row of drain command {} wrote {written} rows",
        request.command_id
    );
    Ok(DrainOutcome::Applied { requested_at })
}

/// Looks the command id up in the command rows and the sweep mark.
async fn probe_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &DrainWorkerRequest,
    deadline: WorkDeadline,
) -> Result<Probe, DrainError> {
    let skew_secs = i64::try_from(MAX_CLIENT_CLOCK_SKEW_SECS)
        .unwrap_or_else(|_| panic!("the clock skew {MAX_CLIENT_CLOCK_SKEW_SECS} passes i64"));
    let probe = PROBE_COMMAND
        .bind()
        .value(&request.command_id)
        .value(&skew_secs)
        .value(&SWEEP_MARK_OPERATOR_COMMANDS)
        .finish();
    let rows = query_in(tx, log, &probe, deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = one_row(rows, &PROBE_COMMAND).map_err(BrokerError::from)?;
    let found: Option<Uuid> =
        column(&row, &PROBE_COMMAND, "command_id").map_err(BrokerError::from)?;
    if found.is_some() {
        return recorded_command(&row, request);
    }
    let lost: bool =
        column(&row, &PROBE_COMMAND, "lost_to_retention").map_err(BrokerError::from)?;
    match lost {
        false => Ok(Probe::NotRecorded),
        true => {
            let deleted_below: Option<DateTime<Utc>> =
                column(&row, &PROBE_COMMAND, "deleted_below").map_err(BrokerError::from)?;
            Err(DrainError::RequestRecordLostToRetention {
                command_id: request.command_id,
                deleted_below: deleted_below.unwrap_or(DateTime::<Utc>::MAX_UTC),
            })
        }
    }
}

/// A recorded command of the same id: a repeat, or a reuse of the id.
fn recorded_command(
    row: &crate::db::Row,
    request: &DrainWorkerRequest,
) -> Result<Probe, DrainError> {
    let kind: i16 = column(row, &PROBE_COMMAND, "kind").map_err(BrokerError::from)?;
    let subject: Option<i32> =
        column(row, &PROBE_COMMAND, "subject_number").map_err(BrokerError::from)?;
    if kind != OPERATOR_COMMAND_WORKER_DRAIN || subject != Some(request.worker_id) {
        return Err(DrainError::CommandIdReused {
            command_id: request.command_id,
            stored_kind: kind,
            stored_subject: subject,
        });
    }
    let applied_at: DateTime<Utc> =
        column(row, &PROBE_COMMAND, "applied_at").map_err(BrokerError::from)?;
    Ok(Probe::Applied { applied_at })
}

/// Commits after the replication wait. A commit whose outcome cannot be
/// established is `OutcomeUnknown`.
async fn commit_with_replication_wait(
    mut tx: Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), DrainError> {
    let wait = COMMIT_WAITS_FOR_REPLICATION.bind().finish();
    let waited = query_in(&mut tx, log, &wait, deadline)
        .await
        .map_err(BrokerError::from)?;
    drop(waited);
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(DrainError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(DrainError::Broker(failure.into())),
        },
    }
}
