//! Bounded worker relay for same-database held caller commands
//! (`horsies_caller_commands`, `state = 1`) and separate app-database outbox
//! rows (`horsies_app_outbox`).
//!
//! Operating invariants:
//! - One command per synchronous `READ COMMITTED` engine transaction, bounded
//!   by [`RELAY_BATCH`] (`64`) per pass.
//! - Lock order: the caller command row in `horsies_caller_commands` is locked
//!   FIRST (via `FOR UPDATE SKIP LOCKED` for same-DB held rows, or via the
//!   primary-key `INSERT ... ON CONFLICT (command_id) DO NOTHING` placeholder
//!   for separate app-DB outbox rows), before any apply advisory locks or
//!   in-flight rows.
//! - Applies task sends (`kind = 3`), task reruns (`kind = 4`) and task send
//!   batches (`kind = 7`) using [`SendMode::Repeat`], held workflow starts
//!   (`kind = 1`) and start batches (`kind = 6`) in the root start's repeat
//!   mode, and held signals (`kind = 2`) and signal-or-start calls
//!   (`kind = 5`, its start in repeat mode), so commands that sat queued past
//!   `MAX_CLIENT_CLOCK_SKEW_SECS` still apply cleanly. Every kind comes from
//!   either source: a held row on the horsies database or an outbox row of a
//!   separate app database.
//! - The values of a held signal are stored encoded with the call id as their
//!   codec root; the apply decodes them with the app's value codec (the
//!   relay's argument) and encodes them again for the receiving run's tree.
//! - Durable apply-time refusals (`KeyConflict`, `RunLimitFull`, closed
//!   partition ranges, duplicate `task_run_id`, deployment/validation errors,
//!   or malformed payloads) roll back only the inner savepoint and commit
//!   `state = 2, answer = 3, answer_detail = <refusal>, payload = NULL` so
//!   `call_answer` returns [`CallAnswerOutcome::RefusedAtApply`].
//! - Transient failures (`53200`, connection/lock/serialization failures,
//!   unprovisioned range coverage) roll back the entire transaction so the
//!   command remains queued for the next pass.
//! - Separate app-database outbox relay commits the `state = 2` row in
//!   `horsies_caller_commands` on the horsies database FIRST, and only THEN
//!   deletes the row from `horsies_app_outbox` on the app database. If the
//!   worker crashes between the horsies commit and the app-DB delete, the next
//!   relay sees the existing `state = 2` row on the horsies database and
//!   deletes the app-DB row idempotently without re-applying.

use std::collections::HashSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, retention_leaf_name, RetentionClassMeta};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, query_in, query_on, query_unnamed_in, roll_back,
    RowDecodeError, StatementLog,
};
use crate::broker::enqueue_task::{
    apply_rerun_item_on_tx, apply_send_items_on_tx, RerunLineage, SendMode, SendTaskError,
    SendTxPolicy,
};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::retention_family_of_task_run_id;
use crate::broker::outbox::{
    decode_caller_command_payload, encode_applied_answer, encode_refused_answer,
    encode_task_rerun_applied_answer, CallRefusedAtApply, CallerCommandAnswerCode,
    CallerCommandKind, DecodedCallerCommand, HeldSignalKind, HeldWorkflowKind, OutboxError,
    TaskRerunCommandPayload,
};
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::core::defaults::RELAY_BATCH;
use crate::core::history::reads::{
    classify_covering_ranges, RangeAbsenceObservation, TaskAbsenceReason,
};
use crate::core::value_codec::ValueCodec;
use crate::db::{
    CorePool, IsolationLevel, ParameterType, SqlScript, Transaction, TypedStatement, WorkDeadline,
};

mod signal_apply;
mod workflow_apply;

static LOCK_NEXT_QUEUED_CALLER_COMMAND: TypedStatement = TypedStatement::new(
    "relay_lock_next_queued_caller_command",
    "SELECT command_id, kind, payload \
     FROM horsies_caller_commands \
     WHERE applied_at IS NULL \
       AND kind IN (1, 2, 3, 4, 5, 6, 7) \
     ORDER BY queued_at ASC, command_id ASC \
     LIMIT 1 \
     FOR UPDATE SKIP LOCKED",
    &[],
);

static COMPLETE_CALLER_COMMAND: TypedStatement = TypedStatement::new(
    "relay_complete_caller_command",
    "UPDATE horsies_caller_commands \
     SET state = 2::smallint, \
         applied_at = horsies_now(), \
         answer = $2, \
         answer_detail = $3, \
         payload = NULL \
     WHERE command_id = $1",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Bytea,
    ],
);

static FETCH_APP_OUTBOX_BATCH: TypedStatement = TypedStatement::new(
    "relay_fetch_app_outbox_batch",
    "SELECT command_id, queued_at, kind, payload \
     FROM horsies_app_outbox \
     WHERE kind IN (1, 2, 3, 4, 5, 6, 7) \
     ORDER BY queued_at ASC, command_id ASC \
     LIMIT $1",
    &[ParameterType::Int8],
);

static CLAIM_OUTBOX_COMMAND_SLOT: TypedStatement = TypedStatement::new(
    "relay_claim_outbox_command_slot",
    "INSERT INTO horsies_caller_commands ( \
         command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail \
     ) \
     VALUES ($1, horsies_now(), NULL, $2, 1::smallint, NULL, '\\x00'::bytea, NULL) \
     ON CONFLICT (command_id) DO NOTHING \
     RETURNING command_id",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static READ_EXISTING_COMMAND_STATE: TypedStatement = TypedStatement::new(
    "relay_read_existing_command_state",
    "SELECT state \
     FROM horsies_caller_commands \
     WHERE command_id = $1 \
     FOR SHARE",
    &[ParameterType::Uuid],
);

static DELETE_APP_OUTBOX_ROW: TypedStatement = TypedStatement::new(
    "relay_delete_app_outbox_row",
    "DELETE FROM horsies_app_outbox \
     WHERE command_id = $1",
    &[ParameterType::Uuid],
);

static SAVEPOINT_RELAY_APPLY: SqlScript =
    SqlScript::new("relay_savepoint_apply", "SAVEPOINT horsies_relay_apply");
static RELEASE_SAVEPOINT_RELAY_APPLY: SqlScript = SqlScript::new(
    "relay_release_savepoint_apply",
    "RELEASE SAVEPOINT horsies_relay_apply",
);
static ROLLBACK_SAVEPOINT_RELAY_APPLY: SqlScript = SqlScript::new(
    "relay_rollback_savepoint_apply",
    "ROLLBACK TO SAVEPOINT horsies_relay_apply",
);
static SAVEPOINT_RELAY_LEAF: SqlScript =
    SqlScript::new("relay_savepoint_leaf", "SAVEPOINT horsies_relay_leaf");
static RELEASE_SAVEPOINT_RELAY_LEAF: SqlScript = SqlScript::new(
    "relay_release_savepoint_leaf",
    "RELEASE SAVEPOINT horsies_relay_leaf",
);
static ROLLBACK_SAVEPOINT_RELAY_LEAF: SqlScript = SqlScript::new(
    "relay_rollback_savepoint_leaf",
    "ROLLBACK TO SAVEPOINT horsies_relay_leaf",
);

static RELAY_CHECK_RERUN_SOURCE_LIVE: TypedStatement = TypedStatement::new(
    "relay_check_rerun_source_live",
    "SELECT 1 AS live FROM horsies_attempt_queue WHERE task_run_id = $1",
    &[ParameterType::Uuid],
);

static RELAY_LOAD_FAMILY_CLASSES: TypedStatement = TypedStatement::new(
    "relay_load_family_classes",
    "SELECT retention_class_id, kind, leaf_days \
     FROM horsies_retention_classes \
     WHERE family = $1 \
       AND ($2::smallint IS NULL OR retention_class_id = $2) \
     ORDER BY retention_class_id ASC",
    &[ParameterType::Int2, ParameterType::Int2],
);

static RELAY_PROBE_COVERING_RANGES: TypedStatement = TypedStatement::new(
    "relay_probe_covering_ranges",
    "SELECT p.retention_class_id, p.state, p.purged_at \
     FROM horsies_partition_ranges p \
     JOIN horsies_retention_classes rc \
       ON rc.retention_class_id = p.retention_class_id \
     WHERE rc.family = $1 \
       AND rc.kind = 1 \
       AND ($2::smallint IS NULL OR p.retention_class_id = $2) \
       AND p.lower_id <= $3 \
       AND p.upper_id > $3",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Uuid,
    ],
);

/// One queued row fetched from `horsies_app_outbox` on a separate app database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppOutboxRow {
    pub command_id: Uuid,
    pub queued_at: DateTime<Utc>,
    pub kind: i16,
    pub payload: Vec<u8>,
}

/// Outcome of applying one [`AppOutboxRow`] to the horsies database before
/// deleting the app-database outbox row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxApplyOutcome {
    /// Applied and committed in `horsies_caller_commands` (`state = 2`).
    Applied,
    /// Single keyed send replayed an existing task run (`state = 2, answer = 2`).
    KeyReplayed,
    /// Durably refused at apply time (`state = 2, answer = 3`).
    Refused,
    /// Row was already committed in `horsies_caller_commands` (`state = 2`) by
    /// a prior relay run before a crash or by a concurrent worker. Nothing was
    /// re-applied; the app-database outbox row may now be deleted safely.
    AlreadyApplied,
    /// Transient database failure rolled back the horsies transaction; keep
    /// the app-database outbox row for the next pass.
    TransientDeferred,
}

impl OutboxApplyOutcome {
    /// Whether the horsies database durably holds the `state = 2` command
    /// record, making deletion from `horsies_app_outbox` crash-safe.
    pub const fn safe_to_delete_app_outbox_row(self) -> bool {
        matches!(
            self,
            Self::Applied | Self::KeyReplayed | Self::Refused | Self::AlreadyApplied
        )
    }
}

/// Counters returned by one bounded relay pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RelayPassReport {
    /// Commands applied with `answer = 1` (single send created or batch committed).
    pub applied: usize,
    /// Single keyed sends that replayed an existing run (`answer = 2`).
    pub replayed: usize,
    /// Commands recorded with a durable apply-time refusal (`answer = 3`).
    pub refused: usize,
    /// Separate app-DB outbox rows whose `state = 2` record already existed on
    /// the horsies database (crash-replay cleanup without re-applying).
    pub already_applied_cleaned: usize,
    /// Commands deferred to a later pass due to a transient error.
    pub transient_deferred: usize,
}

impl RelayPassReport {
    /// Total commands finalized (applied, replayed, refused, or crash-cleaned).
    pub const fn total_processed(&self) -> usize {
        self.applied + self.replayed + self.refused + self.already_applied_cleaned
    }

    pub fn merge(&mut self, other: Self) {
        self.applied += other.applied;
        self.replayed += other.replayed;
        self.refused += other.refused;
        self.already_applied_cleaned += other.already_applied_cleaned;
        self.transient_deferred += other.transient_deferred;
    }
}

/// Errors produced by relay operations.
#[derive(Debug, thiserror::Error)]
pub enum RelayError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Outbox(#[from] OutboxError),
}

enum RelayApplyDisposition {
    TerminalRefusal(CallRefusedAtApply),
    Transient,
}

enum InnerTxApplyResult {
    Applied {
        answer_code: CallerCommandAnswerCode,
        answer_detail: Vec<u8>,
        poke_notices: bool,
    },
    Refused {
        answer_code: CallerCommandAnswerCode,
        answer_detail: Vec<u8>,
    },
    Transient,
}

/// Relays up to `batch_limit` queued same-database held commands
/// (`horsies_caller_commands` with `applied_at IS NULL` and `kind IN (1, 2, 3, 4, 5, 6, 7)`),
/// committing one command per synchronous engine transaction. `codec`: the
/// app's value codec, for the values of held signals.
pub(crate) async fn relay_same_db_commands(
    horsies_pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    batch_limit: usize,
) -> Result<RelayPassReport, RelayError> {
    let mut report = RelayPassReport::default();
    if batch_limit == 0 {
        return Ok(report);
    }

    let limit = batch_limit.min(RELAY_BATCH);
    let deadline = horsies_pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(horsies_pool, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline).await?;

    for _ in 0..limit {
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let rows = match query_in(
            &mut tx,
            log,
            &LOCK_NEXT_QUEUED_CALLER_COMMAND.bind().finish(),
            deadline,
        )
        .await
        {
            Ok(rows) => rows,
            Err(failure) => {
                let _ = roll_back(tx, deadline).await;
                return Err(BrokerError::from(failure).into());
            }
        };

        let Some(row) = first_row(rows) else {
            let _ = roll_back(tx, deadline).await;
            break;
        };

        let command_id: Uuid = match column(&row, &LOCK_NEXT_QUEUED_CALLER_COMMAND, "command_id") {
            Ok(id) => id,
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                return Err(BrokerError::from(err).into());
            }
        };
        let kind_raw: i16 = match column(&row, &LOCK_NEXT_QUEUED_CALLER_COMMAND, "kind") {
            Ok(k) => k,
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                return Err(BrokerError::from(err).into());
            }
        };
        let payload: Option<Vec<u8>> =
            match column(&row, &LOCK_NEXT_QUEUED_CALLER_COMMAND, "payload") {
                Ok(p) => p,
                Err(err) => {
                    let _ = roll_back(tx, deadline).await;
                    return Err(BrokerError::from(err).into());
                }
            };

        let outcome = apply_command_inside_locked_tx(
            &mut tx,
            log,
            codec,
            command_id,
            kind_raw,
            payload.as_deref(),
            deadline,
        )
        .await?;

        match outcome {
            InnerTxApplyResult::Applied {
                answer_code,
                answer_detail,
                poke_notices,
            } => {
                let code_i16 = answer_code.to_db_code();
                if let Err(failure) = execute_in(
                    &mut tx,
                    log,
                    &COMPLETE_CALLER_COMMAND
                        .bind()
                        .value(&command_id)
                        .value(&code_i16)
                        .value(&answer_detail)
                        .finish(),
                    deadline,
                )
                .await
                {
                    let _ = roll_back(tx, deadline).await;
                    return Err(BrokerError::from(failure).into());
                }
                if let Err(failure) = tx.commit(deadline).await {
                    return Err(BrokerError::from(failure).into());
                }
                if poke_notices {
                    if let Some(open_pools) = notice_pump {
                        NoticePump::poke(open_pools);
                    }
                }
                match answer_code {
                    CallerCommandAnswerCode::KeyReplayed => report.replayed += 1,
                    CallerCommandAnswerCode::Applied => report.applied += 1,
                    CallerCommandAnswerCode::Refused => report.refused += 1,
                }
            }
            InnerTxApplyResult::Refused {
                answer_code,
                answer_detail,
            } => {
                let code_i16 = answer_code.to_db_code();
                if let Err(failure) = execute_in(
                    &mut tx,
                    log,
                    &COMPLETE_CALLER_COMMAND
                        .bind()
                        .value(&command_id)
                        .value(&code_i16)
                        .value(&answer_detail)
                        .finish(),
                    deadline,
                )
                .await
                {
                    let _ = roll_back(tx, deadline).await;
                    return Err(BrokerError::from(failure).into());
                }
                if let Err(failure) = tx.commit(deadline).await {
                    return Err(BrokerError::from(failure).into());
                }
                report.refused += 1;
            }
            InnerTxApplyResult::Transient => {
                let _ = roll_back(tx, deadline).await;
                report.transient_deferred += 1;
                // Stop scanning in this pass so we do not repeatedly retry the
                // exact same blocked oldest command inside one tick.
                break;
            }
        }
    }

    Ok(report)
}

/// Fetches up to `batch_limit` oldest pending rows (caller command kinds 1 to
/// 7) from `horsies_app_outbox` on a separate app database.
pub(crate) async fn fetch_app_outbox_batch(
    app_pool: &CorePool,
    log: StatementLog,
    batch_limit: usize,
) -> Result<Vec<AppOutboxRow>, RelayError> {
    if batch_limit == 0 {
        return Ok(Vec::new());
    }
    let limit = i64::try_from(batch_limit.min(RELAY_BATCH)).unwrap_or(RELAY_BATCH as i64);
    let deadline = app_pool.worker_parent_work_deadline();
    let mut app_conn = checkout_batch(app_pool, &FETCH_APP_OUTBOX_BATCH, deadline).await?;
    let rows = query_on(
        &mut app_conn,
        log,
        &FETCH_APP_OUTBOX_BATCH.bind().value(&limit).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let command_id: Uuid =
            column(row, &FETCH_APP_OUTBOX_BATCH, "command_id").map_err(BrokerError::from)?;
        let queued_at: DateTime<Utc> =
            column(row, &FETCH_APP_OUTBOX_BATCH, "queued_at").map_err(BrokerError::from)?;
        let kind: i16 = column(row, &FETCH_APP_OUTBOX_BATCH, "kind").map_err(BrokerError::from)?;
        let payload: Vec<u8> =
            column(row, &FETCH_APP_OUTBOX_BATCH, "payload").map_err(BrokerError::from)?;
        out.push(AppOutboxRow {
            command_id,
            queued_at,
            kind,
            payload,
        });
    }
    Ok(out)
}

/// Applies one separate app-DB [`AppOutboxRow`] to the horsies database in a
/// single synchronous transaction, committing `horsies_caller_commands`
/// (`state = 2`) FIRST before the caller deletes the app-DB outbox row.
///
/// If `horsies_caller_commands` already holds a committed `state = 2` record
/// for `row.command_id` (crash replay after horsies commit and before app-DB
/// delete, or a concurrent worker racing on the same outbox row), nothing is
/// re-applied and [`OutboxApplyOutcome::AlreadyApplied`] is returned.
pub(crate) async fn apply_outbox_row_to_horsies(
    horsies_pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    row: &AppOutboxRow,
) -> Result<OutboxApplyOutcome, RelayError> {
    let deadline = horsies_pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(horsies_pool, &CLAIM_OUTBOX_COMMAND_SLOT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    // Acquire primary-key lock on horsies_caller_commands FIRST.
    let slot_rows = match query_in(
        &mut tx,
        log,
        &CLAIM_OUTBOX_COMMAND_SLOT
            .bind()
            .value(&row.command_id)
            .value(&row.kind)
            .finish(),
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) => {
            let _ = roll_back(tx, deadline).await;
            if is_transient_relay_failure(&BrokerError::from(failure)) {
                return Ok(OutboxApplyOutcome::TransientDeferred);
            }
            return Err(RelayError::Outbox(OutboxError::CorruptCommandRecord {
                reason: "failed to claim horsies_caller_commands slot for outbox row".to_owned(),
            }));
        }
    };

    if slot_rows.is_empty() {
        // Another relay already inserted this command_id (either previously
        // committed before a crash or concurrently in progress).
        let state_rows = match query_in(
            &mut tx,
            log,
            &READ_EXISTING_COMMAND_STATE
                .bind()
                .value(&row.command_id)
                .finish(),
            deadline,
        )
        .await
        {
            Ok(rows) => rows,
            Err(failure) => {
                let _ = roll_back(tx, deadline).await;
                return Err(BrokerError::from(failure).into());
            }
        };
        let existing_state: Option<i16> = match first_row(state_rows) {
            Some(r) => match column(&r, &READ_EXISTING_COMMAND_STATE, "state") {
                Ok(st) => Some(st),
                Err(err) => {
                    let _ = roll_back(tx, deadline).await;
                    return Err(BrokerError::from(err).into());
                }
            },
            None => None,
        };
        let _ = roll_back(tx, deadline).await;
        return match existing_state {
            Some(2) => Ok(OutboxApplyOutcome::AlreadyApplied),
            _ => Ok(OutboxApplyOutcome::TransientDeferred),
        };
    }

    let apply_result = apply_command_inside_locked_tx(
        &mut tx,
        log,
        codec,
        row.command_id,
        row.kind,
        Some(&row.payload),
        deadline,
    )
    .await?;

    match apply_result {
        InnerTxApplyResult::Applied {
            answer_code,
            answer_detail,
            poke_notices,
        } => {
            let code_i16 = answer_code.to_db_code();
            if let Err(failure) = execute_in(
                &mut tx,
                log,
                &COMPLETE_CALLER_COMMAND
                    .bind()
                    .value(&row.command_id)
                    .value(&code_i16)
                    .value(&answer_detail)
                    .finish(),
                deadline,
            )
            .await
            {
                let _ = roll_back(tx, deadline).await;
                return Err(BrokerError::from(failure).into());
            }
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            if poke_notices {
                if let Some(open_pools) = notice_pump {
                    NoticePump::poke(open_pools);
                }
            }
            Ok(match answer_code {
                CallerCommandAnswerCode::KeyReplayed => OutboxApplyOutcome::KeyReplayed,
                CallerCommandAnswerCode::Applied => OutboxApplyOutcome::Applied,
                CallerCommandAnswerCode::Refused => OutboxApplyOutcome::Refused,
            })
        }
        InnerTxApplyResult::Refused {
            answer_code,
            answer_detail,
        } => {
            let code_i16 = answer_code.to_db_code();
            if let Err(failure) = execute_in(
                &mut tx,
                log,
                &COMPLETE_CALLER_COMMAND
                    .bind()
                    .value(&row.command_id)
                    .value(&code_i16)
                    .value(&answer_detail)
                    .finish(),
                deadline,
            )
            .await
            {
                let _ = roll_back(tx, deadline).await;
                return Err(BrokerError::from(failure).into());
            }
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(OutboxApplyOutcome::Refused)
        }
        InnerTxApplyResult::Transient => {
            let _ = roll_back(tx, deadline).await;
            Ok(OutboxApplyOutcome::TransientDeferred)
        }
    }
}

/// Deletes one already-committed outbox row from `horsies_app_outbox` on the
/// separate app database. Must only be called AFTER
/// [`apply_outbox_row_to_horsies`] committed on the horsies database.
pub(crate) async fn delete_app_outbox_row(
    app_pool: &CorePool,
    log: StatementLog,
    command_id: Uuid,
) -> Result<bool, RelayError> {
    let deadline = app_pool.worker_parent_work_deadline();
    let mut app_conn = checkout_batch(app_pool, &DELETE_APP_OUTBOX_ROW, deadline).await?;
    let bound = DELETE_APP_OUTBOX_ROW.bind().value(&command_id).finish();
    log.log(&DELETE_APP_OUTBOX_ROW);
    let deleted = app_conn
        .execute(&bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(deleted > 0)
}

/// Relays up to `batch_limit` pending rows from a separate app database's
/// `horsies_app_outbox` into the horsies database, committing each command on
/// the horsies database BEFORE deleting its row from `horsies_app_outbox`.
pub(crate) async fn relay_app_outbox(
    horsies_pool: &CorePool,
    app_pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    batch_limit: usize,
) -> Result<RelayPassReport, RelayError> {
    let mut report = RelayPassReport::default();
    let rows = fetch_app_outbox_batch(app_pool, log, batch_limit).await?;
    for row in &rows {
        let outcome =
            apply_outbox_row_to_horsies(horsies_pool, log, notice_pump, codec, row).await?;
        if outcome.safe_to_delete_app_outbox_row() {
            let _ = delete_app_outbox_row(app_pool, log, row.command_id).await?;
        }
        match outcome {
            OutboxApplyOutcome::Applied => report.applied += 1,
            OutboxApplyOutcome::KeyReplayed => report.replayed += 1,
            OutboxApplyOutcome::Refused => report.refused += 1,
            OutboxApplyOutcome::AlreadyApplied => report.already_applied_cleaned += 1,
            OutboxApplyOutcome::TransientDeferred => {
                report.transient_deferred += 1;
                break;
            }
        }
    }
    Ok(report)
}

/// Runs one bounded relay pass draining BOTH same-database held commands
/// (`horsies_caller_commands`) and every configured separate app-database
/// outbox pool (`horsies_app_outbox`).
pub(crate) async fn relay_all_sources(
    horsies_pool: &CorePool,
    separate_app_pools: &[&CorePool],
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    batch_limit: usize,
) -> Result<RelayPassReport, RelayError> {
    let mut total =
        relay_same_db_commands(horsies_pool, log, notice_pump, codec, batch_limit).await?;
    for app_pool in separate_app_pools {
        let sub =
            relay_app_outbox(horsies_pool, app_pool, log, notice_pump, codec, batch_limit).await?;
        total.merge(sub);
    }
    Ok(total)
}

/// The apply path of a caller command kind.
enum ApplyPath {
    HeldWorkflow(HeldWorkflowKind),
    HeldSignal(HeldSignalKind),
    /// Task sends, reruns and send batches.
    TaskCommand,
}

const fn apply_path_of(kind: CallerCommandKind) -> ApplyPath {
    match kind {
        CallerCommandKind::WorkflowStart => ApplyPath::HeldWorkflow(HeldWorkflowKind::Start),
        CallerCommandKind::WorkflowStartBatch => {
            ApplyPath::HeldWorkflow(HeldWorkflowKind::StartBatch)
        }
        CallerCommandKind::Signal => ApplyPath::HeldSignal(HeldSignalKind::Signal),
        CallerCommandKind::SignalOrStart => ApplyPath::HeldSignal(HeldSignalKind::SignalOrStart),
        CallerCommandKind::TaskSend
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::TaskSendBatch
        | CallerCommandKind::WorkflowRerun => ApplyPath::TaskCommand,
    }
}

async fn apply_command_inside_locked_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command_id: Uuid,
    kind_raw: i16,
    payload: Option<&[u8]>,
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    let Some(kind) = CallerCommandKind::from_db_code(kind_raw) else {
        let (answer_code, answer_detail) =
            encode_refused_answer(&CallRefusedAtApply::PayloadMalformed)?;
        return Ok(InnerTxApplyResult::Refused {
            answer_code,
            answer_detail,
        });
    };
    let Some(payload_bytes) = payload else {
        let (answer_code, answer_detail) =
            encode_refused_answer(&CallRefusedAtApply::PayloadMalformed)?;
        return Ok(InnerTxApplyResult::Refused {
            answer_code,
            answer_detail,
        });
    };
    match apply_path_of(kind) {
        ApplyPath::HeldSignal(signal_kind) => {
            let apply = signal_apply::HeldSignalApply {
                log,
                codec,
                command_id,
                kind: signal_kind,
                deadline,
            };
            return signal_apply::apply_held_signal_command(tx, &apply, payload_bytes).await;
        }
        ApplyPath::HeldWorkflow(workflow_kind) => {
            return workflow_apply::apply_held_workflow_command(
                tx,
                log,
                workflow_kind,
                payload_bytes,
                deadline,
            )
            .await;
        }
        ApplyPath::TaskCommand => {}
    }

    let Ok(decoded) = decode_caller_command_payload(kind, payload_bytes) else {
        let (answer_code, answer_detail) =
            encode_refused_answer(&CallRefusedAtApply::PayloadMalformed)?;
        return Ok(InnerTxApplyResult::Refused {
            answer_code,
            answer_detail,
        });
    };

    log.log_script(&SAVEPOINT_RELAY_APPLY);
    tx.run_script(&SAVEPOINT_RELAY_APPLY, deadline)
        .await
        .map_err(BrokerError::from)?;

    let apply_res = match &decoded {
        DecodedCallerCommand::TaskSend(item) => {
            apply_send_items_on_tx(
                tx,
                log,
                std::slice::from_ref(item.as_ref()),
                SendMode::Repeat,
                SendTxPolicy::EngineTransaction,
                deadline,
            )
            .await
        }
        DecodedCallerCommand::TaskRerun(rerun_cmd) => {
            if let Some(refusal) = verify_rerun_source_in_tx(tx, log, rerun_cmd, deadline).await? {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                let (answer_code, answer_detail) = encode_refused_answer(&refusal)?;
                return Ok(InnerTxApplyResult::Refused {
                    answer_code,
                    answer_detail,
                });
            }
            let lineage = RerunLineage {
                rerun_of_task_run_id: rerun_cmd.source_task_run_id,
                rerun_root_task_run_id: rerun_cmd.rerun_root_task_run_id,
            };
            apply_rerun_item_on_tx(
                tx,
                log,
                &rerun_cmd.send,
                lineage,
                SendMode::Repeat,
                SendTxPolicy::EngineTransaction,
                deadline,
            )
            .await
        }
        DecodedCallerCommand::TaskSendBatch(batch) => {
            apply_send_items_on_tx(
                tx,
                log,
                &batch.items,
                SendMode::Repeat,
                SendTxPolicy::EngineTransaction,
                deadline,
            )
            .await
        }
    };

    match apply_res {
        Ok(applied) => {
            log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
            tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
                .await
                .map_err(BrokerError::from)?;
            let (answer_code, answer_detail) = match &decoded {
                DecodedCallerCommand::TaskRerun(rerun_cmd) => {
                    let Some(first_item) = applied.answer.items.first() else {
                        return Err(RelayError::Outbox(OutboxError::CorruptCommandRecord {
                            reason: "task rerun apply produced no outcome".to_owned(),
                        }));
                    };
                    encode_task_rerun_applied_answer(
                        rerun_cmd.source_task_run_id,
                        rerun_cmd.rerun_root_task_run_id,
                        first_item,
                    )?
                }
                _ => encode_applied_answer(kind, &applied.answer)?,
            };
            let poke_notices = !applied.notice_routes.is_empty() || applied.state7_drained > 0;
            Ok(InnerTxApplyResult::Applied {
                answer_code,
                answer_detail,
                poke_notices,
            })
        }
        Err(send_err) => match classify_relay_apply_error(&send_err) {
            RelayApplyDisposition::TerminalRefusal(refusal) => {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                let (answer_code, answer_detail) = encode_refused_answer(&refusal)?;
                Ok(InnerTxApplyResult::Refused {
                    answer_code,
                    answer_detail,
                })
            }
            RelayApplyDisposition::Transient => Ok(InnerTxApplyResult::Transient),
        },
    }
}

async fn verify_rerun_source_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    rerun_cmd: &TaskRerunCommandPayload,
    deadline: WorkDeadline,
) -> Result<Option<CallRefusedAtApply>, RelayError> {
    let source_id = rerun_cmd.source_task_run_id;
    let Some(family) = retention_family_of_task_run_id(source_id) else {
        return Ok(Some(CallRefusedAtApply::RunNotFound {
            target_id: source_id,
        }));
    };

    let live_rows = query_in(
        tx,
        log,
        &RELAY_CHECK_RERUN_SOURCE_LIVE
            .bind()
            .value(&source_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    if !live_rows.is_empty() {
        return Ok(Some(CallRefusedAtApply::RerunSourceNotEnded {
            source_task_run_id: source_id,
        }));
    }

    let family_code = family.as_i16();
    let class_rows = query_in(
        tx,
        log,
        &RELAY_LOAD_FAMILY_CLASSES
            .bind()
            .value(&family_code)
            .value(&rerun_cmd.source_retention_class_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    for row in &class_rows {
        let class_id: i16 = column(row, &RELAY_LOAD_FAMILY_CLASSES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let kind: i16 =
            column(row, &RELAY_LOAD_FAMILY_CLASSES, "kind").map_err(BrokerError::from)?;
        let leaf_days: Option<i16> =
            column(row, &RELAY_LOAD_FAMILY_CLASSES, "leaf_days").map_err(BrokerError::from)?;
        let meta = match kind {
            1 => {
                let Some(days) = leaf_days.and_then(|d| u16::try_from(d).ok()) else {
                    continue;
                };
                RetentionClassMeta::Period { leaf_days: days }
            }
            2 => RetentionClassMeta::Forever,
            _ => continue,
        };

        let ends_leaf = retention_leaf_name("horsies_task_run_ends", source_id, class_id, meta)?;
        let sql = format!(
            "SELECT outcome FROM {ends_leaf} WHERE task_run_id = $1 AND retention_class_id = $2"
        );
        log.log_script(&SAVEPOINT_RELAY_LEAF);
        tx.run_script(&SAVEPOINT_RELAY_LEAF, deadline)
            .await
            .map_err(BrokerError::from)?;
        match query_unnamed_in(
            tx,
            log,
            "relay_probe_rerun_source_end",
            &sql,
            &[ParameterType::Uuid, ParameterType::Int2],
            &[&source_id, &class_id],
            deadline,
        )
        .await
        {
            Ok(rows) => {
                log.log_script(&RELEASE_SAVEPOINT_RELAY_LEAF);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_LEAF, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                if let Some(end_row) = rows.first() {
                    let outcome: i16 = end_row.try_get("outcome").map_err(|cause| {
                        BrokerError::RowDecode(RowDecodeError::Column {
                            statement: "relay_probe_rerun_source_end",
                            column: "outcome",
                            cause,
                        })
                    })?;
                    if outcome == 1 {
                        return Ok(Some(CallRefusedAtApply::RerunSourceCompleted {
                            source_task_run_id: source_id,
                        }));
                    }
                    return Ok(None);
                }
            }
            Err(failure) if is_undefined_table(&failure) => {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_LEAF);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_LEAF, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_RELAY_LEAF);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_LEAF, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                missing_leaf_classes.insert(class_id);
            }
            Err(failure) => return Err(BrokerError::from(failure).into()),
        }
    }

    let range_rows = query_in(
        tx,
        log,
        &RELAY_PROBE_COVERING_RANGES
            .bind()
            .value(&family_code)
            .value(&rerun_cmd.source_retention_class_id)
            .value(&source_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut observations = Vec::with_capacity(range_rows.len());
    for row in &range_rows {
        let cid: i16 = column(row, &RELAY_PROBE_COVERING_RANGES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let state: i16 =
            column(row, &RELAY_PROBE_COVERING_RANGES, "state").map_err(BrokerError::from)?;
        let purged_at: Option<DateTime<Utc>> =
            column(row, &RELAY_PROBE_COVERING_RANGES, "purged_at").map_err(BrokerError::from)?;
        observations.push(RangeAbsenceObservation {
            retention_class_id: cid,
            state,
            purged_at,
            leaf_missing_42p01: missing_leaf_classes.contains(&cid),
        });
    }

    match classify_covering_ranges(&observations) {
        TaskAbsenceReason::RunDroppedByRetention => {
            Ok(Some(CallRefusedAtApply::RunDroppedByRetention {
                target_id: source_id,
            }))
        }
        TaskAbsenceReason::RunNotFound | TaskAbsenceReason::RunNotFoundMayStillCommit => {
            Ok(Some(CallRefusedAtApply::RunNotFound {
                target_id: source_id,
            }))
        }
    }
}

fn classify_relay_apply_error(err: &SendTaskError) -> RelayApplyDisposition {
    match err {
        SendTaskError::KeyConflict {
            item_index,
            key_digest,
            existing_task_run_id,
            existing_end_kind,
            kept_until,
        } => RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::KeyConflict {
            item_index: u32::try_from(*item_index).unwrap_or(0),
            key_digest: *key_digest,
            existing_task_run_id: *existing_task_run_id,
            existing_end_kind: *existing_end_kind,
            kept_until: *kept_until,
        }),
        SendTaskError::RunLimitFull {
            item_index,
            run_limit_id,
            limit_key_digest,
            ..
        } => RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::RunLimitFull {
            item_index: u32::try_from(*item_index).unwrap_or(0),
            run_limit_id: *run_limit_id,
            limit_key_digest: *limit_key_digest,
        }),
        SendTaskError::IdRangeNotOpen {
            item_index,
            retention_class_id,
            range_id: Some(rid),
        } => RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::IdRangeClosed {
            item_index: u32::try_from(*item_index).unwrap_or(0),
            retention_class_id: *retention_class_id,
            range_id: *rid,
        }),
        SendTaskError::IdRangeNotOpen { range_id: None, .. } => {
            // Partition coverage for this future timestamp has not been created
            // yet: keep the command queued for a later relay pass.
            RelayApplyDisposition::Transient
        }
        SendTaskError::TaskRunIdConflict { task_run_id } => {
            RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::TaskRunIdConflict {
                task_run_id: *task_run_id,
            })
        }
        SendTaskError::OutcomeUnknown { .. } | SendTaskError::Broker(_) => {
            RelayApplyDisposition::Transient
        }
        other => {
            if let Some(code) = other.deploy_code() {
                return RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::DeployRefused {
                    item_index: item_index_of(other),
                    code,
                });
            }
            if let Some(code) = other.invalid_call_code() {
                return RelayApplyDisposition::TerminalRefusal(
                    CallRefusedAtApply::InvalidCallRefused {
                        item_index: item_index_of(other),
                        code,
                    },
                );
            }
            RelayApplyDisposition::Transient
        }
    }
}

fn item_index_of(err: &SendTaskError) -> u32 {
    let idx = match err {
        SendTaskError::ValueOverRegisteredLimit { item_index, .. }
        | SendTaskError::ClientClockSkewTooLarge { item_index, .. }
        | SendTaskError::DueTimeOverMaximum { item_index, .. }
        | SendTaskError::DeadlineNotAfterDueTime { item_index, .. }
        | SendTaskError::RetentionClassNotRegistered { item_index, .. }
        | SendTaskError::IdRangeNotOpen { item_index, .. }
        | SendTaskError::TaskNotRegistered { item_index, .. }
        | SendTaskError::TaskNotQueued { item_index, .. }
        | SendTaskError::QueueNotRegistered { item_index, .. }
        | SendTaskError::QueueNotServedForTaskMode { item_index, .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { item_index, .. }
        | SendTaskError::KeyConflict { item_index, .. }
        | SendTaskError::RunLimitFull { item_index, .. } => *item_index,
        SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::BatchTooLarge { .. }
        | SendTaskError::TaskRunIdConflict { .. }
        | SendTaskError::OutcomeUnknown { .. }
        | SendTaskError::Broker(_) => 0,
    };
    u32::try_from(idx).unwrap_or(0)
}

fn is_transient_relay_failure(err: &BrokerError) -> bool {
    err.is_retryable()
}

// Keep RowDecodeError cleanly imported if callers match on RelayError::Broker.
#[allow(dead_code)]
fn _shape_err(statement: &'static str, reason: String) -> RowDecodeError {
    RowDecodeError::Shape { statement, reason }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::broker::enqueue_task::send_task;
    use crate::broker::outbox::{
        call_answer_horsies, call_answer_outbox, ensure_app_outbox_schema, outbox_send_batch_in_tx,
        outbox_send_in_tx, send_batch_in_caller_tx, send_in_caller_tx, AppliedCommandOutcome,
        BatchAppliedItem, CallAnswerOutcome, CallerBatchOutcome, CallerSendOutcome,
    };
    use crate::broker::pools::session_core_pool_for_test_url;
    use crate::core::config::app_databases::AppDatabaseName;
    use crate::core::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, DeclaredRunLimit, PrepareSendConfig,
        TaskSendBatch, TaskSendDue, TaskSendItem,
    };
    use crate::core::task::SendOnce;
    use crate::test_support::{sql, task_send_fixture::TaskSendFixture, TestDatabase};

    fn make_item(
        task_name: &str,
        run_id: Uuid,
        retention_class_id: i16,
        input: &[u8],
        now: DateTime<Utc>,
    ) -> TaskSendItem {
        let mut item = TaskSendItem::new(task_name, retention_class_id, input.to_vec());
        item.task_run_id = Some(run_id);
        item.priority = 50;
        item.max_attempts = 3;
        item.sent_at = Some(now);
        item.due = TaskSendDue::Immediate;
        item
    }

    fn prepare_one(item: &TaskSendItem) -> crate::core::history::enqueue::PreparedTaskSend {
        prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare task send")
    }

    #[tokio::test]
    async fn same_db_held_keyed_send_once_forever_and_batch_relay_end_to_end() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;

        // 1. Keyed send with Once.forever (keep = None).
        let run_id = fx.mint_id_at_db_now().await;
        let mut spec = make_item(
            "plain_task",
            run_id,
            fx.period_14d_class,
            b"{\"order\":1}",
            now,
        );
        spec.once = Some(SendOnce::forever("order-forever-1").expect("valid key"));
        let item = prepare_one(&spec);

        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline)
            .await
            .expect("checkout");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let deferred = send_in_caller_tx(
            &mut tx,
            StatementLog::Off,
            db_name.clone(),
            &item,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold keyed send");
        let call1 = match deferred {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("keyed send must be held"),
        };
        tx.commit(deadline).await.expect("commit held send");

        // Verify relay notice was owed.
        let owed_count: i64 = sql::query_scalar(
            "SELECT count(*) FROM horsies_notice_outbox \
             WHERE channel = 'horsies_relay' AND payload = 'command'",
        )
        .fetch_one(&fx.pool)
        .await
        .expect("count relay notices");
        assert!(owed_count >= 1);

        // Before relay: CallAnswerOutcome::NotYetApplied.
        assert_eq!(
            call_answer_horsies(&fx.core, StatementLog::Off, &db_name, &call1)
                .await
                .expect("call_answer before relay"),
            CallAnswerOutcome::NotYetApplied
        );

        // Advance clock by 20 minutes (> MAX_CLIENT_CLOCK_SKEW_SECS = 300s) to
        // prove the relay applies with SendMode::Repeat (no skew rejection!).
        let _ = fx.advance_clock(Duration::from_secs(20 * 60)).await;

        let report = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
            .await
            .expect("relay same-db command");
        assert_eq!(report.applied, 1);
        assert_eq!(report.refused, 0);

        // After relay: Applied(TaskSent) and idempotency key has keep = NULL (Once.forever).
        assert_eq!(
            call_answer_horsies(&fx.core, StatementLog::Off, &db_name, &call1)
                .await
                .expect("call_answer after relay"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent {
                task_run_id: run_id,
            })
        );
        let key_keep_is_null: bool = sql::query_scalar(
            "SELECT keep IS NULL FROM horsies_idempotency_keys WHERE subject_id = $1",
        )
        .bind(run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("verify Once.forever keep IS NULL");
        assert!(key_keep_is_null);

        // 2. Identical held keyed send replays cleanly via relay (KeyReplayed).
        let now2 = fx.db_now().await;
        let dup_id = fx.mint_id_at_db_now().await;
        let mut dup_spec = make_item(
            "plain_task",
            dup_id,
            fx.period_14d_class,
            b"{\"order\":1}",
            now2,
        );
        dup_spec.once = Some(SendOnce::forever("order-forever-1").expect("valid key"));
        let dup_item = prepare_one(&dup_spec);
        let mut tx_dup = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin dup");
        let call_dup = match send_in_caller_tx(
            &mut tx_dup,
            StatementLog::Off,
            db_name.clone(),
            &dup_item,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold dup send")
        {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("keyed send must be held"),
        };
        tx_dup.commit(deadline).await.expect("commit dup");

        let dup_report =
            relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
                .await
                .expect("relay dup");
        assert_eq!(dup_report.replayed, 1);
        assert_eq!(
            call_answer_horsies(&fx.core, StatementLog::Off, &db_name, &call_dup)
                .await
                .expect("call_answer dup"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskKeyReplayed {
                task_run_id: run_id,
                end_kind: None,
                kept_until: None,
            })
        );

        // 3. Held keyed batch (kind = 7) with one fresh keyed item and one unkeyed item.
        let b_id1 = fx.mint_id_at_db_now().await;
        let b_id2 = fx.mint_id_at_db_now().await;
        let mut b_spec1 = make_item(
            "plain_task",
            b_id1,
            fx.period_14d_class,
            b"{\"batch\":1}",
            now2,
        );
        b_spec1.once = Some(SendOnce::new("batch-key-1", 3_600).expect("valid key"));
        let b_spec2 = make_item(
            "plain_task",
            b_id2,
            fx.period_14d_class,
            b"{\"batch\":2}",
            now2,
        );
        let batch = prepare_task_send_batch(
            &TaskSendBatch::new(vec![b_spec1, b_spec2]),
            &PrepareSendConfig::default(),
        )
        .expect("prepare batch");

        let mut tx_b = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin batch");
        let call_batch = match send_batch_in_caller_tx(
            &mut tx_b,
            StatementLog::Off,
            db_name.clone(),
            &batch,
            None,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold keyed batch")
        {
            CallerBatchOutcome::Deferred { call, .. } => call,
            CallerBatchOutcome::Written { .. } => panic!("keyed batch must be held"),
        };
        tx_b.commit(deadline).await.expect("commit batch");

        let batch_report =
            relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
                .await
                .expect("relay batch");
        assert_eq!(batch_report.applied, 1);
        assert_eq!(
            call_answer_horsies(&fx.core, StatementLog::Off, &db_name, &call_batch)
                .await
                .expect("call_answer batch"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskBatchApplied {
                item_count: 2,
                sent_count: 2,
                replayed_count: 0,
                items: Some(vec![
                    BatchAppliedItem {
                        task_run_id: b_id1,
                        replayed: false,
                    },
                    BatchAppliedItem {
                        task_run_id: b_id2,
                        replayed: false,
                    },
                ]),
            })
        );
    }

    #[tokio::test]
    async fn same_db_relay_records_key_conflict_and_run_limit_full_as_call_refused_at_apply() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;
        let whole_limit = DeclaredRunLimit::whole("refuse_whole");
        let whole_key = whole_limit.limit_key_digest;

        // Seed an existing keyed run so a conflicting held send hits KeyConflict.
        let holder_key_run = fx.mint_id_at_db_now().await;
        let mut seed_key_spec = make_item(
            "plain_task",
            holder_key_run,
            fx.period_14d_class,
            b"{\"payload\":\"original\"}",
            now,
        );
        seed_key_spec.once = Some(SendOnce::new("conflict-key", 3_600).expect("valid key"));
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            None,
            &prepare_one(&seed_key_spec),
            SendMode::Fresh,
        )
        .await
        .expect("seed key holder");

        // Seed refuse_whole (max_open = 1) so a held keyed send on refuse_whole_task
        // hits RunLimitFull at relay apply time.
        let mut seed_limit_spec = make_item(
            "refuse_whole_task",
            fx.mint_id_at_db_now().await,
            fx.period_14d_class,
            b"{\"holder\":1}",
            now,
        );
        seed_limit_spec.declared_run_limit = Some(whole_limit.clone());
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            None,
            &prepare_one(&seed_limit_spec),
            SendMode::Fresh,
        )
        .await
        .expect("fill refuse_whole limit");

        // Hold both conflicting commands in caller transactions.
        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline)
            .await
            .expect("checkout");

        let conflict_id = fx.mint_id_at_db_now().await;
        let mut conflict_spec = make_item(
            "plain_task",
            conflict_id,
            fx.period_14d_class,
            b"{\"payload\":\"different\"}",
            now,
        );
        conflict_spec.once = Some(SendOnce::new("conflict-key", 3_600).expect("valid key"));
        let mut tx1 = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin tx1");
        let call_conflict = match send_in_caller_tx(
            &mut tx1,
            StatementLog::Off,
            db_name.clone(),
            &prepare_one(&conflict_spec),
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold conflict send")
        {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("expected held"),
        };
        tx1.commit(deadline).await.expect("commit tx1");

        let full_id = fx.mint_id_at_db_now().await;
        let mut full_spec = make_item(
            "refuse_whole_task",
            full_id,
            fx.period_14d_class,
            b"{\"wants_place\":true}",
            now,
        );
        full_spec.once = Some(SendOnce::new("limit-full-key", 3_600).expect("valid key"));
        full_spec.declared_run_limit = Some(whole_limit);
        let mut tx2 = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin tx2");
        let call_full = match send_in_caller_tx(
            &mut tx2,
            StatementLog::Off,
            db_name.clone(),
            &prepare_one(&full_spec),
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold full send")
        {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("expected held"),
        };
        tx2.commit(deadline).await.expect("commit tx2");

        // Relay both in a bounded pass -> both recorded as Refused (answer = 3).
        let report = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
            .await
            .expect("relay refusals");
        assert_eq!(report.refused, 2);
        assert_eq!(report.applied, 0);

        match call_answer_horsies(&fx.core, StatementLog::Off, &db_name, &call_conflict)
            .await
            .expect("call_answer conflict")
        {
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict {
                existing_task_run_id,
                ..
            }) => assert_eq!(existing_task_run_id, holder_key_run),
            other => panic!("expected KeyConflict refusal, got {other:?}"),
        }

        match call_answer_horsies(&fx.core, StatementLog::Off, &db_name, &call_full)
            .await
            .expect("call_answer full")
        {
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::RunLimitFull {
                run_limit_id,
                limit_key_digest,
                ..
            }) => {
                assert_eq!(run_limit_id, fx.ids.run_limits["refuse_whole"]);
                assert_eq!(limit_key_digest, whole_key);
            }
            other => panic!("expected RunLimitFull refusal, got {other:?}"),
        }

        // Neither refused command created a task run.
        let leaked: i64 =
            sql::query_scalar("SELECT count(*) FROM horsies_task_runs WHERE id = ANY($1::uuid[])")
                .bind(vec![conflict_id, full_id])
                .fetch_one(&fx.pool)
                .await
                .expect("count leaked runs");
        assert_eq!(leaked, 0);
    }

    #[tokio::test]
    async fn separate_app_db_relay_bounded_batch_and_crash_replay_idempotency() {
        let fx = TaskSendFixture::new().await;
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 6);
        ensure_app_outbox_schema(&app_pool, StatementLog::Off)
            .await
            .expect("install horsies_app_outbox");
        let db_name = AppDatabaseName::parse("orders_app").expect("valid db name");
        let now = fx.db_now().await;

        // Insert 3 commands with strictly increasing UUIDv7 timestamps so
        // `(queued_at, command_id)` ordering is deterministic (1 < 2 < 3):
        //   1. Single task send (we will simulate crash after horsies commit, before app-DB delete!)
        //   2. Single keyed send with Once.forever
        //   3. 2-item batch send
        let base_ms = now.timestamp_millis();
        let id1 =
            crate::core::history::identity::uuid7::mint_task_id_at(base_ms).expect("mint id1");
        let item1 = prepare_one(&make_item(
            "plain_task",
            id1,
            fx.period_14d_class,
            b"{\"step\":1}",
            now,
        ));

        let id2 = crate::core::history::identity::uuid7::mint_task_id_at(base_ms + 1_000)
            .expect("mint id2");
        let mut spec2 = make_item("plain_task", id2, fx.period_14d_class, b"{\"step\":2}", now);
        spec2.once = Some(SendOnce::forever("outbox-forever-key").expect("valid key"));
        let item2 = prepare_one(&spec2);

        let id3a = crate::core::history::identity::uuid7::mint_task_id_at(base_ms + 2_000)
            .expect("mint id3a");
        let id3b = crate::core::history::identity::uuid7::mint_task_id_at(base_ms + 2_001)
            .expect("mint id3b");
        let batch3 = prepare_task_send_batch(
            &TaskSendBatch::new(vec![
                make_item(
                    "plain_task",
                    id3a,
                    fx.period_14d_class,
                    b"{\"step\":\"3a\"}",
                    now,
                ),
                make_item(
                    "plain_task",
                    id3b,
                    fx.period_14d_class,
                    b"{\"step\":\"3b\"}",
                    now,
                ),
            ]),
            &PrepareSendConfig::default(),
        )
        .expect("prepare outbox batch");

        let app_deadline = app_pool.caller_work_deadline();
        let mut app_conn = checkout_batch(&app_pool, &FETCH_APP_OUTBOX_BATCH, app_deadline)
            .await
            .expect("checkout app conn");
        let mut app_tx = app_conn
            .begin(IsolationLevel::ReadCommitted, app_deadline)
            .await
            .expect("begin app tx");
        let call1 = outbox_send_in_tx(
            &mut app_tx,
            StatementLog::Off,
            db_name.clone(),
            &item1,
            app_deadline,
        )
        .await
        .expect("outbox send 1");
        let call2 = outbox_send_in_tx(
            &mut app_tx,
            StatementLog::Off,
            db_name.clone(),
            &item2,
            app_deadline,
        )
        .await
        .expect("outbox send 2");
        let call3 = outbox_send_batch_in_tx(
            &mut app_tx,
            StatementLog::Off,
            db_name.clone(),
            &batch3,
            None,
            app_deadline,
        )
        .await
        .expect("outbox batch 3");
        app_tx.commit(app_deadline).await.expect("commit app tx");

        // Advance horsies clock past skew bound (15 minutes) to prove relay uses Repeat mode.
        let _ = fx.advance_clock(Duration::from_secs(15 * 60)).await;

        // Deterministic crash-replay test on command 1:
        // Step A: fetch row 1 and apply it to horsies DB (commits state = 2 + task run).
        // Step B: SIMULATE WORKER CRASH — DO NOT delete from horsies_app_outbox!
        let fetched = fetch_app_outbox_batch(&app_pool, StatementLog::Off, 1)
            .await
            .expect("fetch first outbox row");
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].command_id, id1);
        let first_apply =
            apply_outbox_row_to_horsies(&fx.core, StatementLog::Off, None, None, &fetched[0])
                .await
                .expect("apply row 1 before simulated crash");
        assert_eq!(first_apply, OutboxApplyOutcome::Applied);

        // Verify horsies_app_outbox STILL has row 1 (crash before delete), and
        // call_answer_outbox sees NotYetApplied while outbox row remains.
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &db_name, &call1)
                .await
                .expect("call_answer during crash window"),
            CallAnswerOutcome::NotYetApplied
        );

        // Step C: bounded pass of limit = 2 runs after restart:
        // - Row 1 sees existing state = 2 on horsies DB -> AlreadyApplied (no duplicate!), deletes outbox row 1.
        // - Row 2 applies normally (Once.forever) and deletes outbox row 2.
        // - Row 3 stays queued for the next pass (bounded batch!).
        let pass1 = relay_app_outbox(&fx.core, &app_pool, StatementLog::Off, None, None, 2)
            .await
            .expect("relay pass 1 after crash");
        assert_eq!(pass1.already_applied_cleaned, 1);
        assert_eq!(pass1.applied, 1);
        assert_eq!(pass1.refused, 0);

        // Row 3 is still pending before pass 2.
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &db_name, &call3)
                .await
                .expect("call_answer batch 3 before pass 2"),
            CallAnswerOutcome::NotYetApplied
        );

        // Pass 2 drains row 3 via relay_all_sources.
        let pass2 = relay_all_sources(
            &fx.core,
            &[&app_pool],
            StatementLog::Off,
            None,
            None,
            RELAY_BATCH,
        )
        .await
        .expect("relay pass 2");
        assert_eq!(pass2.applied, 1);
        assert_eq!(pass2.already_applied_cleaned, 0);

        // App-DB outbox is now completely empty.
        let remaining = fetch_app_outbox_batch(&app_pool, StatementLog::Off, RELAY_BATCH)
            .await
            .expect("verify outbox drained");
        assert!(remaining.is_empty());

        // Exact single copy of every task run in horsies DB (zero duplicates!).
        let total_runs: i64 =
            sql::query_scalar("SELECT count(*) FROM horsies_task_runs WHERE id = ANY($1::uuid[])")
                .bind(vec![id1, id2, id3a, id3b])
                .fetch_one(&fx.pool)
                .await
                .expect("count applied runs");
        assert_eq!(total_runs, 4);

        // call_answer_outbox returns exact applied outcomes for all 3 calls.
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &db_name, &call1)
                .await
                .expect("call_answer 1"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent { task_run_id: id1 })
        );
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &db_name, &call2)
                .await
                .expect("call_answer 2"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent { task_run_id: id2 })
        );
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &db_name, &call3)
                .await
                .expect("call_answer 3"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskBatchApplied {
                item_count: 2,
                sent_count: 2,
                replayed_count: 0,
                items: Some(vec![
                    BatchAppliedItem {
                        task_run_id: id3a,
                        replayed: false,
                    },
                    BatchAppliedItem {
                        task_run_id: id3b,
                        replayed: false,
                    },
                ]),
            })
        );

        // 4. Separate app-DB outbox refusal (KeyConflict) commits state = 2,
        //    answer = 3 on horsies DB, deletes app-DB outbox row, and returns
        //    CallAnswerOutcome::RefusedAtApply(KeyConflict).
        let now_conflict = fx.db_now().await;
        let conflict_id = fx.mint_id_at_db_now().await;
        let mut conflict_spec = make_item(
            "plain_task",
            conflict_id,
            fx.period_14d_class,
            b"{\"step\":\"conflicting-payload\"}",
            now_conflict,
        );
        conflict_spec.once = Some(SendOnce::forever("outbox-forever-key").expect("valid key"));
        let conflict_item = prepare_one(&conflict_spec);

        let mut tx_conflict = app_conn
            .begin(IsolationLevel::ReadCommitted, app_deadline)
            .await
            .expect("begin app conflict tx");
        let call_conflict = outbox_send_in_tx(
            &mut tx_conflict,
            StatementLog::Off,
            db_name.clone(),
            &conflict_item,
            app_deadline,
        )
        .await
        .expect("insert conflicting outbox send");
        tx_conflict
            .commit(app_deadline)
            .await
            .expect("commit app conflict tx");

        let conflict_report = relay_app_outbox(
            &fx.core,
            &app_pool,
            StatementLog::Off,
            None,
            None,
            RELAY_BATCH,
        )
        .await
        .expect("relay app conflict");
        assert_eq!(conflict_report.refused, 1);
        assert!(
            fetch_app_outbox_batch(&app_pool, StatementLog::Off, RELAY_BATCH)
                .await
                .expect("check outbox empty after refusal")
                .is_empty()
        );

        match call_answer_outbox(
            &fx.core,
            &app_pool,
            StatementLog::Off,
            &db_name,
            &call_conflict,
        )
        .await
        .expect("call_answer outbox conflict")
        {
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict {
                existing_task_run_id,
                ..
            }) => assert_eq!(existing_task_run_id, id2),
            other => panic!("expected outbox KeyConflict refusal, got {other:?}"),
        }
    }
}
