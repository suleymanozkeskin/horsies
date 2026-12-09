//! Durable database step execution (`kind = 3`, `invocation = 3`) on the
//! horsies database, with `SET LOCAL` statement/lock timeouts,
//! `pg_cancel_backend` backend cancellation, savepoint rollback on declared
//! errors, and atomic caller-transaction task sends. A database step never
//! runs on a separate app database: its writes and its end commit in one
//! transaction.
//!
//! Safety & time-bound guarantees:
//! 1. **Pre-flight zero-budget refusal**: computes `remaining_ms = min(step_timeout,
//!    wake_up_remaining)`. If `remaining_ms < 1`, refuses BEFORE `BEGIN` (because
//!    PostgreSQL `SET LOCAL statement_timeout = '0ms'` disables timeouts!).
//! 2. **Server-side bounds + backend cancel**: immediately after `BEGIN`, captures
//!    `pg_backend_pid()`, applies `SET LOCAL statement_timeout = '<remaining_ms>ms'`
//!    and `SET LOCAL lock_timeout = '<remaining_ms>ms'`, and arms a watchdog that
//!    executes `SELECT pg_cancel_backend($pid)` on a control connection whenever
//!    the step budget, `WAKE_UP_TIME_LIMIT`, or external cancel fires while user
//!    SQL is running or blocked on a row lock.
//! 3. **Same-database Transaction C**: user SQL + caller-tx task sends +
//!    `horsies_task_runs` (`invocation = 3`) + `horsies_end_task_run_batch` +
//!    `horsies_workflow_run_steps` + `horsies_workflow_run_step_outcomes` commit
//!    atomically in ONE PostgreSQL transaction. Declared errors or step-own
//!    timeouts roll back to `SAVEPOINT horsies_db_step_body` so zero user SQL
//!    or task sends survive while the failed step is recorded cleanly.
//!    `WAKE_UP_TIME_LIMIT` or unhandled interruption rolls back the entire
//!    transaction (zero user SQL, zero step row, zero attempt row, zero code 22).

use crate::workflow_engine::durable::step_definitions::{require_step_listed_on, StepDefinition};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, execute_unnamed_in, query_in, query_on, query_unnamed_in,
    roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::outbox::{send_in_caller_tx, CallerSendOutcome, OutboxError};
use crate::broker::terminalization::{
    end_direct_step_task_in_tx, DirectStepTaskEnd, EndTaskRunItemOutcome,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{AttemptEndedBy, BuiltInCode, RunEndKind, SeatEndCode};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::LOCK_NS_WORKFLOW_RUN;
use crate::core::history::enqueue::PreparedTaskSend;
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, ValueCodec, ValueCodecError,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, SqlScript, StatementFailure, Transaction,
    TypedStatement, WorkDeadline,
};
use crate::worker::executor::protocol::WakeUpPhase;
use crate::worker::executor::wake_up_host::WakeUpPhaseTracker;
use crate::workflow_engine::args_merge::encode_step_error_envelope;
use crate::workflow_engine::durable::step_hooks::read_declared_step_hook_plan_in;
use crate::workflow_engine::durable::{
    lookup_error_code_id_in, DurableBodyError, DurableStepMetadata,
};
use crate::workflow_engine::graph_runtime::mint_step_task_run_id;
use crate::workflow_engine::hooks::model::DeclaredEndHooks;
use crate::workflow_engine::hooks::steps::StepHookPlan;
use crate::workflow_engine::quarantine::{
    DetailTarget, QuarantineDetail, StepDefinitionMiss, UnreadableRecord,
};

static READ_PG_BACKEND_PID: TypedStatement = TypedStatement::new(
    "durable_db_step_pg_backend_pid",
    "SELECT pg_backend_pid() AS pid",
    &[],
);

static CANCEL_PG_BACKEND_STMT: TypedStatement = TypedStatement::new(
    "durable_db_step_pg_cancel_backend",
    "SELECT pg_cancel_backend($1) AS cancelled",
    &[ParameterType::Int4],
);

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "durable_db_step_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static READ_DB_NOW: TypedStatement = TypedStatement::new(
    "durable_db_step_read_db_now",
    "SELECT horsies_now() AS db_now",
    &[],
);

static LOOKUP_TASK_NAME_META: TypedStatement = TypedStatement::new(
    "durable_db_step_lookup_task_name",
    "SELECT task_name_id, options_id \
     FROM horsies_task_names \
     WHERE name = $1",
    &[ParameterType::Text],
);

static INSERT_DB_STEP_TASK_RUN_WITH_FEED: TypedStatement = TypedStatement::new(
    "durable_db_step_insert_task_run_with_feed",
    "WITH ins AS ( \
         INSERT INTO horsies_task_runs ( \
             id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
             key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, \
             options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, \
             skipped_before, priority, max_attempts, retention_class_id, origin, \
             hook_index, fired_by, deadline_scope, invocation, input, \
             trace_carrier, key_text \
         ) VALUES ( \
             $1, $2, NULL, NULL, NULL, \
             NULL, NULL, NULL, NULL, NULL, \
             $3, $3, NULL, $4, NULL, \
             $5, $6, NULL, NULL, NULL, \
             NULL, 50::smallint, $7, $8, 4::smallint, \
             NULL, NULL, NULL, 3::smallint, $9, \
             NULL, NULL \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at \
     ) \
     INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies_feed_pending_seq'), \
         1::smallint, \
         horsies_feed_event( \
             1::smallint, \
             ins.id, \
             ins.workflow_run_id, \
             ins.origin, \
             ins.invocation, \
             ins.task_name_id::bigint, \
             ins.sent_at, \
             NULL::bytea, \
             NULL::text \
         ) \
     FROM ins",
    &[
        ParameterType::Uuid,        // $1 id
        ParameterType::Uuid,        // $2 workflow_run_id
        ParameterType::Timestamptz, // $3 sent_at / due_at
        ParameterType::Int4,        // $4 task_name_id
        ParameterType::Int4,        // $5 options_id
        ParameterType::Int4,        // $6 step_seq
        ParameterType::Int2,        // $7 max_attempts
        ParameterType::Int2,        // $8 retention_class_id
        ParameterType::Bytea,       // $9 input
    ],
);

const SAVEPOINT_NAME: &str = "horsies_db_step_body";

static ROLLBACK_SAVEPOINT_SCRIPT: SqlScript = SqlScript::new(
    "durable_db_step_rollback_savepoint",
    "ROLLBACK TO SAVEPOINT horsies_db_step_body",
);

const WATCHDOG_NONE: u8 = 0;
const WATCHDOG_STEP_TIMEOUT: u8 = 1;
const WATCHDOG_WAKE_UP_LIMIT: u8 = 2;

// ---------------------------------------------------------------------------
// Public configuration, target, handle, and outcome types
// ---------------------------------------------------------------------------

/// Where a durable database step (`kind = 3`, `invocation = 3`) runs: the
/// horsies database, in one atomic Transaction C.
#[derive(Clone)]
pub struct DatabaseStepTarget {
    pub pool: Arc<CorePool>,
    /// The app database entry on the horsies database: the step's task sends
    /// are caller's-transaction calls of it.
    pub app_database: AppDatabaseName,
}

/// Configuration for one durable database step execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseStepConfig {
    /// Total attempts allowed (`1..=32,767`).
    pub max_attempts: i16,
    /// Optional per-step timeout bound; effective timeout is always
    /// `min(step_timeout, remaining_wake_up_time_limit)`.
    pub step_timeout: Option<Duration>,
    /// Cluster `stored_value_limit` in bytes.
    pub stored_value_limit: usize,
}

impl Default for DatabaseStepConfig {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            step_timeout: None,
            stored_value_limit: crate::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES as usize,
        }
    }
}

/// Request describing one live durable database step execution.
#[derive(Debug, Clone)]
pub struct DatabaseStepRequest {
    pub workflow_run_id: Uuid,
    /// The version of the run: its `step_definitions` must list the task.
    pub workflow_version_id: i32,
    pub root_workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub wake_up_claimed_at: DateTime<Utc>,
    pub segment: i32,
    pub step_seq: i32,
    pub task_name: String,
    pub plain_input: Vec<u8>,
    pub input_digest: Uuid,
    pub config: DatabaseStepConfig,
    /// The step's end hooks, written with the step row in the transaction
    /// that writes the step's end.
    pub end_hooks: DeclaredEndHooks,
}

/// Transaction handle passed to durable database step user code.
///
/// Wraps the active PostgreSQL transaction with `SET LOCAL statement_timeout`
/// and `SET LOCAL lock_timeout` already applied inside `SAVEPOINT horsies_db_step_body`,
/// and exposes atomic caller-transaction task sends (`send_task`).
pub struct DatabaseStepTx<'a, 'tx> {
    tx: &'a mut Transaction<'tx>,
    log: StatementLog,
    deadline: WorkDeadline,
    backend_pid: i32,
    remaining_ms: u64,
    /// The app database entry on the horsies database whose calls the
    /// step's task sends are.
    app_database: AppDatabaseName,
}

impl<'a, 'tx> DatabaseStepTx<'a, 'tx> {
    /// Returns the underlying PostgreSQL transaction for direct user SQL.
    pub fn tx(&mut self) -> &mut Transaction<'tx> {
        self.tx
    }

    /// PostgreSQL backend PID (`pg_backend_pid()`) of this transaction.
    pub const fn backend_pid(&self) -> i32 {
        self.backend_pid
    }

    /// Server-side `SET LOCAL` timeout budget (ms) applied to this transaction.
    pub const fn remaining_ms(&self) -> u64 {
        self.remaining_ms
    }

    /// Executes an arbitrary SQL query inside the database step transaction.
    pub async fn execute_sql(
        &mut self,
        name: &'static str,
        sql: &str,
        param_types: &[ParameterType],
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<(), StatementFailure> {
        execute_unnamed_in(
            self.tx,
            self.log,
            name,
            sql,
            param_types,
            params,
            self.deadline,
        )
        .await
    }

    /// Executes an arbitrary SQL query returning rows inside the database step transaction.
    pub async fn query_sql(
        &mut self,
        name: &'static str,
        sql: &str,
        param_types: &[ParameterType],
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Vec<tokio_postgres::Row>, StatementFailure> {
        self.tx
            .query_unnamed(name, sql, param_types, params, self.deadline)
            .await
    }

    /// Sends a task atomically inside this database step's transaction: an
    /// inline send or a held caller command (`send_in_caller_tx`).
    pub(crate) async fn send_task(
        &mut self,
        item: &PreparedTaskSend,
        mode: crate::broker::enqueue_task::SendMode,
    ) -> Result<CallerSendOutcome, OutboxError> {
        send_in_caller_tx(
            self.tx,
            self.log,
            self.app_database.clone(),
            item,
            mode,
            self.deadline,
        )
        .await
    }
}

/// Error returned by a durable database step body closure.
#[derive(Debug, thiserror::Error)]
pub enum DatabaseStepBodyError {
    /// Declared failure: rolls back to savepoint and persists failed step outcome.
    #[error("database step failed with {error_code}")]
    Declared {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
    },
    /// SQL or statement failure (checked against timeout / cancellation SQLSTATEs).
    #[error("database step SQL error: {0}")]
    Sql(#[from] StatementFailure),
    /// Outbox/caller-tx send error inside the database step.
    #[error("database step caller-tx send error: {0}")]
    Outbox(#[from] OutboxError),
    /// Unhandled user error (rolls back full transaction; no step/attempt recorded).
    #[error("database step unhandled error: {0}")]
    Unhandled(String),
}

/// Result of [`execute_database_step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseStepOutcome {
    Succeeded {
        step_seq: i32,
        task_run_id: Uuid,
        plain_output: Vec<u8>,
        stored_envelope: Vec<u8>,
        ended_at: DateTime<Utc>,
        ended_rank: i32,
        backend_pid: i32,
    },
    Failed {
        step_seq: i32,
        task_run_id: Uuid,
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        stored_envelope: Vec<u8>,
        seat_end: SeatEndCode,
        ended_at: DateTime<Utc>,
        ended_rank: i32,
        backend_cancelled: bool,
    },
    /// Stopped by enclosing `WAKE_UP_TIME_LIMIT` or external cancel (or 0 ms
    /// remaining pre-flight): entire transaction rolled back, zero user SQL
    /// survived, zero attempt row written, and zero code 22 emitted.
    WakeUpTimeLimit {
        step_seq: i32,
        backend_cancelled: bool,
    },
    /// Unhandled error rolled back the transaction cleanly with no recorded step.
    RolledBackUnhandled {
        step_seq: i32,
        message: String,
    },
    LostClaim,
    RunAbsent,
}

// ---------------------------------------------------------------------------
// Backend cancellation helper (`SELECT pg_cancel_backend($1)`)
// ---------------------------------------------------------------------------

/// Issues `SELECT pg_cancel_backend($pid)` on a control connection from
/// `control_pool` to promptly interrupt a blocked or slow database-step query.
pub(crate) async fn cancel_pg_backend(
    control_pool: &CorePool,
    backend_pid: i32,
    log: StatementLog,
) -> Result<bool, BrokerError> {
    let deadline = control_pool.caller_work_deadline();
    let mut conn = checkout_batch(control_pool, &CANCEL_PG_BACKEND_STMT, deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &CANCEL_PG_BACKEND_STMT.bind().value(&backend_pid).finish(),
        deadline,
    )
    .await?;
    let cancelled: bool = rows
        .first()
        .map(|r| column(r, &CANCEL_PG_BACKEND_STMT, "cancelled"))
        .transpose()?
        .unwrap_or(false);
    Ok(cancelled)
}

// ---------------------------------------------------------------------------
// Main database step executor
// ---------------------------------------------------------------------------

/// Executes a durable database step (`kind = 3`, `invocation = 3`) on the
/// horsies database.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_database_step<F>(
    target: &DatabaseStepTarget,
    log: StatementLog,
    codec: &dyn ValueCodec,
    req: &DatabaseStepRequest,
    phase: &WakeUpPhaseTracker,
    wake_up_deadline: Instant,
    cancel: &CancellationToken,
    body: F,
) -> Result<DatabaseStepOutcome, DurableBodyError>
where
    F: for<'a, 'tx> FnOnce(
        DatabaseStepTx<'a, 'tx>,
    ) -> Pin<
        Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>,
    >,
{
    execute_same_db_step(
        &target.pool,
        &target.app_database,
        log,
        codec,
        req,
        phase,
        wake_up_deadline,
        cancel,
        body,
    )
    .await
}

/// Computes the effective server-side timeout in whole milliseconds (`>= 1`)
/// and whether the tighter bound is the step's own timeout (`true`) or the
/// enclosing wake-up's time limit (`false`).
///
/// Returns `None` when remaining budget is `< 1 ms` so callers refuse BEFORE
/// `BEGIN` (preventing PostgreSQL `statement_timeout = 0` unlimited mode).
fn compute_effective_budget_ms(
    step_timeout: Option<Duration>,
    wake_up_deadline: Instant,
) -> Option<(u64, bool)> {
    let wake_rem = wake_up_deadline.saturating_duration_since(Instant::now());
    let wake_ms = u64::try_from(wake_rem.as_millis()).unwrap_or(u64::MAX);
    if wake_ms < 1 {
        return None;
    }
    match step_timeout {
        Some(st) => {
            let st_ms = u64::try_from(st.as_millis()).unwrap_or(u64::MAX);
            if st_ms < 1 {
                return None;
            }
            if st_ms <= wake_ms {
                Some((st_ms.min(i32::MAX as u64), true))
            } else {
                Some((wake_ms.min(i32::MAX as u64), false))
            }
        }
        None => Some((wake_ms.min(i32::MAX as u64), false)),
    }
}

fn is_pg_timeout_or_cancel_sqlstate(err: &StatementFailure) -> bool {
    let text = err.to_string();
    text.contains("57014")
        || text.contains("55P03")
        || text.contains("statement timeout")
        || text.contains("lock timeout")
        || text.contains("canceling statement")
}

struct BackendWatchdog {
    disarm: CancellationToken,
    fired_kind: Arc<AtomicU8>,
    backend_cancelled: Arc<AtomicBool>,
    handle: tokio::task::JoinHandle<()>,
}

impl BackendWatchdog {
    fn arm(
        control_pool: Arc<CorePool>,
        backend_pid: i32,
        budget: Duration,
        bound_is_step_timeout: bool,
        wake_up_cancel: CancellationToken,
        log: StatementLog,
    ) -> Self {
        let disarm = CancellationToken::new();
        let disarm_child = disarm.clone();
        let fired_kind = Arc::new(AtomicU8::new(WATCHDOG_NONE));
        let fired_child = Arc::clone(&fired_kind);
        let backend_cancelled = Arc::new(AtomicBool::new(false));
        let cancelled_child = Arc::clone(&backend_cancelled);

        let handle = tokio::spawn(async move {
            let reason = tokio::select! {
                biased;
                () = disarm_child.cancelled() => return,
                () = wake_up_cancel.cancelled() => WATCHDOG_WAKE_UP_LIMIT,
                () = tokio::time::sleep(budget) => {
                    if bound_is_step_timeout {
                        WATCHDOG_STEP_TIMEOUT
                    } else {
                        WATCHDOG_WAKE_UP_LIMIT
                    }
                }
            };
            fired_child.store(reason, Ordering::SeqCst);
            if let Ok(did_cancel) = cancel_pg_backend(&control_pool, backend_pid, log).await {
                if did_cancel {
                    cancelled_child.store(true, Ordering::SeqCst);
                }
            }
        });

        Self {
            disarm,
            fired_kind,
            backend_cancelled,
            handle,
        }
    }

    async fn disarm_and_join(self) -> (u8, bool) {
        self.disarm.cancel();
        let _ = self.handle.await;
        (
            self.fired_kind.load(Ordering::SeqCst),
            self.backend_cancelled.load(Ordering::SeqCst),
        )
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_same_db_step<F>(
    pool: &Arc<CorePool>,
    app_database: &AppDatabaseName,
    log: StatementLog,
    codec: &dyn ValueCodec,
    req: &DatabaseStepRequest,
    phase: &WakeUpPhaseTracker,
    wake_up_deadline: Instant,
    cancel: &CancellationToken,
    body: F,
) -> Result<DatabaseStepOutcome, DurableBodyError>
where
    F: for<'a, 'tx> FnOnce(
        DatabaseStepTx<'a, 'tx>,
    ) -> Pin<
        Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>,
    >,
{
    // Pre-flight check BEFORE BEGIN: never allow 0 ms -> PostgreSQL unlimited timeout.
    if cancel.is_cancelled()
        || compute_effective_budget_ms(req.config.step_timeout, wake_up_deadline).is_none()
    {
        return Ok(DatabaseStepOutcome::WakeUpTimeLimit {
            step_seq: req.step_seq,
            backend_cancelled: false,
        });
    }

    let max_attempts = req.config.max_attempts.clamp(1, 32_767);
    let task_run_id =
        mint_step_task_run_id(req.root_workflow_run_id, req.workflow_run_id, req.step_seq)?;

    let encoded_input = encode_stored_bytes(
        Some(codec),
        &req.plain_input,
        &CodecContext {
            root: req.root_workflow_run_id,
            role: CodecRole::Input,
        },
        Some(req.config.stored_value_limit),
    )
    .map_err(|err| DurableBodyError::InvalidCall(format!("database step input invalid: {err}")))?;

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[req.retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&req.retention_class_id) else {
        return Ok(DatabaseStepOutcome::RunAbsent);
    };
    let run_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;
    let steps_leaf = retention_leaf_name(
        "horsies_workflow_run_steps",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;
    let outcomes_leaf = retention_leaf_name(
        "horsies_workflow_run_step_outcomes",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;

    let tn_rows = query_on(
        &mut conn,
        log,
        &LOOKUP_TASK_NAME_META.bind().value(&req.task_name).finish(),
        deadline,
    )
    .await?;
    let Some(tn_row) = tn_rows.first() else {
        return Err(DurableBodyError::Quarantine(
            QuarantineDetail::StepNotInDefinitions {
                step_seq: req.step_seq,
                target: DetailTarget::task(&req.task_name),
                miss: StepDefinitionMiss::NotRegistered,
            },
        ));
    };
    let task_name_id: i32 = column(tn_row, &LOOKUP_TASK_NAME_META, "task_name_id")?;
    let options_id: i32 = column(tn_row, &LOOKUP_TASK_NAME_META, "options_id")?;
    require_step_listed_on(
        &mut conn,
        log,
        req.workflow_version_id,
        req.step_seq,
        StepDefinition::Task {
            task_name_id,
            name: &req.task_name,
        },
        deadline,
    )
    .await?;

    // Begin Transaction C.
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let pid_rows = query_in(&mut tx, log, &READ_PG_BACKEND_PID.bind().finish(), deadline).await?;
    let backend_pid: i32 = pid_rows
        .first()
        .map(|r| column(r, &READ_PG_BACKEND_PID, "pid"))
        .transpose()?
        .ok_or_else(|| {
            BrokerError::HistoryReadContract("SELECT pg_backend_pid() returned no row".to_owned())
        })?;

    // Lock workflow run row FOR UPDATE + X(R) fence.
    let lock_sql = format!(
        "SELECT state, next_ended_rank, wake_up_state, wake_up_worker_id, wake_up_generation \
         FROM {run_leaf} \
         WHERE id = $1 AND retention_class_id = $2 \
         FOR UPDATE"
    );
    let run_rows = match query_unnamed_in(
        &mut tx,
        log,
        "durable_db_step_lock_run",
        &lock_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&req.workflow_run_id, &req.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => {
            let _ = roll_back(tx, deadline).await;
            return Ok(DatabaseStepOutcome::RunAbsent);
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            return Err(DurableBodyError::Broker(BrokerError::from(err)));
        }
    };
    let Some(rrow) = run_rows.first() else {
        let _ = roll_back(tx, deadline).await;
        return Ok(DatabaseStepOutcome::RunAbsent);
    };
    let _ = query_in(
        &mut tx,
        log,
        &LOCK_WORKFLOW_RUN_EXCL
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&req.workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;

    let state: i16 = get_col(rrow, "durable_db_step_lock_run", "state")?;
    let next_rank: i32 = get_col(rrow, "durable_db_step_lock_run", "next_ended_rank")?;
    let wu_state: i16 = get_col(rrow, "durable_db_step_lock_run", "wake_up_state")?;
    let wu_worker: Option<i32> = get_col(rrow, "durable_db_step_lock_run", "wake_up_worker_id")?;
    let wu_gen: Option<i64> = get_col(rrow, "durable_db_step_lock_run", "wake_up_generation")?;
    if state != 1
        || wu_state != 2
        || wu_worker != Some(req.worker_id)
        || wu_gen != Some(req.claim_generation)
    {
        let _ = roll_back(tx, deadline).await;
        return Ok(DatabaseStepOutcome::LostClaim);
    }
    // The hook targets' limit key locks come before the body's statements.
    let hooks = lock_database_step_hooks_in(&mut tx, log, req, deadline).await?;

    let now_rows = query_in(&mut tx, log, &READ_DB_NOW.bind().finish(), deadline).await?;
    let db_now: DateTime<Utc> = now_rows
        .first()
        .map(|r| column(r, &READ_DB_NOW, "db_now"))
        .transpose()?
        .unwrap_or_else(Utc::now);
    let began_at = db_now.max(req.wake_up_claimed_at);

    // Re-check remaining budget immediately before entering user SQL.
    let Some((remaining_ms, bound_is_step_timeout)) =
        compute_effective_budget_ms(req.config.step_timeout, wake_up_deadline)
    else {
        let _ = roll_back(tx, deadline).await;
        return Ok(DatabaseStepOutcome::WakeUpTimeLimit {
            step_seq: req.step_seq,
            backend_cancelled: false,
        });
    };

    // Apply SET LOCAL statement_timeout & lock_timeout and open savepoint.
    apply_local_timeouts(&mut tx, log, remaining_ms, deadline).await?;
    create_savepoint(&mut tx, log, deadline).await?;

    // Arm pg_cancel_backend watchdog on a control connection and run user SQL.
    let watchdog = BackendWatchdog::arm(
        Arc::clone(pool),
        backend_pid,
        Duration::from_millis(remaining_ms),
        bound_is_step_timeout,
        cancel.clone(),
        log,
    );

    let body_res = {
        let _phase_guard = phase.enter(WakeUpPhase::DatabaseStepUserSql);
        let step_tx = DatabaseStepTx {
            tx: &mut tx,
            log,
            deadline,
            backend_pid,
            remaining_ms,
            app_database: app_database.clone(),
        };
        body(step_tx).await
    };

    let (watchdog_fired, backend_cancelled) = watchdog.disarm_and_join().await;

    // Classify user SQL outcome against timeouts, cancellation, and declared errors.
    match body_res {
        Ok(plain_output) if watchdog_fired == WATCHDOG_NONE && !cancel.is_cancelled() => {
            release_savepoint(&mut tx, log, deadline).await?;
            restore_engine_local_timeouts(&mut tx, log, deadline).await?;

            match encode_stored_bytes(
                Some(codec),
                &plain_output,
                &CodecContext {
                    root: req.root_workflow_run_id,
                    role: CodecRole::Output,
                },
                Some(req.config.stored_value_limit),
            ) {
                Ok(stored_output) => {
                    let ended_at = commit_db_step_success_in_tx(
                        &mut tx,
                        log,
                        &run_leaf,
                        &steps_leaf,
                        &outcomes_leaf,
                        req,
                        &hooks,
                        task_run_id,
                        task_name_id,
                        options_id,
                        max_attempts,
                        began_at,
                        next_rank,
                        &encoded_input,
                        &stored_output,
                        deadline,
                    )
                    .await?;
                    tx.commit(deadline).await.map_err(BrokerError::from)?;
                    Ok(DatabaseStepOutcome::Succeeded {
                        step_seq: req.step_seq,
                        task_run_id,
                        plain_output,
                        stored_envelope: stored_output,
                        ended_at,
                        ended_rank: next_rank,
                        backend_pid,
                    })
                }
                Err(ValueCodecError::StoredSizeExceeded {
                    actual: stored_bytes,
                    limit: limit_bytes,
                    ..
                }) => {
                    // Result too large: undo user SQL to savepoint? Wait: savepoint was released;
                    // rollback full tx and re-commit failed step cleanly in a fresh tx.
                    let _ = roll_back(tx, deadline).await;
                    let msg = format!(
                        "database step result size {stored_bytes} exceeds limit {limit_bytes}"
                    );
                    record_db_step_failure_standalone(
                        pool,
                        log,
                        codec,
                        &run_leaf,
                        &steps_leaf,
                        &outcomes_leaf,
                        req,
                        task_run_id,
                        task_name_id,
                        options_id,
                        max_attempts,
                        began_at,
                        &encoded_input,
                        SeatEndCode::BodyEnded,
                        BuiltInCode::ResultTooLarge.as_str(),
                        Some(&msg),
                        None,
                        false,
                        deadline,
                    )
                    .await
                }
                Err(err) => {
                    let _ = roll_back(tx, deadline).await;
                    Err(DurableBodyError::Quarantine(
                        QuarantineDetail::record_unreadable(
                            UnreadableRecord::ValueToStore,
                            &format!("failed to encode database step output: {err}"),
                        ),
                    ))
                }
            }
        }
        Ok(_) => {
            // Wake-up time limit or cancel fired concurrently -> full rollback, zero partial work.
            let _ = roll_back(tx, deadline).await;
            Ok(DatabaseStepOutcome::WakeUpTimeLimit {
                step_seq: req.step_seq,
                backend_cancelled,
            })
        }
        Err(DatabaseStepBodyError::Declared {
            error_code,
            error_message,
            error_data,
        }) => {
            // Roll back user SQL + caller-tx task sends to savepoint, then record failed step.
            rollback_and_release_savepoint(&mut tx, log, deadline).await?;
            restore_engine_local_timeouts(&mut tx, log, deadline).await?;
            let (ended_at, env) = commit_db_step_failure_in_tx(
                &mut tx,
                log,
                codec,
                &run_leaf,
                &steps_leaf,
                &outcomes_leaf,
                req,
                &hooks,
                task_run_id,
                task_name_id,
                options_id,
                max_attempts,
                began_at,
                next_rank,
                &encoded_input,
                SeatEndCode::BodyEnded,
                &error_code,
                error_message.as_deref(),
                error_data.as_deref(),
                deadline,
            )
            .await?;
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(DatabaseStepOutcome::Failed {
                step_seq: req.step_seq,
                task_run_id,
                error_code,
                error_message,
                error_data,
                stored_envelope: env,
                seat_end: SeatEndCode::BodyEnded,
                ended_at,
                ended_rank: next_rank,
                backend_cancelled,
            })
        }
        Err(DatabaseStepBodyError::Sql(sql_err)) => {
            let is_timeout_or_cancel =
                watchdog_fired != WATCHDOG_NONE || is_pg_timeout_or_cancel_sqlstate(&sql_err);
            if watchdog_fired == WATCHDOG_WAKE_UP_LIMIT || cancel.is_cancelled() {
                let _ = roll_back(tx, deadline).await;
                return Ok(DatabaseStepOutcome::WakeUpTimeLimit {
                    step_seq: req.step_seq,
                    backend_cancelled,
                });
            }
            if is_timeout_or_cancel && bound_is_step_timeout {
                // Step's own timeout fired: roll back to savepoint and record TASK_TIMEOUT!
                if rollback_and_release_savepoint(&mut tx, log, deadline)
                    .await
                    .is_ok()
                    && restore_engine_local_timeouts(&mut tx, log, deadline)
                        .await
                        .is_ok()
                {
                    let msg = format!("database step timed out: {sql_err}");
                    let (ended_at, env) = commit_db_step_failure_in_tx(
                        &mut tx,
                        log,
                        codec,
                        &run_leaf,
                        &steps_leaf,
                        &outcomes_leaf,
                        req,
                        &hooks,
                        task_run_id,
                        task_name_id,
                        options_id,
                        max_attempts,
                        began_at,
                        next_rank,
                        &encoded_input,
                        SeatEndCode::TimeLimitAloneInOwnCode,
                        BuiltInCode::TaskTimeout.as_str(),
                        Some(&msg),
                        None,
                        deadline,
                    )
                    .await?;
                    tx.commit(deadline).await.map_err(BrokerError::from)?;
                    return Ok(DatabaseStepOutcome::Failed {
                        step_seq: req.step_seq,
                        task_run_id,
                        error_code: BuiltInCode::TaskTimeout.as_str().to_owned(),
                        error_message: Some(msg),
                        error_data: None,
                        stored_envelope: env,
                        seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
                        ended_at,
                        ended_rank: next_rank,
                        backend_cancelled,
                    });
                }
                let _ = roll_back(tx, deadline).await;
                let msg = format!("database step timed out: {sql_err}");
                return record_db_step_failure_standalone(
                    pool,
                    log,
                    codec,
                    &run_leaf,
                    &steps_leaf,
                    &outcomes_leaf,
                    req,
                    task_run_id,
                    task_name_id,
                    options_id,
                    max_attempts,
                    began_at,
                    &encoded_input,
                    SeatEndCode::TimeLimitAloneInOwnCode,
                    BuiltInCode::TaskTimeout.as_str(),
                    Some(&msg),
                    None,
                    backend_cancelled,
                    deadline,
                )
                .await;
            }
            if is_timeout_or_cancel {
                // Wake-up time limit fired via PG timeout: full rollback, zero code 22!
                let _ = roll_back(tx, deadline).await;
                return Ok(DatabaseStepOutcome::WakeUpTimeLimit {
                    step_seq: req.step_seq,
                    backend_cancelled,
                });
            }
            let _ = roll_back(tx, deadline).await;
            Ok(DatabaseStepOutcome::RolledBackUnhandled {
                step_seq: req.step_seq,
                message: sql_err.to_string(),
            })
        }
        Err(DatabaseStepBodyError::Outbox(out_err)) => {
            let _ = roll_back(tx, deadline).await;
            Ok(DatabaseStepOutcome::RolledBackUnhandled {
                step_seq: req.step_seq,
                message: out_err.to_string(),
            })
        }
        Err(DatabaseStepBodyError::Unhandled(msg)) => {
            let _ = roll_back(tx, deadline).await;
            Ok(DatabaseStepOutcome::RolledBackUnhandled {
                step_seq: req.step_seq,
                message: msg,
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Internal SQL helpers
// ---------------------------------------------------------------------------

/// Reads the hook plan of the step from its declared list and takes the limit
/// key locks of its targets, before the transaction's first in-flight write
/// and before the body's statements.
async fn lock_database_step_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    req: &DatabaseStepRequest,
    deadline: WorkDeadline,
) -> Result<StepHookPlan, BrokerError> {
    let run = WorkflowRunLocation {
        workflow_run_id: req.workflow_run_id,
        retention_class_id: req.retention_class_id,
    };
    let declared = (req.step_seq, &req.end_hooks);
    let plan = read_declared_step_hook_plan_in(tx, log, run, declared, deadline).await?;
    plan.lock_limit_keys_in(tx, log, deadline).await?;
    Ok(plan)
}

async fn apply_local_timeouts(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    remaining_ms: u64,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let clamped = remaining_ms.clamp(1, i32::MAX as u64);
    let stmt_sql = format!("SET LOCAL statement_timeout = '{clamped}ms'");
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_set_stmt_timeout",
        &stmt_sql,
        &[],
        &[],
        deadline,
    )
    .await?;
    let lock_sql = format!("SET LOCAL lock_timeout = '{clamped}ms'");
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_set_lock_timeout",
        &lock_sql,
        &[],
        &[],
        deadline,
    )
    .await?;
    Ok(())
}

async fn restore_engine_local_timeouts(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_restore_stmt_timeout",
        "SET LOCAL statement_timeout = '30000ms'",
        &[],
        &[],
        deadline,
    )
    .await?;
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_restore_lock_timeout",
        "SET LOCAL lock_timeout = '10000ms'",
        &[],
        &[],
        deadline,
    )
    .await?;
    Ok(())
}

async fn create_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!("SAVEPOINT {SAVEPOINT_NAME}");
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_savepoint",
        &sql,
        &[],
        &[],
        deadline,
    )
    .await?;
    Ok(())
}

async fn release_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!("RELEASE SAVEPOINT {SAVEPOINT_NAME}");
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_release_savepoint",
        &sql,
        &[],
        &[],
        deadline,
    )
    .await?;
    Ok(())
}

async fn rollback_and_release_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    log.log_script(&ROLLBACK_SAVEPOINT_SCRIPT);
    tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_SCRIPT, deadline)
        .await
        .map_err(BrokerError::from)?;
    release_savepoint(tx, log, deadline).await
}

#[allow(clippy::too_many_arguments)]
async fn commit_db_step_success_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    steps_leaf: &str,
    outcomes_leaf: &str,
    req: &DatabaseStepRequest,
    hooks: &StepHookPlan,
    task_run_id: Uuid,
    task_name_id: i32,
    options_id: i32,
    max_attempts: i16,
    began_at: DateTime<Utc>,
    next_rank: i32,
    encoded_input: &[u8],
    stored_output: &[u8],
    deadline: WorkDeadline,
) -> Result<DateTime<Utc>, DurableBodyError> {
    let _ = execute_in(
        tx,
        log,
        &INSERT_DB_STEP_TASK_RUN_WITH_FEED
            .bind()
            .value(&task_run_id)
            .value(&req.workflow_run_id)
            .value(&began_at)
            .value(&task_name_id)
            .value(&options_id)
            .value(&req.step_seq)
            .value(&max_attempts)
            .value(&req.retention_class_id)
            .value(&encoded_input)
            .finish(),
        deadline,
    )
    .await?;

    let end_res = end_direct_step_task_in_tx(
        tx,
        log,
        &DirectStepTaskEnd {
            task_run_id,
            workflow_run_id: req.workflow_run_id,
            retention_class_id: req.retention_class_id,
            invocation: 3,
            task_name_id,
            worker_id: req.worker_id,
            claim_generation: req.claim_generation,
            claimed_at: req.wake_up_claimed_at,
            began_at,
            attempt: 1,
            ended_by: AttemptEndedBy::Worker,
            outcome: RunEndKind::Completed,
            ended_how: SeatEndCode::BodyEnded,
            exit_facts: None,
            error_code: None,
            error_message: None,
            error_data: None,
            retry: None,
        },
        deadline,
    )
    .await
    .map_err(|err| DurableBodyError::Broker(BrokerError::HistoryReadContract(err.to_string())))?;

    let ended_at = match end_res {
        EndTaskRunItemOutcome::Applied { ended_at, .. }
        | EndTaskRunItemOutcome::AlreadyApplied { ended_at, .. } => ended_at,
        // The wake-up no longer holds this step's attempt (the same rule as a task end).
        EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. }
        | EndTaskRunItemOutcome::TaskAbsent => return Err(DurableBodyError::LostClaim),
        EndTaskRunItemOutcome::MissingLeaf { .. } => return Err(DurableBodyError::RunAbsent),
    };

    let meta_bytes = DurableStepMetadata::for_target(&req.task_name).encode();
    let ins_step_sql = format!(
        "INSERT INTO {steps_leaf} ( \
             workflow_run_id, task_run_id, input_digest, \
             started_at, ended_at, step_seq, ended_rank, segment, \
             kind, state, retention_class_id, static_input, hook_target_ids \
         ) VALUES ( \
             $1, $2, $3, \
             $4, $5, $6, $7, $8, \
             3::smallint, 4::smallint, $9, $10, $11 \
         ) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING"
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_insert_succeeded_step",
        &ins_step_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Int4Array,
        ],
        &[
            &req.workflow_run_id,
            &task_run_id,
            &req.input_digest,
            &began_at,
            &ended_at,
            &req.step_seq,
            &next_rank,
            &req.segment,
            &req.retention_class_id,
            &meta_bytes,
            &req.end_hooks.stored_ids(),
        ],
        deadline,
    )
    .await?;

    let ins_out_sql = format!(
        "INSERT INTO {outcomes_leaf} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, NULL, $3, NULL, 1::smallint, $4, $5) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING"
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_insert_succeeded_outcome",
        &ins_out_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &req.workflow_run_id,
            &ended_at,
            &req.step_seq,
            &req.retention_class_id,
            &stored_output,
        ],
        deadline,
    )
    .await?;

    let upd_run_sql = format!(
        "UPDATE {run_leaf} \
         SET next_ended_rank = next_ended_rank + 1 \
         WHERE id = $1 AND retention_class_id = $2"
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_bump_rank",
        &upd_run_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&req.workflow_run_id, &req.retention_class_id],
        deadline,
    )
    .await?;
    let _reports = hooks
        .start_for_ended_in(tx, log, &[req.step_seq], ended_at, deadline)
        .await?;

    Ok(ended_at)
}

#[allow(clippy::too_many_arguments)]
async fn commit_db_step_failure_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: &dyn ValueCodec,
    run_leaf: &str,
    steps_leaf: &str,
    outcomes_leaf: &str,
    req: &DatabaseStepRequest,
    hooks: &StepHookPlan,
    task_run_id: Uuid,
    task_name_id: i32,
    options_id: i32,
    max_attempts: i16,
    began_at: DateTime<Utc>,
    next_rank: i32,
    encoded_input: &[u8],
    seat_end: SeatEndCode,
    error_code: &str,
    error_message: Option<&str>,
    error_data_plain: Option<&[u8]>,
    deadline: WorkDeadline,
) -> Result<(DateTime<Utc>, Vec<u8>), DurableBodyError> {
    let encoded_err_data = match error_data_plain {
        Some(plain) => encode_stored_bytes(
            Some(codec),
            plain,
            &CodecContext {
                root: req.root_workflow_run_id,
                role: CodecRole::ErrorData,
            },
            Some(req.config.stored_value_limit),
        )
        .ok(),
        None => None,
    };

    let _ = execute_in(
        tx,
        log,
        &INSERT_DB_STEP_TASK_RUN_WITH_FEED
            .bind()
            .value(&task_run_id)
            .value(&req.workflow_run_id)
            .value(&began_at)
            .value(&task_name_id)
            .value(&options_id)
            .value(&req.step_seq)
            .value(&max_attempts)
            .value(&req.retention_class_id)
            .value(&encoded_input)
            .finish(),
        deadline,
    )
    .await?;

    let err_id = lookup_error_code_id_in(tx, log, error_code, deadline).await?;

    let end_res = end_direct_step_task_in_tx(
        tx,
        log,
        &DirectStepTaskEnd {
            task_run_id,
            workflow_run_id: req.workflow_run_id,
            retention_class_id: req.retention_class_id,
            invocation: 3,
            task_name_id,
            worker_id: req.worker_id,
            claim_generation: req.claim_generation,
            claimed_at: req.wake_up_claimed_at,
            began_at,
            attempt: 1,
            ended_by: AttemptEndedBy::Worker,
            outcome: RunEndKind::Failed,
            ended_how: seat_end,
            exit_facts: None,
            error_code: Some(error_code.to_owned()),
            error_message: error_message.map(str::to_owned),
            error_data: encoded_err_data.clone(),
            retry: None,
        },
        deadline,
    )
    .await
    .map_err(|err| DurableBodyError::Broker(BrokerError::HistoryReadContract(err.to_string())))?;

    let ended_at = match end_res {
        EndTaskRunItemOutcome::Applied { ended_at, .. }
        | EndTaskRunItemOutcome::AlreadyApplied { ended_at, .. } => ended_at,
        // The wake-up no longer holds this step's attempt (the same rule as a task end).
        EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. }
        | EndTaskRunItemOutcome::TaskAbsent => return Err(DurableBodyError::LostClaim),
        EndTaskRunItemOutcome::MissingLeaf { .. } => return Err(DurableBodyError::RunAbsent),
    };

    let env = encode_step_error_envelope(error_code, error_message, encoded_err_data.as_deref());
    let meta_bytes = DurableStepMetadata::for_target(&req.task_name).encode();

    let ins_step_sql = format!(
        "INSERT INTO {steps_leaf} ( \
             workflow_run_id, task_run_id, input_digest, \
             started_at, ended_at, step_seq, ended_rank, segment, \
             kind, state, retention_class_id, static_input, hook_target_ids \
         ) VALUES ( \
             $1, $2, $3, \
             $4, $5, $6, $7, $8, \
             3::smallint, 5::smallint, $9, $10, $11 \
         ) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING"
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_insert_failed_step",
        &ins_step_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Int4Array,
        ],
        &[
            &req.workflow_run_id,
            &task_run_id,
            &req.input_digest,
            &began_at,
            &ended_at,
            &req.step_seq,
            &next_rank,
            &req.segment,
            &req.retention_class_id,
            &meta_bytes,
            &req.end_hooks.stored_ids(),
        ],
        deadline,
    )
    .await?;

    let ins_out_sql = format!(
        "INSERT INTO {outcomes_leaf} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, NULL, $3, $4, 2::smallint, $5, $6) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING"
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_insert_failed_outcome",
        &ins_out_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &req.workflow_run_id,
            &ended_at,
            &req.step_seq,
            &err_id,
            &req.retention_class_id,
            &env,
        ],
        deadline,
    )
    .await?;

    let upd_run_sql = format!(
        "UPDATE {run_leaf} \
         SET failed_steps = failed_steps + 1, \
             next_ended_rank = next_ended_rank + 1 \
         WHERE id = $1 AND retention_class_id = $2"
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_fail_bump_rank",
        &upd_run_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&req.workflow_run_id, &req.retention_class_id],
        deadline,
    )
    .await?;

    let _reports = hooks
        .start_for_ended_in(tx, log, &[req.step_seq], ended_at, deadline)
        .await?;
    Ok((ended_at, env))
}

#[allow(clippy::too_many_arguments)]
async fn record_db_step_failure_standalone(
    horsies_pool: &CorePool,
    log: StatementLog,
    codec: &dyn ValueCodec,
    run_leaf: &str,
    steps_leaf: &str,
    outcomes_leaf: &str,
    req: &DatabaseStepRequest,
    task_run_id: Uuid,
    task_name_id: i32,
    options_id: i32,
    max_attempts: i16,
    began_at: DateTime<Utc>,
    encoded_input: &[u8],
    seat_end: SeatEndCode,
    error_code: &str,
    error_message: Option<&str>,
    error_data_plain: Option<&[u8]>,
    backend_cancelled: bool,
    deadline: WorkDeadline,
) -> Result<DatabaseStepOutcome, DurableBodyError> {
    let mut conn = checkout_batch(horsies_pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let lock_sql = format!(
        "SELECT next_ended_rank, wake_up_state, wake_up_worker_id, wake_up_generation \
         FROM {run_leaf} \
         WHERE id = $1 AND retention_class_id = $2 \
         FOR UPDATE"
    );
    let rrows = query_unnamed_in(
        &mut tx,
        log,
        "durable_db_step_standalone_fail_lock",
        &lock_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&req.workflow_run_id, &req.retention_class_id],
        deadline,
    )
    .await?;
    let Some(rrow) = rrows.first() else {
        let _ = roll_back(tx, deadline).await;
        return Ok(DatabaseStepOutcome::RunAbsent);
    };
    let _ = query_in(
        &mut tx,
        log,
        &LOCK_WORKFLOW_RUN_EXCL
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&req.workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;

    let next_rank: i32 = get_col(
        rrow,
        "durable_db_step_standalone_fail_lock",
        "next_ended_rank",
    )?;
    let wu_state: i16 = get_col(
        rrow,
        "durable_db_step_standalone_fail_lock",
        "wake_up_state",
    )?;
    let wu_worker: Option<i32> = get_col(
        rrow,
        "durable_db_step_standalone_fail_lock",
        "wake_up_worker_id",
    )?;
    let wu_gen: Option<i64> = get_col(
        rrow,
        "durable_db_step_standalone_fail_lock",
        "wake_up_generation",
    )?;
    if wu_state != 2 || wu_worker != Some(req.worker_id) || wu_gen != Some(req.claim_generation) {
        let _ = roll_back(tx, deadline).await;
        return Ok(DatabaseStepOutcome::LostClaim);
    }
    let hooks = lock_database_step_hooks_in(&mut tx, log, req, deadline).await?;

    let (ended_at, env) = commit_db_step_failure_in_tx(
        &mut tx,
        log,
        codec,
        run_leaf,
        steps_leaf,
        outcomes_leaf,
        req,
        &hooks,
        task_run_id,
        task_name_id,
        options_id,
        max_attempts,
        began_at,
        next_rank,
        encoded_input,
        seat_end,
        error_code,
        error_message,
        error_data_plain,
        deadline,
    )
    .await?;
    tx.commit(deadline).await.map_err(BrokerError::from)?;

    Ok(DatabaseStepOutcome::Failed {
        step_seq: req.step_seq,
        task_run_id,
        error_code: error_code.to_owned(),
        error_message: error_message.map(str::to_owned),
        error_data: error_data_plain.map(|b| b.to_vec()),
        stored_envelope: env,
        seat_end,
        ended_at,
        ended_rank: next_rank,
        backend_cancelled,
    })
}

fn get_col<T>(
    row: &tokio_postgres::Row,
    statement: &'static str,
    col: &'static str,
) -> Result<T, BrokerError>
where
    T: for<'a> tokio_postgres::types::FromSql<'a>,
{
    row.try_get(col).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column: col,
            cause,
        })
    })
}
