//! Durable database step execution (`kind = 3`, `invocation = 3`) on the
//! Perennial database: each attempt is one transaction (Transaction C) that
//! holds the user's writes, the row of the attempt with the value of the step, and,
//! at the step's end, the step row and the step's hook runs. A database step never
//! runs on a separate app database.
//!
//! The transaction holds the lock of the open database step of its run from its
//! open to its commit ([`LOCK_NS_DATABASE_STEP`]), and the locks of the run (its
//! row and its run lock) only for the writes of its end. So a signal or a command
//! of the run does not wait for the body. A pause that comes during the body
//! leaves the end of the step as it is, and so does a cancel that lets the
//! running steps finish. Any other stop of the run stops the body, as for an
//! inline step ([`RunStopWatch`]): a cancel or a fail that includes the running
//! tasks, the deadline of the run, and the end of its end window. A body that
//! returned before it keeps its end.
//!
//! The step takes one connection of its [`StepPool`] and holds it to its end.
//! It waits for a free one until the time limit or the cancel of its wake-up:
//! the step's own timeout starts with its body, also when the body waits for a
//! busy event loop ([`DatabaseStepTx::waits_for_its_host`]). The wait and the engine's own
//! statements are a database call of Perennial, so a time limit that passes in
//! them is not blamed on the run.
//!
//! One attempt:
//! 1. **Pre-flight budget**: `min(step_timeout, wake-up remaining)`; below
//!    1 ms the attempt does not begin (PostgreSQL reads a `statement_timeout`
//!    of 0 as no timeout).
//! 2. **Open**: `BEGIN`, the backend pid, the lock of the open database step of
//!    the run, the claim, an accepted stop and the state of the run, the attempt
//!    number and the due time of a retried step from its superseded attempt rows,
//!    the hooks; a run that accepted a stop, and a retry that is not due yet, end
//!    the attempt unbegun.
//! 3. **Body**: `statement_timeout` and `lock_timeout` to the budget and
//!    `idle_in_transaction_session_timeout` above it, up to the end of the
//!    transaction, the planner settings of the server in place of those of the core,
//!    `SAVEPOINT perennial_db_step_body`, and a watchdog that fires at
//!    the budget, at the wake-up's cancel or at the stop of the run. After that fire no statement of
//!    the body's own SQL starts, and the watchdog sends a cancel request for
//!    the session when the body goes on. The request takes no connection of a
//!    pool: the steps of a child can hold every connection that it has. Each
//!    statement of the body is a unit of database work of its own: between two
//!    of them the body runs for any time. The last one is the engine's: it
//!    checks the deferred constraints of a body that returned, so a constraint
//!    that the body broke is a failure of the body, not of the commit.
//! 4. **End** (by how the body ended), a unit of database work with its own
//!    deadline, as the open, in the role and with the bounds and the session settings of
//!    the engine: what the body set, for its transaction or for the session, holds for its
//!    own statements only. It
//!    first locks the run row and takes the run lock and the limit keys of the
//!    hook targets, and checks the claim. Another worker that took the run
//!    meanwhile has another claim: nothing commits. Then:
//!    - it returned: the output, the attempt's end, the step's end, its
//!      outcome and its hook runs commit with the user's writes;
//!    - it raised its own error (a declared error, an unhandled error, a
//!      failed statement of its own SQL) or passed its own time limit: the
//!      user's writes roll back to the savepoint, and the same transaction
//!      writes the failure (seat end 19, or 9 with `TASK_TIMEOUT`): the
//!      step's end, or a superseded attempt row when the retry policy names
//!      the code and attempts are left (the step stays started). The row of
//!      the task run holds the count of the attempts, and the row of the step
//!      its hooks, both from the first attempt;
//!    - it returned after a refused call or a failed statement of its
//!      transaction: the attempt fails with `STEP_TRANSACTION_ABORTED`;
//!    - the stop of the run stopped it: nothing commits, and the next wake-up
//!      ends the run. A step in its first attempt leaves no row. A step with an
//!      earlier attempt is open, so the ending cancels it and starts its hooks;
//!    - the wake-up's time limit or its cancel stopped it, or the
//!      transaction was lost (a lost connection, or an abort of the server for a
//!      conflict, SQLSTATE class 40, whatever the body gave after it): nothing
//!      commits, no attempt is used, and the next wake-up runs the step
//!      again.
//!
//! The cancel request can reach the server after the statement that it was
//! for. It then ends one statement of the attempt's end: the write of a
//! failure starts again from the savepoint, once. A request that ends the
//! `COMMIT` of the failure loses the transaction. The connection leaves its
//! pool after the attempt, so the request reaches no later work.
//!
//! The time-limit test reads the SQLSTATE of the failed statement
//! (`query_canceled` 57014, `lock_not_available` 55P03), never its text. Such a refusal is
//! the time limit only when the budget of the attempt is spent. Before that it is the error
//! of the body: the SQL of the app can set a shorter `lock_timeout` or `statement_timeout`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::durable::inline_step::step_attempt_claimed_at;
use crate::durable::invalid_call::InvalidDurableCall;
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::length::millis_rounded_up;
use perennial_core_model::own_frame::EntryFuture;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_postgres::error::SqlState;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::durable::codec_failure::end_of_codec_refusal;
use crate::durable::context_database::NoPendingEnd;
use crate::durable::frontier::{
    held_run_state, stop_accepted_expression, stop_pending_signal, HeldRunState, StopLook,
};
use crate::durable::run_stop_watch::RunStopWatch;
use crate::durable::step_definitions::{ListedTask, STEP_TASK};
use crate::durable::step_hooks::{read_declared_step_hook_plan_in, read_step_hook_plan_in};
use crate::durable::step_retry::{AfterFailure, StepRetry};
use crate::durable::{DeferredCallCause, DurableBodyError};
use crate::host::running_body::body_time::{HostWait, StepBodyTime};
use crate::host::running_body::wake_up_host::{now_of_the_timers, WakeUpPhaseTracker};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    body_limits_sql, classify_transient_or_deploy, SqlStateClassification,
};
use perennial_core_db::db::{
    core_statement_settings, owe_permit_returns, reset_all_but_owed_returns, return_owed_permits,
    server_statement_settings, SessionSetup,
};
use perennial_core_db::db::{
    AbortedBy, CancelRequestOutcome, CancelTarget, CheckoutFailure, CorePool, CountedFirstRows,
    CountedRows, DiscardReason, IsolationLevel, LateCancel, NotSentCause, ParameterType, PoolRole,
    PooledConnection, RollbackOutcome, SqlScript, StatementFailure, Transaction, TypedStatement,
    WorkDeadline, WORST_END_AFTER_DEADLINE,
};
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, RunEndKind, SeatEndCode};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::crash_points::{crash_site, CrashPoint};
use perennial_core_model::core::defaults::{LOCK_NS_DATABASE_STEP, LOCK_NS_WORKFLOW_RUN};
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::core::task::error::{ErrorCodeText, ErrorCodeTextRefusal};
use perennial_core_model::core::task::ClientEnd;
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use perennial_core_operations::operations::caller::call_error::CallerCallError;
use perennial_core_operations::operations::caller::failure::lift_refusal;
use perennial_core_operations::operations::caller::runner::{CallerRun, CallerTxError};
use perennial_core_operations::operations::caller::step_call::StepCall;
use perennial_core_store::broker::claims::{
    is_undefined_table, load_retention_classes_on, retention_leaf_name,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, execute_in, execute_unnamed_in, query_in, query_on, query_unnamed_in,
    StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::task_caller::send_in_caller_with_origin;
use perennial_core_store::broker::outbox::{CallerSendOutcome, OutboxError};
use perennial_core_store::broker::step_value_home::HeldStepError;
use perennial_core_store::broker::terminalization::{
    end_direct_step_task_in_tx, DirectStepTaskEnd, EndBatchTime, EndTaskRunItemOutcome,
    EndTaskRunRetry, ErrorDataOverLimit,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::PreparedTaskSend;
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::workflow_engine::args_merge::encode_step_error_envelope;
use perennial_core_store::workflow_engine::graph_runtime::mint_step_task_run_id;
use perennial_core_store::workflow_engine::hooks::model::DeclaredEndHooks;
use perennial_core_store::workflow_engine::hooks::steps::StepHookPlan;
use perennial_core_store::workflow_engine::quarantine::UnreadableRecord;
use perennial_core_store::workflow_engine::run_events::lookup_error_code_id_in;
use perennial_core_store::workflow_engine::stored_run::DurableStepMetadata;

static READ_PG_BACKEND_PID: TypedStatement = TypedStatement::new(
    "durable_db_step_pg_backend_pid",
    "SELECT pg_backend_pid() AS pid",
    &[],
);

static LOCK_OPEN_DATABASE_STEP: TypedStatement = TypedStatement::new(
    "durable_db_step_lock_open_step",
    "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "durable_db_step_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static INSERT_DB_STEP_TASK_RUN_WITH_FEED: TypedStatement = TypedStatement::new(
    "durable_db_step_insert_task_run_with_feed",
    "WITH ins AS ( \
         INSERT INTO perennial.perennial_task_runs ( \
             id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
             key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, \
             options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, \
             skipped_before, priority, max_attempts, retention_class_id, origin, \
             hook_index, fired_by, deadline_scope, invocation, input, \
             trace_carrier, key_text \
         ) VALUES ( \
             $1, $2, NULL, NULL, NULL, \
             NULL, NULL, NULL, NULL, $10, \
             $3, $3, NULL, $4, NULL, \
             $5, $6, NULL, NULL, NULL, \
             NULL, 50::smallint, $7, $8, 4::smallint, \
             NULL, NULL, NULL, 3::smallint, $9, \
             $11, NULL \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at, step_seq \
     ) \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
         1::smallint, \
         perennial.perennial_feed_event( \
             1::smallint, \
             ins.id, \
             ins.workflow_run_id, \
             ins.origin, \
             ins.invocation, \
             ins.task_name_id::bigint, \
             ins.sent_at, \
             int4send(ins.step_seq), \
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
        ParameterType::Uuid,        // $10 trace_id
        ParameterType::Text,        // $11 trace_carrier
    ],
);

const RELEASE_SAVEPOINT_SQL: &str = "RELEASE SAVEPOINT perennial_db_step_body";

/// The last script before the body: the permit returns that the transaction owes, then the
/// planner settings and the search path of the server, because the SQL of the body is the
/// user's, and then the savepoint. The settings stand before the savepoint, so a rollback to
/// it keeps them.
///
/// The returns are made first, so that the transaction owes nothing while the SQL of the body
/// runs: a `RESET ALL` of the body clears the list of the owed returns, and a return in it
/// would be lost. No statement before the body returns a permit, so the call finds an empty
/// list and locks nothing; it guards a later change that adds such a statement. A return that
/// it makes is before the savepoint, so a rollback to the savepoint keeps it.
static OPEN_BODY_SCOPE_SCRIPT: SqlScript = SqlScript::new(
    "durable_db_step_open_body_scope",
    concat!(
        return_owed_permits!(),
        "; ",
        server_statement_settings!(),
        "; SAVEPOINT perennial_db_step_body"
    ),
);

static ROLLBACK_SAVEPOINT_SCRIPT: SqlScript = SqlScript::new(
    "durable_db_step_rollback_savepoint",
    "ROLLBACK TO SAVEPOINT perennial_db_step_body",
);

/// The last statement of a body that returned: it checks the deferred
/// constraints that the writes of the body broke. Else the commit of the step
/// would check them, when no failure of the body can be written any more.
static CHECK_DEFERRED_CONSTRAINTS_SCRIPT: SqlScript = SqlScript::new(
    "durable_db_step_check_deferred_constraints",
    "SET CONSTRAINTS ALL IMMEDIATE",
);

/// The name of [`engine_session_sql`].
const RESTORE_ENGINE_SESSION: &str = "durable_db_step_restore_engine_session";

/// The settings that a body can leave on a shared server session and that a later statement
/// of the engine relies on, back at the values of the server. Each one is a reset of the
/// session, not a `SET LOCAL`: the commit of the step ends the value of the body with it.
///
/// - The session user, and the role: a later statement runs with the rights of the pool.
/// - `synchronous_commit`: the begin of an attempt that does not wait for its flush can be
///   lost in a crash, and a second worker then begins the attempt while its body runs.
/// - `client_min_messages`: above `warning`, the server does not say that a commit stopped
///   waiting for its standby, and the pool reads that commit as complete.
/// - `default_transaction_isolation`: a statement alone runs at this level, and one that reads
///   after it waited for a lock must see what the holder of the lock committed.
/// - `default_transaction_read_only`: no statement alone could write.
/// - `statement_timeout`, `lock_timeout`: the bounds of a statement alone.
/// - `session_replication_role`: `replica` turns the foreign keys off. Only a role with that
///   right can set it, and only such a role can reset it, so the reset runs only when the
///   value is another one than `origin`.
///
/// What stays on the session, on purpose:
///
/// - The planner settings and the `search_path`. The `connect_query` of the pooler sets them
///   for the session, so a reset would remove what the operator gave Perennial. They change
///   the speed of a statement and not its result: each name of the engine has its schema. For
///   the same reason the script has no `RESET ALL`, which would also reset the settings that
///   the pooler holds for each client (`client_encoding`, `TimeZone`, `DateStyle`).
/// - `idle_in_transaction_session_timeout`: each `BEGIN` of the engine sets its own value.
/// - An advisory lock of the session: it can belong to another client of the pooler.
const RESET_OF_A_SHARED_SESSION: &str = "RESET SESSION AUTHORIZATION; RESET ROLE; \
     RESET synchronous_commit; RESET client_min_messages; RESET default_transaction_isolation; \
     RESET default_transaction_read_only; RESET statement_timeout; RESET lock_timeout; \
     SELECT pg_catalog.set_config('session_replication_role', \
         (SELECT s.reset_val FROM pg_catalog.pg_settings s \
          WHERE s.name = 'session_replication_role'), false) \
     WHERE pg_catalog.current_setting('session_replication_role') <> 'origin'";

/// The script after the body: the role, the bounds and the planner settings of the
/// engine's own statements. A `SET LOCAL` of the body would hold until the commit, and a
/// `SET`, a `RESET ALL` or a `set_config` of the body would hold for each later unit of
/// work on the connection.
///
/// A connection that keeps its session gets the script again that it ran when it opened.
/// These are settings of the session, set in the transaction of the step: its commit keeps
/// them in place of those of the body, and a rollback takes back both. So the settings of
/// the body end with the step, and the step sends no message more for it.
///
/// An advisory lock that the body took for the session ends here too, before the commit: the
/// release is not part of the transaction. A lock of the transaction stays up to the commit.
///
/// The transaction owes its permit returns up to the commit, and both the mode and the list
/// are settings. The reset keeps the list, so a return that a statement before it owed is not
/// lost, and the last statement sets the mode again, also after a `RESET ALL` of the body.
///
/// Behind PgBouncer in transaction mode the server session is shared. There the settings of
/// the engine hold for the transaction only. Of the session settings of the body, those end
/// with the step that a later statement of the engine relies on
/// ([`RESET_OF_A_SHARED_SESSION`]); the others stay on the server session, as for every client
/// of such a pooler. Pure.
pub(super) fn engine_session_sql(setup: &SessionSetup) -> String {
    let settings = match setup {
        SessionSetup::Ran(script) => {
            format!(
                "RESET SESSION AUTHORIZATION; RESET ROLE; {}; \
                 SELECT pg_catalog.pg_advisory_unlock_all(); {script}",
                reset_all_but_owed_returns!()
            )
        }
        SessionSetup::SharedSession(_) => {
            format!(
                "{RESET_OF_A_SHARED_SESSION}; {}",
                core_statement_settings!("SET LOCAL")
            )
        }
    };
    format!(
        "{settings}; SET LOCAL statement_timeout = '30000ms'; \
         SET LOCAL lock_timeout = '10000ms'; {}",
        owe_permit_returns!()
    )
}

// ---------------------------------------------------------------------------
// Public configuration, target, handle, and outcome types
// ---------------------------------------------------------------------------

/// The name of the app database entry on the Perennial database that the
/// database steps of a wake-up send on.
const DATABASE_STEP_APP_DATABASE: &str = "main";

/// The app database entry that the database steps of a wake-up send on.
///
/// # Panics
///
/// Never: the constant is a valid name.
pub fn database_step_app_database() -> AppDatabaseName {
    match AppDatabaseName::parse(DATABASE_STEP_APP_DATABASE) {
        Ok(name) => name,
        Err(refused) => panic!("the app database name of the database steps is refused: {refused}"),
    }
}

/// The pool that the database steps of a wake-up take their connection from.
#[derive(Clone)]
pub enum StepPool {
    /// The pool of the wake-up, which its own writes use too.
    SameAsWakeUp,
    /// A pool that only database steps use: an open step holds no connection
    /// that a wake-up needs for its own writes.
    Separate { pool: Arc<CorePool> },
}

/// Where a durable database step (`kind = 3`, `invocation = 3`) runs: the
/// Perennial database, in one atomic Transaction C.
#[derive(Clone)]
pub struct DatabaseStepTarget {
    /// The pool that the step takes its connection from.
    pub pool: Arc<CorePool>,
    /// The app database entry on the Perennial database: the step's task sends
    /// are caller's-transaction calls of it.
    pub app_database: AppDatabaseName,
    /// Where the run ids that the step's calls mint come from: the wall
    /// clock, or the database clock of a test runtime.
    pub ids: IdClock,
}

/// Configuration for one durable database step execution.
#[derive(Debug, Clone, PartialEq)]
pub struct DatabaseStepConfig {
    /// Whether a failed attempt starts another attempt.
    pub retry: StepRetry,
    /// Optional per-attempt timeout; each attempt's effective bound is
    /// `min(step_timeout, remaining wake-up time)`.
    pub step_timeout: Option<Duration>,
    /// The definitions that the call can start.
    pub candidates: perennial_core_store::workflow_engine::call_candidates::CallCandidates,
}

impl Default for DatabaseStepConfig {
    fn default() -> Self {
        Self {
            retry: StepRetry::NoRetry,
            step_timeout: None,
            candidates:
                perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
        }
    }
}

/// Request describing one live durable database step execution.
#[derive(Debug, Clone)]
pub struct DatabaseStepRequest {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub wake_up_claimed_at: DateTime<Utc>,
    /// The span of the wake-up, which the row of the step stores. The row of
    /// the run holds the same value while the wake-up holds its claim.
    pub wake_up_span_id: i64,
    pub segment: i32,
    pub step_seq: i32,
    pub task_name: String,
    /// The registry facts of the task, from the definitions of the version.
    pub task: ListedTask,
    /// The input as the task run stores it.
    pub encoded_input: Vec<u8>,
    pub input_digest: Uuid,
    pub config: DatabaseStepConfig,
    /// The stored value limit that the cluster registered, in bytes: it judges the output.
    pub stored_value_limit: usize,
    /// The trace of the run's start; the step's task run copies it.
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    /// The step's end hooks, written with the step row in the transaction
    /// that writes the step's first attempt end.
    pub end_hooks: DeclaredEndHooks,
    /// The rank of the next ended step, as the wake-up knows it. The row of the run can be
    /// behind ([`perennial_core_store::broker::run_counters`]).
    pub next_ended_rank: i32,
}

/// The wake-up facts that one database step call runs under.
pub struct DatabaseStepCall<'a> {
    pub target: &'a DatabaseStepTarget,
    pub log: StatementLog,
    pub codec: &'a dyn ValueCodec,
    pub(crate) req: &'a DatabaseStepRequest,
    pub phase: &'a WakeUpPhaseTracker,
    pub(crate) wake_up_deadline: Instant,
    pub cancel: &'a CancellationToken,
    /// Tells when the run asks its running steps to stop. It reads on another
    /// connection than the one that the step holds.
    pub(crate) run_stop: RunStopWatch<'a>,
}

/// Transaction handle passed to durable database step user code.
///
/// Wraps the active PostgreSQL transaction with `SET LOCAL statement_timeout`
/// and `SET LOCAL lock_timeout` already applied inside `SAVEPOINT perennial_db_step_body`,
/// and exposes caller-transaction operations (`run_caller`, `run_caller_wire`)
/// that commit or roll back atomically with the step.
pub struct DatabaseStepTx<'a, 'tx> {
    tx: &'a mut Transaction<'tx>,
    log: StatementLog,
    /// The fire of the attempt's watchdog: after it no statement of the
    /// body's own SQL starts.
    fired: FireRecord,
    backend_pid: i32,
    remaining_ms: u64,
    /// The app database entry on the Perennial database whose calls the
    /// step's task sends are.
    app_database: AppDatabaseName,
    codec: &'a dyn ValueCodec,
    stored_value_limit: usize,
    creating_run: Uuid,
    creating_step_seq: i32,
    /// The role of the pool of the step, for the refusal of a statement that
    /// comes after the fire of the watchdog.
    pool_role: PoolRole,
    ids: IdClock,
    body_time: StepBodyTime,
}

impl<'a, 'tx> DatabaseStepTx<'a, 'tx> {
    /// The body waits for its host (an event loop, a free thread) from now on, until
    /// the value is dropped: the timeout of the step counts from the begin of the
    /// body, so this time does not count.
    pub fn waits_for_its_host(&self) -> HostWait {
        self.body_time.waits_for_its_host()
    }

    /// Returns the underlying PostgreSQL transaction for direct user SQL.
    pub fn tx(&mut self) -> &mut Transaction<'tx> {
        self.tx
    }

    /// The workflow run whose wake-up runs this step.
    pub const fn workflow_run_id(&self) -> Uuid {
        self.creating_run
    }

    /// PostgreSQL backend PID (`pg_backend_pid()`) of this transaction.
    pub const fn backend_pid(&self) -> i32 {
        self.backend_pid
    }

    /// Server-side `SET LOCAL` timeout budget (ms) applied to this transaction.
    pub const fn remaining_ms(&self) -> u64 {
        self.remaining_ms
    }

    /// The deadline of one unit of the body that starts now: one statement,
    /// or one call of the core in the step's transaction.
    fn unit_deadline(&self) -> WorkDeadline {
        WorkDeadline::database_step_body(Duration::from_millis(self.remaining_ms))
    }

    /// Starts the statement `statement` of the body's own SQL, whose text is
    /// `sql`: writes its record in the statement log and gives its deadline.
    /// Each way to run a statement of the body takes its deadline here, so
    /// each statement has a record.
    ///
    /// Errors: the watchdog fired (the attempt passed its budget, or its
    /// wake-up or its run was stopped). The statement is not sent and has no record, and
    /// the transaction stays as it was, so it can still write the end of the
    /// attempt.
    fn start_statement(
        &self,
        statement: &'static str,
        sql: &str,
    ) -> Result<WorkDeadline, StatementFailure> {
        match self.fired.read() {
            WatchdogFire::NotFired => {
                self.log.log_text(statement, sql);
                Ok(self.unit_deadline())
            }
            WatchdogFire::StepTimeout | WatchdogFire::WakeUpLimit | WatchdogFire::RunStop => {
                Err(StatementFailure::NotSent {
                    statement,
                    cause: NotSentCause::Checkout(CheckoutFailure::TimedOut {
                        role: self.pool_role,
                        waited: Duration::ZERO,
                    }),
                })
            }
        }
    }

    /// What stopped the body, or `None` while nothing did. A stopped body sends
    /// no statement, and a stop never goes away.
    pub fn stopped_by(&self) -> Option<StepStopCause> {
        match self.fired.read() {
            WatchdogFire::NotFired => None,
            WatchdogFire::StepTimeout => Some(StepStopCause::StepTimeout),
            WatchdogFire::WakeUpLimit => Some(StepStopCause::WakeUpStopped),
            WatchdogFire::RunStop => Some(StepStopCause::RunEnding),
        }
    }

    /// The call of the body that starts now, for one operation of the core. It
    /// borrows the transaction of the step, so the step makes one call at a time.
    fn step_call(&mut self) -> StepCall<'_, 'tx> {
        StepCall {
            tx: self.tx,
            log: self.log,
            unit_time: Duration::from_millis(self.remaining_ms),
            codec: self.codec,
            stored_value_limit: self.stored_value_limit,
            creating_run: self.creating_run,
            creating_step_seq: self.creating_step_seq,
            ids: self.ids,
        }
    }

    /// Runs one caller-transaction operation inside this database step's
    /// transaction from its wire form (`{"op", "args"}` plus value bytes). A
    /// send, a start or a signal commits or rolls back with the step's own
    /// transaction. A refusal is a [`perennial_core_operations::operations::wire::WireReply::Refused`],
    /// and it leaves the transaction able only to roll back
    /// ([`DatabaseStepTx::refuse_commit`]); a call that the client refused
    /// itself does the same and answers nothing.
    /// A defect panics with a [`perennial_core_model::refusal::PerennialDefect`] payload.
    pub fn run_caller_wire(
        &mut self,
        call: perennial_core_operations::operations::wire::WireCall,
        family: perennial_core_model::core::client_family::ClientFamily,
    ) -> EntryFuture<'_, perennial_core_operations::operations::wire::WireReply> {
        Box::pin(self.reply_of_caller_call(call, family))
    }

    /// The body of [`Self::run_caller_wire`].
    pub(crate) async fn reply_of_caller_call(
        &mut self,
        call: perennial_core_operations::operations::wire::WireCall,
        family: perennial_core_model::core::client_family::ClientFamily,
    ) -> perennial_core_operations::operations::wire::WireReply {
        use perennial_core_model::wire::read::{ShapeCause, ShapeRefused, ValueArea};
        use perennial_core_operations::operations::call_list::caller_operation_of;
        use perennial_core_operations::operations::wire::families::caller;
        use perennial_core_operations::operations::wire::run::{
            parse_meta, raise_shape, reply_of, reply_of_refused_by_client, CallerCallMeta,
        };
        use perennial_core_operations::operations::wire::WIRE_META_MAXIMUM;

        let meta = parse_meta(&call.meta, WIRE_META_MAXIMUM);
        let (op, args) = match meta.caller_call() {
            CallerCallMeta::Operation { op, args } => (op, args),
            CallerCallMeta::RefusedByClient(_refused) => {
                self.refuse_commit();
                return reply_of_refused_by_client(family);
            }
        };
        let area = ValueArea::new(&call.values);
        let result = match caller_operation_of(op) {
            Some(name) => caller::run_in_database_step(name, args, area, self.step_call()).await,
            None => raise_shape(
                None,
                &ShapeRefused {
                    path: "meta.op".to_owned(),
                    cause: ShapeCause::VariantUnknown,
                },
            ),
        };
        let result = result.map_err(lift_refusal);
        self.end_refused_call(&result);
        #[cfg(any(test, feature = "test-support"))]
        perennial_core_operations::operations_test_support::code_sets::refusal_must_be_in_the_model(
            op, &result,
        );
        reply_of(result, family)
    }

    /// Makes the transaction of the step able only to roll back, because a
    /// call of the body in it was refused: the writes of the body and its
    /// calls commit together, or not at all. No later statement or call of the
    /// body is sent, and an output that the body returns does not commit; a
    /// failure that the body raises ends the attempt as before. It sends
    /// nothing itself.
    ///
    /// The core calls it for each refusal that it gives. A client calls it for
    /// a call that it refuses itself.
    pub fn refuse_commit(&mut self) {
        self.tx.abort_for_refused_call();
    }

    /// The end of a call with the result `result`: a refusal leaves the
    /// transaction able only to roll back, an answer changes nothing.
    fn end_refused_call<A>(&mut self, result: &Result<A, perennial_core_model::refusal::Refusal>) {
        match result {
            Ok(_answer) => {}
            Err(_refusal) => self.refuse_commit(),
        }
    }

    /// Runs the typed caller-transaction operation `O` from its request inside
    /// this database step's transaction. A send, a start or a signal commits
    /// or rolls back with the step's own transaction.
    ///
    /// Errors: the refusal of the call (or of its wire bounds / build), which
    /// leaves the transaction able only to roll back
    /// ([`DatabaseStepTx::refuse_commit`]). A defect panics with a
    /// [`perennial_core_model::refusal::PerennialDefect`] payload.
    pub async fn run_caller<
        O: perennial_core_operations::operations::wire::operation::WireCallerOperation,
    >(
        &mut self,
        request: O::Request,
    ) -> Result<O::Answer, perennial_core_model::refusal::Refusal> {
        let target = O::target_of(&request);
        let result = match perennial_core_operations::operations::wire::run::read_back(
            O::CALL,
            target,
            O::REFUSALS,
            &request,
        ) {
            Ok(request) => O::run_in_database_step(request, self.step_call()).await,
            Err(refusal) => Err(refusal),
        };
        let result = result.map_err(lift_refusal);
        self.end_refused_call(&result);
        result
    }

    /// Executes an arbitrary SQL query inside the database step transaction.
    pub async fn execute_sql(
        &mut self,
        name: &'static str,
        sql: &str,
        param_types: &[ParameterType],
        params: &[&dyn perennial_core_db::db::SizedValue],
    ) -> Result<(), StatementFailure> {
        Box::pin(self.query_sql(name, sql, param_types, params))
            .await
            .map(|_answer| ())
    }

    /// Executes an arbitrary SQL statement inside the database step
    /// transaction and answers the count of rows it affected.
    pub async fn execute_count_sql(
        &mut self,
        name: &'static str,
        sql: &str,
        param_types: &[ParameterType],
        params: &[&dyn perennial_core_db::db::SizedValue],
    ) -> Result<u64, StatementFailure> {
        let deadline = self.start_statement(name, sql)?;
        self.tx
            .execute_unnamed(name, sql, param_types, params, deadline)
            .await
    }

    /// Executes an arbitrary SQL statement inside the database step
    /// transaction and answers its rows and the count of its command.
    pub async fn query_sql(
        &mut self,
        name: &'static str,
        sql: &str,
        param_types: &[ParameterType],
        params: &[&dyn perennial_core_db::db::SizedValue],
    ) -> Result<CountedRows, StatementFailure> {
        let deadline = self.start_statement(name, sql)?;
        self.tx
            .query_unnamed(name, sql, param_types, params, deadline)
            .await
    }

    /// Runs an arbitrary SQL statement inside the database step transaction and
    /// keeps the first `most` rows of its answer, with the count of all rows and
    /// the count of its command.
    pub(crate) async fn query_first_rows_sql(
        &mut self,
        name: &'static str,
        sql: &str,
        parameters: &[(ParameterType, &dyn perennial_core_db::db::SizedValue)],
        most: usize,
    ) -> Result<CountedFirstRows, StatementFailure> {
        let deadline = self.start_statement(name, sql)?;
        self.tx
            .query_first_rows_unnamed(name, sql, parameters, most, deadline)
            .await
    }

    /// Sends a task atomically inside this database step's transaction: an
    /// inline send or a held caller command ([`send_in_caller`]).
    pub async fn send_task(
        &mut self,
        item: &PreparedTaskSend,
        mode: perennial_core_store::broker::enqueue_task::SendMode,
    ) -> Result<CallerSendOutcome, DatabaseStepBodyError> {
        let app_database = self.app_database.clone();
        let call = self.step_call();
        let origin = call.held_origin();
        let deadline = call.unit_deadline();
        let mut own = OwnTransaction::new(call.tx, deadline);
        let mut run = CallerRun::new(&mut own);
        match send_in_caller_with_origin(&mut run, app_database, item, mode, origin).await {
            Ok(commit) => Ok(commit.committed_by_the_core()),
            Err(CallerCallError::Call(error)) => Err(DatabaseStepBodyError::Outbox(error)),
            Err(CallerCallError::Statement(error)) => {
                Err(DatabaseStepBodyError::CallerStatement(error))
            }
        }
    }
}

/// Error returned by a durable database step body closure.
#[derive(Debug, thiserror::Error)]
pub enum DatabaseStepBodyError {
    /// The body's declared failure: the user's writes roll back to the
    /// savepoint and the failure is the attempt's end.
    #[error("database step failed with {error_code}")]
    Declared {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
    },
    /// A statement of the body failed: a time bound (its SQLSTATE), a lost
    /// transaction (a transient cause), or the body's own SQL error.
    #[error("database step SQL error: {0}")]
    Sql(#[from] StatementFailure),
    /// A caller-transaction send of the body failed.
    #[error("database step caller-tx send error: {0}")]
    Outbox(#[from] OutboxError),
    /// A statement of a caller-transaction send of the body failed in the
    /// transaction: a time bound or a lost transaction by its SQLSTATE.
    #[error("database step caller-tx send statement failed: {0}")]
    CallerStatement(#[from] CallerTxError),
    /// The body raised an error that it did not declare: the attempt ends
    /// with `UNHANDLED_EXCEPTION`.
    #[error("database step unhandled error: {0}")]
    Unhandled(String),
    /// The client ended the attempt as `end`, because the body did not end it
    /// itself: no body ran, the result was lost after the return, the encode
    /// of the result raised, or a defect of the client. The attempt ends with
    /// the code of `end`.
    #[error("database step ended by the client ({end:?}): {message}")]
    ClientEnd { end: ClientEnd, message: String },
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
        /// The same error as its stored row gives it.
        stored_error: HeldStepError,
        seat_end: SeatEndCode,
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    },
    /// A failed attempt's retry is written (its superseded attempt row; the
    /// step stays started), or the step's next attempt is not due yet: the
    /// next attempt is due at `retry_due_at`.
    RetryScheduled {
        step_seq: i32,
        task_run_id: Uuid,
        retry_due_at: DateTime<Utc>,
    },
    /// Stopped by the enclosing `WAKE_UP_TIME_LIMIT` or the wake-up's cancel
    /// (or less than 1 ms left before `BEGIN`): the transaction rolled back,
    /// no user write and no attempt row stayed.
    WakeUpTimeLimit {
        step_seq: i32,
    },
    /// The run asked its running steps to stop while the body ran: the
    /// transaction rolled back, as for `WakeUpTimeLimit`, and the next wake-up
    /// ends the run.
    StoppedByRunStop {
        step_seq: i32,
    },
    LostClaim,
    RunAbsent,
}

/// What stopped the body of a database step before it returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StepStopCause {
    /// The timeout of the step passed.
    #[error("the timeout of the step passed")]
    StepTimeout,
    /// The wake-up that runs the step passed its time limit, or its worker
    /// stopped it.
    #[error("the wake-up that runs the step was stopped")]
    WakeUpStopped,
    /// The run ends with its running steps.
    #[error("the workflow run ends with its running steps")]
    RunEnding,
}

/// What made the watchdog fire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchdogFire {
    NotFired,
    StepTimeout,
    WakeUpLimit,
    /// The run asked its running steps to stop.
    RunStop,
}

impl WatchdogFire {
    const fn code(self) -> u8 {
        match self {
            Self::NotFired => 0,
            Self::StepTimeout => 1,
            Self::WakeUpLimit => 2,
            Self::RunStop => 3,
        }
    }

    /// The fire of a code that [`Self::code`] wrote.
    ///
    /// # Panics
    ///
    /// On a code that `code` never writes: only the watchdog writes it.
    fn of_code(code: u8) -> Self {
        match code {
            0 => Self::NotFired,
            1 => Self::StepTimeout,
            2 => Self::WakeUpLimit,
            3 => Self::RunStop,
            other => panic!("the database step watchdog stored the fire code {other}"),
        }
    }
}

/// The fire of one attempt's watchdog, which the watchdog writes once and the
/// body's transaction handle and the end of the attempt read.
#[derive(Debug, Clone)]
struct FireRecord(Arc<AtomicU8>);

impl FireRecord {
    fn not_fired() -> Self {
        Self(Arc::new(AtomicU8::new(WatchdogFire::NotFired.code())))
    }

    fn write(&self, fire: WatchdogFire) {
        self.0.store(fire.code(), Ordering::SeqCst);
    }

    fn read(&self) -> WatchdogFire {
        WatchdogFire::of_code(self.0.load(Ordering::SeqCst))
    }
}

/// Which bound an attempt's budget comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepBound {
    /// The step's own timeout is the tighter bound.
    StepTimeout,
    /// The wake-up's remaining time is the tighter bound.
    WakeUpLimit,
}

impl StepBound {
    /// The fire of the watchdog when the budget of this bound passes. Pure.
    const fn fire(self) -> WatchdogFire {
        match self {
            Self::StepTimeout => WatchdogFire::StepTimeout,
            Self::WakeUpLimit => WatchdogFire::WakeUpLimit,
        }
    }
}

/// The server-side time budget of one attempt (`>= 1` ms).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StepBudget {
    millis: u64,
    bound: StepBound,
}

/// How the body of one attempt ended, after its classification.
#[derive(Debug)]
enum BodyEnd {
    /// The body returned its output, within its bounds.
    Returned(Vec<u8>),
    /// The wake-up's time limit or its cancel stopped the body.
    StoppedByWakeUp,
    /// The stop of the run stopped the body.
    StoppedByRunStop,
    /// The body raised its own error or passed its own time limit.
    Failed(AttemptFailure),
    /// The transaction cannot commit (a lost connection, a transient abort).
    TransactionLost(BrokerError),
    /// The body declared an error code that is not an [`ErrorCodeText`]: the
    /// attempt writes nothing, and the durable body gets
    /// [`DurableBodyError::InvalidCall`].
    DeclaredCodeRefused(ErrorCodeTextRefusal),
}

impl BodyEnd {
    /// The phase of the wake-up while the attempt ends. A time limit that
    /// stopped the body passed in the code of the step, also while its
    /// transaction rolls back; every other end is a database call. Pure.
    const fn phase(&self) -> WakeUpPhase {
        match self {
            Self::StoppedByWakeUp => WakeUpPhase::DatabaseStepUserSql,
            Self::StoppedByRunStop
            | Self::Returned(_)
            | Self::Failed(_)
            | Self::TransactionLost(_)
            | Self::DeclaredCodeRefused(_) => WakeUpPhase::PerennialDbCall,
        }
    }
}

/// The failure that ends one attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AttemptFailure {
    seat_end: SeatEndCode,
    error_code: ErrorCodeText,
    error_message: Option<String>,
    error_data: Option<Vec<u8>>,
}

/// What one attempt left.
#[derive(Debug)]
enum AttemptEnd {
    /// The step ended, or the wake-up cannot go on with it.
    Ended(DatabaseStepOutcome),
    /// The attempt failed and its retry is written.
    Retried { retry_due_at: DateTime<Utc> },
    /// The next attempt is not due yet; nothing was written.
    NotDue { retry_due_at: DateTime<Utc> },
}

/// The facts of the step that every attempt uses.
struct PreparedStep {
    task_run_id: Uuid,
    run_leaf: String,
    steps_leaf: String,
}

/// The facts that the open of one attempt read under the fence.
struct OpenAttempt {
    backend_pid: i32,
    began_at: DateTime<Utc>,
    attempt: i16,
    /// The hooks that the end of the step starts. Their limit keys are locked at
    /// the end.
    hooks: StepHookPlan,
}

/// What the log record of a failed rollback names: the step, its wake-up, its
/// task run, and its attempt once the attempt opened.
#[derive(Debug, Clone, Copy)]
struct RollbackLog {
    workflow_run_id: Uuid,
    step_seq: i32,
    wake_up_generation: i64,
    task_run_id: Uuid,
    attempt: Option<i16>,
}

impl RollbackLog {
    /// Before the attempt opened: its number is not known yet.
    fn before_open(call: &DatabaseStepCall<'_>, step: &PreparedStep) -> Self {
        Self {
            workflow_run_id: call.req.workflow_run_id,
            step_seq: call.req.step_seq,
            wake_up_generation: call.req.claim_generation,
            task_run_id: step.task_run_id,
            attempt: None,
        }
    }

    /// Of the attempt that `open` opened.
    fn of_open(call: &DatabaseStepCall<'_>, step: &PreparedStep, open: &OpenAttempt) -> Self {
        Self {
            attempt: Some(open.attempt),
            ..Self::before_open(call, step)
        }
    }
}

/// The open of an attempt: begun, or ended before its body.
enum AttemptOpening {
    Open(OpenAttempt),
    Closed(AttemptEnd),
}

// ---------------------------------------------------------------------------
// Main database step executor
// ---------------------------------------------------------------------------

/// Executes a durable database step (`kind = 3`, `invocation = 3`) on the
/// Perennial database: its attempts, each in its own transaction, until one
/// ends the step, a retry is due later, or the wake-up stops it. `body` runs
/// once per attempt. A retry whose delay is zero runs in this wake-up while
/// its time lasts; a later retry suspends the function to its due time.
///
/// Errors: a failed statement outside the body or a lost transaction
/// (transient: nothing of the attempt committed, the next wake-up runs the
/// step again); a step outside the version's definitions or an output that
/// does not encode (the run's quarantine); an input that does not encode
/// (the call's refusal).
pub async fn execute_database_step<F>(
    call: &DatabaseStepCall<'_>,
    _written: NoPendingEnd,
    mut body: F,
) -> Result<DatabaseStepOutcome, DurableBodyError>
where
    F: for<'a, 'tx> FnMut(
        DatabaseStepTx<'a, 'tx>,
    ) -> Pin<
        Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>,
    >,
{
    let _database_call = call.phase.enter(WakeUpPhase::PerennialDbCall);
    let Some(mut conn) = connection_of_step(call).await? else {
        return Ok(wake_up_time_limit(call));
    };
    let Some(step) = prepare_step(call, &mut conn).await? else {
        return Ok(DatabaseStepOutcome::RunAbsent);
    };
    match run_attempt(call, &step, conn, &mut body).await? {
        AttemptEnd::Ended(outcome) => Ok(outcome),
        AttemptEnd::NotDue { retry_due_at } | AttemptEnd::Retried { retry_due_at } => {
            Ok(retry_scheduled(call, &step, retry_due_at))
        }
    }
}

fn retry_scheduled(
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    retry_due_at: DateTime<Utc>,
) -> DatabaseStepOutcome {
    DatabaseStepOutcome::RetryScheduled {
        step_seq: call.req.step_seq,
        task_run_id: step.task_run_id,
        retry_due_at,
    }
}

fn wake_up_time_limit(call: &DatabaseStepCall<'_>) -> DatabaseStepOutcome {
    DatabaseStepOutcome::WakeUpTimeLimit {
        step_seq: call.req.step_seq,
    }
}

fn stopped_by_wake_up(call: &DatabaseStepCall<'_>) -> AttemptEnd {
    AttemptEnd::Ended(wake_up_time_limit(call))
}

/// The connection of the step, once one is free. `None`: the wake-up was
/// stopped first (its time limit, or its cancel).
///
/// Errors: no connection became free in the longest wait of the pool, or none
/// opened (transient: the next wake-up runs the step again).
async fn connection_of_step(
    call: &DatabaseStepCall<'_>,
) -> Result<Option<PooledConnection>, DurableBodyError> {
    let wake_up_left = call
        .wake_up_deadline
        .saturating_duration_since(tokio::time::Instant::now().into_std());
    let deadline = WorkDeadline::database_step_wait(wake_up_left);
    tokio::select! {
        biased;
        () = call.cancel.cancelled() => Ok(None),
        connection = checkout_batch(&call.target.pool, &STEP_TASK, deadline) => {
            Ok(Some(connection?))
        }
    }
}

/// The facts of the step that every attempt uses: its task run id, its
/// stored input, its registered task and its leaves. `None`: the run's
/// retention class is not registered (the run is gone).
async fn prepare_step(
    call: &DatabaseStepCall<'_>,
    conn: &mut PooledConnection,
) -> Result<Option<PreparedStep>, DurableBodyError> {
    let req = call.req;
    let task_run_id =
        mint_step_task_run_id(req.root_workflow_run_id, req.workflow_run_id, req.step_seq)?;
    let deadline = call.target.pool.worker_parent_work_deadline();
    let classes =
        load_retention_classes_on(conn, call.log, &[req.retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&req.retention_class_id) else {
        return Ok(None);
    };
    let class = req.retention_class_id;
    let run = req.workflow_run_id;
    Ok(Some(PreparedStep {
        task_run_id,
        run_leaf: retention_leaf_name("perennial_workflow_runs", run, class, meta)?,
        steps_leaf: retention_leaf_name("perennial_workflow_run_steps", run, class, meta)?,
    }))
}

/// Runs one attempt in its own transaction: open it, run
/// the body inside its savepoint and bounds, and end it by how the body
/// ended. Every path ends the transaction: a commit, or a rollback after
/// which nothing of the attempt stays. The open and the end have a deadline
/// each: the body between them runs for any time up to its budget.
async fn run_attempt<F>(
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    mut conn: PooledConnection,
    body: &mut F,
) -> Result<AttemptEnd, DurableBodyError>
where
    F: for<'a, 'tx> FnMut(
        DatabaseStepTx<'a, 'tx>,
    ) -> Pin<
        Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>,
    >,
{
    if call.cancel.is_cancelled() || budget_of(call).is_none() {
        return Ok(stopped_by_wake_up(call));
    }
    let pool = &call.target.pool;
    let deadline = pool.worker_parent_work_deadline();
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let opened = open_attempt_in(&mut tx, call, step, deadline).await;
    let unopened = RollbackLog::before_open(call, step);
    let open = match opened {
        Ok(AttemptOpening::Open(open)) => open,
        Ok(AttemptOpening::Closed(end)) => {
            roll_back_attempt(tx, unopened, deadline).await;
            return Ok(end);
        }
        Err(error) => {
            roll_back_attempt(tx, unopened, deadline).await;
            return Err(error);
        }
    };
    let named = RollbackLog::of_open(call, step, &open);
    // The budget again, right before the body's statements.
    let Some(budget) = budget_of(call) else {
        roll_back_attempt(tx, named, deadline).await;
        return Ok(stopped_by_wake_up(call));
    };
    if let Err(error) = enter_body_scope_in(&mut tx, call.log, budget, deadline).await {
        roll_back_attempt(tx, named, deadline).await;
        return Err(error.into());
    }
    let end = run_body_in(&mut tx, call, &open, budget, body).await;
    let _end_phase = call.phase.enter(end.phase());
    let end_deadline = pool.worker_parent_work_deadline();
    match (end, tx.late_cancel()) {
        (BodyEnd::Failed(failure), LateCancel::Possible) => {
            roll_back_attempt(tx, named, end_deadline).await;
            // Its place in the pool is free before the next checkout: the pool of the
            // steps can have one place.
            drop(conn);
            // On the heap: a step without a cancel request does not carry this future.
            Box::pin(end_failed_on_a_new_session(call, step, open, failure)).await
        }
        (end, LateCancel::Possible | LateCancel::NotPossible) => {
            end_attempt(tx, call, step, &open, end, end_deadline).await
        }
    }
}

/// Writes the failed end of the attempt `first`, whose transaction rolled back,
/// in a transaction on another connection. A cancel request of the watchdog can
/// still come to the session of the body, and there it could end the wait of
/// this commit for a synchronous standby.
///
/// The attempt opens again, with its checks, and keeps the start of `first`.
/// When the wake-up is stopped before a connection is free, nothing is written,
/// and a later wake-up runs the attempt again.
async fn end_failed_on_a_new_session(
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    first: OpenAttempt,
    failure: AttemptFailure,
) -> Result<AttemptEnd, DurableBodyError> {
    let Some(mut conn) = connection_of_step(call).await? else {
        return Ok(stopped_by_wake_up(call));
    };
    let deadline = call.target.pool.worker_parent_work_deadline();
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let unopened = RollbackLog::before_open(call, step);
    let open = match open_attempt_in(&mut tx, call, step, deadline).await {
        Ok(AttemptOpening::Open(again)) => OpenAttempt {
            began_at: first.began_at,
            ..again
        },
        Ok(AttemptOpening::Closed(end)) => {
            roll_back_attempt(tx, unopened, deadline).await;
            return Ok(end);
        }
        Err(error) => {
            roll_back_attempt(tx, unopened, deadline).await;
            return Err(error);
        }
    };
    call.log.log_script(&OPEN_BODY_SCOPE_SCRIPT);
    if let Err(error) = tx.run_script(&OPEN_BODY_SCOPE_SCRIPT, deadline).await {
        roll_back_attempt(tx, unopened, deadline).await;
        return Err(BrokerError::from(error).into());
    }
    let end = BodyEnd::Failed(failure);
    end_attempt(tx, call, step, &open, end, deadline).await
}

/// Opens one attempt: the backend pid, the lock of the open database step of the
/// run, the claim, an accepted stop and the state of the run, the attempt number
/// and the due time of a retried step, and the hooks. It takes no lock of the run:
/// a stop that commits after the read of the run is one that comes during the body.
///
/// Errors: [`DurableBodyError::Suspend`] when the run accepted a stop, and
/// [`DurableBodyError::RunNotActive`]; a failed statement.
async fn open_attempt_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    deadline: WorkDeadline,
) -> Result<AttemptOpening, DurableBodyError> {
    let req = call.req;
    let pid_rows = query_in(tx, call.log, &READ_PG_BACKEND_PID.bind().finish(), deadline).await?;
    let Some(pid_row) = pid_rows.first() else {
        let read = format!("the statement {}", READ_PG_BACKEND_PID.name());
        return Err(ContractBreach::impossible(read, "it answered no row").into());
    };
    let backend_pid: i32 = column(pid_row, &READ_PG_BACKEND_PID, "pid")?;
    lock_of_run_in(
        tx,
        call,
        &LOCK_OPEN_DATABASE_STEP,
        LOCK_NS_DATABASE_STEP,
        deadline,
    )
    .await?;
    match run_of_claim_in(tx, call, step, RunRead::OfTheOpen, deadline).await? {
        RunOfClaim::Held(run) => refuse_stopped_run(req, &run)?,
        RunOfClaim::Lost => return Ok(AttemptOpening::Closed(AttemptEnd::Ended(LOST_CLAIM))),
        RunOfClaim::Absent => return Ok(AttemptOpening::Closed(AttemptEnd::Ended(RUN_ABSENT))),
    }
    let before = attempts_before_in(tx, call, step, deadline).await?;
    if let Some(retry_due_at) = before.retry_due_at.filter(|due| *due > before.db_now) {
        return Ok(AttemptOpening::Closed(AttemptEnd::NotDue { retry_due_at }));
    }
    let attempt = before.attempts.saturating_add(1);
    let hooks = step_hooks_in(tx, call, step, attempt, deadline).await?;
    Ok(AttemptOpening::Open(OpenAttempt {
        backend_pid,
        began_at: before.db_now.max(req.wake_up_claimed_at),
        attempt,
        hooks,
    }))
}

const LOST_CLAIM: DatabaseStepOutcome = DatabaseStepOutcome::LostClaim;
const RUN_ABSENT: DatabaseStepOutcome = DatabaseStepOutcome::RunAbsent;

/// A read of the run row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunRead {
    /// The read of the open: it takes no lock, and it looks for an accepted stop.
    /// It runs after the wait for the lock of the open database step, so its
    /// snapshot has each stop that committed during that wait.
    OfTheOpen,
    /// The read of the end: it locks the row.
    OfTheEnd,
}

impl RunRead {
    /// The name of the statement in logs and errors.
    const fn statement(self) -> &'static str {
        match self {
            Self::OfTheOpen => "durable_db_step_read_run",
            Self::OfTheEnd => "durable_db_step_lock_run",
        }
    }

    /// The text of the statement over `run_leaf`. Parameters: the run and its
    /// class. Pure.
    fn sql(self, run_leaf: &str) -> String {
        match self {
            Self::OfTheOpen => format!(
                "SELECT state, wake_up_state, wake_up_worker_id, wake_up_generation, \
                        {} AS stop_accepted \
                 FROM perennial.{run_leaf} WHERE id = $1 AND retention_class_id = $2",
                stop_accepted_expression(run_leaf),
            ),
            Self::OfTheEnd => format!(
                "SELECT next_ended_rank, wake_up_state, wake_up_worker_id, wake_up_generation \
                 FROM perennial.{run_leaf} WHERE id = $1 AND retention_class_id = $2 FOR UPDATE"
            ),
        }
    }
}

/// What a read of the run row says of the claim of this wake-up.
enum RunOfClaim {
    /// This wake-up holds the run: the row that the read gave.
    Held(perennial_core_db::db::Row),
    /// Another generation holds the run, or none does.
    Lost,
    /// The run row or its leaf is gone.
    Absent,
}

/// Reads the run row by `read`, and whether this wake-up holds the run.
async fn run_of_claim_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    read: RunRead,
    deadline: WorkDeadline,
) -> Result<RunOfClaim, DurableBodyError> {
    let req = call.req;
    let statement = read.statement();
    let rows = match query_unnamed_in(
        tx,
        call.log,
        statement,
        &read.sql(&step.run_leaf),
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&req.workflow_run_id, &req.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => return Ok(RunOfClaim::Absent),
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };
    let Some(row) = rows.into_iter().next() else {
        return Ok(RunOfClaim::Absent);
    };
    let wake_up_state: i16 = get_col(&row, statement, "wake_up_state")?;
    let worker: Option<i32> = get_col(&row, statement, "wake_up_worker_id")?;
    let generation: Option<i64> = get_col(&row, statement, "wake_up_generation")?;
    let holds_it = wake_up_state == 2
        && worker == Some(req.worker_id)
        && generation == Some(req.claim_generation);
    match holds_it {
        false => Ok(RunOfClaim::Lost),
        true => Ok(RunOfClaim::Held(row)),
    }
}

/// Takes the advisory lock of the run in the namespace `namespace` by `statement`,
/// to the end of the transaction.
async fn lock_of_run_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    statement: &TypedStatement,
    namespace: i32,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let lock = statement
        .bind()
        .value(&namespace)
        .value(&call.req.workflow_run_id)
        .finish();
    let _locked: Vec<perennial_core_db::db::Row> = query_in(tx, call.log, &lock, deadline).await?;
    Ok(())
}

/// Refuses to start a body for the held run of `run`, the row that
/// [`RunRead::OfTheOpen`] gave, when the run accepted a stop or is not active. The
/// stop comes first: the next wake-up applies it. Pure.
///
/// Errors: [`DurableBodyError::Suspend`] for the stop,
/// [`DurableBodyError::RunNotActive`], and a column that does not decode.
fn refuse_stopped_run(
    req: &DatabaseStepRequest,
    run: &perennial_core_db::db::Row,
) -> Result<(), DurableBodyError> {
    use crate::durable::HeldRunNotActive;
    let statement = RunRead::OfTheOpen.statement();
    match StopLook::of_row(run, statement)? {
        StopLook::StopAccepted => {
            let signal = stop_pending_signal(req.step_seq, Some(req.claim_generation));
            return Err(DurableBodyError::Suspend(signal));
        }
        StopLook::NoStop => {}
    }
    let state: i16 = get_col(run, statement, "state")?;
    match held_run_state(req.workflow_run_id, req.claim_generation, state)? {
        HeldRunState::Active => Ok(()),
        HeldRunState::Paused => Err(DurableBodyError::RunNotActive {
            state: HeldRunNotActive::Paused,
        }),
        HeldRunState::Ending => Err(DurableBodyError::RunNotActive {
            state: HeldRunNotActive::Ending,
        }),
    }
}

/// The locks of the end of an attempt: the run row, the run lock and the limit
/// keys of the hook targets. Gives the ended rank of the step. A pause or a cancel
/// that came during the body does not stop the end: it checks the claim only.
///
/// Errors: [`DurableBodyError::LostClaim`] when another worker took the run, and
/// [`DurableBodyError::RunAbsent`]; a failed statement.
async fn lock_run_for_the_end_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    deadline: WorkDeadline,
) -> Result<i32, DurableBodyError> {
    let read = RunRead::OfTheEnd;
    let next_rank: i32 = match run_of_claim_in(tx, call, step, read, deadline).await? {
        RunOfClaim::Held(run) => {
            let stored: i32 = get_col(&run, read.statement(), "next_ended_rank")?;
            stored.max(call.req.next_ended_rank)
        }
        RunOfClaim::Lost => return Err(DurableBodyError::LostClaim),
        RunOfClaim::Absent => return Err(DurableBodyError::RunAbsent),
    };
    lock_of_run_in(
        tx,
        call,
        &LOCK_WORKFLOW_RUN_EXCL,
        LOCK_NS_WORKFLOW_RUN,
        deadline,
    )
    .await?;
    open.hooks
        .lock_limit_keys_in(tx, call.log, deadline)
        .await?;
    Ok(next_rank)
}

/// The attempts that the step used before this one, the due time of its
/// next attempt, and the database clock.
struct AttemptsBefore {
    attempts: i16,
    retry_due_at: Option<DateTime<Utc>>,
    db_now: DateTime<Utc>,
}

/// Reads the superseded attempt rows of the step's task run (none for its
/// first attempt) and the clock. The read names the partitioned table, so a
/// leaf that holds no row of the run yet reads as no attempt.
async fn attempts_before_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    deadline: WorkDeadline,
) -> Result<AttemptsBefore, DurableBodyError> {
    let bound = READ_ATTEMPTS_BEFORE
        .bind()
        .value(&step.task_run_id)
        .value(&call.req.retention_class_id)
        .finish();
    let rows = query_in(tx, call.log, &bound, deadline).await?;
    let Some(row) = rows.first() else {
        let read = format!("the statement {}", READ_ATTEMPTS_BEFORE.name());
        return Err(ContractBreach::impossible(read, "it answered no row").into());
    };
    Ok(AttemptsBefore {
        attempts: column(row, &READ_ATTEMPTS_BEFORE, "attempts")?,
        retry_due_at: column(row, &READ_ATTEMPTS_BEFORE, "retry_due_at")?,
        db_now: column(row, &READ_ATTEMPTS_BEFORE, "db_now")?,
    })
}

static READ_ATTEMPTS_BEFORE: TypedStatement = TypedStatement::new(
    "durable_db_step_attempts_before",
    "SELECT perennial.perennial_clock_timestamp() AS db_now, count(*)::smallint AS attempts, \
            max(retry_due_at) AS retry_due_at \
     FROM perennial.perennial_task_run_superseded_attempts \
     WHERE task_run_id = $1 AND retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

// ---------------------------------------------------------------------------
// The body of one attempt: its bounds, its watchdog, its classification
// ---------------------------------------------------------------------------

/// The server-side budget of an attempt that starts now: the tighter of the
/// step's own timeout and the wake-up's remaining time, in whole
/// milliseconds. `None` below 1 ms: PostgreSQL reads a `statement_timeout`
/// of 0 as no timeout, so the attempt does not begin.
fn budget_of(call: &DatabaseStepCall<'_>) -> Option<StepBudget> {
    let wake_up_left = call
        .wake_up_deadline
        .saturating_duration_since(tokio::time::Instant::now().into_std());
    budget_within(call.req.config.step_timeout, wake_up_left)
}

/// Whether the wake-up has less than one millisecond left, the part that a budget rounds
/// down. The cancel of a wake-up stops a step at any time before.
fn budget_is_spent(call: &DatabaseStepCall<'_>) -> bool {
    call.wake_up_deadline
        .saturating_duration_since(tokio::time::Instant::now().into_std())
        < Duration::from_millis(1)
}

/// The budget within `step_timeout` and `wake_up_left`, capped at the
/// largest `statement_timeout` (`i32::MAX` ms). Pure.
fn budget_within(step_timeout: Option<Duration>, wake_up_left: Duration) -> Option<StepBudget> {
    // The step timeout is a length that a statement must not end before:
    // whole milliseconds rounded UP. The time that the wake-up has left is a
    // limit that the statement must not run past: whole milliseconds rounded
    // DOWN. The cap is the real PostgreSQL maximum.
    let capped = |millis: u64| millis.min(STATEMENT_TIMEOUT_MAXIMUM_MS);
    let step_millis = |timeout: Duration| -> u64 {
        match u64::try_from(timeout.as_micros()) {
            Ok(micros) => capped(millis_rounded_up(micros)),
            Err(_over_u64) => STATEMENT_TIMEOUT_MAXIMUM_MS,
        }
    };
    let wake_up_ms = match u64::try_from(wake_up_left.as_millis()) {
        Ok(millis) => capped(millis),
        Err(_over_u64) => STATEMENT_TIMEOUT_MAXIMUM_MS,
    };
    let budget = match step_timeout {
        Some(timeout) if step_millis(timeout) <= wake_up_ms => StepBudget {
            millis: step_millis(timeout),
            bound: StepBound::StepTimeout,
        },
        Some(_) | None => StepBudget {
            millis: wake_up_ms,
            bound: StepBound::WakeUpLimit,
        },
    };
    (budget.millis >= 1).then_some(budget)
}

/// The largest `statement_timeout` and `lock_timeout` that PostgreSQL takes
/// (an `integer` of milliseconds).
const STATEMENT_TIMEOUT_MAXIMUM_MS: u64 = i32::MAX as u64;

/// Opens the scope of the body: its limits ([`apply_body_limits`]), then the
/// planner settings of the server and the savepoint that a failed body rolls
/// back to ([`OPEN_BODY_SCOPE_SCRIPT`]).
async fn enter_body_scope_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    budget: StepBudget,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    apply_body_limits(tx, log, budget.millis, deadline).await?;
    log.log_script(&OPEN_BODY_SCOPE_SCRIPT);
    tx.run_script(&OPEN_BODY_SCOPE_SCRIPT, deadline)
        .await
        .map_err(BrokerError::from)
}

/// Runs the body of one attempt with the watchdog armed at its budget, checks
/// the deferred constraints of a body that returned, and classifies how it
/// ended, all in the phase of the code of the step. A cancel
/// request that the watchdog sent stays a late cancel of `tx`: it can still
/// come.
async fn run_body_in<F>(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    open: &OpenAttempt,
    budget: StepBudget,
    body: &mut F,
) -> BodyEnd
where
    F: for<'a, 'tx> FnMut(
        DatabaseStepTx<'a, 'tx>,
    ) -> Pin<
        Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>,
    >,
{
    let _code_of_the_step = call.phase.enter(WakeUpPhase::DatabaseStepUserSql);
    let run_stopped = CancellationToken::new();
    let body_time = StepBodyTime::new();
    let watchdog = BodyWatchdog::arm(WatchdogArm {
        session: tx.cancel_target(),
        budget,
        body_time: body_time.clone(),
        wake_up_cancel: call.cancel.clone(),
        run_stopped: run_stopped.clone(),
    });
    // The clock of the watchdog: the limit wins also when the body ends before the watchdog
    // has its turn ([`limit_passed`]).
    let started = now_of_the_timers();
    let result = {
        let step_tx = DatabaseStepTx {
            tx: &mut *tx,
            log: call.log,
            fired: watchdog.fired.clone(),
            backend_pid: open.backend_pid,
            remaining_ms: budget.millis,
            app_database: call.target.app_database.clone(),
            codec: call.codec,
            stored_value_limit: call.req.stored_value_limit,
            creating_run: call.req.workflow_run_id,
            creating_step_seq: call.req.step_seq,
            pool_role: call.target.pool.role(),
            ids: call.target.ids,
            body_time: body_time.clone(),
        };
        let mut running = body(step_tx);
        tokio::select! {
            biased;
            result = &mut running => result,
            () = call.run_stop.asks_to_stop() => {
                run_stopped.cancel();
                running.await
            }
        }
    };
    // A transaction that can only roll back has no constraint to check: the end
    // of the attempt names what aborted it.
    let can_commit = watchdog.fired.read() == WatchdogFire::NotFired && tx.aborted_by().is_none();
    let result = match result {
        Ok(output) if can_commit => check_deferred_constraints_in(tx, call.log, budget)
            .await
            .map(|()| output),
        ended => ended,
    };
    let elapsed = now_of_the_timers().saturating_duration_since(started);
    let ran = ran_against(budget.bound, elapsed, body_time.waited());
    let watched = watchdog.disarm_and_join().await;
    match watched.request {
        CancelRequest::NotSent => {}
        CancelRequest::MayArrive => tx.expect_late_cancel(),
    }
    let end = classify_body_end(
        BodyRun {
            result,
            fired: limit_passed(watched.fired, ran, budget),
            aborted_by: tx.aborted_by(),
            connection: StepConnection::of(tx),
            budget: BudgetAtTheEnd::after(elapsed, budget),
        },
        budget.bound,
        call.cancel.is_cancelled(),
    );
    if matches!(end, BodyEnd::StoppedByWakeUp) && budget_is_spent(call) {
        call.phase
            .stopped_by_the_limit(WakeUpPhase::DatabaseStepUserSql);
    }
    end
}

/// Checks the deferred constraints that the writes of the body broke
/// ([`CHECK_DEFERRED_CONSTRAINTS_SCRIPT`]), within the limits of the body.
///
/// Errors: a broken constraint, or a check that failed, as the error of the body.
async fn check_deferred_constraints_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    budget: StepBudget,
) -> Result<(), DatabaseStepBodyError> {
    let unit = WorkDeadline::database_step_body(Duration::from_millis(budget.millis));
    log.log_script(&CHECK_DEFERRED_CONSTRAINTS_SCRIPT);
    tx.run_script(&CHECK_DEFERRED_CONSTRAINTS_SCRIPT, unit)
        .await
        .map_err(DatabaseStepBodyError::Sql)
}

/// The time that counts against a budget of `bound` for a body that ended
/// `elapsed` after the core handed it over, and that waited for its host for
/// `waited` of it. The timeout of a step counts from the begin of its body; the
/// time limit of a wake-up counts each wait in it. Pure.
fn ran_against(bound: StepBound, elapsed: Duration, waited: Duration) -> Duration {
    match bound {
        StepBound::StepTimeout => elapsed.saturating_sub(waited),
        StepBound::WakeUpLimit => elapsed,
    }
}

/// The limit that passed while the body ran for `ran`: the one that the
/// watchdog saw, else the bound of `budget` when the body ran for all of it.
/// The server counts the same budget from the start of a statement
/// (`statement_timeout`, `lock_timeout`), so it can refuse the statement, and
/// the body can end, before the watchdog wakes. Pure.
fn limit_passed(fired: WatchdogFire, ran: Duration, budget: StepBudget) -> WatchdogFire {
    match fired {
        WatchdogFire::NotFired if ran >= Duration::from_millis(budget.millis) => {
            budget.bound.fire()
        }
        seen @ (WatchdogFire::NotFired
        | WatchdogFire::StepTimeout
        | WatchdogFire::WakeUpLimit
        | WatchdogFire::RunStop) => seen,
    }
}

/// The body's result with the limit that passed while it ran, what made its
/// transaction able only to roll back, and whether its connection is still
/// there.
struct BodyRun {
    result: Result<Vec<u8>, DatabaseStepBodyError>,
    fired: WatchdogFire,
    aborted_by: Option<AbortedBy>,
    connection: StepConnection,
    budget: BudgetAtTheEnd,
}

/// Whether the server can have refused a statement of the body at the budget of the attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BudgetAtTheEnd {
    /// The body ran for the whole budget.
    Spent,
    /// It did not. A refusal at a time bound comes from a setting of the app, or from a
    /// cancel by hand.
    TimeLeft,
}

impl BudgetAtTheEnd {
    /// The state of `budget` when the body ended `elapsed` after the core handed it over.
    /// The server counts the budget from the start of a statement, which is later, so it
    /// refuses none at the budget before `elapsed` has it. The waits for the host count
    /// too: the server does not know them. Pure.
    fn after(elapsed: Duration, budget: StepBudget) -> Self {
        match elapsed >= Duration::from_millis(budget.millis) {
            true => Self::Spent,
            false => Self::TimeLeft,
        }
    }
}

/// The connection of the transaction of a step when its body ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepConnection {
    /// The connection is there: the end of the body decides.
    Kept,
    /// The connection was discarded, for example after a lost socket: the
    /// transaction is lost whatever the body answered, as a body of any client
    /// can catch the error of the loss or raise it again.
    Lost,
}

impl StepConnection {
    /// The connection of `tx`. Pure.
    fn of(tx: &Transaction<'_>) -> Self {
        match tx.is_broken() {
            true => Self::Lost,
            false => Self::Kept,
        }
    }
}

/// The loss of a transaction whose connection was discarded. Pure.
fn lost_with_its_connection() -> BrokerError {
    BrokerError::from(StatementFailure::NotSent {
        statement: "durable_db_step_commit",
        cause: NotSentCause::ConnectionDiscarded,
    })
}

/// The loss of a transaction that the server aborted for a conflict with
/// another one. No client tells the core that an error of its body is such an
/// abort, so the transaction itself says it. Pure.
fn lost_to_a_conflict(aborted_by: Option<AbortedBy>) -> Option<BrokerError> {
    aborted_by.filter(|by| by.is_a_conflict()).map(|by| {
        BrokerError::from(StatementFailure::NotSent {
            statement: "durable_db_step_commit",
            cause: NotSentCause::TransactionAborted { by },
        })
    })
}

/// How the body of an attempt ended. The limits come first
/// ([`limit_passed`]): the wake-up's cancel, or its limit, or the stop of the
/// run stops the attempt whatever the body gave, and the step's own timeout is `TASK_TIMEOUT`
/// whatever the body gave. Then an abort of the server for a conflict loses the
/// transaction ([`lost_to_a_conflict`]). Then the body's result: a statement refused at a
/// time bound (its SQLSTATE) is the timeout of the bound that the budget came
/// from, when the budget is spent, else the body's own error; a transient statement failure loses the transaction; any other
/// error is the body's own. Pure.
fn classify_body_end(run: BodyRun, bound: StepBound, wake_up_cancelled: bool) -> BodyEnd {
    let BodyRun {
        result,
        fired,
        aborted_by,
        connection,
        budget,
    } = run;
    match (wake_up_cancelled, fired) {
        (true, _) | (false, WatchdogFire::WakeUpLimit) => return BodyEnd::StoppedByWakeUp,
        (false, WatchdogFire::RunStop) => return BodyEnd::StoppedByRunStop,
        (false, WatchdogFire::StepTimeout) => return BodyEnd::Failed(timed_out()),
        (false, WatchdogFire::NotFired) => {}
    }
    if let Some(lost) = lost_to_a_conflict(aborted_by) {
        return BodyEnd::TransactionLost(lost);
    }
    match connection {
        StepConnection::Lost => return BodyEnd::TransactionLost(lost_with_its_connection()),
        StepConnection::Kept => {}
    }
    match result {
        Ok(output) => BodyEnd::Returned(output),
        Err(DatabaseStepBodyError::Declared {
            error_code,
            error_message,
            error_data,
        }) => match ErrorCodeText::parse(&error_code) {
            Ok(error_code) => BodyEnd::Failed(AttemptFailure {
                seat_end: SeatEndCode::BodyEnded,
                error_code,
                error_message,
                error_data,
            }),
            Err(refusal) => BodyEnd::DeclaredCodeRefused(refusal),
        },
        Err(DatabaseStepBodyError::Unhandled(message)) => BodyEnd::Failed(unhandled(message)),
        Err(DatabaseStepBodyError::ClientEnd { end, message }) => {
            BodyEnd::Failed(client_end(end, message))
        }
        Err(DatabaseStepBodyError::Sql(failure)) => classify_sql_failure(failure, bound, budget),
        Err(DatabaseStepBodyError::Outbox(error)) => classify_outbox_failure(error),
        Err(DatabaseStepBodyError::CallerStatement(error)) => {
            classify_caller_statement_failure(&error, bound, budget)
        }
    }
}

/// What a SQLSTATE of a caller-transaction statement means for the step.
enum CallerStatementEffect {
    /// Refused at a server time bound.
    TimeBound,
    /// The transaction is lost: the same step can run again.
    TransactionLost,
    /// The body's own error.
    BodyError,
}

/// The effect of the driver's SQLSTATE `sqlstate`. Pure.
fn caller_statement_effect(sqlstate: &SqlStateOf) -> CallerStatementEffect {
    match sqlstate {
        SqlStateOf::ConnectionLost => CallerStatementEffect::TransactionLost,
        SqlStateOf::Database(code) => match code.as_str() {
            text if text == SqlState::QUERY_CANCELED.code()
                || text == SqlState::LOCK_NOT_AVAILABLE.code() =>
            {
                CallerStatementEffect::TimeBound
            }
            text => match classify_transient_or_deploy(Some(text), false) {
                SqlStateClassification::Transient(_) | SqlStateClassification::OutcomeUnknown => {
                    CallerStatementEffect::TransactionLost
                }
                SqlStateClassification::Deploy(_) | SqlStateClassification::Unrecognized => {
                    CallerStatementEffect::BodyError
                }
            },
        },
        SqlStateOf::DatabaseCodeAbsent
        | SqlStateOf::DatabaseCodeMalformed
        | SqlStateOf::NotADatabaseError => CallerStatementEffect::BodyError,
    }
}

/// A failed statement of a caller-transaction send of the body, by the
/// SQLSTATE that the driver gave (as [`classify_sql_failure`]). Pure.
fn classify_caller_statement_failure(
    error: &CallerTxError,
    bound: StepBound,
    budget: BudgetAtTheEnd,
) -> BodyEnd {
    let effect = match error {
        CallerTxError::Driver { sqlstate, .. } => caller_statement_effect(sqlstate),
        CallerTxError::StatementBuild(_)
        | CallerTxError::Row(_)
        | CallerTxError::RowBound(_)
        | CallerTxError::NullInRequiredColumn { .. }
        | CallerTxError::StoredRow(_)
        | CallerTxError::OtherInstallation { .. }
        | CallerTxError::InstallationNotRead(_) => CallerStatementEffect::BodyError,
    };
    match effect {
        CallerStatementEffect::TimeBound => time_bound_end(bound, budget, || error.to_string()),
        CallerStatementEffect::TransactionLost => {
            BodyEnd::TransactionLost(BrokerError::ConnectionFailed(error.to_string()))
        }
        CallerStatementEffect::BodyError => BodyEnd::Failed(unhandled(error.to_string())),
    }
}

/// A failed statement of the body: refused at a time bound (by SQLSTATE),
/// lost with its transaction (a transient cause), or the body's own error.
/// Pure.
fn classify_sql_failure(
    failure: StatementFailure,
    bound: StepBound,
    budget: BudgetAtTheEnd,
) -> BodyEnd {
    match is_time_bound_refusal(&failure) {
        true => time_bound_end(bound, budget, || BrokerError::from(failure).to_string()),
        false => body_error_end(BrokerError::from(failure)),
    }
}

/// The end of a body whose statement the server refused at a time bound: the timeout of
/// `bound`, when the budget that came from it is spent, else the body's own error with the
/// text of `message`. Pure.
fn time_bound_end(
    bound: StepBound,
    budget: BudgetAtTheEnd,
    message: impl FnOnce() -> String,
) -> BodyEnd {
    match (budget, bound) {
        (BudgetAtTheEnd::Spent, StepBound::StepTimeout) => BodyEnd::Failed(timed_out()),
        (BudgetAtTheEnd::Spent, StepBound::WakeUpLimit) => BodyEnd::StoppedByWakeUp,
        (BudgetAtTheEnd::TimeLeft, StepBound::StepTimeout | StepBound::WakeUpLimit) => {
            BodyEnd::Failed(unhandled(message()))
        }
    }
}

/// A failed caller-transaction send of the body: a transient database cause
/// loses the transaction; any other cause is the body's own error. Pure.
fn classify_outbox_failure(error: OutboxError) -> BodyEnd {
    match error {
        OutboxError::Broker(broker) => body_error_end(broker),
        refused @ (OutboxError::Send(_)
        | OutboxError::Start(_)
        | OutboxError::HeldSignal(_)
        | OutboxError::Validation(_)
        | OutboxError::StatementBuild(_)
        | OutboxError::Installation(_)
        | OutboxError::InvalidCommandId { .. }
        | OutboxError::PayloadOverMaximum { .. }
        | OutboxError::AnswerDetailOverMaximum { .. }
        | OutboxError::SeparateDatabaseIsEngineDatabase { .. }
        | OutboxError::AppOutboxTableMissing
        | OutboxError::AppOutboxSchemaOld { .. }
        | OutboxError::OutboxOfAnotherInstallation { .. }
        | OutboxError::CallOfAnotherDatabase { .. }
        | OutboxError::CallStorageMismatch { .. }
        | OutboxError::MalformedPayload { .. }
        | OutboxError::UnsupportedPayloadVersion { .. }
        | OutboxError::CorruptCommandRecord { .. }) => {
            BodyEnd::Failed(unhandled(refused.to_string()))
        }
    }
}

/// A database error that the body raised: transient, the transaction is
/// lost; permanent, the body's unhandled error. Pure.
fn body_error_end(error: BrokerError) -> BodyEnd {
    match error.is_retryable() {
        true => BodyEnd::TransactionLost(error),
        false => BodyEnd::Failed(unhandled(error.to_string())),
    }
}

/// Whether a statement was refused at a server time bound: `query_canceled`
/// (57014: the statement timeout, or the watchdog's cancel request) or
/// `lock_not_available` (55P03: the lock timeout). Read from the SQLSTATE,
/// never from the error text. Pure.
fn is_time_bound_refusal(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            let code = cause.server_error().code();
            *code == SqlState::QUERY_CANCELED || *code == SqlState::LOCK_NOT_AVAILABLE
        }
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

fn timed_out() -> AttemptFailure {
    AttemptFailure {
        seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
        error_code: ErrorCodeText::engine_written(BuiltInCode::TaskTimeout.as_str()),
        error_message: Some("the database step passed its own timeout".to_owned()),
        error_data: None,
    }
}

/// The failure of an attempt that the client ended as `end`. Pure.
fn client_end(end: ClientEnd, message: String) -> AttemptFailure {
    AttemptFailure {
        seat_end: SeatEndCode::BodyEnded,
        error_code: ErrorCodeText::engine_written(end.code().as_str()),
        error_message: Some(message),
        error_data: None,
    }
}

fn unhandled(message: String) -> AttemptFailure {
    AttemptFailure {
        seat_end: SeatEndCode::BodyEnded,
        error_code: ErrorCodeText::engine_written(BuiltInCode::UnhandledException.as_str()),
        error_message: Some(message),
        error_data: None,
    }
}

/// How long the server has to end a statement at the timeout of the step before
/// the watchdog sends a cancel request. The server counts that timeout from the
/// start of a statement (`statement_timeout`), so it ends a statement that
/// started with the body when the watchdog wakes. A request is for a statement
/// that started later.
///
/// Engine tuning. A longer wait lets a body of several statements run longer
/// past its timeout; a shorter one sends more requests for a statement that the
/// server has just ended. The end of the attempt is right with each value: after
/// a request it uses another session ([`end_failed_on_a_new_session`]).
const SERVER_TIMEOUT_FIRST: Duration = Duration::from_millis(100);

/// Whether the watchdog sent a cancel request for the session of its attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelRequest {
    NotSent,
    /// The watchdog began to send one. The protocol answers no request, so
    /// nothing says when it arrives.
    MayArrive,
}

/// What the watchdog did until the body ended.
struct Watched {
    fired: WatchdogFire,
    request: CancelRequest,
}

/// What the watchdog of one attempt watches.
struct WatchdogArm {
    /// Where a cancel request for the session of the attempt goes.
    session: CancelTarget,
    budget: StepBudget,
    /// The waits of the body for its host.
    body_time: StepBodyTime,
    wake_up_cancel: CancellationToken,
    /// Cancelled when the run asks its running steps to stop.
    run_stopped: CancellationToken,
}

/// The watchdog of the body of one attempt: it fires at the budget, at the
/// wake-up's cancel or at the stop of the run, and then cancels what the session of the attempt still
/// runs.
struct BodyWatchdog {
    body_ended: CancellationToken,
    fired: FireRecord,
    handle: tokio::task::JoinHandle<CancelRequest>,
}

impl BodyWatchdog {
    fn arm(arm: WatchdogArm) -> Self {
        let body_ended = CancellationToken::new();
        let fired = FireRecord::not_fired();
        // The core calls the body after this, so no wait of the body is older.
        let begun_at = tokio::time::Instant::now();
        let handle = tokio::spawn(watch_body(arm, begun_at, body_ended.clone(), fired.clone()));
        Self {
            body_ended,
            fired,
            handle,
        }
    }

    /// Tells the watchdog that the body ended, and reads what it did. It waits
    /// for no connection and for no answer of the server.
    ///
    /// # Panics
    ///
    /// When the watchdog task panicked: the panic goes on here.
    async fn disarm_and_join(self) -> Watched {
        self.body_ended.cancel();
        let request = match self.handle.await {
            Ok(request) => request,
            Err(join) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
            // The runtime is shutting down: nothing says how far the task came.
            Err(_cancelled) => CancelRequest::MayArrive,
        };
        Watched {
            fired: self.fired.read(),
            request,
        }
    }
}

/// The watchdog task: waits for the end of the body, the wake-up's cancel, the
/// stop of the run or the budget. At a fire it records what passed (the wake-up's cancel
/// stops the body as the wake-up's time limit does), and sends one cancel
/// request when the body goes on. After a stop of the wake-up or of the run nothing more is
/// written in the session, so the request goes out at once; after the timeout
/// of the step the server comes first ([`SERVER_TIMEOUT_FIRST`]).
///
/// One request ends the statement that runs at its arrival. No statement of the
/// body's own SQL starts after the fire, so the body has no later one.
async fn watch_body(
    arm: WatchdogArm,
    begun_at: tokio::time::Instant,
    body_ended: CancellationToken,
    fired: FireRecord,
) -> CancelRequest {
    let (passed, server_first) = tokio::select! {
        biased;
        () = body_ended.cancelled() => return CancelRequest::NotSent,
        () = arm.wake_up_cancel.cancelled() => (WatchdogFire::WakeUpLimit, Duration::ZERO),
        () = arm.run_stopped.cancelled() => (WatchdogFire::RunStop, Duration::ZERO),
        () = budget_passes(arm.budget, arm.body_time, begun_at) => {
            let server_first = match arm.budget.bound {
                StepBound::StepTimeout => SERVER_TIMEOUT_FIRST,
                StepBound::WakeUpLimit => Duration::ZERO,
            };
            (arm.budget.bound.fire(), server_first)
        }
    };
    fired.write(passed);
    tokio::select! {
        biased;
        () = body_ended.cancelled() => return CancelRequest::NotSent,
        () = tokio::time::sleep(server_first) => {}
    }
    tokio::select! {
        biased;
        () = body_ended.cancelled() => {}
        outcome = arm.session.send() => log_unsent_request(&outcome),
    }
    CancelRequest::MayArrive
}

/// Completes when `budget` passed. The timeout of the step does not count the time
/// in which the body waited for its host.
async fn budget_passes(
    budget: StepBudget,
    body_time: StepBodyTime,
    begun_at: tokio::time::Instant,
) {
    let millis = Duration::from_millis(budget.millis);
    match budget.bound {
        StepBound::StepTimeout => body_time.passes(millis, begun_at).await,
        StepBound::WakeUpLimit => tokio::time::sleep_until(begun_at + millis).await,
    }
}

/// The log line of a cancel request that was not sent.
fn log_unsent_request(outcome: &CancelRequestOutcome) {
    match outcome {
        CancelRequestOutcome::Sent => {}
        CancelRequestOutcome::Failed(_) | CancelRequestOutcome::TimedOut { .. } => tracing::warn!(
            %outcome,
            "the cancel request of a database step was not sent ({outcome}); the statement \
             timeout of the step ends its statement"
        ),
    }
}

// ---------------------------------------------------------------------------
// The end of one attempt
// ---------------------------------------------------------------------------

/// Ends the transaction of one attempt by how its body ended.
async fn end_attempt(
    tx: Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    end: BodyEnd,
    deadline: WorkDeadline,
) -> Result<AttemptEnd, DurableBodyError> {
    let named = RollbackLog::of_open(call, step, open);
    match end {
        BodyEnd::StoppedByWakeUp => {
            roll_back_attempt(tx, named, deadline).await;
            Ok(stopped_by_wake_up(call))
        }
        BodyEnd::StoppedByRunStop => {
            roll_back_attempt(tx, named, deadline).await;
            Ok(AttemptEnd::Ended(DatabaseStepOutcome::StoppedByRunStop {
                step_seq: call.req.step_seq,
            }))
        }
        BodyEnd::TransactionLost(error) => {
            roll_back_attempt(tx, named, deadline).await;
            Err(DurableBodyError::Broker(error))
        }
        BodyEnd::DeclaredCodeRefused(refusal) => {
            roll_back_attempt(tx, named, deadline).await;
            Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::DeclaredErrorCodeRefused(refusal),
            ))
        }
        BodyEnd::Returned(output) => end_returned(tx, call, step, open, output, deadline).await,
        BodyEnd::Failed(failure) => {
            let retry = &call.req.config.retry;
            let then = retry.after_failure(open.attempt, failure.error_code.as_str());
            end_failed(tx, call, step, open, failure, then, deadline).await
        }
    }
}

/// The body returned: its output, stored; an output above the stored value
/// limit fails the step with `RESULT_TOO_LARGE`, which no policy retries. A body
/// that went on after a failed statement or a refused call has no transaction to
/// commit: the attempt fails with `STEP_TRANSACTION_ABORTED`, and its message
/// names the cause.
async fn end_returned(
    mut tx: Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    output: Vec<u8>,
    deadline: WorkDeadline,
) -> Result<AttemptEnd, DurableBodyError> {
    let named = RollbackLog::of_open(call, step, open);
    if let Some(by) = tx.aborted_by() {
        let failure = AttemptFailure {
            seat_end: SeatEndCode::BodyEnded,
            error_code: ErrorCodeText::engine_written(BuiltInCode::StepTransactionAborted.as_str()),
            error_message: Some(format!(
                "the body returned an output, but its transaction can only roll back: {by}"
            )),
            error_data: None,
        };
        let retry = &call.req.config.retry;
        let then = retry.after_failure(open.attempt, failure.error_code.as_str());
        return end_failed(tx, call, step, open, failure, then, deadline).await;
    }
    let context = CodecContext {
        root: CodecRoot::workflow_run(call.req.root_workflow_run_id),
        role: CodecRole::Output,
    };
    let limit = Some(call.req.stored_value_limit);
    let stored = match encode_stored_bytes(Some(call.codec), &output, &context, limit) {
        Ok(stored) => stored,
        Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            let failure = AttemptFailure {
                seat_end: SeatEndCode::BodyEnded,
                error_code: ErrorCodeText::engine_written(BuiltInCode::ResultTooLarge.as_str()),
                error_message: Some(format!(
                    "database step result size {actual} exceeds limit {limit}"
                )),
                error_data: None,
            };
            let then = AfterFailure::EndStep;
            return end_failed(tx, call, step, open, failure, then, deadline).await;
        }
        Err(error) => {
            roll_back_attempt(tx, named, deadline).await;
            return Err(end_of_codec_refusal(
                call.req.step_seq,
                UnreadableRecord::ValueToStore,
                "the output of the database step",
                &error,
            ));
        }
    };
    let written = write_success_in(&mut tx, call, step, open, &stored, deadline).await;
    let (ended_at, ended_rank) = finish_attempt_tx(tx, written, named, deadline).await?;
    Ok(AttemptEnd::Ended(DatabaseStepOutcome::Succeeded {
        step_seq: call.req.step_seq,
        task_run_id: step.task_run_id,
        plain_output: output,
        stored_envelope: stored,
        ended_at,
        ended_rank,
        backend_pid: open.backend_pid,
    }))
}

/// Writes a returned attempt: its savepoint released, the engine's bounds
/// back, the locks of the end, the attempt's end, the step's end with its
/// rank, and its hooks. Gives the time and the rank of the end.
async fn write_success_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    stored_output: &[u8],
    deadline: WorkDeadline,
) -> Result<(DateTime<Utc>, i32), DurableBodyError> {
    release_savepoint(tx, call.log, deadline).await?;
    restore_engine_session(tx, call.log, deadline).await?;
    let ended_rank = lock_run_for_the_end_in(tx, call, step, open, deadline).await?;
    let row_end = AttemptRowEnd::Completed { stored_output };
    let ended = end_attempt_row_in(tx, call, step, open, row_end, deadline).await?;
    let end = StepEndWrite {
        state: StepEndState::Succeeded,
        ended_at: ended.ended_at,
        ended_rank,
    };
    write_step_end_in(tx, call, step, open, &end, deadline).await?;
    Ok((ended.ended_at, ended_rank))
}

/// The failed end of an attempt, prepared once for each write of it.
struct FailedEnd<'f> {
    failure: &'f AttemptFailure,
    /// The stored form of the failure's error data.
    error_data: Option<&'f [u8]>,
    then: AfterFailure,
}

/// What the write of a failed end wrote.
enum WrittenFailure {
    /// The superseded attempt row; the step stays started.
    RetryDueAt(DateTime<Utc>),
    /// The failed end of the step.
    StepEnded {
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    },
}

/// The body failed: its writes roll back to the savepoint, and the same
/// transaction writes the attempt's failure, a retry when `then` asks for one
/// and attempts are left, else the step's failed end. A savepoint that does not
/// roll back loses the transaction.
///
/// No cancel request of the watchdog can come to the session of `tx`
/// ([`end_failed_on_a_new_session`]).
async fn end_failed(
    mut tx: Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    failure: AttemptFailure,
    then: AfterFailure,
    deadline: WorkDeadline,
) -> Result<AttemptEnd, DurableBodyError> {
    let named = RollbackLog::of_open(call, step, open);
    let (failure, error_data, then) = match failure_to_store(call, failure, then) {
        Ok(to_store) => to_store,
        Err(error) => {
            roll_back_attempt(tx, named, deadline).await;
            return Err(error);
        }
    };
    let end = FailedEnd {
        failure: &failure,
        error_data: error_data.as_deref(),
        then,
    };
    let written = write_failed_end_in(&mut tx, call, step, open, &end, deadline).await;
    match finish_attempt_tx(tx, written, named, deadline).await? {
        WrittenFailure::RetryDueAt(retry_due_at) => Ok(AttemptEnd::Retried { retry_due_at }),
        WrittenFailure::StepEnded {
            ended_at,
            ended_rank,
        } => Ok(AttemptEnd::Ended(DatabaseStepOutcome::Failed {
            step_seq: call.req.step_seq,
            task_run_id: step.task_run_id,
            stored_error: HeldStepError::as_stored(
                failure.error_code.as_str(),
                failure.error_message.as_deref(),
                error_data,
            ),
            error_code: failure.error_code.to_string(),
            error_message: failure.error_message,
            error_data: failure.error_data,
            seat_end: failure.seat_end,
            ended_at,
            ended_rank,
        })),
    }
}

/// Writes the failed end of the attempt after its savepoint: the body's writes
/// roll back, the engine's session comes back, then the locks of the end, the end
/// of the attempt, and the started step or the failed end of the step.
///
/// The row of the task run holds the attempts of the step from its first one, so
/// the end of the attempt answers whether a retry follows. A policy that a
/// deploy changed between two attempts gives no attempt more.
async fn write_failed_end_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    end: &FailedEnd<'_>,
    deadline: WorkDeadline,
) -> Result<WrittenFailure, DurableBodyError> {
    undo_body_in(tx, call.log, deadline).await?;
    let ended_rank = lock_run_for_the_end_in(tx, call, step, open, deadline).await?;
    let failure = end.failure;
    // The end statement takes registered codes only: the code is registered on
    // its first use, as every step end does.
    let _registered = lookup_error_code_id_in(tx, call.log, &failure.error_code, deadline).await?;
    let row_end = AttemptRowEnd::Failed {
        failure,
        error_data: end.error_data,
        retry: match end.then {
            AfterFailure::RetryAfter(delay) => Some(delay),
            AfterFailure::EndStep => None,
        },
    };
    let ended = end_attempt_row_in(tx, call, step, open, row_end, deadline).await?;
    if let Some(retry_due_at) = ended.retry_due_at {
        if open.attempt == 1 {
            insert_started_step_in(tx, call, step, open.began_at, ended.ended_at, deadline).await?;
        }
        return Ok(WrittenFailure::RetryDueAt(retry_due_at));
    }
    let step_end = StepEndWrite {
        state: StepEndState::Failed,
        ended_at: ended.ended_at,
        ended_rank,
    };
    write_step_end_in(tx, call, step, open, &step_end, deadline).await?;
    Ok(WrittenFailure::StepEnded {
        ended_at: ended.ended_at,
        ended_rank,
    })
}

/// Rolls the body's writes back to its savepoint, which stays, and puts the
/// engine's session back.
async fn undo_body_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    log.log_script(&ROLLBACK_SAVEPOINT_SCRIPT);
    tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_SCRIPT, deadline)
        .await
        .map_err(BrokerError::from)?;
    restore_engine_session(tx, log, deadline).await
}

/// `failure` with the stored form of its error data, and what follows it. Data
/// above the stored value limit ends the step with `RESULT_TOO_LARGE`, as an
/// output does (the rule of every attempt end).
///
/// Errors: a codec that failed defers the step: nothing of the attempt is written, and the
/// step runs again in a later wake-up.
fn failure_to_store(
    call: &DatabaseStepCall<'_>,
    failure: AttemptFailure,
    then: AfterFailure,
) -> Result<(AttemptFailure, Option<Vec<u8>>, AfterFailure), DurableBodyError> {
    let Some(plain) = failure.error_data.as_deref() else {
        return Ok((failure, None, then));
    };
    let context = CodecContext {
        root: CodecRoot::workflow_run(call.req.root_workflow_run_id),
        role: CodecRole::ErrorData,
    };
    let limit = Some(call.req.stored_value_limit);
    match encode_stored_bytes(Some(call.codec), plain, &context, limit) {
        Ok(stored) => Ok((failure, Some(stored), then)),
        Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            let over = ErrorDataOverLimit {
                actual_bytes: actual,
                limit_bytes: limit,
            };
            let too_large = AttemptFailure {
                seat_end: failure.seat_end,
                error_code: ErrorCodeText::engine_written(BuiltInCode::ResultTooLarge.as_str()),
                error_message: Some(over.message_of(failure.error_code.as_str())),
                error_data: None,
            };
            Ok((too_large, None, AfterFailure::EndStep))
        }
        Err(error) => Err(end_of_codec_refusal(
            call.req.step_seq,
            UnreadableRecord::ValueToStore,
            "the error data of the database step",
            &error,
        )),
    }
}

/// How an attempt's row ends.
enum AttemptRowEnd<'f> {
    Completed {
        /// The stored form of the output: the value of the step.
        stored_output: &'f [u8],
    },
    Failed {
        failure: &'f AttemptFailure,
        /// The stored form of the failure's error data.
        error_data: Option<&'f [u8]>,
        retry: Option<Duration>,
    },
}

/// The end of an attempt's row: its time, and a retry's due time.
struct EndedAttemptRow {
    ended_at: DateTime<Utc>,
    retry_due_at: Option<DateTime<Utc>>,
}

/// Writes the end of the attempt (`perennial_end_task_run_batch`, invocation
/// 3), with the task run at the step's first attempt: the run end of a
/// final attempt, or the superseded attempt row of a retried one.
async fn end_attempt_row_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    row_end: AttemptRowEnd<'_>,
    deadline: WorkDeadline,
) -> Result<EndedAttemptRow, DurableBodyError> {
    if open.attempt == 1 {
        insert_task_run_in(tx, call, step, open.began_at, deadline).await?;
    }
    let req = call.req;
    let mut end = DirectStepTaskEnd {
        task_run_id: step.task_run_id,
        workflow_run_id: req.workflow_run_id,
        retention_class_id: req.retention_class_id,
        invocation: 3,
        task_name_id: call.req.task.task_name_id,
        worker_id: req.worker_id,
        claim_generation: req.claim_generation,
        claimed_at: step_attempt_claimed_at(open.attempt, req.wake_up_claimed_at, open.began_at),
        began_at: open.began_at,
        attempt: open.attempt,
        ended_by: AttemptEndedBy::Worker,
        outcome: RunEndKind::Completed,
        ended_how: SeatEndCode::BodyEnded,
        exit_facts: None,
        result: None,
        error_code: None,
        error_message: None,
        error_data: None,
        retry: None,
        time: EndBatchTime::ReadByTheEnd,
    };
    match row_end {
        AttemptRowEnd::Completed { stored_output } => end.result = Some(stored_output),
        AttemptRowEnd::Failed {
            failure,
            error_data,
            retry,
        } => {
            end.outcome = RunEndKind::Failed;
            end.ended_how = failure.seat_end;
            end.error_code = Some(failure.error_code.to_string());
            end.error_message = failure.error_message.clone();
            end.error_data = error_data.map(<[u8]>::to_vec);
            end.retry = retry.map(|delay| EndTaskRunRetry {
                delay,
                retry_route_id: None,
                next_suspect_count: None,
            });
        }
    }
    let written = end_direct_step_task_in_tx(tx, call.log, &end, deadline)
        .await
        .map_err(BrokerError::from)?;
    decode_direct_attempt_end(req.step_seq, end.task_run_id, &written)
}

/// Maps the batch-end outcome of a direct database step attempt to the row
/// facts or the corresponding body error. Pure.
fn decode_direct_attempt_end(
    step_seq: i32,
    task_run_id: Uuid,
    written: &EndTaskRunItemOutcome,
) -> Result<EndedAttemptRow, DurableBodyError> {
    match written {
        EndTaskRunItemOutcome::Applied {
            ended_at,
            retry_due_at,
            ..
        }
        | EndTaskRunItemOutcome::AlreadyApplied {
            ended_at,
            retry_due_at,
            ..
        } => Ok(EndedAttemptRow {
            ended_at: *ended_at,
            retry_due_at: *retry_due_at,
        }),
        // The wake-up no longer holds this step's attempt (the same rule as a task end).
        EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. }
        | EndTaskRunItemOutcome::TaskAbsent => Err(DurableBodyError::LostClaim),
        EndTaskRunItemOutcome::LeafGone { .. } => Err(DurableBodyError::RunAbsent),
        EndTaskRunItemOutcome::LeafNotMade { .. } => Err(DurableBodyError::CallDeferred {
            step_seq,
            cause: DeferredCallCause::TaskRunEndLeafMissing { task_run_id },
        }),
    }
}

/// Commits the attempt's transaction after its writes, or rolls it back
/// after a failed write (nothing of the attempt stays).
async fn finish_attempt_tx<T>(
    tx: Transaction<'_>,
    written: Result<T, DurableBodyError>,
    named: RollbackLog,
    deadline: WorkDeadline,
) -> Result<T, DurableBodyError> {
    match written {
        Ok(value) => {
            crash_site(CrashPoint::BeforeDatabaseStepCommit);
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(value)
        }
        Err(error) => {
            roll_back_attempt(tx, named, deadline).await;
            Err(error)
        }
    }
}

/// Ends the attempt's transaction with a rollback: nothing of it stays. A
/// rollback that fails, or a transaction that an earlier failure broke,
/// leaves a discarded connection, which the server rolls back at its close. An
/// advisory lock that the body took for the session ends with it.
async fn roll_back_attempt(tx: Transaction<'_>, named: RollbackLog, deadline: WorkDeadline) {
    let late_cancel = tx.late_cancel();
    match (
        tx.rollback_after_sql_of_the_user(deadline).await,
        late_cancel,
    ) {
        (
            RollbackOutcome::RolledBack
            | RollbackOutcome::ConnectionDiscarded(DiscardReason::EarlierFailure),
            _,
        ) => {}
        (
            RollbackOutcome::ConnectionDiscarded(DiscardReason::RollbackFailed(failure)),
            LateCancel::Possible,
        ) => tracing::debug!(
            workflow_run_id = %named.workflow_run_id,
            step_seq = named.step_seq,
            wake_up_generation = named.wake_up_generation,
            task_run_id = %named.task_run_id,
            attempt = named.attempt,
            "the rollback of a stopped database step attempt failed, as a cancel request that \
             comes late makes it; the server rolls the attempt back when its connection closes: \
             {failure}"
        ),
        (
            RollbackOutcome::ConnectionDiscarded(DiscardReason::RollbackFailed(failure)),
            LateCancel::NotPossible,
        ) => tracing::warn!(
            workflow_run_id = %named.workflow_run_id,
            step_seq = named.step_seq,
            wake_up_generation = named.wake_up_generation,
            task_run_id = %named.task_run_id,
            attempt = named.attempt,
            "the rollback of a database step attempt failed; its connection is discarded and \
             the server rolls the attempt back: {failure}"
        ),
    }
}

// ---------------------------------------------------------------------------
// The step's rows
// ---------------------------------------------------------------------------

/// The state of an ended step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepEndState {
    Succeeded,
    Failed,
}

impl StepEndState {
    const fn to_db_code(self) -> i16 {
        match self {
            Self::Succeeded => 4,
            Self::Failed => 5,
        }
    }
}

/// The end of a step: its state, its time, and its rank among the ended steps of
/// the run. The end row of its task run holds its value.
struct StepEndWrite {
    state: StepEndState,
    ended_at: DateTime<Utc>,
    ended_rank: i32,
}

/// Writes the step's end: its row (inserted ended at the first attempt,
/// moved from started after a retry), the run's counters
/// and the step's hook runs.
async fn write_step_end_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    end: &StepEndWrite,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let req = call.req;
    tx.watch_spans(req.workflow_run_id, req.retention_class_id);
    match open.attempt {
        1 => insert_ended_step_in(tx, call, step, open, end, deadline).await?,
        _ => end_started_step_in(tx, call, step, end, deadline).await?,
    }
    count_step_end_in(tx, call, step, open.attempt, end.state, deadline).await?;
    let _reports = open
        .hooks
        .start_for_ended_in(tx, call.log, &[req.step_seq], end.ended_at, deadline)
        .await?;
    Ok(())
}

/// Inserts the step's task run (invocation 3) and its feed event, at the
/// step's first attempt.
async fn insert_task_run_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    began_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let req = call.req;
    let max_attempts = req.config.retry.max_attempts();
    let bound = INSERT_DB_STEP_TASK_RUN_WITH_FEED
        .bind()
        .value(&step.task_run_id)
        .value(&req.workflow_run_id)
        .value(&began_at)
        .value(&call.req.task.task_name_id)
        .value(&call.req.task.options_id)
        .value(&req.step_seq)
        .value(&max_attempts)
        .value(&req.retention_class_id)
        .value(&call.req.encoded_input)
        .value(&req.trace_id)
        .value(&req.trace_carrier)
        .finish();
    let _inserted: u64 = execute_in(tx, call.log, &bound, deadline).await?;
    Ok(())
}

/// The columns of a step row that every insert of a database step writes.
const STEP_ROW_COLUMNS: &str = "workflow_run_id, task_run_id, input_digest, started_at, recorded_at, \
                                step_seq, segment, span_id, kind, retention_class_id, static_input, \
                                hook_target_ids, wake_up_span_id";

/// Inserts the started step (state 3) of a step whose first attempt
/// failed with a retry due, and counts it open. `recorded_at` is the time of
/// the end of that attempt, read under the run lock.
async fn insert_started_step_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    began_at: DateTime<Utc>,
    recorded_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let req = call.req;
    let meta_bytes = DurableStepMetadata::for_target(&req.task_name).encode();
    let sql = format!(
        "WITH step AS ( \
             INSERT INTO perennial.{steps} ({STEP_ROW_COLUMNS}, state) \
             VALUES ($1, $2, $3, $4, $10, $5, $6, perennial.perennial_step_span_id($1, $5), 3::smallint, $7, $8, $9, $11, 3::smallint)) \
         UPDATE perennial.{runs} SET open_steps = open_steps + 1, \
             next_ended_rank = greatest(next_ended_rank, $12) \
         WHERE id = $1 AND retention_class_id = $7",
        steps = step.steps_leaf,
        runs = step.run_leaf,
    );
    execute_unnamed_in(
        tx,
        call.log,
        "durable_db_step_insert_started_step",
        &sql,
        &INSERT_STARTED_STEP_TYPES,
        &[
            &req.workflow_run_id,
            &step.task_run_id,
            &req.input_digest,
            &began_at,
            &req.step_seq,
            &req.segment,
            &req.retention_class_id,
            &meta_bytes,
            &req.end_hooks.stored_ids(),
            &recorded_at,
            &req.wake_up_span_id,
            &req.next_ended_rank,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

/// The parameter types of [`insert_started_step_in`]: [`STEP_ROW_COLUMNS`]
/// plus `recorded_at`, `wake_up_span_id` and the rank of the next ended step.
const INSERT_STARTED_STEP_TYPES: [ParameterType; 12] = [
    ParameterType::Uuid,
    ParameterType::Uuid,
    ParameterType::Uuid,
    ParameterType::Timestamptz,
    ParameterType::Int4,
    ParameterType::Int4,
    ParameterType::Int2,
    ParameterType::Bytea,
    ParameterType::Int4Array,
    ParameterType::Timestamptz,
    ParameterType::Int8,
    ParameterType::Int4,
];

/// The parameter types of [`insert_ended_step_in`]: [`STEP_ROW_COLUMNS`] plus
/// `state`, `ended_at`, `ended_rank`, and `wake_up_span_id`.
const INSERT_ENDED_STEP_TYPES: [ParameterType; 13] = [
    ParameterType::Uuid,
    ParameterType::Uuid,
    ParameterType::Uuid,
    ParameterType::Timestamptz,
    ParameterType::Int4,
    ParameterType::Int4,
    ParameterType::Int2,
    ParameterType::Bytea,
    ParameterType::Int4Array,
    ParameterType::Int2,
    ParameterType::Timestamptz,
    ParameterType::Int4,
    ParameterType::Int8,
];

/// Inserts the ended step of a step whose first attempt ends it: the row
/// is written once, in its final state.
async fn insert_ended_step_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    open: &OpenAttempt,
    end: &StepEndWrite,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let req = call.req;
    let meta_bytes = DurableStepMetadata::for_target(&req.task_name).encode();
    let sql = format!(
        "INSERT INTO perennial.{} ({STEP_ROW_COLUMNS}, state, ended_at, ended_rank) \
         VALUES ($1, $2, $3, $4, $11, $5, $6, perennial.perennial_step_span_id($1, $5), 3::smallint, $7, $8, $9, $13, $10, $11, $12)",
        step.steps_leaf
    );
    execute_unnamed_in(
        tx,
        call.log,
        "durable_db_step_insert_ended_step",
        &sql,
        &INSERT_ENDED_STEP_TYPES,
        &[
            &req.workflow_run_id,
            &step.task_run_id,
            &req.input_digest,
            &open.began_at,
            &req.step_seq,
            &req.segment,
            &req.retention_class_id,
            &meta_bytes,
            &req.end_hooks.stored_ids(),
            &end.state.to_db_code(),
            &end.ended_at,
            &end.ended_rank,
            &req.wake_up_span_id,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

/// Moves the started step of a retried step (state 3) to its end.
///
/// Errors: a failed statement; no started step row, which breaks the stored
/// data: the open of this attempt read its superseded attempts, only a started step
/// has them, and only the wake-up that holds the run ends it.
async fn end_started_step_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    end: &StepEndWrite,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let req = call.req;
    let sql = format!(
        "UPDATE perennial.{} SET state = $4, ended_at = $5, ended_rank = $6 \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
           AND state = 3 \
         RETURNING step_seq",
        step.steps_leaf
    );
    let moved = query_unnamed_in(
        tx,
        call.log,
        "durable_db_step_end_started_step",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4,
        ],
        &[
            &req.workflow_run_id,
            &req.step_seq,
            &req.retention_class_id,
            &end.state.to_db_code(),
            &end.ended_at,
            &end.ended_rank,
        ],
        deadline,
    )
    .await?;
    match moved.len() {
        1 => Ok(()),
        other => Err(ContractBreach::impossible(
            format!(
                "database step {} of workflow run {}",
                req.step_seq, req.workflow_run_id
            ),
            format!("the end of its retried attempt found {other} started step rows"),
        )
        .into()),
    }
}

/// Counts the step's end on the run row: the next ended rank, a failed
/// step, and, after a retry, one open step less.
async fn count_step_end_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    attempt: i16,
    state: StepEndState,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    let failed: i32 = match state {
        StepEndState::Succeeded => 0,
        StepEndState::Failed => 1,
    };
    let closed: i32 = match attempt {
        1 => 0,
        _ => 1,
    };
    let sql = format!(
        "UPDATE perennial.{} SET next_ended_rank = greatest(next_ended_rank, $5) + 1, \
             failed_steps = failed_steps + $3, open_steps = open_steps - $4 \
         WHERE id = $1 AND retention_class_id = $2",
        step.run_leaf
    );
    execute_unnamed_in(
        tx,
        call.log,
        "durable_db_step_count_end",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &call.req.workflow_run_id,
            &call.req.retention_class_id,
            &failed,
            &closed,
            &call.req.next_ended_rank,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Internal SQL helpers
// ---------------------------------------------------------------------------

/// The hooks that the end of attempt `attempt` of the step starts. The first attempt writes the step row with
/// the hooks of the call. A later one takes the list of that row: a deploy that
/// changes the hooks of a call changes new steps only.
async fn step_hooks_in(
    tx: &mut Transaction<'_>,
    call: &DatabaseStepCall<'_>,
    step: &PreparedStep,
    attempt: i16,
    deadline: WorkDeadline,
) -> Result<StepHookPlan, BrokerError> {
    let (req, log) = (call.req, call.log);
    let run = WorkflowRunLocation {
        workflow_run_id: req.workflow_run_id,
        retention_class_id: req.retention_class_id,
    };
    match attempt {
        1 => {
            let declared = (req.step_seq, &req.end_hooks);
            read_declared_step_hook_plan_in(tx, log, run, declared, deadline).await
        }
        _later => {
            let this_step = BTreeSet::from([req.step_seq]);
            read_step_hook_plan_in(tx, log, &step.steps_leaf, run, &this_step, deadline).await
        }
    }
}

/// Sets the limits of the body for the rest of the transaction, in one statement:
/// `remaining_ms` for each statement and for each wait for a lock, and that time
/// and [`WORST_END_AFTER_DEADLINE`] for the code of the user between two
/// statements, or the shorter value of the server ([`body_limits_sql`]). The
/// watchdog of the body ends a body that runs past its budget, so this bound ends
/// only the transaction of a process that stands still.
async fn apply_body_limits(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    remaining_ms: u64,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let clamped = remaining_ms.clamp(1, STATEMENT_TIMEOUT_MAXIMUM_MS);
    let idle = Duration::from_millis(remaining_ms)
        .saturating_add(WORST_END_AFTER_DEADLINE)
        .min(Duration::from_millis(STATEMENT_TIMEOUT_MAXIMUM_MS));
    let sql = body_limits_sql(clamped, idle);
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_set_body_limits",
        &sql,
        &[],
        &[],
        deadline,
    )
    .await?;
    Ok(())
}

/// Puts the role, the bounds and the planner settings of the engine's own
/// statements back ([`engine_session_sql`]).
async fn restore_engine_session(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = engine_session_sql(tx.session_setup());
    log.log_text(RESTORE_ENGINE_SESSION, &sql);
    tx.run_script_text(RESTORE_ENGINE_SESSION, &sql, deadline)
        .await
        .map_err(BrokerError::from)
}

async fn release_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    execute_unnamed_in(
        tx,
        log,
        "durable_db_step_release_savepoint",
        RELEASE_SAVEPOINT_SQL,
        &[],
        &[],
        deadline,
    )
    .await?;
    Ok(())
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

/// The scripts with a fixed text that a database step sends around the SQL of its body: for
/// a test of what a transaction owes across that SQL. [`run_script_after_a_body`] sends the
/// script after the body, whose text follows the session of the connection.
#[cfg(any(test, feature = "test-support"))]
pub struct ScriptsAroundABody {
    /// Before the SQL of the body: the owed returns, the settings of the server, the savepoint.
    pub before: &'static SqlScript,
    /// Back to the savepoint: after a body that failed, and after a late cancel that ended a
    /// statement of the failed end.
    pub back_to_the_savepoint: &'static SqlScript,
}

/// The scripts of a database step around the SQL of its body.
#[cfg(any(test, feature = "test-support"))]
pub fn scripts_around_a_body() -> ScriptsAroundABody {
    ScriptsAroundABody {
        before: &OPEN_BODY_SCOPE_SCRIPT,
        back_to_the_savepoint: &ROLLBACK_SAVEPOINT_SCRIPT,
    }
}

/// Sends in `tx` the script that a database step sends after the SQL of its body, and after
/// each way back to the savepoint: the session of the engine ([`engine_session_sql`]) for the
/// session setup of the connection of `tx`. For a test of what a transaction owes across the
/// SQL of a body.
///
/// Errors: those of [`Transaction::run_script_text`].
#[cfg(any(test, feature = "test-support"))]
pub async fn run_script_after_a_body(
    tx: &mut Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let sql = engine_session_sql(tx.session_setup());
    tx.run_script_text(RESTORE_ENGINE_SESSION, &sql, deadline)
        .await
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    fn run(result: Result<Vec<u8>, DatabaseStepBodyError>, fired: WatchdogFire) -> BodyRun {
        BodyRun {
            result,
            fired,
            aborted_by: None,
            connection: StepConnection::Kept,
            budget: BudgetAtTheEnd::Spent,
        }
    }

    /// A transaction whose connection was discarded is lost whatever the body
    /// gave: a Python or TypeScript body that did not catch the error of the
    /// loss, one that caught it and returned, and a declared error. Before, the
    /// first ended `UNHANDLED_EXCEPTION` while the same loss in Rust ran the
    /// step again. A passed limit still comes first.
    #[test]
    fn a_lost_connection_loses_the_transaction_whatever_the_body_gave() {
        let lost = |result, fired| BodyRun {
            connection: StepConnection::Lost,
            ..run(result, fired)
        };
        for result in [
            Ok(b"1".to_vec()),
            Err(DatabaseStepBodyError::Unhandled(
                "DatabaseStatementFailed: the connection was lost".to_owned(),
            )),
            Err(DatabaseStepBodyError::Declared {
                error_code: "FLAKY".to_owned(),
                error_message: None,
                error_data: None,
            }),
        ] {
            let end = classify_body_end(
                lost(result, WatchdogFire::NotFired),
                StepBound::StepTimeout,
                false,
            );
            assert!(
                matches!(&end, BodyEnd::TransactionLost(lost) if lost.is_retryable()),
                "{end:?}"
            );
        }
        let timed_out = classify_body_end(
            lost(Ok(b"1".to_vec()), WatchdogFire::StepTimeout),
            StepBound::StepTimeout,
            false,
        );
        assert!(matches!(timed_out, BodyEnd::Failed(_)), "{timed_out:?}");
    }

    /// A step that the client ended as each client end fails with the code of
    /// that end, not `UNHANDLED_EXCEPTION`.
    #[test]
    fn a_step_that_the_client_ends_fails_with_the_code_of_its_end() {
        for end in [
            ClientEnd::BeforeBodyStart,
            ClientEnd::ChildProcessEnded,
            ClientEnd::AfterBodyReturned,
            ClientEnd::ResultEncodeRaised,
            ClientEnd::ClientDefect,
        ] {
            let failed = classify_body_end(
                run(
                    Err(DatabaseStepBodyError::ClientEnd {
                        end,
                        message: "why".to_owned(),
                    }),
                    WatchdogFire::NotFired,
                ),
                StepBound::StepTimeout,
                false,
            );
            let BodyEnd::Failed(failure) = failed else {
                panic!("{end:?} fails the attempt: {failed:?}");
            };
            assert_eq!(failure.error_code.as_str(), end.code().as_str(), "{end:?}");
        }
    }

    /// The abort of a transaction whose statement the server refused with
    /// `code`.
    fn refused_with(code: &str) -> AbortedBy {
        AbortedBy::Statement {
            name: "work",
            state: SqlStateOf::of_database_error_code(Some(code)),
        }
    }

    /// The server aborted the transaction for a conflict: the step runs again
    /// with no attempt, whatever the body gave after it, unless its limit
    /// passed. Another abort leaves the end to the body.
    #[test]
    fn a_conflict_of_the_transaction_loses_it_whatever_the_body_gave() {
        let ends = || {
            [
                Ok(b"1".to_vec()),
                Err(DatabaseStepBodyError::Unhandled("raised".to_owned())),
                Err(DatabaseStepBodyError::Declared {
                    error_code: "FLAKY".to_owned(),
                    error_message: None,
                    error_data: None,
                }),
            ]
        };
        let end_of = |result, fired, code| {
            let run = BodyRun {
                aborted_by: Some(refused_with(code)),
                ..run(result, fired)
            };
            classify_body_end(run, StepBound::StepTimeout, false)
        };
        for code in ["40P01", "40001"] {
            for result in ends() {
                let end = end_of(result, WatchdogFire::NotFired, code);
                assert!(
                    matches!(&end, BodyEnd::TransactionLost(lost) if lost.is_retryable()),
                    "{code}: {end:?}"
                );
            }
        }
        for result in ends() {
            let end = end_of(result, WatchdogFire::NotFired, "23505");
            assert!(!matches!(end, BodyEnd::TransactionLost(_)), "{end:?}");
        }
        let timed = end_of(Ok(b"1".to_vec()), WatchdogFire::StepTimeout, "40P01");
        assert_eq!(
            failed_code(&timed),
            Some(("TASK_TIMEOUT", SeatEndCode::TimeLimitAloneInOwnCode))
        );
    }

    fn failed_code(end: &BodyEnd) -> Option<(&str, SeatEndCode)> {
        match end {
            BodyEnd::Failed(failure) => Some((failure.error_code.as_str(), failure.seat_end)),
            BodyEnd::Returned(_)
            | BodyEnd::StoppedByWakeUp
            | BodyEnd::StoppedByRunStop
            | BodyEnd::TransactionLost(_)
            | BodyEnd::DeclaredCodeRefused(_) => None,
        }
    }

    #[test]
    fn the_wake_ups_bounds_come_before_the_bodys_result() {
        let returned = || Ok(b"1".to_vec());
        assert!(matches!(
            classify_body_end(
                run(returned(), WatchdogFire::NotFired),
                StepBound::StepTimeout,
                true
            ),
            BodyEnd::StoppedByWakeUp
        ));
        assert!(matches!(
            classify_body_end(
                run(returned(), WatchdogFire::WakeUpLimit),
                StepBound::WakeUpLimit,
                false
            ),
            BodyEnd::StoppedByWakeUp
        ));
        assert!(matches!(
            classify_body_end(
                run(returned(), WatchdogFire::RunStop),
                StepBound::StepTimeout,
                false
            ),
            BodyEnd::StoppedByRunStop
        ));
        let timed = classify_body_end(
            run(returned(), WatchdogFire::StepTimeout),
            StepBound::StepTimeout,
            false,
        );
        assert_eq!(
            failed_code(&timed),
            Some(("TASK_TIMEOUT", SeatEndCode::TimeLimitAloneInOwnCode))
        );
        assert!(matches!(
            classify_body_end(
                run(returned(), WatchdogFire::NotFired),
                StepBound::StepTimeout,
                false
            ),
            BodyEnd::Returned(_)
        ));
    }

    #[test]
    fn a_body_that_ran_for_its_whole_budget_passed_its_limit_before_the_watchdog_woke() {
        for bound in [StepBound::StepTimeout, StepBound::WakeUpLimit] {
            let budget = StepBudget {
                millis: 1_000,
                bound,
            };
            let after = |millis: u64| {
                limit_passed(
                    WatchdogFire::NotFired,
                    Duration::from_millis(millis),
                    budget,
                )
            };
            assert_eq!(after(999), WatchdogFire::NotFired);
            assert_eq!(after(1_000), bound.fire());
            assert_eq!(
                limit_passed(WatchdogFire::WakeUpLimit, Duration::ZERO, budget),
                WatchdogFire::WakeUpLimit,
                "what the watchdog saw stays"
            );
        }
    }

    #[test]
    fn a_result_returned_after_the_whole_budget_ends_as_one_that_the_watchdog_saw() {
        for bound in [StepBound::StepTimeout, StepBound::WakeUpLimit] {
            let budget = StepBudget {
                millis: 1_000,
                bound,
            };
            let end_when_the_watchdog_saw = |fired| {
                let passed = limit_passed(fired, Duration::from_millis(1_000), budget);
                classify_body_end(run(Ok(b"1".to_vec()), passed), bound, false)
            };
            let unseen = end_when_the_watchdog_saw(WatchdogFire::NotFired);
            let seen = end_when_the_watchdog_saw(bound.fire());
            assert!(!matches!(unseen, BodyEnd::Returned(_)), "{unseen:?}");
            assert_eq!(format!("{unseen:?}"), format!("{seen:?}"));
        }
    }

    #[test]
    fn a_declared_or_an_unhandled_error_is_the_attempts_own_failure() {
        let declared = Err(DatabaseStepBodyError::Declared {
            error_code: "FLAKY".to_owned(),
            error_message: None,
            error_data: None,
        });
        let unhandled = Err(DatabaseStepBodyError::Unhandled("raised".to_owned()));
        for (result, code) in [(declared, "FLAKY"), (unhandled, "UNHANDLED_EXCEPTION")] {
            let end = classify_body_end(
                run(result, WatchdogFire::NotFired),
                StepBound::WakeUpLimit,
                false,
            );
            assert_eq!(failed_code(&end), Some((code, SeatEndCode::BodyEnded)));
        }
    }

    #[test]
    fn a_declared_code_that_is_no_error_code_text_ends_the_attempt_with_its_refusal() {
        for (code, refusal) in [
            ("", ErrorCodeTextRefusal::Empty),
            ("flaky", ErrorCodeTextRefusal::FirstCharacterNotLetter),
        ] {
            let declared = Err(DatabaseStepBodyError::Declared {
                error_code: code.to_owned(),
                error_message: None,
                error_data: None,
            });
            let end = classify_body_end(
                run(declared, WatchdogFire::NotFired),
                StepBound::WakeUpLimit,
                false,
            );
            assert!(
                matches!(end, BodyEnd::DeclaredCodeRefused(found) if found == refusal),
                "{code:?}"
            );
        }
        let over_bound = Err(DatabaseStepBodyError::Declared {
            error_code: "F".repeat(65),
            error_message: None,
            error_data: None,
        });
        let end = classify_body_end(
            run(over_bound, WatchdogFire::NotFired),
            StepBound::WakeUpLimit,
            false,
        );
        assert!(matches!(
            end,
            BodyEnd::DeclaredCodeRefused(ErrorCodeTextRefusal::OverBound { bytes: 65 })
        ));
    }

    #[test]
    fn a_budget_comes_from_the_tighter_bound_and_is_at_least_one_millisecond() {
        let wake_up_left = Duration::from_millis(500);
        assert_eq!(
            budget_within(Some(Duration::from_millis(200)), wake_up_left),
            Some(StepBudget {
                millis: 200,
                bound: StepBound::StepTimeout
            })
        );
        assert_eq!(
            budget_within(Some(Duration::from_secs(2)), wake_up_left),
            Some(StepBudget {
                millis: 500,
                bound: StepBound::WakeUpLimit
            })
        );
        assert_eq!(budget_within(None, Duration::from_micros(900)), None);
        // A step timeout with a part below one millisecond rounds UP, so the
        // statement never ends before the length; a wake-up with a part
        // below one millisecond left rounds DOWN, so it never runs past it.
        assert_eq!(
            budget_within(Some(Duration::from_micros(1_500)), wake_up_left),
            Some(StepBudget {
                millis: 2,
                bound: StepBound::StepTimeout
            })
        );
        assert_eq!(
            budget_within(None, Duration::from_micros(2_900)),
            Some(StepBudget {
                millis: 2,
                bound: StepBound::WakeUpLimit
            })
        );
        assert_eq!(budget_within(Some(Duration::ZERO), wake_up_left), None);
    }
    fn driver_failure(sqlstate: SqlStateOf) -> CallerTxError {
        CallerTxError::Driver {
            sqlstate,
            message: "the driver failed".to_owned(),
        }
    }

    fn sqlstate(text: &str) -> SqlStateOf {
        SqlStateOf::Database(
            perennial_core_model::core::sql_state::SqlStateCode::parse(text).expect("a SQLSTATE"),
        )
    }

    fn caller_end(error: CallerTxError, bound: StepBound) -> BodyEnd {
        classify_body_end(
            run(
                Err(DatabaseStepBodyError::CallerStatement(error)),
                WatchdogFire::NotFired,
            ),
            bound,
            false,
        )
    }

    #[test]
    fn a_caller_statement_refused_at_a_time_bound_ends_by_the_bound_of_the_step() {
        for text in ["57014", "55P03"] {
            assert_eq!(
                failed_code(&caller_end(
                    driver_failure(sqlstate(text)),
                    StepBound::StepTimeout
                )),
                Some((
                    BuiltInCode::TaskTimeout.as_str(),
                    SeatEndCode::TimeLimitAloneInOwnCode
                )),
                "{text}"
            );
            assert!(
                matches!(
                    caller_end(driver_failure(sqlstate(text)), StepBound::WakeUpLimit),
                    BodyEnd::StoppedByWakeUp
                ),
                "{text}"
            );
        }
    }

    /// The SQL of the app can set a shorter timeout than the budget. Its refusal is no limit
    /// of the step and no lost transaction: the policy of the step sees the error.
    #[test]
    fn a_time_bound_refusal_before_the_budget_is_spent_is_the_error_of_the_body() {
        for (text, bound) in [
            ("55P03", StepBound::WakeUpLimit),
            ("55P03", StepBound::StepTimeout),
            ("57014", StepBound::WakeUpLimit),
            ("57014", StepBound::StepTimeout),
        ] {
            let error = DatabaseStepBodyError::CallerStatement(driver_failure(sqlstate(text)));
            let early = BodyRun {
                budget: BudgetAtTheEnd::TimeLeft,
                ..run(Err(error), WatchdogFire::NotFired)
            };
            assert_eq!(
                failed_code(&classify_body_end(early, bound, false)),
                Some((
                    BuiltInCode::UnhandledException.as_str(),
                    SeatEndCode::BodyEnded
                )),
                "{text} {bound:?}"
            );
        }
        let budget = StepBudget {
            millis: 1_000,
            bound: StepBound::WakeUpLimit,
        };
        let after = |millis| BudgetAtTheEnd::after(Duration::from_millis(millis), budget);
        assert_eq!(
            (after(999), after(1_000)),
            (BudgetAtTheEnd::TimeLeft, BudgetAtTheEnd::Spent)
        );
    }

    #[test]
    fn a_caller_statement_that_lost_its_transaction_loses_the_step_transaction() {
        for sqlstate_of in [
            SqlStateOf::ConnectionLost,
            sqlstate("40001"),
            sqlstate("08006"),
        ] {
            assert!(
                matches!(
                    caller_end(driver_failure(sqlstate_of), StepBound::StepTimeout),
                    BodyEnd::TransactionLost(_)
                ),
                "{sqlstate_of:?}"
            );
        }
    }

    #[test]
    fn a_caller_statement_that_the_server_refused_for_its_own_cause_is_the_body_error() {
        let end = caller_end(driver_failure(sqlstate("23505")), StepBound::StepTimeout);
        assert_eq!(
            failed_code(&end),
            Some((
                BuiltInCode::UnhandledException.as_str(),
                SeatEndCode::BodyEnded
            ))
        );
        let end = caller_end(
            driver_failure(SqlStateOf::NotADatabaseError),
            StepBound::StepTimeout,
        );
        assert!(matches!(end, BodyEnd::Failed(_)));
    }

    #[test]
    fn static_savepoint_and_step_insert_types_avoid_per_call_allocations() {
        assert_eq!(
            RELEASE_SAVEPOINT_SQL,
            "RELEASE SAVEPOINT perennial_db_step_body"
        );
        assert_eq!(INSERT_STARTED_STEP_TYPES.len(), 12);
        assert_eq!(INSERT_STARTED_STEP_TYPES[9], ParameterType::Timestamptz);
        assert_eq!(INSERT_STARTED_STEP_TYPES[10], ParameterType::Int8);
        assert_eq!(INSERT_STARTED_STEP_TYPES[11], ParameterType::Int4);
        assert_eq!(INSERT_ENDED_STEP_TYPES.len(), 13);
        assert_eq!(INSERT_ENDED_STEP_TYPES[9], ParameterType::Int2);
        assert_eq!(INSERT_ENDED_STEP_TYPES[10], ParameterType::Timestamptz);
        assert_eq!(INSERT_ENDED_STEP_TYPES[11], ParameterType::Int4);
        assert_eq!(INSERT_ENDED_STEP_TYPES[12], ParameterType::Int8);
    }
}
