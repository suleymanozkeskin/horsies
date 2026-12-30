//! In-process durable inline step execution (`kind = 2`, `invocation = 2`) and
//! lost-inline-attempt recovery (`ended_by = 2`).
//!
//! Execution invariants:
//! - Before running the inline body closure, a synchronous fenced commit writes
//!   the live attempt facts (`inline_attempt_claimed_at`, `inline_attempt_began_at`,
//!   `inline_attempt_claim_generation`) onto `perennial_workflow_run_steps_<leaf>`,
//!   inserts `perennial_task_runs_<leaf>` (`origin = 4`, `invocation = 2`,
//!   `route_id = NULL`) paired with `perennial_feed_pending` (event kind `1`).
//! - The begin of a new step and an end with success write nothing to the run
//!   row. Its step row says that the attempt is live, and the rank of its end;
//!   whoever needs the counters of the run computes them
//!   (`perennial_core_store::broker::run_counters`). The stored `open_steps` leaves out a step
//!   with a live attempt, so the writes that end an attempt and leave the step
//!   open add it, and the begin of a next attempt takes it out.
//! - The body runs under [`WakeUpPhase::InlineStep`], bounded by the timeout
//!   of its attempt and by the time that the wake-up has left.
//! - A succeeding inline attempt ends through one static leaf-prepared
//!   statement (`durable_inline_end_success`) that fences the wake-up claim,
//!   takes the run locks, inserts into `perennial_task_run_ends_<leaf>` with
//!   `ON CONFLICT DO NOTHING` paired with `perennial_feed_pending` (event kind
//!   `2`), writes the step outcome, updates the step, and
//!   owes the `task_done` notice. For a new step with no end hooks, no span
//!   sink, no feed tap, and no running call claim, it runs in autocommit and
//!   rings `commit_bell` on `Ok` and `OutcomeUnknown`. When no end row is
//!   inserted, or for failures, retries, run stops, and lost-attempt recovery,
//!   the end flows through `perennial_end_task_run_batch`.
//! - The begin of a new step is one write statement, and so is the end of an
//!   attempt with the step, the outcome and the counters of the run.
//! - The begin and the end of an attempt are a unit of database work each,
//!   with a deadline each: the body between them runs for any time up to its
//!   bound.
//! - A body that passes the timeout of its attempt sees the stop request, and
//!   is dropped when the cancel grace of its task passed, as the body of a task
//!   run is. The grace ends before the time limit of the wake-up, and a wake-up
//!   that has no time left gives none ([`run_body_in`]).
//! - A worker stop is a stop request to the body, as for the body of a task run
//!   ([`CancelCause::WorkerDraining`]), and it stops nothing else: the body runs
//!   on, and its end counts. The body has the time that it had before the stop.
//!   The worker kills the child at its drain deadline, and the attempt is lost
//!   at the shutdown then. A body that answers the request with its stop gives
//!   its attempt back ([`release_attempt_tx`]): the next wake-up runs the attempt
//!   again, with the same number.
//! - The stop of the run is a stop request too ([`RunStopWatch`],
//!   [`CancelCause::WorkflowEnding`]): the run accepted a cancel or a fail that
//!   includes its running tasks, or its deadline or its end window passed. The
//!   body has its cancel grace, as at its timeout, and what it returns after the
//!   request is dropped, as for a queued attempt. The attempt and its step end
//!   cancelled ([`end_attempt_stopped_by_its_run_tx`]), and the body of the run
//!   suspends. The next wake-up is due at once and writes the ending.
//! - No attempt starts beside the work of the attempt before it. The end of a
//!   stopped attempt says that the attempt stopped, so it is written when
//!   nothing of the attempt runs any more ([`InlineAttemptScope::all_ended`]).
//!   The end of a body that ended by itself is written at once: work that the
//!   body left never holds back its result. The next attempt runs in a later
//!   wake-up, and this wake-up suspends when nothing of its code and of the work
//!   that the code left runs any more ([`WakeUpBodyScope::all_ended`]). So the
//!   next attempt begins at the later of its retry time and the end of that
//!   work. Work that does not stop makes its wake-up a stuck occupant of its
//!   seat.
//! - No attempt begins in a wake-up that is over: its time limit passed, or its
//!   worker stops. The begin writes nothing, and the next wake-up begins the
//!   attempt, as for a database step.
//! - A begin whose outcome is unknown (its connection was lost at the commit)
//!   is sent again while the wake-up has time ([`begin_attempt`]). The wake-up
//!   holds its claim, so the record says whether an earlier try committed: the
//!   attempt then runs, once. When the time of the wake-up ends first, the next
//!   wake-up finds a lost attempt, and nothing says that its body did not run.
//! - An end write that a database failure stopped is written again while the
//!   wake-up has time ([`write_attempt_end`]). An end that is still not
//!   written fails the wake-up as a database failure, never as a clean end:
//!   the next wake-up recovers the attempt by the record of this one.
//! - When `WAKE_UP_TIME_LIMIT` elapses during an inline step (or when a later
//!   wake-up recovers a lost inline attempt whose owning wake-up ended with
//!   `ended_how IN (9, 17, 18)`), the attempt ends with code **`22`**
//!   ([`SeatEndCode::InlineStepStoppedByWakeUpTimeLimit`] /
//!   [`BuiltInCode::InlineStepStoppedByWakeUpTimeLimit`]).
//! - Every end of an attempt retries by one rule: the retry policy of the step
//!   names the code of the end, and attempts are left. A stop is no exception.
//! - When a later wake-up recovers a lost inline attempt whose owning wake-up
//!   ended with `ended_how IN (26, 28, 29, 30)` (a failed database call, a refused
//!   statement, an unreadable record), the attempt ends with code **`27`**
//!   ([`SeatEndCode::InlineStepStoppedByDatabaseFailure`] /
//!   [`BuiltInCode::InlineStepStoppedByDatabaseFailure`]).
//! - Subsequent wake-ups replay the stored `perennial_workflow_run_step_outcomes`
//!   verbatim without re-running the closure.

use crate::durable::context_database::NoPendingEnd;
use crate::durable::run_stop_watch::RunStopWatch;
use crate::durable::step_definitions::ListedTask;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use std::collections::BTreeSet;
use std::future::Future;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_postgres::error::SqlState;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::durable::frontier::{
    held_run_state, look_for_an_accepted_stop_in, stop_accepted_expression, stop_pending_signal,
    HeldRunState, StepAtCall, StopLook,
};
use crate::durable::replay::RecordedStepRow;
use crate::durable::step_hooks::{read_declared_step_hook_plan_in, read_step_hook_plan_in};
use crate::durable::step_retry::{AfterFailure, StepRetry};
use crate::durable::{
    declared_error_code_of, lookup_engine_error_code_id_in, DeferredCallCause, DurableBodyError,
    HeldRunNotActive,
};
use crate::host::running_body::run_work::{CancelCause, Fire, InlineAttemptScope};
use crate::host::running_body::wake_up_body_scope::WakeUpBodyScope;
use crate::host::running_body::wake_up_host::WakeUpPhaseTracker;
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    runs_at_read_committed, CorePool, IsolationLevel, ParameterType, PooledConnection,
    RefusalCause, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, ChildProcessExitKind, RunEndKind, SeatEndCode,
};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::lifecycle::ExitFacts;
use perennial_core_model::core::reported_work::STUCK_REPORT_DELAY;
use perennial_core_model::core::task::error::ErrorCodeText;
use perennial_core_model::core::task::retry::{
    admit_retry, read_stored_options, stored_retry_of, RetryAdmission, StoredCancelGrace,
    StoredOptions,
};
use perennial_core_model::core::task::unstorable_result::StorageRefusedBy;
use perennial_core_model::core::task::{
    AttemptLineage, AttemptOrigin, AttemptPlace, BuiltInTaskCode, ClaimedPlace, RerunEpoch,
    TaskAttempt, TaskRunOrigin,
};
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_model::refusal::{RunId, WorkflowRunId};
use perennial_core_store::broker::claims::{
    is_undefined_table, load_retention_classes_on, retention_leaf_name,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    checkout_batch, execute_unnamed_in, query_leaf_in, query_leaf_on, query_unnamed_in, roll_back,
    StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::step_value_home::HeldStepError;
use perennial_core_store::broker::terminalization::{
    end_direct_step_task_in_tx, end_direct_step_task_with_writes_in_tx,
    end_direct_step_task_with_writes_unnamed_in_tx, DirectStepTaskEnd, EndBatchTime,
    EndTaskRunItemOutcome, EndTaskRunRetry, ErrorDataOverLimit, WritesWithTheEnd,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::ddl::classes::class_partition_name;
use perennial_core_store::workflow_engine::args_merge::encode_step_error_envelope;
use perennial_core_store::workflow_engine::graph_runtime::mint_step_task_run_id;
use perennial_core_store::workflow_engine::hooks::model::DeclaredEndHooks;
use perennial_core_store::workflow_engine::hooks::steps::StepHookPlan;
use perennial_core_store::workflow_engine::run_events::lookup_error_code_id_in;
use perennial_core_store::workflow_engine::stored_run::{
    DurableStepKind, DurableStepMetadata, DurableStepState,
};

#[cfg(test)]
mod begin_statement_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod cost_proof_tests;
#[cfg(test)]
mod run_lock_tests;
mod run_stop_end;
use run_stop_end::end_attempt_stopped_by_its_run_tx;

/// The first wait between two sends of one held end.
pub const END_RESEND_FIRST_WAIT: Duration = Duration::from_millis(500);

/// The longest wait between two sends of one held end. A database that
/// answers again is seen by the next send within this wait, or at once by a
/// confirmation of liveness after a loss, which wakes the wait.
pub const END_RESEND_LONGEST_WAIT: Duration = Duration::from_secs(5);

/// Statement used only for the checkout of a connection by name: the first
/// statement of each transaction of an inline step is a lock statement of the
/// run ([`lock_run_rows_in`], [`lock_claimed_run_rows_in`]), whose text names
/// the run leaf.
pub static LOCK_RUN_CHECKOUT: TypedStatement =
    TypedStatement::new(LOCK_RUN_STATEMENT, "SELECT 1", &[]);

/// Statement used only for the checkout of a connection for the autocommit
/// inline success end ([`end_inline_success_autocommit`]).
static END_SUCCESS_CHECKOUT: TypedStatement =
    TypedStatement::new(END_SUCCESS_STATEMENT, "SELECT 1", &[]);

/// The claim time of attempt `attempt` of a step that runs inside its
/// wake-up (an inline step or a database step). The first attempt is claimed
/// with the seat of the wake-up that runs it (`wake_up_claimed_at`). A retry
/// is claimed when it begins (`began_at`): the attempt before it ended first,
/// in this wake-up or in the recovery of the wake-up that retries it, after
/// that wake-up's claim; a retry claimed at the wake-up's claim would read as
/// claimed before the attempt before it ended. Pure.
pub(crate) fn step_attempt_claimed_at(
    attempt: i16,
    wake_up_claimed_at: DateTime<Utc>,
    began_at: DateTime<Utc>,
) -> DateTime<Utc> {
    match attempt {
        1 => wake_up_claimed_at,
        _ => began_at,
    }
}

/// The name of the one write statement of the begin of a new step
/// ([`begin_new_step_in`]) in logs and errors.
const BEGIN_NEW_STEP_STATEMENT: &str = "durable_inline_begin_new_step";

/// The types of the parameters of [`begin_new_step_sql`].
const BEGIN_NEW_STEP_TYPES: [ParameterType; 18] = [
    ParameterType::Uuid,        // $1 the workflow run
    ParameterType::Int2,        // $2 retention_class_id
    ParameterType::Timestamptz, // $3 the begin of the attempt
    ParameterType::Int4,        // $4 task_name_id
    ParameterType::Int4,        // $5 options_id
    ParameterType::Int4,        // $6 step_seq
    ParameterType::Int2,        // $7 max_attempts
    ParameterType::Uuid,        // $8 the task run
    ParameterType::Bytea,       // $9 the input of the task run
    ParameterType::Uuid,        // $10 trace_id
    ParameterType::Text,        // $11 trace_carrier
    ParameterType::Uuid,        // $12 input_digest
    ParameterType::Timestamptz, // $13 the claim time of the attempt
    ParameterType::Int8,        // $14 the claim generation
    ParameterType::Int4,        // $15 segment
    ParameterType::Bytea,       // $16 the metadata of the step
    ParameterType::Int4Array,   // $17 hook_target_ids
    ParameterType::Int8,        // $18 the span of the wake-up that opens the step
];

/// The one write statement of the begin of a new step: the insert of its task
/// run into `task_runs_leaf` with the feed event of that insert, the insert of
/// its step row in `steps_leaf`. `run_leaf` is read for the look. Pure.
///
/// Its one row says whether the run accepted a stop (`stop_accepted`). The look
/// is in this statement because it starts after the lock statement: its snapshot
/// has each stop that committed while the lock statement waited. A run that
/// accepted a stop gets none of the writes: each of them asks the look.
///
/// The step row does not read what the insert of the task run did: it is written
/// also when the task run is there already.
///
/// The step span id is computed with the exact formula of
/// `perennial_step_span_id($1, $6)` (`hashtextextended` masked to 63 bits, zero
/// mapped to 1) so PostgreSQL makes no inner function plan for it. The wake-up
/// span of the step row is a parameter read by the lock statement
/// ([`LockedRun::span_of_the_wake_up`]).
fn begin_new_step_sql(task_runs_leaf: &str, steps_leaf: &str, run_leaf: &str) -> String {
    let stop_accepted = stop_accepted_expression(run_leaf);
    format!(
        "WITH look AS MATERIALIZED ( \
             SELECT {stop_accepted} AS stop_accepted, \
                    (pg_catalog.hashtextextended('step|' || $1::uuid::text || '|' || $6::integer::text, 0) \
                     & 9223372036854775807::bigint) AS raw_span_id \
         ), ins AS ( \
             INSERT INTO perennial.{task_runs_leaf} ( \
                 id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
                 key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, \
                 trace_id, sent_at, due_at, deadline, task_name_id, route_id, \
                 options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, \
                 skipped_before, priority, max_attempts, retention_class_id, origin, \
                 hook_index, fired_by, deadline_scope, invocation, input, \
                 trace_carrier, key_text \
             ) SELECT \
                 $8, $1, NULL, NULL, NULL, \
                 NULL, NULL, NULL, NULL, \
                 $10, $3, $3, NULL, $4, NULL, \
                 $5, $6, NULL, NULL, NULL, \
                 NULL, 50::smallint, $7, $2, 4::smallint, \
                 NULL, NULL, NULL, 2::smallint, $9, \
                 $11, NULL \
             FROM look WHERE NOT look.stop_accepted \
             ON CONFLICT (id, retention_class_id) DO NOTHING \
             RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at, step_seq \
         ), feed AS ( \
             INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT pg_current_xact_id()::text::bigint, \
                    nextval('perennial.perennial_feed_pending_seq'), \
                    1::smallint, \
                    perennial.perennial_feed_event( \
                        1::smallint, ins.id, ins.workflow_run_id, ins.origin, ins.invocation, \
                        ins.task_name_id::bigint, ins.sent_at, int4send(ins.step_seq), NULL::text \
                    ) \
             FROM ins \
         ), step AS ( \
             INSERT INTO perennial.{steps_leaf} ( \
                 workflow_run_id, task_run_id, input_digest, \
                 started_at, recorded_at, inline_attempt_claimed_at, inline_attempt_began_at, \
                 inline_attempt_claim_generation, step_seq, segment, span_id, wake_up_span_id, \
                 kind, state, retention_class_id, static_input, hook_target_ids \
             ) SELECT \
                 $1, $8, $12, \
                 $3, $3, $13, $3, \
                 $14, $6, $15, \
                 CASE WHEN look.raw_span_id = 0 THEN 1::bigint ELSE look.raw_span_id END, \
                 $18, \
                 2::smallint, 3::smallint, $2, $16, $17 \
             FROM look WHERE NOT look.stop_accepted \
         ) \
         SELECT stop_accepted FROM look"
    )
}

// ---------------------------------------------------------------------------
// Public configuration, request, error, and outcome types
// ---------------------------------------------------------------------------

/// Execution options for a durable inline step (`kind = 2`, `invocation = 2`).
#[derive(Debug, Clone, PartialEq)]
pub struct InlineStepConfig {
    /// Whether a failed attempt starts another attempt: the retry policy of
    /// the step's task ([`StepRetry::from_stored_options`]); it gives the
    /// attempts allowed (`1..=32,767`) and the delay of each retry.
    pub retry: StepRetry,
    /// Optional per-attempt timeout (independent of the enclosing wake-up limit).
    pub attempt_timeout: Option<Duration>,
    /// The definitions that the call can start.
    pub candidates: perennial_core_store::workflow_engine::call_candidates::CallCandidates,
}

impl Default for InlineStepConfig {
    fn default() -> Self {
        Self {
            retry: StepRetry::NoRetry,
            attempt_timeout: None,
            candidates:
                perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
        }
    }
}

/// Request describing one live inline step execution inside a begun wake-up.
#[derive(Debug, Clone)]
pub struct InlineStepRequest {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub wake_up_claimed_at: DateTime<Utc>,
    pub segment: i32,
    pub step_seq: i32,
    /// The rank of the next ended step, as the wake-up knows it. The row of the run can be
    /// behind (`perennial_core_store::broker::run_counters`).
    pub next_ended_rank: i32,
    pub task_name: String,
    /// The registry facts of the task, from the definitions of the version.
    pub task: ListedTask,
    pub plain_input: Vec<u8>,
    /// The input as the task run stores it.
    pub encoded_input: Vec<u8>,
    pub input_digest: Uuid,
    pub config: InlineStepConfig,
    /// The stored value limit that the cluster registered, in bytes: it judges the output.
    pub stored_value_limit: usize,
    /// The trace of the run's start; the step's task run copies it.
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    /// The root origin of the run's tree, which the step attempt's lineage
    /// carries.
    pub root_origin: AttemptOrigin,
    /// The step's end hooks, written with the step row at its first attempt.
    pub end_hooks: DeclaredEndHooks,
}

/// The inline step that a call of the body runs: its request, and where its
/// step was in the record when the call came.
#[derive(Debug, Clone, Copy)]
pub(crate) struct InlineStepToRun<'a> {
    pub(crate) req: &'a InlineStepRequest,
    /// A new step has no row and no attempt before this call. A step that was
    /// open before has its row, perhaps with attempts that a retry superseded.
    pub step: StepAtCall,
}

/// What an inline step body knows of the attempt that it runs in: the facts
/// that fence the calls of its `attempt.app` under the wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InlineAttemptFacts {
    pub worker_id: i32,
    pub claim_generation: i64,
    pub workflow_run_id: Uuid,
    /// The task run of the step.
    pub step_task_run_id: Uuid,
}

/// Failure returned by an inline step body closure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InlineStepBodyError {
    /// Declared business failure with a registered error code.
    Declared {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        retryable: bool,
    },
    /// The body ended with a built-in code (a returned failed outcome, an
    /// output that does not encode): the step ends with that code, as the
    /// attempt of a queued task run does.
    BuiltIn {
        error_code: BuiltInTaskCode,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        retryable: bool,
    },
    /// Unhandled runtime failure (`UNHANDLED_EXCEPTION`).
    Unhandled { message: String, retryable: bool },
    /// The body stopped for the stop request that it saw. After the stop of the
    /// worker, the attempt is given back. After the stop of the run it ends
    /// cancelled, and after its timeout it ends timed out.
    StopRequested,
}

/// Result of running one durable inline step (`execute_inline_step`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InlineStepOutcome {
    Succeeded {
        step_seq: i32,
        task_run_id: Uuid,
        plain_output: Vec<u8>,
        stored_envelope: Vec<u8>,
        ended_at: DateTime<Utc>,
        ended_rank: i32,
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
    /// Stopped because the enclosing wake-up's `WAKE_UP_TIME_LIMIT` elapsed;
    /// recorded with seat end code **`22`** (`INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT`).
    StoppedByWakeUpTimeLimit {
        step_seq: i32,
        task_run_id: Uuid,
        ended_at: DateTime<Utc>,
        ended_rank: Option<i32>,
        /// The error of the step when it ended; none when a retry follows.
        stored_error: Option<HeldStepError>,
        retry_scheduled: bool,
    },
    /// Attempt failed and scheduled a retry on a later wake-up.
    RetryScheduled {
        step_seq: i32,
        task_run_id: Uuid,
        next_attempt: i16,
        retry_due_at: DateTime<Utc>,
    },
    /// The body stopped for the stop of its worker, and its attempt was given
    /// back: the next wake-up runs it again.
    ReleasedAtWorkerStop {
        step_seq: i32,
    },
    /// The run asked its running steps to stop: the attempt and the step ended
    /// cancelled, with the rank `ended_rank`. The next wake-up ends the run.
    CancelledByRunStop {
        step_seq: i32,
        ended_rank: i32,
    },
    /// The retry of an earlier attempt is not due yet: no attempt ran and
    /// nothing was written. The attempt before it failed, or was lost with its
    /// wake-up.
    RetryNotDue {
        step_seq: i32,
        retry_due_at: DateTime<Utc>,
    },
    LostClaim,
    RunAbsent,
}

/// Report from [`reconcile_lost_inline_steps_in_tx`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LostInlineRecoveryReport {
    pub recovered_steps: Vec<i32>,
    pub terminal_failed_steps: Vec<i32>,
    /// Set if an older wake-up had `ended_how = 15` (`EndNotRecorded`),
    /// requiring [`QuarantineReason::WakeUpEndNotRecorded`] (`9`).
    pub wake_up_end_not_recorded_gen: Option<i64>,
}

// ---------------------------------------------------------------------------
// Live inline step execution
// ---------------------------------------------------------------------------

/// The attempt number and the retry count that an inline step attempt reads
/// from its stored facts. Pure.
///
/// Errors: [`StepAttemptFactsRefused`] when `attempt` is below 1 or
/// `max_attempts` is below 1: the begin statement and the retry policy keep
/// both inside their bounds, so a value outside them is a defect of the
/// caller, never attempt 1 or zero retries.
fn step_attempt_facts(
    attempt: i16,
    max_attempts: i16,
) -> Result<
    (
        perennial_core_model::events::AttemptNumber,
        perennial_core_model::events::MaxRetries,
    ),
    StepAttemptFactsRefused,
> {
    let attempt_number = u32::try_from(attempt)
        .ok()
        .and_then(|number| perennial_core_model::events::AttemptNumber::try_from(number).ok())
        .ok_or(StepAttemptFactsRefused::AttemptBelowOne { attempt })?;
    let max_retries = u32::try_from(i32::from(max_attempts) - 1)
        .ok()
        .and_then(|retries| perennial_core_model::events::MaxRetries::try_from(retries).ok())
        .ok_or(StepAttemptFactsRefused::MaxAttemptsBelowOne { max_attempts })?;
    Ok((attempt_number, max_retries))
}

/// Why the attempt facts of an inline step are refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum StepAttemptFactsRefused {
    #[error("attempt {attempt} is below 1")]
    AttemptBelowOne { attempt: i16 },
    #[error("max attempts {max_attempts} is below 1")]
    MaxAttemptsBelowOne { max_attempts: i16 },
}

fn checked_step_attempt_facts(
    task_run_id: Uuid,
    attempt: i16,
    max_attempts: i16,
) -> Result<
    (
        perennial_core_model::events::AttemptNumber,
        perennial_core_model::events::MaxRetries,
    ),
    DurableBodyError,
> {
    step_attempt_facts(attempt, max_attempts).map_err(|refused| {
        ContractBreach::impossible(format!("the inline step task run {task_run_id}"), refused)
            .into()
    })
}

/// What an inline step uses of the wake-up that runs it.
pub(crate) struct WakeUpOfInlineStep<'a> {
    pub phase: &'a WakeUpPhaseTracker,
    /// The time limit of the wake-up.
    pub deadline: Instant,
    /// The stop of the wake-up.
    pub cancel: &'a CancellationToken,
    /// The watch for the stop of the run.
    pub(crate) run_stop: RunStopWatch<'a>,
    /// The scope of the body that makes the call. It makes the scope of each
    /// attempt, so the wake-up waits for the work that the attempt leaves.
    pub work: &'a WakeUpBodyScope,
}

/// Executes a durable inline step (`kind = 2`, `invocation = 2`) under
/// `WakeUpPhase::InlineStep`, persisting the live begin facts BEFORE executing
/// the body and writing the attempt end exclusively through
/// `perennial_end_task_run_batch`.
///
/// Errors: when no attempt began, [`DurableBodyError::Suspend`] for a stop that
/// the run accepted (the caller arms it), [`DurableBodyError::RunAbsent`],
/// [`DurableBodyError::RunNotActive`] and [`DurableBodyError::WakeUpTimeLimit`];
/// a failed statement. An attempt whose end finds no run gives
/// [`InlineStepOutcome::RunAbsent`].
pub(crate) async fn execute_inline_step<F, Fut>(
    pool: &CorePool,
    log: StatementLog,
    codec: &dyn ValueCodec,
    to_run: InlineStepToRun<'_>,
    wake_up: &WakeUpOfInlineStep<'_>,
    _written: NoPendingEnd,
    mut body: F,
) -> Result<InlineStepOutcome, DurableBodyError>
where
    F: FnMut(InlineAttemptFacts, Vec<u8>) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send,
{
    let InlineStepToRun { req, step } = to_run;
    let phase = wake_up.phase;
    let max_attempts = req.config.retry.max_attempts();
    let task_run_id =
        mint_step_task_run_id(req.root_workflow_run_id, req.workflow_run_id, req.step_seq)?;

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[req.retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&req.retention_class_id) else {
        return Err(DurableBodyError::RunAbsent);
    };
    let run_leaf = retention_leaf_name(
        "perennial_workflow_runs",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;
    let steps_leaf = retention_leaf_name(
        "perennial_workflow_run_steps",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;
    let outcomes_leaf = retention_leaf_name(
        "perennial_workflow_run_step_outcomes",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;
    let task_runs_leaf = retention_leaf_name(
        "perennial_task_runs",
        task_run_id,
        req.retention_class_id,
        meta,
    )?;
    let ends_leaf = retention_leaf_name(
        "perennial_task_run_ends",
        task_run_id,
        req.retention_class_id,
        meta,
    )?;
    let sup_leaf = retention_leaf_name(
        "perennial_task_run_superseded_attempts",
        task_run_id,
        req.retention_class_id,
        meta,
    )?;

    drop(conn);

    {
        let time = WakeUpTimeLeft {
            limit: wake_up.deadline,
            stop: wake_up.cancel,
        };
        // 1. Synchronous fenced begin transaction (writes inline_attempt_* live facts
        //    + perennial_task_runs_<leaf> + perennial_feed_pending before running body).
        let begin_res = {
            let _db_phase = phase.enter(WakeUpPhase::PerennialDbCall);
            let to_begin = AttemptToBegin {
                req,
                step,
                run_leaf: &run_leaf,
                steps_leaf: &steps_leaf,
                task_runs_leaf: &task_runs_leaf,
                sup_leaf: &sup_leaf,
                task_run_id,
                task_name_id: req.task.task_name_id,
                options_id: req.task.options_id,
                max_attempts,
                encoded_input: &req.encoded_input,
            };
            begin_attempt(pool, log, &to_begin, &time, deadline).await?
        };

        let (attempt, began_at) = match begin_res {
            InlineBeginStatus::Begun { attempt, began_at } => (attempt, began_at),
            InlineBeginStatus::NotDue { retry_due_at } => {
                return Ok(InlineStepOutcome::RetryNotDue {
                    step_seq: req.step_seq,
                    retry_due_at,
                })
            }
            InlineBeginStatus::LostClaim => return Ok(InlineStepOutcome::LostClaim),
            InlineBeginStatus::RunAbsent => return Err(DurableBodyError::RunAbsent),
        };

        // 2. Run body under WakeUpPhase::InlineStep bounded by wake-up remaining time
        //    and optional per-attempt timeout.
        let bounds = InlineAttemptBounds {
            timeout: req.config.attempt_timeout,
            cancel_grace: cancel_grace_of(&req.task.stored_options),
        };
        let facts = attempt_facts_of(req, task_run_id, attempt)?;
        let work = wake_up.work.attempt(facts, bounds.cancel_grace);
        let ended_body = if time.left().is_zero() {
            bounds.ended_with(BodyRunOutcome::WakeUpTimeLimitHit(LimitFiredAt::BeforeBody))
        } else {
            let _inline_phase = phase.enter(WakeUpPhase::InlineStep);
            // On the heap: the future of a body is as large as its code makes it.
            let running = Box::pin(body(
                InlineAttemptFacts {
                    worker_id: req.worker_id,
                    claim_generation: req.claim_generation,
                    workflow_run_id: req.workflow_run_id,
                    step_task_run_id: task_run_id,
                },
                req.plain_input.clone(),
            ));
            let run_asks_to_stop = wake_up.run_stop.asks_to_stop();
            run_body_in(&work, running, run_asks_to_stop, &time, bounds).await
        };
        let EndedInlineBody {
            outcome: body_outcome,
            grace_left,
        } = ended_body;

        // 3. Commit fenced attempt end through `perennial_end_task_run_batch` + step CAS.
        // Keep `WakeUpPhase::InlineStep` when the wake-up limit fired inside the
        // inline body, so the host's deadline timer racing this commit attributes
        // the end to the inline step (`TimeLimitAloneInOwnCode` or
        // `TimeLimitOnSharedSeat`), not to a Perennial DB call (`TimeLimitInDatabaseCall`).
        let end_phase = match body_outcome {
            BodyRunOutcome::WakeUpTimeLimitHit(LimitFiredAt::InBody) => WakeUpPhase::InlineStep,
            BodyRunOutcome::WakeUpTimeLimitHit(LimitFiredAt::BeforeBody)
            | BodyRunOutcome::Ok(_)
            | BodyRunOutcome::Err(_)
            | BodyRunOutcome::StepTimedOut
            | BodyRunOutcome::LeftAtWorkerStop
            | BodyRunOutcome::LeftAtRunStop => WakeUpPhase::PerennialDbCall,
        };
        let _end_phase = phase.enter(end_phase);
        let end = attempt_end_of(codec, req, attempt, body_outcome)?;
        if end.says_that_the_attempt_stopped() {
            // A time limit that passes in this wait passed in the step's own code.
            let _inline_phase = phase.enter(WakeUpPhase::InlineStep);
            work.all_ended(wake_up.work.time_to_the_later_rounds(grace_left))
                .await;
        }
        let begun = BegunInlineAttempt {
            req,
            step,
            run_leaf: &run_leaf,
            steps_leaf: &steps_leaf,
            outcomes_leaf: &outcomes_leaf,
            ends_leaf: &ends_leaf,
            sup_leaf: &sup_leaf,
            task_run_id,
            task_name_id: req.task.task_name_id,
            attempt,
            began_at,
        };
        write_attempt_end(pool, log, &begun, end, &time).await
    }
}

/// The facts that the body of attempt `attempt` of the inline step `req`
/// reads: its numbers, its place and its lineage. Pure.
///
/// Errors: as [`checked_step_attempt_facts`].
fn attempt_facts_of(
    req: &InlineStepRequest,
    task_run_id: Uuid,
    attempt: i16,
) -> Result<TaskAttempt, DurableBodyError> {
    let (attempt_number, max_retries) =
        checked_step_attempt_facts(task_run_id, attempt, req.config.retry.max_attempts())?;
    let origin = AttemptOrigin::SentByRun {
        run: RunId::Workflow(WorkflowRunId::new(req.workflow_run_id)),
        step: Some(req.step_seq),
    };
    Ok(
        TaskAttempt::new(task_run_id, task_run_id, attempt_number, max_retries)
            .placed(AttemptPlace::Claimed(ClaimedPlace {
                worker_id: req.worker_id,
                retention_class_id: req.retention_class_id,
                origin_code: TaskRunOrigin::WorkflowStep.to_db_code(),
            }))
            .with_lineage(AttemptLineage::new(
                RerunEpoch::NotARerun,
                origin,
                req.root_origin.clone(),
            )),
    )
}

/// The cancel grace in the stored options `stored_options` of a step's task:
/// the time between the stop request of its attempt and the cancel. Zero for a
/// task that stores none (a blocking body cannot be cancelled), and for
/// options that do not read. Pure.
fn cancel_grace_of(stored_options: &[u8]) -> Duration {
    match std::str::from_utf8(stored_options).map(|text| read_stored_options(Some(text))) {
        Ok(StoredOptions::Readable {
            cancel_grace: StoredCancelGrace::Grace(grace),
            ..
        }) => grace,
        Ok(StoredOptions::Readable {
            cancel_grace: StoredCancelGrace::NotStored | StoredCancelGrace::Invalid(_),
            ..
        })
        | Ok(StoredOptions::Unreadable { .. })
        | Err(_) => Duration::ZERO,
    }
}

/// The bounds of an inline attempt besides the time of its wake-up.
#[derive(Debug, Clone, Copy)]
struct InlineAttemptBounds {
    /// `None`: the wake-up alone bounds the attempt.
    timeout: Option<Duration>,
    /// The time between the stop request of a body, for its timeout or for the
    /// stop of its run, and its cancel.
    cancel_grace: Duration,
}

impl InlineAttemptBounds {
    /// The end `outcome` of a body that used nothing of its cancel grace: the
    /// work that it left has all of it. Pure.
    fn ended_with(self, outcome: BodyRunOutcome) -> EndedInlineBody {
        EndedInlineBody {
            outcome,
            grace_left: self.cancel_grace,
        }
    }

    /// The end of a body that ended by itself, with `end`, in a wake-up whose
    /// worker did `worker`. Pure.
    fn ended_by_itself(
        self,
        end: Result<Vec<u8>, InlineStepBodyError>,
        worker: WorkerAtBody,
    ) -> EndedInlineBody {
        self.ended_with(match (end, worker) {
            (Ok(output), _) => BodyRunOutcome::Ok(output),
            (Err(InlineStepBodyError::StopRequested), WorkerAtBody::AskedForItsStop) => {
                BodyRunOutcome::LeftAtWorkerStop
            }
            (Err(error), _) => BodyRunOutcome::Err(error),
        })
    }

    /// The end of a body whose wake-up has no time left. The attempt `work`
    /// gets the stop request, and its body no grace.
    fn stopped_with_its_wake_up(self, work: &InlineAttemptScope) -> EndedInlineBody {
        let _fired: Fire = work.fire(CancelCause::WakeUpTimeLimit);
        self.ended_with(BodyRunOutcome::WakeUpTimeLimitHit(LimitFiredAt::InBody))
    }

    /// The cancel grace of a body whose attempt timed out, or whose run asks it
    /// to stop, while its wake-up has `wake_up_left`. The grace ends so long before the time limit of the
    /// wake-up that the cancel rounds of the body end first
    /// ([`STUCK_REPORT_DELAY`]): a body that a cancel stops does not take its
    /// wake-up past its limit. Pure.
    fn grace_at_the_stop(self, wake_up_left: Duration) -> Duration {
        self.cancel_grace
            .min(wake_up_left.saturating_sub(STUCK_REPORT_DELAY))
    }
}

/// Whether the worker asked a running body to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerAtBody {
    Serves,
    AskedForItsStop,
}

/// The end of the run of an inline body.
#[derive(Debug)]
struct EndedInlineBody {
    outcome: BodyRunOutcome,
    /// The time that work of the attempt which is still alive has before the
    /// other cancel rounds ([`InlineAttemptScope::all_ended`]).
    grace_left: Duration,
}

/// Runs `body` in the scope `work` of its attempt, until it ends, the wake-up
/// has no time left, or the grace passed after the timeout of the attempt or
/// after `run_asks_to_stop` ended. A body that did not end is dropped: work of the attempt can still be alive
/// then ([`InlineAttemptScope::all_ended`]).
///
/// The timeout acts as the one of a task run, and counts no start of a seat of
/// the host. The body sees the stop request
/// and has its cancel grace to end, and the attempt ends timed out whatever the
/// body returns then. A body that returned before its timeout, and whose value
/// is still encoded, keeps its result.
///
/// The stop of the run acts as the timeout, but for the end: the attempt ends
/// cancelled. The first of the two decides.
///
/// The stop of the worker is a stop request with no bound of its own: the body
/// keeps its timeout and the time of its wake-up.
async fn run_body_in<Fut>(
    work: &InlineAttemptScope,
    body: Fut,
    run_asks_to_stop: impl Future<Output = ()>,
    time: &WakeUpTimeLeft<'_>,
    bounds: InlineAttemptBounds,
) -> EndedInlineBody
where
    Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send,
{
    // Both clocks start before the first poll of the body.
    let limit_at = tokio::time::Instant::now() + time.left();
    let begun_at = tokio::time::Instant::now();
    let limit_passes = tokio::time::sleep_until(limit_at);
    let attempt_times_out = async {
        match bounds.timeout {
            Some(timeout) => work.timeout_of_the_body(timeout, begun_at).await,
            None => std::future::pending().await,
        }
    };
    let running = work.run_body(body);
    tokio::pin!(limit_passes, attempt_times_out, run_asks_to_stop, running);
    let mut worker = WorkerAtBody::Serves;
    let (at_the_stop, stopped) = loop {
        tokio::select! {
            biased;
            () = &mut limit_passes => return bounds.stopped_with_its_wake_up(work),
            () = time.stop.cancelled(), if worker == WorkerAtBody::Serves => {
                // The host cancels a wake-up at its time limit too.
                if time.left().is_zero() {
                    return bounds.stopped_with_its_wake_up(work);
                }
                let _fired: Fire = work.fire(CancelCause::WorkerDraining);
                worker = WorkerAtBody::AskedForItsStop;
            }
            end = &mut running => return bounds.ended_by_itself(end, worker),
            () = &mut attempt_times_out => {
                break (work.fire(CancelCause::Deadline), BodyRunOutcome::StepTimedOut)
            }
            () = &mut run_asks_to_stop => {
                break (work.fire(CancelCause::WorkflowEnding), BodyRunOutcome::LeftAtRunStop)
            }
        }
    };
    match at_the_stop {
        Fire::EndPath => tokio::select! {
            biased;
            () = &mut limit_passes => bounds.stopped_with_its_wake_up(work),
            end = &mut running => bounds.ended_by_itself(end, worker),
        },
        Fire::Won | Fire::AlreadyFired => {
            let now = tokio::time::Instant::now();
            let grace = bounds.grace_at_the_stop(limit_at.saturating_duration_since(now));
            let grace_ends_at = now + grace;
            tokio::select! {
                biased;
                _too_late = &mut running => {}
                () = tokio::time::sleep_until(grace_ends_at) => {}
            }
            EndedInlineBody {
                outcome: stopped,
                grace_left: grace_ends_at.saturating_duration_since(tokio::time::Instant::now()),
            }
        }
    }
}

/// Where the wake-up time limit fired for an inline step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitFiredAt {
    /// Before the inline body started, while the begin of its attempt was
    /// committed (a Perennial DB call).
    BeforeBody,
    /// While the inline body ran under `WakeUpPhase::InlineStep`.
    InBody,
}

/// How the run of an inline body ended.
#[derive(Debug)]
enum BodyRunOutcome {
    Ok(Vec<u8>),
    Err(InlineStepBodyError),
    StepTimedOut,
    WakeUpTimeLimitHit(LimitFiredAt),
    /// The body stopped for the stop of its worker.
    LeftAtWorkerStop,
    /// The run asked the body to stop: it ended after the request, or was dropped
    /// after its grace.
    LeftAtRunStop,
}

/// The end of an inline attempt, as its wake-up records it. The values are
/// in their stored form already, and the delay of a retry is chosen: a
/// repeated write records the same end.
#[derive(Debug)]
enum InlineAttemptEnd {
    Succeeded(InlineResult),
    Failed(InlineFailure),
    /// The attempt has no end: it is given back to the next wake-up.
    Released,
    /// The run stopped the attempt.
    CancelledByRunStop,
}

impl InlineAttemptEnd {
    /// Whether this is the end of a stopped attempt. It says that the attempt
    /// stopped, so it is written when nothing of the attempt runs any more. The
    /// end of a body that ended by itself is written at once, also when another
    /// attempt follows: its retry delay counts from that end, and the wake-up
    /// waits for the work that the body left before it suspends. Pure.
    fn says_that_the_attempt_stopped(&self) -> bool {
        match self {
            Self::Succeeded(_) => false,
            Self::Released | Self::CancelledByRunStop => true,
            Self::Failed(failure) => match failure.cause {
                InlineFailureCause::AttemptTimeout | InlineFailureCause::WakeUpStopped => true,
                InlineFailureCause::BodyEnded => false,
            },
        }
    }
}

/// The result of an inline attempt: the value that the function receives,
/// and its stored form.
#[derive(Debug)]
pub struct InlineResult {
    pub plain: Vec<u8>,
    pub stored: Vec<u8>,
}

/// The failure of an inline attempt.
#[derive(Debug)]
struct InlineFailure {
    cause: InlineFailureCause,
    error_code: ErrorCodeText,
    error_message: Option<String>,
    /// The error data, when the body gave some and the record holds it.
    error_data: Option<RecordedErrorData>,
    after: AfterFailure,
}

/// What ended a failed inline attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InlineFailureCause {
    /// The body ended: it failed, or its result or its error data is too large to
    /// store.
    BodyEnded,
    /// The attempt passed its own timeout.
    AttemptTimeout,
    /// The wake-up reached its time limit.
    WakeUpStopped,
}

impl InlineFailureCause {
    const fn seat_end(self) -> SeatEndCode {
        match self {
            Self::BodyEnded => SeatEndCode::BodyEnded,
            Self::AttemptTimeout => SeatEndCode::TimeLimitAloneInOwnCode,
            Self::WakeUpStopped => SeatEndCode::InlineStepStoppedByWakeUpTimeLimit,
        }
    }
}

/// The error data that the record of a failed attempt holds: the value that
/// the function receives, and its stored form.
#[derive(Debug)]
struct RecordedErrorData {
    plain: Vec<u8>,
    stored: Vec<u8>,
}

impl InlineFailure {
    /// A failure with the built-in code `code` and no error data. Pure.
    fn of_built_in(
        cause: InlineFailureCause,
        code: BuiltInCode,
        message: String,
        after: AfterFailure,
    ) -> Self {
        Self {
            cause,
            error_code: ErrorCodeText::engine_written(code.as_str()),
            error_message: Some(message),
            error_data: None,
            after,
        }
    }
}

/// The end of attempt `attempt` of the inline step `req`, whose body run ended
/// with `run`. Calls the codec for the values of the end; writes nothing.
///
/// Errors: a declared code that is not an [`ErrorCodeText`] (the refusal of the
/// call).
fn attempt_end_of(
    codec: &dyn ValueCodec,
    req: &InlineStepRequest,
    attempt: i16,
    run: BodyRunOutcome,
) -> Result<InlineAttemptEnd, DurableBodyError> {
    let retry = &req.config.retry;
    let failure = match run {
        BodyRunOutcome::Ok(plain) => return Ok(end_of_returned_body(codec, req, attempt, plain)),
        BodyRunOutcome::Err(InlineStepBodyError::Declared {
            error_code,
            error_message,
            error_data,
            retryable,
        }) => failure_with_data(
            codec,
            req,
            InlineFailure {
                cause: InlineFailureCause::BodyEnded,
                error_code: declared_error_code_of(&error_code)?,
                error_message,
                error_data: None,
                after: after_declared_failure(retry, attempt, &error_code, retryable),
            },
            error_data,
        ),
        BodyRunOutcome::Err(InlineStepBodyError::BuiltIn {
            error_code,
            error_message,
            error_data,
            retryable,
        }) => failure_with_data(
            codec,
            req,
            InlineFailure {
                cause: InlineFailureCause::BodyEnded,
                error_code: ErrorCodeText::engine_written(error_code.as_str()),
                error_message,
                error_data: None,
                after: after_declared_failure(retry, attempt, error_code.as_str(), retryable),
            },
            error_data,
        ),
        // No stop and no timeout asked for it.
        BodyRunOutcome::Err(InlineStepBodyError::StopRequested) => InlineFailure::of_built_in(
            InlineFailureCause::BodyEnded,
            BuiltInCode::UnhandledException,
            "the inline step body returned StopRequested, and it got no stop request".to_owned(),
            AfterFailure::EndStep,
        ),
        BodyRunOutcome::LeftAtWorkerStop => return Ok(InlineAttemptEnd::Released),
        BodyRunOutcome::LeftAtRunStop => return Ok(InlineAttemptEnd::CancelledByRunStop),
        BodyRunOutcome::Err(InlineStepBodyError::Unhandled { message, retryable }) => {
            let code = BuiltInCode::UnhandledException;
            let after = after_declared_failure(retry, attempt, code.as_str(), retryable);
            InlineFailure::of_built_in(InlineFailureCause::BodyEnded, code, message, after)
        }
        BodyRunOutcome::StepTimedOut => InlineFailure::of_built_in(
            InlineFailureCause::AttemptTimeout,
            BuiltInCode::TaskTimeout,
            "inline step exceeded its configured attempt timeout".to_owned(),
            retry.after_failure(attempt, BuiltInCode::TaskTimeout.as_str()),
        ),
        BodyRunOutcome::WakeUpTimeLimitHit(_) => InlineFailure::of_built_in(
            InlineFailureCause::WakeUpStopped,
            BuiltInCode::InlineStepStoppedByWakeUpTimeLimit,
            "inline step stopped because enclosing wake-up reached WAKE_UP_TIME_LIMIT".to_owned(),
            retry.after_failure(
                attempt,
                BuiltInCode::InlineStepStoppedByWakeUpTimeLimit.as_str(),
            ),
        ),
    };
    Ok(InlineAttemptEnd::Failed(failure))
}

/// The end of an inline attempt whose body returned `plain`: its result, or
/// the failure `RESULT_TOO_LARGE` for a stored form above the stored value
/// limit, or the failure `RESULT_REFUSED_BY_VALUE_CODEC` for an output that the
/// codec refuses for another cause. Another attempt follows only the second
/// failure, when the retry policy names its code: `attempt` is the attempt that
/// ended.
/// Calls the codec; writes nothing.
fn end_of_returned_body(
    codec: &dyn ValueCodec,
    req: &InlineStepRequest,
    attempt: i16,
    plain: Vec<u8>,
) -> InlineAttemptEnd {
    let context = CodecContext {
        root: CodecRoot::workflow_run(req.root_workflow_run_id),
        role: CodecRole::Output,
    };
    let limit = Some(req.stored_value_limit);
    let refusal = match encode_stored_bytes(Some(codec), &plain, &context, limit) {
        Ok(stored) => return InlineAttemptEnd::Succeeded(InlineResult { plain, stored }),
        Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            InlineFailure::of_built_in(
                InlineFailureCause::BodyEnded,
                BuiltInCode::ResultTooLarge,
                format!("inline step result size {actual} exceeds limit {limit}"),
                AfterFailure::EndStep,
            )
        }
        Err(refused) => {
            let code = StorageRefusedBy::ValueCodec.code();
            let message = StorageRefusedBy::ValueCodec.message(refused);
            let after = req.config.retry.after_failure(attempt, code.as_str());
            InlineFailure::of_built_in(InlineFailureCause::BodyEnded, code, message, after)
        }
    };
    InlineAttemptEnd::Failed(refusal)
}

/// `failure` with the error data `plain` that its body gave, as its record
/// holds it. Data whose stored form is above the stored value limit ends the
/// step with `RESULT_TOO_LARGE`, as a result does. When the codec refuses the
/// data for another cause, the record holds the failure with no data, and the
/// function receives none, in this wake-up and in every replay. Calls the
/// codec; writes only the log.
fn failure_with_data(
    codec: &dyn ValueCodec,
    req: &InlineStepRequest,
    failure: InlineFailure,
    plain: Option<Vec<u8>>,
) -> InlineFailure {
    let Some(plain) = plain else {
        return failure;
    };
    let context = CodecContext {
        root: CodecRoot::workflow_run(req.root_workflow_run_id),
        role: CodecRole::ErrorData,
    };
    let limit = Some(req.stored_value_limit);
    match encode_stored_bytes(Some(codec), &plain, &context, limit) {
        Ok(stored) => InlineFailure {
            error_data: Some(RecordedErrorData { plain, stored }),
            ..failure
        },
        Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            let over = ErrorDataOverLimit {
                actual_bytes: actual,
                limit_bytes: limit,
            };
            InlineFailure::of_built_in(
                InlineFailureCause::BodyEnded,
                BuiltInCode::ResultTooLarge,
                over.message_of(failure.error_code.as_str()),
                AfterFailure::EndStep,
            )
        }
        Err(refused) => {
            tracing::warn!(
                workflow_run_id = %req.workflow_run_id,
                wake_up_generation = req.claim_generation,
                step_seq = req.step_seq,
                "the error data of an inline step is not stored: {refused}"
            );
            failure
        }
    }
}

/// A begun inline attempt, and the leaves of its run that its end writes.
#[derive(Clone, Copy)]
pub struct BegunInlineAttempt<'a> {
    req: &'a InlineStepRequest,
    /// Where the step was when the call came. The begin of the call wrote the
    /// row of a new step with the end hooks of the call.
    step: StepAtCall,
    run_leaf: &'a str,
    steps_leaf: &'a str,
    outcomes_leaf: &'a str,
    ends_leaf: &'a str,
    sup_leaf: &'a str,
    task_run_id: Uuid,
    task_name_id: i32,
    attempt: i16,
    began_at: DateTime<Utc>,
}

/// The time that a wake-up has left: up to its time limit, or to its stop
/// when that comes first.
struct WakeUpTimeLeft<'a> {
    limit: Instant,
    stop: &'a CancellationToken,
}

/// Whether the begin or the end of an attempt is written again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextWrite {
    Now,
    /// The wake-up reached its time limit, or was stopped.
    NoTimeLeft,
}

impl WakeUpTimeLeft<'_> {
    /// The time up to the time limit; zero when it passed.
    fn left(&self) -> Duration {
        let now = tokio::time::Instant::now().into_std();
        self.limit.saturating_duration_since(now)
    }

    /// Whether the wake-up passed its time limit, or was stopped.
    fn is_over(&self) -> bool {
        self.stop.is_cancelled() || self.left().is_zero()
    }

    /// Whether an attempt of the step `req` may begin now.
    ///
    /// Errors: [`DurableBodyError::WakeUpTimeLimit`] when the wake-up is over.
    fn for_a_new_attempt(&self, req: &InlineStepRequest) -> Result<(), DurableBodyError> {
        match self.is_over() {
            false => Ok(()),
            true => Err(DurableBodyError::WakeUpTimeLimit {
                step_seq: req.step_seq,
            }),
        }
    }

    /// Waits for `wait`, or for the time left when that is shorter, before the
    /// next write of a begin or an end. The last write starts at the time limit
    /// at the latest.
    async fn wait_for_next_write(&self, wait: Duration) -> NextWrite {
        let left = self.left();
        if left.is_zero() {
            return NextWrite::NoTimeLeft;
        }
        tokio::select! {
            biased;
            () = self.stop.cancelled() => NextWrite::NoTimeLeft,
            () = tokio::time::sleep(wait.min(left)) => NextWrite::Now,
        }
    }
}

/// The committed outcome of writing a succeeding inline attempt end, before
/// moving [`InlineResult`] into [`InlineStepOutcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InlineSuccessWrite {
    Applied {
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    },
    LostClaim,
    RunAbsent,
}

/// The committed outcome of writing a failing inline attempt end, before
/// moving [`InlineFailure`] and its stored error envelope into
/// [`InlineStepOutcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InlineFailureWrite {
    Ended {
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    },
    Retried {
        ended_at: DateTime<Utc>,
        next_attempt: i16,
        retry_due_at: DateTime<Utc>,
    },
    LostClaim,
    RunAbsent,
}

/// Whether a failing attempt can end the step (and therefore needs its stored
/// error envelope and end-hook limit key locks before the end write).
///
/// A new step whose first attempt schedules a retry wrote its own
/// `max_attempts` in this wake-up, so the end batch is guaranteed to schedule
/// retry attempt 2 without ending the step. An open step from an earlier
/// wake-up keeps its stored `max_attempts`, so a deploy change can still end it.
/// Pure.
const fn failure_may_end_step(begun: &BegunInlineAttempt<'_>, failure: &InlineFailure) -> bool {
    !matches!(
        (begun.step, failure.after),
        (StepAtCall::New, AfterFailure::RetryAfter(_))
    )
}

/// Retries a single inline end write while `time` allows and the database
/// failure is retryable, using the standard end resend backoff.
async fn retry_end_write<T, F, Fut>(
    pool: &CorePool,
    begun: &BegunInlineAttempt<'_>,
    time: &WakeUpTimeLeft<'_>,
    mut write: F,
) -> Result<T, DurableBodyError>
where
    F: FnMut(WorkDeadline) -> Fut,
    Fut: Future<Output = Result<T, DurableBodyError>>,
{
    let mut wait = END_RESEND_FIRST_WAIT;
    loop {
        let deadline = pool.worker_parent_work_deadline();
        let failed = match write(deadline).await {
            Err(DurableBodyError::Broker(error)) if error.is_retryable() => error,
            settled => return settled,
        };
        match time.wait_for_next_write(wait).await {
            NextWrite::Now => tracing::warn!(
                workflow_run_id = %begun.req.workflow_run_id,
                wake_up_generation = begun.req.claim_generation,
                step_seq = begun.req.step_seq,
                attempt = begun.attempt,
                "the end of an inline step attempt was not written, and is written again: {failed}"
            ),
            NextWrite::NoTimeLeft => return Err(DurableBodyError::Broker(failed)),
        }
        wait = wait.saturating_mul(2).min(END_RESEND_LONGEST_WAIT);
    }
}

/// Writes the end `end` of the attempt `begun`, each write in a transaction
/// of its own. A write that a database failure stopped, and that may succeed
/// later, is followed by another one while the wake-up has time, after the
/// waits of every end write ([`END_RESEND_FIRST_WAIT`], doubled up to
/// [`END_RESEND_LONGEST_WAIT`]). Each write is fenced by the claim, and one
/// that finds the end of an earlier write whose reply was lost gives that end.
///
/// Errors: the failure of the last write. The attempt can then be in flight
/// in the record, so the wake-up must not end cleanly.
async fn write_attempt_end(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    end: InlineAttemptEnd,
    time: &WakeUpTimeLeft<'_>,
) -> Result<InlineStepOutcome, DurableBodyError> {
    match end {
        InlineAttemptEnd::Succeeded(result) => {
            let written = retry_end_write(pool, begun, time, |deadline| {
                finish_inline_success(pool, log, begun, &result, deadline)
            })
            .await?;
            Ok(match written {
                InlineSuccessWrite::Applied {
                    ended_at,
                    ended_rank,
                } => begun.succeeded(result, ended_at, ended_rank),
                InlineSuccessWrite::LostClaim => InlineStepOutcome::LostClaim,
                InlineSuccessWrite::RunAbsent => InlineStepOutcome::RunAbsent,
            })
        }
        InlineAttemptEnd::Failed(failure) => {
            let stored_error = failure_may_end_step(begun, &failure).then(|| failure.envelope());
            let written = retry_end_write(pool, begun, time, |deadline| {
                finish_inline_failure_tx(
                    pool,
                    log,
                    begun,
                    &failure,
                    stored_error.as_deref(),
                    deadline,
                )
            })
            .await?;
            Ok(match written {
                InlineFailureWrite::Ended {
                    ended_at,
                    ended_rank,
                } => begun.failed(failure, ended_at, ended_rank),
                InlineFailureWrite::Retried {
                    ended_at,
                    next_attempt,
                    retry_due_at,
                } => begun.retried(&failure, ended_at, next_attempt, retry_due_at),
                InlineFailureWrite::LostClaim => InlineStepOutcome::LostClaim,
                InlineFailureWrite::RunAbsent => InlineStepOutcome::RunAbsent,
            })
        }
        InlineAttemptEnd::Released => {
            retry_end_write(pool, begun, time, |deadline| {
                release_attempt_tx(pool, log, begun, deadline)
            })
            .await
        }
        InlineAttemptEnd::CancelledByRunStop => {
            retry_end_write(pool, begun, time, |deadline| {
                end_attempt_stopped_by_its_run_tx(pool, log, begun, deadline)
            })
            .await
        }
    }
}

/// The name of the lock statement of an inline step in logs and decode errors.
const LOCK_RUN_STATEMENT: &str = "durable_inline_lock_run";

/// The row of a run as the lock statement of an inline step read it, with the
/// time of the database after its locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LockedRun {
    state: i16,
    next_ended_rank: i32,
    wake_up_state: i16,
    wake_up_worker_id: Option<i32>,
    wake_up_generation: Option<i64>,
    /// The span of the wake-up that the run is in; none outside a wake-up.
    wake_up_span_id: Option<i64>,
    /// The clock of the database, read after the row lock and the exclusive lock
    /// of the run were held.
    locked_at: DateTime<Utc>,
}

impl LockedRun {
    /// Whether the wake-up of `req` holds the claim of the run. Pure.
    fn is_claimed_by(&self, req: &InlineStepRequest) -> bool {
        self.wake_up_state == 2
            && self.wake_up_worker_id == Some(req.worker_id)
            && self.wake_up_generation == Some(req.claim_generation)
    }

    /// The span of the wake-up of `req`, which holds the claim of the run
    /// ([`Self::is_claimed_by`]): the wake-up span of a step row that this
    /// wake-up writes. The row is locked, so the span stays until the commit.
    ///
    /// Errors: [`ContractBreach`] when the row has no span. The rules of the
    /// row give a run a wake-up span exactly while it is in a wake-up.
    fn span_of_the_wake_up(&self, req: &InlineStepRequest) -> Result<i64, BrokerError> {
        self.wake_up_span_id.ok_or_else(|| {
            let run = format!(
                "workflow run {}, in the wake-up of claim generation {},",
                req.workflow_run_id, req.claim_generation
            );
            ContractBreach::fact_missing(run, "wake-up span").into()
        })
    }
}

/// What the lock statement of an inline step found ([`lock_run_rows_in`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunLock {
    /// The run has no row. No lock is held.
    RunAbsent,
    /// The transaction holds the row lock and the exclusive lock of the run.
    Held(LockedRun),
}

/// The name of the lock statement of a wake-up that must hold the claim of its
/// run ([`lock_claimed_run_rows_in`]) in logs and decode errors.
const LOCK_CLAIMED_RUN_STATEMENT: &str = "durable_inline_lock_claimed_run";

/// What the lock statement found for a wake-up that must hold the claim of its
/// run ([`lock_claimed_run_rows_in`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimedRunLock {
    /// No row of the run has the claim of the wake-up: the claim is lost, or the
    /// run has no row. No lock is held, and the statement waited for none.
    ClaimNotHeld,
    /// The wake-up holds the claim, and the transaction holds the row lock and
    /// the exclusive lock of the run.
    Held(LockedRun),
}

/// The claim that the lock statement of an inline step asks of the row that it
/// locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimOfLockedRow {
    /// None. The statement locks the row of the run under each claim, and it
    /// waits for the locks of the wake-up that holds the claim.
    Any,
    /// The claim of one wake-up: its worker is the parameter `$4` and its claim
    /// generation is `$5`. A row with another claim is not locked, and the
    /// statement waits for no lock of it. The condition is the one of
    /// [`LockedRun::is_claimed_by`].
    OfTheWakeUp,
}

/// The lock statement of an inline step over `run_leaf`: the row lock of the
/// run, then the exclusive lock of the run, then the clock of the database.
/// Parameters: the run, its class, the namespace of the exclusive lock of a
/// run, and for [`ClaimOfLockedRow::OfTheWakeUp`] the worker and the claim
/// generation of the wake-up. Pure.
fn lock_run_sql(run_leaf: &str, claim: ClaimOfLockedRow) -> String {
    let claim_condition = match claim {
        ClaimOfLockedRow::Any => "",
        ClaimOfLockedRow::OfTheWakeUp => {
            " AND wake_up_state = 2 AND wake_up_worker_id = $4 AND wake_up_generation = $5"
        }
    };
    format!(
        "WITH run AS MATERIALIZED ( \
             SELECT state, next_ended_rank, wake_up_state, wake_up_worker_id, wake_up_generation, \
                    wake_up_span_id \
             FROM perennial.{run_leaf} \
             WHERE id = $1 AND retention_class_id = $2{claim_condition} \
             FOR UPDATE \
         ), locked AS MATERIALIZED ( \
             SELECT run.*, \
                    pg_advisory_xact_lock($3, perennial.perennial_workflow_run_lock_key($1)) AS run_lock \
             FROM run \
         ) \
         SELECT state, next_ended_rank, wake_up_state, wake_up_worker_id, wake_up_generation, \
                wake_up_span_id, \
                perennial.perennial_clock_timestamp() AS locked_at \
         FROM locked"
    )
}

/// The run of the inline step `req`: its id and its retention class. Pure.
const fn run_of(req: &InlineStepRequest) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: req.workflow_run_id,
        retention_class_id: req.retention_class_id,
    }
}

/// Takes the row lock of `run`, whose row is in `run_leaf`, and then the exclusive
/// lock of the run, and reads the clock of the database after both: one statement,
/// which does the three in this order. A run with no row takes no lock.
///
/// Each part reads the rows of the part before it: the row lock comes with the
/// row, the exclusive lock is taken for that row, and the clock is read for the
/// row that has its lock. So the lock order of a run (its row, then its
/// exclusive lock) holds, and the time is one under both locks. The statement
/// reads nothing after it waited for the exclusive lock, so the snapshot of its
/// start decides nothing: the next statement of the transaction has a new one.
///
/// It checks no claim: the caller compares the claim of the row
/// ([`LockedRun::is_claimed_by`]), so a run with no row and a lost claim stay two
/// answers. The statement waits for the locks of the run also when another
/// wake-up holds the claim.
///
/// Errors: a failed statement. A run leaf that does not exist gives `42P01`.
async fn lock_run_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (run, run_leaf): (WorkflowRunLocation, &str),
    deadline: WorkDeadline,
) -> Result<Vec<tokio_postgres::Row>, StatementFailure> {
    query_leaf_in(
        tx,
        log,
        LOCK_RUN_STATEMENT,
        &lock_run_sql(run_leaf, ClaimOfLockedRow::Any),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &LOCK_NS_WORKFLOW_RUN,
        ],
        deadline,
    )
    .await
}

/// Opens a `READ COMMITTED` transaction on `conn` and runs [`lock_run_sql`]
/// as its first statement. On a warm direct connection that holds the prepared
/// lock statement, both go in one round trip ([`PooledConnection::begin_and_query_leaf`]).
async fn begin_and_lock_run<'c>(
    conn: &'c mut PooledConnection,
    log: StatementLog,
    (run, run_leaf): (WorkflowRunLocation, &str),
    deadline: WorkDeadline,
) -> Result<
    (
        Transaction<'c>,
        Result<Vec<tokio_postgres::Row>, StatementFailure>,
    ),
    StatementFailure,
> {
    let sql = lock_run_sql(run_leaf, ClaimOfLockedRow::Any);
    log.log_text(LOCK_RUN_STATEMENT, &sql);
    let (tx, rows) = conn
        .begin_and_query_leaf(
            IsolationLevel::ReadCommitted,
            LOCK_RUN_STATEMENT,
            (
                &sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Int2,
                    ParameterType::Int4,
                ],
                &[
                    &run.workflow_run_id,
                    &run.retention_class_id,
                    &LOCK_NS_WORKFLOW_RUN,
                ],
            ),
            deadline,
        )
        .await?;
    Ok((tx, rows.map(|counted| counted.rows)))
}

/// The answer of the lock statement ([`lock_run_rows_in`]) from its rows. Pure.
///
/// Errors: a row that does not decode.
fn run_lock_of(rows: &[tokio_postgres::Row]) -> Result<RunLock, BrokerError> {
    match rows.first() {
        None => Ok(RunLock::RunAbsent),
        Some(row) => Ok(RunLock::Held(locked_run_of(row, LOCK_RUN_STATEMENT)?)),
    }
}

/// As [`lock_run_rows_in`], only while the wake-up `fence` holds the claim of the
/// run: the statement compares the claim before it locks. A wake-up that lost
/// its claim gets no row. It takes no lock, and it does not wait for the locks
/// of the wake-up that holds the claim now. When the claim changes while the
/// statement waits for the row lock, the server compares the claim again with
/// the row as it is after the wait.
///
/// Errors: a failed statement. A run leaf that does not exist gives `42P01`.
async fn lock_claimed_run_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (run, run_leaf): (WorkflowRunLocation, &str),
    fence: WakeUpFence,
    deadline: WorkDeadline,
) -> Result<Vec<tokio_postgres::Row>, StatementFailure> {
    query_unnamed_in(
        tx,
        log,
        LOCK_CLAIMED_RUN_STATEMENT,
        &lock_run_sql(run_leaf, ClaimOfLockedRow::OfTheWakeUp),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int8,
        ],
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &LOCK_NS_WORKFLOW_RUN,
            &fence.worker_id,
            &fence.claim_generation,
        ],
        deadline,
    )
    .await
}

/// The answer of the lock statement of a claimed run
/// ([`lock_claimed_run_rows_in`]) from its rows. Pure.
///
/// Errors: a row that does not decode.
fn claimed_run_lock_of(rows: &[tokio_postgres::Row]) -> Result<ClaimedRunLock, BrokerError> {
    match rows.first() {
        None => Ok(ClaimedRunLock::ClaimNotHeld),
        Some(row) => Ok(ClaimedRunLock::Held(locked_run_of(
            row,
            LOCK_CLAIMED_RUN_STATEMENT,
        )?)),
    }
}

/// The row of a run from a row of the lock statement `statement`. Pure.
///
/// Errors: a column that does not decode.
fn locked_run_of(
    row: &tokio_postgres::Row,
    statement: &'static str,
) -> Result<LockedRun, BrokerError> {
    Ok(LockedRun {
        state: get_col(row, statement, "state")?,
        next_ended_rank: get_col(row, statement, "next_ended_rank")?,
        wake_up_state: get_col(row, statement, "wake_up_state")?,
        wake_up_worker_id: get_col(row, statement, "wake_up_worker_id")?,
        wake_up_generation: get_col(row, statement, "wake_up_generation")?,
        wake_up_span_id: get_col(row, statement, "wake_up_span_id")?,
        locked_at: get_col(row, statement, "locked_at")?,
    })
}

/// The claim of the wake-up of the inline step `req` on its run. Pure.
const fn fence_of(req: &InlineStepRequest) -> WakeUpFence {
    WakeUpFence {
        worker_id: req.worker_id,
        claim_generation: req.claim_generation,
    }
}

/// The attempt that a wake-up begins, and the leaves of its run that the begin
/// reads and writes.
#[derive(Clone, Copy)]
struct AttemptToBegin<'a> {
    req: &'a InlineStepRequest,
    /// Where the step was when the call came: it decides whether the begin
    /// makes the step or sets the live facts of its row.
    step: StepAtCall,
    run_leaf: &'a str,
    steps_leaf: &'a str,
    task_runs_leaf: &'a str,
    sup_leaf: &'a str,
    task_run_id: Uuid,
    task_name_id: i32,
    options_id: i32,
    max_attempts: i16,
    encoded_input: &'a [u8],
}

/// What a wake-up knows of its earlier tries to begin one attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EarlierTries {
    /// None of them committed.
    NoneCommitted,
    /// One of them can have committed: the attempt can be in the record, and
    /// its body did not run.
    OutcomeUnknown,
}

impl EarlierTries {
    /// What is known after one more try, which failed with `failed`. Pure.
    fn and(self, failed: &BrokerError) -> Self {
        match (self, failed) {
            (Self::OutcomeUnknown, _)
            | (_, BrokerError::Statement(StatementFailure::OutcomeUnknown { .. })) => {
                Self::OutcomeUnknown
            }
            (Self::NoneCommitted, _) => Self::NoneCommitted,
        }
    }
}

/// Begins the attempt `to_begin`, each try in a transaction of its own.
/// `deadline` is the one of the first try.
///
/// A try whose outcome is unknown is followed by another one while the wake-up
/// has time, after the waits of every end write ([`END_RESEND_FIRST_WAIT`],
/// doubled up to [`END_RESEND_LONGEST_WAIT`]). The wake-up holds its claim over
/// all tries, and no body runs before this function answers. So a begin that a
/// try finds in the record is one whose body did not run, and the attempt runs
/// with it. A try that committed nothing for sure, with no unknown outcome
/// before it, is not repeated: nothing is in flight, and the next wake-up begins
/// the attempt.
///
/// Errors: [`DurableBodyError::WakeUpTimeLimit`] when the wake-up is over before
/// the attempt begins: nothing is written, and the next wake-up begins the
/// attempt. Else the failure of the last try. After an unknown outcome the attempt
/// can be in flight in the record, so the wake-up must not end cleanly.
async fn begin_attempt(
    pool: &CorePool,
    log: StatementLog,
    to_begin: &AttemptToBegin<'_>,
    time: &WakeUpTimeLeft<'_>,
    mut deadline: WorkDeadline,
) -> Result<InlineBeginStatus, DurableBodyError> {
    time.for_a_new_attempt(to_begin.req)?;
    let mut earlier = EarlierTries::NoneCommitted;
    let mut wait = END_RESEND_FIRST_WAIT;
    loop {
        let begun = begin_inline_attempt_tx(pool, log, to_begin, earlier, time, deadline).await;
        let failed = match begun {
            Err(DurableBodyError::Broker(error)) if error.is_retryable() => error,
            settled => return settled,
        };
        earlier = earlier.and(&failed);
        if earlier == EarlierTries::NoneCommitted {
            return Err(DurableBodyError::Broker(failed));
        }
        match time.wait_for_next_write(wait).await {
            NextWrite::Now => tracing::warn!(
                workflow_run_id = %to_begin.req.workflow_run_id,
                wake_up_generation = to_begin.req.claim_generation,
                step_seq = to_begin.req.step_seq,
                "the begin of an inline step attempt has an unknown outcome, and is sent again: \
                 {failed}"
            ),
            NextWrite::NoTimeLeft => return Err(DurableBodyError::Broker(failed)),
        }
        wait = wait.saturating_mul(2).min(END_RESEND_LONGEST_WAIT);
        deadline = pool.worker_parent_work_deadline();
    }
}

enum InlineBeginStatus {
    Begun {
        attempt: i16,
        began_at: DateTime<Utc>,
    },
    /// The retry of the step is not due yet: no attempt begins and nothing is
    /// written.
    NotDue {
        retry_due_at: DateTime<Utc>,
    },
    LostClaim,
    RunAbsent,
}

/// One try of [`begin_attempt`], after the tries `earlier` of the same wake-up.
///
/// A begin that one of them committed is answered, and nothing more is written.
/// It comes before the state of the run: the attempt is in flight in the record,
/// so it runs, as one does whose begin answered before the run was paused, entered
/// its ending or accepted a stop. A new begin is not committed when the time `time`
/// of the wake-up is over by then.
///
/// Errors: [`DurableBodyError::Suspend`] when the run accepted a stop. It comes
/// after a lost claim and before [`DurableBodyError::RunNotActive`]. Nothing is
/// written for either.
async fn begin_inline_attempt_tx(
    pool: &CorePool,
    log: StatementLog,
    to_begin: &AttemptToBegin<'_>,
    earlier: EarlierTries,
    time: &WakeUpTimeLeft<'_>,
    deadline: WorkDeadline,
) -> Result<InlineBeginStatus, DurableBodyError> {
    let AttemptToBegin {
        req,
        step,
        run_leaf,
        ..
    } = *to_begin;
    let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline).await?;
    let (mut tx, lock_result) =
        begin_and_lock_run(&mut conn, log, (run_of(req), run_leaf), deadline)
            .await
            .map_err(BrokerError::from)?;

    let res = async {
        let lock_rows = match lock_result {
            Ok(rows) => rows,
            Err(err) if is_undefined_table(&err) => return Ok(InlineBeginStatus::RunAbsent),
            Err(err) => return Err(DurableBodyError::Broker(BrokerError::from(err))),
        };
        let locked = match run_lock_of(&lock_rows)? {
            RunLock::Held(run) => run,
            RunLock::RunAbsent => return Ok(InlineBeginStatus::RunAbsent),
        };
        if !locked.is_claimed_by(req) {
            return Ok(InlineBeginStatus::LostClaim);
        }
        let committed = match earlier {
            EarlierTries::NoneCommitted => None,
            EarlierTries::OutcomeUnknown => {
                read_committed_begin_in(&mut tx, log, to_begin, deadline).await?
            }
        };
        if let Some(begun) = committed {
            return Ok(begun);
        }
        let not_active =
            match held_run_state(req.workflow_run_id, req.claim_generation, locked.state)? {
                HeldRunState::Active => None,
                HeldRunState::Paused => Some(HeldRunNotActive::Paused),
                HeldRunState::Ending => Some(HeldRunNotActive::Ending),
            };
        if let Some(state) = not_active {
            // On the heap: it runs only for a begin that is refused.
            let refusal = refusal_of_a_run_not_active_in(&mut tx, log, to_begin, state, deadline);
            return Err(Box::pin(refusal).await);
        }

        let db_now = locked.locked_at;
        let began_at = db_now.max(req.wake_up_claimed_at);

        // A new step has no attempt before this one and no row. A step that an
        // earlier wake-up left open has its row, and its attempts before this
        // one are read.
        let before = match step {
            StepAtCall::New => AttemptsBefore::NONE,
            StepAtCall::OpenBefore => {
                match read_attempts_before_in(&mut tx, log, to_begin, deadline).await? {
                    OpenStepRead::Attempts(before) => before,
                    OpenStepRead::StopAccepted => return Err(suspend_for_the_stop(req)),
                }
            }
        };
        let attempt = before.next_attempt();
        if let Some(retry_due_at) = before.retry_due_at.filter(|due| *due > db_now) {
            return Ok(InlineBeginStatus::NotDue { retry_due_at });
        }
        let times = AttemptTimes {
            claimed_at: step_attempt_claimed_at(attempt, req.wake_up_claimed_at, began_at),
            began_at,
        };
        match step {
            StepAtCall::New => {
                let wake_up_span_id = locked.span_of_the_wake_up(req)?;
                let look =
                    begin_new_step_in(&mut tx, log, to_begin, times, wake_up_span_id, deadline)
                        .await?;
                match look {
                    StopLook::NoStop => {}
                    StopLook::StopAccepted => return Err(suspend_for_the_stop(req)),
                }
            }
            StepAtCall::OpenBefore => {
                set_live_facts_of_open_step_in(&mut tx, log, to_begin, times, deadline).await?;
            }
        }

        time.for_a_new_attempt(req)?;
        Ok(InlineBeginStatus::Begun { attempt, began_at })
    }
    .await;

    match res {
        // A begin that finds no run wrote nothing and holds no lock. When the
        // leaf of the run is gone, the lock statement failed, and PostgreSQL
        // refuses the commit of its transaction: the transaction rolls back.
        Ok(InlineBeginStatus::RunAbsent) => {
            let _ = roll_back(tx, deadline).await;
            Ok(InlineBeginStatus::RunAbsent)
        }
        Ok(status) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(status)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

/// The attempts of a step before the one that begins: the attempts that a retry
/// superseded, and the due time of the retry that the last of them left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AttemptsBefore {
    superseded: i16,
    /// `None` when no attempt before left a retry.
    retry_due_at: Option<DateTime<Utc>>,
}

impl AttemptsBefore {
    /// No attempt before: the first attempt of the step begins.
    const NONE: Self = Self {
        superseded: 0,
        retry_due_at: None,
    };

    /// The number of the attempt that begins: one above the superseded ones,
    /// inside the range of the attempt number of a task run. Pure.
    fn next_attempt(self) -> i16 {
        self.superseded.saturating_add(1).clamp(1, 32_767)
    }
}

/// The times of an attempt that begins: of the claim that it runs under, and of
/// its begin.
#[derive(Debug, Clone, Copy)]
struct AttemptTimes {
    claimed_at: DateTime<Utc>,
    began_at: DateTime<Utc>,
}

/// What the read of an open step found ([`read_attempts_before_in`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenStepRead {
    /// The run accepted a stop: no attempt begins, also when a retry is due.
    StopAccepted,
    /// The run accepted no stop. The step has these attempts.
    Attempts(AttemptsBefore),
}

/// Reads the attempts before the one that begins, of a step that an earlier
/// wake-up left open: the superseded attempts of its task run. A step that the
/// call makes has none ([`AttemptsBefore::NONE`]), and its begin does not read.
/// The same statement looks whether the run accepted a stop: it starts after the
/// lock statement, so it sees a stop that committed while that one waited.
///
/// Errors: [`DurableBodyError::RunAbsent`] when the leaf of the superseded
/// attempts is gone: the period of the task run was dropped. The failed
/// statement aborted the transaction, so the begin cannot go on, and its caller
/// rolls back. Else a failed statement, or a row that does not decode.
async fn read_attempts_before_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    to_begin: &AttemptToBegin<'_>,
    deadline: WorkDeadline,
) -> Result<OpenStepRead, DurableBodyError> {
    const STATEMENT: &str = "durable_inline_attempts_before";
    let sup_leaf = to_begin.sup_leaf;
    let sql = format!(
        "SELECT count(*)::smallint AS cnt, max(retry_due_at) AS retry_due_at, \
                {} AS stop_accepted \
         FROM perennial.{sup_leaf} \
         WHERE task_run_id = $3 AND retention_class_id = $2",
        stop_accepted_expression(to_begin.run_leaf),
    );
    let rows = match query_leaf_in(
        tx,
        log,
        STATEMENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Uuid,
        ],
        &[
            &to_begin.req.workflow_run_id,
            &to_begin.req.retention_class_id,
            &to_begin.task_run_id,
        ],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => return Err(DurableBodyError::RunAbsent),
        Err(err) => return Err(DurableBodyError::Broker(BrokerError::from(err))),
    };
    let row = the_row_of(&rows, STATEMENT)?;
    match StopLook::of_row(row, STATEMENT)? {
        StopLook::StopAccepted => Ok(OpenStepRead::StopAccepted),
        StopLook::NoStop => Ok(OpenStepRead::Attempts(AttemptsBefore {
            superseded: get_col(row, STATEMENT, "cnt")?,
            retry_due_at: get_col(row, STATEMENT, "retry_due_at")?,
        })),
    }
}

/// The end of the call of the step of `req`, whose run accepted a stop: the
/// suspend of the body. The next wake-up, due at once, applies the stop. Pure.
fn suspend_for_the_stop(req: &InlineStepRequest) -> DurableBodyError {
    DurableBodyError::Suspend(stop_pending_signal(
        req.step_seq,
        Some(req.claim_generation),
    ))
}

/// The refusal of a begin on the locked run of `to_begin`, which is `state` and so
/// not active. A stop that the run accepted comes before it. The statements that
/// begin an attempt do not run on such a run, so the look is one of its own.
async fn refusal_of_a_run_not_active_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    to_begin: &AttemptToBegin<'_>,
    state: HeldRunNotActive,
    deadline: WorkDeadline,
) -> DurableBodyError {
    let run = (run_of(to_begin.req), to_begin.run_leaf);
    match look_for_an_accepted_stop_in(tx, log, run, deadline).await {
        Ok(StopLook::StopAccepted) => suspend_for_the_stop(to_begin.req),
        Ok(StopLook::NoStop) => DurableBodyError::RunNotActive { state },
        Err(failed) => DurableBodyError::Broker(failed),
    }
}

/// Writes the begin of a new step in one statement ([`begin_new_step_sql`]): its
/// task run with its feed event, as sent at the begin of the attempt; its step
/// row as started, with the live facts of its first attempt, the end hooks of
/// the call and `wake_up_span_id`, the span of the wake-up that opens it. A run
/// that accepted a stop ([`StopLook::StopAccepted`]) gets none of them.
///
/// Errors: a failed statement, which writes nothing. A row of the step that is
/// there already is refused by the primary key (`23505`): the wake-up read no
/// row of the step under its claim, so only a second writer under the same
/// claim makes one.
async fn begin_new_step_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    to_begin: &AttemptToBegin<'_>,
    times: AttemptTimes,
    wake_up_span_id: i64,
    deadline: WorkDeadline,
) -> Result<StopLook, BrokerError> {
    let req = to_begin.req;
    let meta_bytes = DurableStepMetadata::for_target(&req.task_name).encode();
    let rows = query_leaf_in(
        tx,
        log,
        BEGIN_NEW_STEP_STATEMENT,
        &begin_new_step_sql(
            to_begin.task_runs_leaf,
            to_begin.steps_leaf,
            to_begin.run_leaf,
        ),
        &BEGIN_NEW_STEP_TYPES,
        &[
            &req.workflow_run_id,
            &req.retention_class_id,
            &times.began_at,
            &to_begin.task_name_id,
            &to_begin.options_id,
            &req.step_seq,
            &to_begin.max_attempts,
            &to_begin.task_run_id,
            &to_begin.encoded_input,
            &req.trace_id,
            &req.trace_carrier,
            &req.input_digest,
            &times.claimed_at,
            &req.claim_generation,
            &req.segment,
            &meta_bytes,
            &req.end_hooks.stored_ids(),
            &wake_up_span_id,
        ],
        deadline,
    )
    .await?;
    StopLook::of_row(
        the_row_of(&rows, BEGIN_NEW_STEP_STATEMENT)?,
        BEGIN_NEW_STEP_STATEMENT,
    )
}

/// The one row of `rows`, the answer of the statement `statement`. Pure.
///
/// Errors: [`RowDecodeError::NoRow`]: the text of the statement gives a row always.
fn the_row_of<'a>(
    rows: &'a [tokio_postgres::Row],
    statement: &'static str,
) -> Result<&'a tokio_postgres::Row, RowDecodeError> {
    rows.first().ok_or(RowDecodeError::NoRow { statement })
}

/// Sets the live facts of the attempt that begins on the row of a step that an
/// earlier wake-up left open, and takes the step out of the stored count of open
/// steps: from here on its live attempt counts it. A step that has live facts
/// already is out of that count.
///
/// Errors: a failed statement; [`ContractBreach`] when the update changes no
/// row. The wake-up read the step as started under its claim, and only the
/// wake-up that holds the claim writes the step: a step that is not started now
/// has a second writer. The caller rolls its transaction back, so no attempt
/// begins with no live facts in the record.
async fn set_live_facts_of_open_step_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    to_begin: &AttemptToBegin<'_>,
    times: AttemptTimes,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let req = to_begin.req;
    let AttemptToBegin {
        steps_leaf,
        run_leaf,
        ..
    } = *to_begin;
    let upd_live_sql = format!(
        "WITH before AS MATERIALIZED ( \
             SELECT inline_attempt_claim_generation IS NULL AS counted \
             FROM perennial.{steps_leaf} \
             WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
         ), live AS ( \
             UPDATE perennial.{steps_leaf} \
             SET inline_attempt_claimed_at = $4, \
                 inline_attempt_began_at = $5, \
                 inline_attempt_claim_generation = $6 \
             WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
               AND state = 3 \
             RETURNING step_seq \
         ), counted_run AS ( \
             UPDATE perennial.{run_leaf} r \
             SET open_steps = r.open_steps - 1, \
                 next_ended_rank = greatest(r.next_ended_rank, $7) \
             FROM before, live \
             WHERE before.counted AND r.id = $1 AND r.retention_class_id = $3 \
         ) \
         SELECT step_seq FROM live"
    );
    let started_rows = query_leaf_in(
        tx,
        log,
        "durable_inline_set_retry_live_facts",
        &upd_live_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Timestamptz,
            ParameterType::Int8,
            ParameterType::Int4,
        ],
        &[
            &req.workflow_run_id,
            &req.step_seq,
            &req.retention_class_id,
            &times.claimed_at,
            &times.began_at,
            &req.claim_generation,
            &req.next_ended_rank,
        ],
        deadline,
    )
    .await?;
    match started_rows.len() {
        1 => Ok(()),
        rows => Err(ContractBreach::impossible(
            format!(
                "step {} of workflow run {}",
                req.step_seq, req.workflow_run_id
            ),
            format!(
                "was started when its wake-up read it, and the begin of its next attempt \
                 found {rows} started rows of it"
            ),
        )
        .into()),
    }
}

/// The begin of the attempt `to_begin` that this wake-up committed; `None` when it
/// committed none. The caller holds the row and lock X of the run, and checked the
/// claim. Reads only.
async fn read_committed_begin_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    to_begin: &AttemptToBegin<'_>,
    deadline: WorkDeadline,
) -> Result<Option<InlineBeginStatus>, BrokerError> {
    const STATEMENT: &str = "durable_inline_read_committed_begin";
    let AttemptToBegin {
        req,
        steps_leaf,
        sup_leaf,
        task_run_id,
        ..
    } = *to_begin;
    let sql = format!(
        "SELECT s.inline_attempt_began_at AS began_at, \
                (SELECT count(*) + 1 FROM perennial.{sup_leaf} a \
                 WHERE a.task_run_id = $5 AND a.retention_class_id = $3)::smallint AS attempt \
         FROM perennial.{steps_leaf} s \
         WHERE s.workflow_run_id = $1 AND s.step_seq = $2 AND s.retention_class_id = $3 \
           AND s.state = 3 AND s.inline_attempt_claim_generation = $4"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        STATEMENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int8,
            ParameterType::Uuid,
        ],
        &[
            &req.workflow_run_id,
            &req.step_seq,
            &req.retention_class_id,
            &req.claim_generation,
            &task_run_id,
        ],
        deadline,
    )
    .await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    Ok(Some(InlineBeginStatus::Begun {
        attempt: get_col(row, STATEMENT, "attempt")?,
        began_at: get_col(row, STATEMENT, "began_at")?,
    }))
}

/// How [`finish_inline_success_tx`] begins its end write inside the locked
/// transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InlineSuccessTxStart {
    /// Try the static leaf end statement first; fall back to
    /// `perennial_end_task_run_batch` only if no end row was inserted.
    TryLeafEnd,
    /// The autocommit leaf end already ran at `READ COMMITTED` and inserted no
    /// row (already applied, superseded, or claim changed): classify directly
    /// through `perennial_end_task_run_batch`.
    ClassifyExisting,
}

/// Whether the succeeding inline step `begun` may end in one autocommit
/// statement on `pool`.
///
/// The autocommit path skips `BEGIN`, a separate lock statement, and `COMMIT`.
/// It runs only when the step is new with no end hooks (no hook rows to read
/// or start), no telemetry span sink is installed, no feed tap is attached to
/// the pool, and no running call claim needs checking at commit.
fn can_end_success_in_autocommit(pool: &CorePool, begun: &BegunInlineAttempt<'_>) -> bool {
    begun.step == StepAtCall::New
        && begun.req.end_hooks == DeclaredEndHooks::NoHooks
        && !perennial_core_telemetry::telemetry::hierarchy::has_sink()
        && pool.autocommit_write_allowed()
}

/// What the autocommit folded end statement ([`end_inline_success_autocommit`])
/// decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutocommitSuccessEnd {
    Applied {
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    },
    RunAbsent,
    Fallback(InlineSuccessTxStart),
}

/// Writes the end of the succeeding attempt `begun`: in one autocommit leaf
/// statement when [`can_end_success_in_autocommit`] permits it, otherwise in a
/// transaction ([`finish_inline_success_tx`]).
async fn finish_inline_success(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    result: &InlineResult,
    deadline: WorkDeadline,
) -> Result<InlineSuccessWrite, DurableBodyError> {
    if !can_end_success_in_autocommit(pool, begun) {
        return finish_inline_success_tx(
            pool,
            log,
            begun,
            result,
            InlineSuccessTxStart::TryLeafEnd,
            deadline,
        )
        .await;
    }
    match end_inline_success_autocommit(pool, log, begun, result, deadline).await? {
        AutocommitSuccessEnd::Applied {
            ended_at,
            ended_rank,
        } => Ok(InlineSuccessWrite::Applied {
            ended_at,
            ended_rank,
        }),
        AutocommitSuccessEnd::RunAbsent => Ok(InlineSuccessWrite::RunAbsent),
        AutocommitSuccessEnd::Fallback(start) => {
            finish_inline_success_tx(pool, log, begun, result, start, deadline).await
        }
    }
}

/// Runs [`folded_end_success_sql`] in autocommit on one checked-out connection
/// and rings `commit_bell` on `Ok` and on `OutcomeUnknown`, as
/// [`Transaction::commit`] does.
pub async fn end_inline_success_autocommit(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    result: &InlineResult,
    deadline: WorkDeadline,
) -> Result<AutocommitSuccessEnd, DurableBodyError> {
    let mut conn = checkout_batch(pool, &END_SUCCESS_CHECKOUT, deadline).await?;
    let req = begun.req;
    let claimed_at = begun.claimed_at();
    let sql = folded_end_success_sql(begun);
    let written = query_leaf_on(
        &mut conn,
        log,
        END_SUCCESS_STATEMENT,
        &sql,
        &FOLDED_END_SUCCESS_TYPES,
        &[
            &req.workflow_run_id,
            &req.retention_class_id,
            &req.worker_id,
            &req.claim_generation,
            &LOCK_NS_WORKFLOW_RUN,
            &begun.task_run_id,
            &claimed_at,
            &begun.began_at,
            &begun.task_name_id,
            &begun.attempt,
            &req.step_seq,
            &result.stored,
            &req.next_ended_rank,
        ],
        deadline,
    )
    .await;
    conn.ring_commit_bell_after(&written);
    let rows = match written {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => return Ok(AutocommitSuccessEnd::RunAbsent),
        Err(err) => return Err(DurableBodyError::Broker(BrokerError::from(err))),
    };
    match decode_folded_end_outcome(&rows)? {
        FoldedEndOutcome::Applied {
            ended_at,
            ended_rank,
        } => Ok(AutocommitSuccessEnd::Applied {
            ended_at,
            ended_rank,
        }),
        FoldedEndOutcome::NeedsReadCommittedTransaction => Ok(AutocommitSuccessEnd::Fallback(
            InlineSuccessTxStart::TryLeafEnd,
        )),
        FoldedEndOutcome::NotApplied => Ok(AutocommitSuccessEnd::Fallback(
            InlineSuccessTxStart::ClassifyExisting,
        )),
    }
}

/// Writes the end of the attempt `begun` with its result, the succeeded step,
/// its outcome, the counters of the run and the step's hook runs in one
/// transaction. An end that an earlier write committed is answered, and
/// nothing more is written.
async fn finish_inline_success_tx(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    result: &InlineResult,
    start: InlineSuccessTxStart,
    deadline: WorkDeadline,
) -> Result<InlineSuccessWrite, DurableBodyError> {
    let BegunInlineAttempt { req, run_leaf, .. } = *begun;
    let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let res = async {
        let lock_rows =
            match lock_run_rows_in(&mut tx, log, (run_of(req), run_leaf), deadline).await {
                Ok(rows) => rows,
                Err(err) if is_undefined_table(&err) => return Ok(InlineSuccessWrite::RunAbsent),
                Err(err) => return Err(DurableBodyError::Broker(BrokerError::from(err))),
            };
        let locked = match run_lock_of(&lock_rows)? {
            RunLock::Held(run) => run,
            RunLock::RunAbsent => return Ok(InlineSuccessWrite::RunAbsent),
        };
        if !locked.is_claimed_by(req) {
            return Ok(InlineSuccessWrite::LostClaim);
        }
        let next_rank = locked.next_ended_rank.max(req.next_ended_rank);
        let hooks = lock_inline_step_hooks_in(&mut tx, log, begun, deadline).await?;

        tx.watch_spans(req.workflow_run_id, req.retention_class_id);
        let end_res =
            end_success_in(&mut tx, log, (begun, result), (next_rank, start), deadline).await?;

        let ended_at = match end_res {
            EndTaskRunItemOutcome::Applied { ended_at, .. } => ended_at,
            // An earlier write of this end committed, and its reply was lost.
            EndTaskRunItemOutcome::AlreadyApplied { ended_at, .. } => {
                let ended_rank = recorded_rank_in(&mut tx, log, begun, deadline).await?;
                return Ok(InlineSuccessWrite::Applied {
                    ended_at,
                    ended_rank,
                });
            }
            // The wake-up no longer holds this step's attempt (the same rule as a task end).
            EndTaskRunItemOutcome::LostClaim { .. }
            | EndTaskRunItemOutcome::SourceStateConflict { .. }
            | EndTaskRunItemOutcome::TaskAbsent => return Ok(InlineSuccessWrite::LostClaim),
            EndTaskRunItemOutcome::LeafGone { .. } => return Ok(InlineSuccessWrite::RunAbsent),
            EndTaskRunItemOutcome::LeafNotMade { .. } => {
                return Err(defer_end_leaf(req.step_seq, begun.task_run_id));
            }
        };

        let ended = (req.step_seq, ended_at);
        start_inline_step_hooks_in(&mut tx, log, hooks.as_ref(), ended, deadline).await?;

        Ok(InlineSuccessWrite::Applied {
            ended_at,
            ended_rank: next_rank,
        })
    }
    .await;

    match res {
        Ok(InlineSuccessWrite::RunAbsent) => {
            let _ = roll_back(tx, deadline).await;
            Ok(InlineSuccessWrite::RunAbsent)
        }
        Ok(out) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(out)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

/// Gives the attempt `begun` back in one transaction: its step has no attempt in
/// flight then, and nothing counts the attempt. The stored count of open steps has
/// the step again. A release that an earlier write committed is answered the same,
/// and counts nothing more.
async fn release_attempt_tx(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    deadline: WorkDeadline,
) -> Result<InlineStepOutcome, DurableBodyError> {
    let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    match release_attempt_in(&mut tx, log, begun, deadline).await {
        Ok(released) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(released)
        }
        Err(error) => {
            let _ = roll_back(tx, deadline).await;
            Err(error.into())
        }
    }
}

/// The writes of [`release_attempt_tx`], under the row lock and the exclusive
/// lock of the run. A wake-up that lost its claim writes nothing, and it waits
/// for no lock of the run.
async fn release_attempt_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    deadline: WorkDeadline,
) -> Result<InlineStepOutcome, BrokerError> {
    let req = begun.req;
    let run = (run_of(req), begun.run_leaf);
    let lock_rows = lock_claimed_run_rows_in(tx, log, run, fence_of(req), deadline).await?;
    match claimed_run_lock_of(&lock_rows)? {
        ClaimedRunLock::Held(_) => {}
        ClaimedRunLock::ClaimNotHeld => return Ok(InlineStepOutcome::LostClaim),
    }
    let release_sql = format!(
        "WITH released AS ( \
             UPDATE perennial.{steps_leaf} \
             SET inline_attempt_claimed_at = NULL, \
                 inline_attempt_began_at = NULL, \
                 inline_attempt_claim_generation = NULL \
             WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
               AND state = 3 AND inline_attempt_claim_generation = $4 \
             RETURNING step_seq \
         ) \
         UPDATE perennial.{run_leaf} r \
         SET open_steps = r.open_steps + 1, \
             next_ended_rank = greatest(r.next_ended_rank, $5) \
         FROM released WHERE r.id = $1 AND r.retention_class_id = $3",
        steps_leaf = begun.steps_leaf,
        run_leaf = begun.run_leaf,
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_inline_release_attempt",
        &release_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int8,
            ParameterType::Int4,
        ],
        &[
            &req.workflow_run_id,
            &req.step_seq,
            &req.retention_class_id,
            &req.claim_generation,
            &req.next_ended_rank,
        ],
        deadline,
    )
    .await?;
    Ok(InlineStepOutcome::ReleasedAtWorkerStop {
        step_seq: req.step_seq,
    })
}

/// What follows a failed attempt of the declared or unhandled failure
/// `error_code` of a body: a retry only when the body marked the failure
/// retryable and the policy of the step names the code. Pure but for the
/// jitter of the delay.
fn after_declared_failure(
    retry: &StepRetry,
    attempt: i16,
    error_code: &str,
    retryable: bool,
) -> AfterFailure {
    match retryable {
        true => retry.after_failure(attempt, error_code),
        false => AfterFailure::EndStep,
    }
}

impl BegunInlineAttempt<'_> {
    /// The end of the task run of an attempt that succeeded. The result is in
    /// the outcome of the step, so the task run names none. Pure.
    fn completed_end(&self) -> DirectStepTaskEnd {
        let req = self.req;
        DirectStepTaskEnd {
            task_run_id: self.task_run_id,
            workflow_run_id: req.workflow_run_id,
            retention_class_id: req.retention_class_id,
            invocation: 2,
            task_name_id: self.task_name_id,
            worker_id: req.worker_id,
            claim_generation: req.claim_generation,
            claimed_at: self.claimed_at(),
            began_at: self.began_at,
            attempt: self.attempt,
            ended_by: AttemptEndedBy::Worker,
            outcome: RunEndKind::Completed,
            ended_how: SeatEndCode::BodyEnded,
            exit_facts: None,
            error_code: None,
            error_message: None,
            error_data: None,
            retry: None,
            time: EndBatchTime::ReadByTheEnd,
        }
    }

    /// The end of the task run of an attempt that failed with `failure`, or its
    /// superseded attempt when a retry follows. Pure.
    fn failed_end(&self, failure: &InlineFailure) -> DirectStepTaskEnd {
        let req = self.req;
        let retry = match failure.after {
            AfterFailure::RetryAfter(delay) => Some(EndTaskRunRetry {
                delay,
                retry_route_id: None,
                next_suspect_count: None,
            }),
            AfterFailure::EndStep => None,
        };
        DirectStepTaskEnd {
            task_run_id: self.task_run_id,
            workflow_run_id: req.workflow_run_id,
            retention_class_id: req.retention_class_id,
            invocation: 2,
            task_name_id: self.task_name_id,
            worker_id: req.worker_id,
            claim_generation: req.claim_generation,
            claimed_at: self.claimed_at(),
            began_at: self.began_at,
            attempt: self.attempt,
            ended_by: AttemptEndedBy::Worker,
            outcome: RunEndKind::Failed,
            ended_how: failure.cause.seat_end(),
            exit_facts: None,
            error_code: Some(failure.error_code.as_str().to_owned()),
            error_message: failure.error_message.clone(),
            error_data: failure.error_data.as_ref().map(|data| data.stored.clone()),
            retry,
            time: EndBatchTime::ReadByTheEnd,
        }
    }

    /// The claim time of the attempt ([`step_attempt_claimed_at`]). Pure.
    fn claimed_at(&self) -> DateTime<Utc> {
        step_attempt_claimed_at(self.attempt, self.req.wake_up_claimed_at, self.began_at)
    }

    /// The step that ended with `result`, taking ownership of both buffers
    /// without copying. Pure.
    fn succeeded(
        &self,
        result: InlineResult,
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    ) -> InlineStepOutcome {
        InlineStepOutcome::Succeeded {
            step_seq: self.req.step_seq,
            task_run_id: self.task_run_id,
            plain_output: result.plain,
            stored_envelope: result.stored,
            ended_at,
            ended_rank,
        }
    }

    /// The step that ended with `failure`, taking ownership of the values. Copies the
    /// error code and the message, which the outcome holds twice. Pure.
    fn failed(
        &self,
        failure: InlineFailure,
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    ) -> InlineStepOutcome {
        let step_seq = self.req.step_seq;
        let task_run_id = self.task_run_id;
        let (plain_data, stored_data) = match failure.error_data {
            Some(data) => (Some(data.plain), Some(data.stored)),
            None => (None, None),
        };
        let message = failure.error_message.as_deref();
        let stored_error =
            HeldStepError::as_stored(failure.error_code.as_str(), message, stored_data);
        match failure.cause {
            InlineFailureCause::WakeUpStopped => InlineStepOutcome::StoppedByWakeUpTimeLimit {
                step_seq,
                task_run_id,
                ended_at,
                ended_rank: Some(ended_rank),
                stored_error: Some(stored_error),
                retry_scheduled: false,
            },
            InlineFailureCause::BodyEnded | InlineFailureCause::AttemptTimeout => {
                InlineStepOutcome::Failed {
                    step_seq,
                    task_run_id,
                    error_code: failure.error_code.to_string(),
                    error_message: failure.error_message,
                    error_data: plain_data,
                    stored_error,
                    seat_end: failure.cause.seat_end(),
                    ended_at,
                    ended_rank,
                }
            }
        }
    }

    /// The attempt that ended at `ended_at` with `failure`, and whose retry
    /// `next_attempt` is due at `retry_due_at`. Pure.
    fn retried(
        &self,
        failure: &InlineFailure,
        ended_at: DateTime<Utc>,
        next_attempt: i16,
        retry_due_at: DateTime<Utc>,
    ) -> InlineStepOutcome {
        let step_seq = self.req.step_seq;
        let task_run_id = self.task_run_id;
        match failure.cause {
            InlineFailureCause::WakeUpStopped => InlineStepOutcome::StoppedByWakeUpTimeLimit {
                step_seq,
                task_run_id,
                ended_at,
                ended_rank: None,
                stored_error: None,
                retry_scheduled: true,
            },
            InlineFailureCause::BodyEnded | InlineFailureCause::AttemptTimeout => {
                InlineStepOutcome::RetryScheduled {
                    step_seq,
                    task_run_id,
                    next_attempt,
                    retry_due_at,
                }
            }
        }
    }
}

impl InlineFailure {
    /// The stored error of the step that this failure ends. Pure.
    fn envelope(&self) -> Vec<u8> {
        encode_step_error_envelope(
            self.error_code.as_str(),
            self.error_message.as_deref(),
            self.error_data.as_ref().map(|data| data.stored.as_slice()),
        )
    }
}

/// The name of the one write statement of the end of an attempt that succeeded
/// ([`end_inline_success_autocommit`], [`end_success_in`]) in logs and errors.
const END_SUCCESS_STATEMENT: &str = "durable_inline_end_success";

/// The parameter types of [`folded_end_success_sql`].
const FOLDED_END_SUCCESS_TYPES: [ParameterType; 13] = [
    ParameterType::Uuid,        // $1 workflow_run_id
    ParameterType::Int2,        // $2 retention_class_id
    ParameterType::Int4,        // $3 worker_id
    ParameterType::Int8,        // $4 claim_generation
    ParameterType::Int4,        // $5 LOCK_NS_WORKFLOW_RUN
    ParameterType::Uuid,        // $6 task_run_id
    ParameterType::Timestamptz, // $7 claimed_at
    ParameterType::Timestamptz, // $8 began_at
    ParameterType::Int4,        // $9 task_name_id
    ParameterType::Int2,        // $10 attempt
    ParameterType::Int4,        // $11 step_seq
    ParameterType::Bytea,       // $12 stored result envelope
    ParameterType::Int4,        // $13 the rank of the next ended step, as the wake-up knows it
];

/// Decoded answer of [`folded_end_success_sql`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FoldedEndOutcome {
    Applied {
        ended_at: DateTime<Utc>,
        ended_rank: i32,
    },
    /// The session isolation level was above `READ COMMITTED`, so the statement
    /// locked nothing and wrote nothing.
    NeedsReadCommittedTransaction,
    /// The statement ran at `READ COMMITTED` and inserted no end row (claim
    /// lost, already applied, or superseded attempt present).
    NotApplied,
}

/// The static leaf-prepared statement that ends a succeeding inline step
/// attempt atomically: checks `READ COMMITTED`, locks the workflow run row
/// under the wake-up claim fence, acquires `X(R)`, reads the clock after both
/// locks, inserts into `ends_leaf` with `ON CONFLICT DO NOTHING` (guarded by
/// `NOT EXISTS` on `sup_leaf`), pairs it with `perennial_feed_pending`, writes
/// `outcomes_leaf`, updates `steps_leaf`, and owes the `task_done` notice. The
/// run row is locked and not updated: the step row has the rank. Pure.
///
/// No durable change-waiter notice is written because no API admits a durable
/// change waiter on an inline step run (`invocation = 2`).
fn folded_end_success_sql(begun: &BegunInlineAttempt<'_>) -> String {
    let BegunInlineAttempt {
        run_leaf,
        steps_leaf,
        outcomes_leaf,
        ends_leaf,
        sup_leaf,
        ..
    } = *begun;
    let read_committed = runs_at_read_committed!();
    format!(
        "WITH iso AS MATERIALIZED (SELECT ({read_committed}) AS ok), \
         run AS MATERIALIZED ( \
             SELECT greatest(r.next_ended_rank, $13::integer) AS next_ended_rank \
             FROM iso JOIN perennial.{run_leaf} r \
               ON iso.ok AND r.id = $1::uuid AND r.retention_class_id = $2::smallint \
              AND r.wake_up_state = 2 AND r.wake_up_worker_id = $3::integer \
              AND r.wake_up_generation = $4::bigint \
             FOR UPDATE OF r \
         ), locked AS MATERIALIZED ( \
             SELECT run.next_ended_rank, \
                    pg_advisory_xact_lock($5::integer, perennial.perennial_workflow_run_lock_key($1::uuid)) AS run_lock \
             FROM run \
         ), clocked AS MATERIALIZED ( \
             SELECT locked.next_ended_rank, \
                    greatest(perennial.perennial_clock_timestamp(), greatest($8::timestamptz, $7::timestamptz)) AS ended_at, \
                    greatest($8::timestamptz, $7::timestamptz) AS began_at, \
                    pg_current_xact_id()::text::bigint AS xact_id \
             FROM locked \
         ), ended AS MATERIALIZED ( \
             INSERT INTO perennial.{ends_leaf} ( \
                 task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, \
                 worker_id, error_code_id, exit_value, task_name_id, final_attempt, claims, \
                 ended_how, exit_kind, outcome, ended_by, retention_class_id, origin, \
                 error_message, result, error_data \
             ) SELECT $6::uuid, clocked.xact_id, clocked.ended_at, $7::timestamptz, \
                      clocked.began_at, $4::bigint, $3::integer, NULL, NULL, $9::integer, \
                      $10::smallint, 1::smallint, 19::smallint, NULL, 1::smallint, 1::smallint, \
                      $2::smallint, 4::smallint, NULL, NULL, NULL \
             FROM clocked \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM perennial.{sup_leaf} sa \
                 WHERE sa.task_run_id = $6::uuid AND sa.retention_class_id = $2::smallint \
                   AND sa.attempt = $10::smallint \
             ) \
             ON CONFLICT (task_run_id, retention_class_id) DO NOTHING \
             RETURNING task_run_id, xact_id, ended_at \
         ), feed AS ( \
             INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT ended.xact_id, nextval('perennial.perennial_feed_pending_seq'), 1::smallint, \
                    perennial.perennial_feed_event(2::smallint, ended.task_run_id, $1::uuid, \
                        1::smallint, 1::smallint, 0::bigint, ended.ended_at, NULL::bytea, NULL::text) \
             FROM ended \
         ), step_outcome AS ( \
             INSERT INTO perennial.{outcomes_leaf} ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, error_code_id, \
                 outcome_kind, retention_class_id, envelope \
             ) SELECT $1::uuid, ended.ended_at, NULL::bigint, $11::integer, NULL::integer, \
                      1::smallint, $2::smallint, $12::bytea \
             FROM ended ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING \
         ), succeeded_step AS ( \
             UPDATE perennial.{steps_leaf} s \
             SET state = 4::smallint, ended_at = ended.ended_at, \
                 ended_rank = clocked.next_ended_rank, inline_attempt_claimed_at = NULL, \
                 inline_attempt_began_at = NULL, inline_attempt_claim_generation = NULL \
             FROM ended CROSS JOIN clocked \
             WHERE s.workflow_run_id = $1::uuid AND s.step_seq = $11::integer \
               AND s.retention_class_id = $2::smallint AND s.state = 3 \
         ) \
         SELECT iso.ok AS read_committed, (SELECT count(*) FROM clocked) = 1 AS claim_held, \
                ended.ended_at AS ended_at, clocked.next_ended_rank AS ended_rank, \
                CASE WHEN ended.task_run_id IS NOT NULL \
                     THEN perennial.perennial_owe_notice('task_done', ended.task_run_id::text) \
                END AS notice_owed \
         FROM iso LEFT JOIN clocked ON true LEFT JOIN ended ON true"
    )
}

/// Decodes the one row returned by [`folded_end_success_sql`]. Pure.
fn decode_folded_end_outcome(
    rows: &[tokio_postgres::Row],
) -> Result<FoldedEndOutcome, BrokerError> {
    let row = the_row_of(rows, END_SUCCESS_STATEMENT)?;
    let read_committed: bool = get_col(row, END_SUCCESS_STATEMENT, "read_committed")?;
    if !read_committed {
        return Ok(FoldedEndOutcome::NeedsReadCommittedTransaction);
    }
    let claim_held: bool = get_col(row, END_SUCCESS_STATEMENT, "claim_held")?;
    let ended_at: Option<DateTime<Utc>> = get_col(row, END_SUCCESS_STATEMENT, "ended_at")?;
    let ended_rank: Option<i32> = get_col(row, END_SUCCESS_STATEMENT, "ended_rank")?;
    match (claim_held, ended_at, ended_rank) {
        (true, Some(ended_at), Some(ended_rank)) => Ok(FoldedEndOutcome::Applied {
            ended_at,
            ended_rank,
        }),
        _ => Ok(FoldedEndOutcome::NotApplied),
    }
}

/// The types of the parameters of [`success_writes_sql`].
const SUCCESS_WRITES_TYPES: [ParameterType; 5] = [
    ParameterType::Uuid,  // $27 the workflow run
    ParameterType::Int2,  // $28 retention_class_id
    ParameterType::Int4,  // $29 step_seq
    ParameterType::Int4,  // $30 the ended rank of the step
    ParameterType::Bytea, // $31 the stored result
];

/// The writes with the end of an attempt that succeeded ([`WritesWithTheEnd`])
/// for the fallback call to `perennial_end_task_run_batch`: the outcome of the
/// step and its row as succeeded, with its rank. Pure.
fn success_writes_sql(begun: &BegunInlineAttempt<'_>) -> String {
    let BegunInlineAttempt {
        steps_leaf,
        outcomes_leaf,
        ..
    } = *begun;
    format!(
        "step_outcome AS ( \
             INSERT INTO perennial.{outcomes_leaf} ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, \
                 error_code_id, outcome_kind, retention_class_id, envelope \
             ) \
             SELECT $27::uuid, ended.ended_at, NULL::bigint, $29::integer, \
                    NULL::integer, 1::smallint, $28::smallint, $31::bytea \
             FROM ended \
             WHERE ended.write_status = 'APPLIED' \
             ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING \
         ), succeeded_step AS ( \
             UPDATE perennial.{steps_leaf} s \
             SET state = 4::smallint, \
                 ended_at = ended.ended_at, \
                 ended_rank = $30, \
                 inline_attempt_claimed_at = NULL, \
                 inline_attempt_began_at = NULL, \
                 inline_attempt_claim_generation = NULL \
             FROM ended \
             WHERE ended.write_status = 'APPLIED' \
               AND s.workflow_run_id = $27 AND s.step_seq = $29 AND s.retention_class_id = $28 \
               AND s.state = 3 \
         )"
    )
}

/// Ends the attempt `begun` with `result` inside `tx`. When `start` is
/// [`InlineSuccessTxStart::TryLeafEnd`], runs [`folded_end_success_sql`] first
/// and falls back to `perennial_end_task_run_batch` only when no end row was
/// inserted (already applied, superseded, or lost claim).
///
/// Errors: a failed statement, which writes nothing; an answer that does not
/// decode.
async fn end_success_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (begun, result): (&BegunInlineAttempt<'_>, &InlineResult),
    (ended_rank, start): (i32, InlineSuccessTxStart),
    deadline: WorkDeadline,
) -> Result<EndTaskRunItemOutcome, BrokerError> {
    let req = begun.req;
    if start == InlineSuccessTxStart::TryLeafEnd {
        let claimed_at = begun.claimed_at();
        let sql = folded_end_success_sql(begun);
        let rows = match query_leaf_in(
            tx,
            log,
            END_SUCCESS_STATEMENT,
            &sql,
            &FOLDED_END_SUCCESS_TYPES,
            &[
                &req.workflow_run_id,
                &req.retention_class_id,
                &req.worker_id,
                &req.claim_generation,
                &LOCK_NS_WORKFLOW_RUN,
                &begun.task_run_id,
                &claimed_at,
                &begun.began_at,
                &begun.task_name_id,
                &begun.attempt,
                &req.step_seq,
                &result.stored,
                &req.next_ended_rank,
            ],
            deadline,
        )
        .await
        {
            Ok(rows) => rows,
            Err(err) if is_undefined_table(&err) => {
                return Ok(EndTaskRunItemOutcome::LeafGone {
                    leaf_name: begun.ends_leaf.to_owned(),
                });
            }
            Err(err) => return Err(BrokerError::from(err)),
        };
        if let FoldedEndOutcome::Applied { ended_at, .. } = decode_folded_end_outcome(&rows)? {
            return Ok(EndTaskRunItemOutcome::Applied {
                ended_at,
                next_attempt: None,
                retry_due_at: None,
                converted_to_result_too_large: false,
            });
        }
    }
    let sql = success_writes_sql(begun);
    end_direct_step_task_with_writes_unnamed_in_tx(
        tx,
        log,
        &begun.completed_end(),
        "durable_inline_end_success_fallback",
        (
            &sql,
            &SUCCESS_WRITES_TYPES,
            &[
                &req.workflow_run_id,
                &req.retention_class_id,
                &req.step_seq,
                &ended_rank,
                &result.stored,
            ],
        ),
        deadline,
    )
    .await
    .map_err(BrokerError::from)
}

/// The name of the one write statement of the end of an attempt that failed
/// ([`end_failure_in`]) in logs and errors.
const END_FAILURE_STATEMENT: &str = "durable_inline_end_failure";

/// The types of the parameters of [`failure_writes_sql`].
const FAILURE_WRITES_TYPES: [ParameterType; 6] = [
    ParameterType::Uuid,  // $27 the workflow run
    ParameterType::Int2,  // $28 retention_class_id
    ParameterType::Int4,  // $29 step_seq
    ParameterType::Int4,  // $30 the ended rank of the step
    ParameterType::Bytea, // $31 the stored error
    ParameterType::Int4,  // $32 error_code_id
];

/// The writes with the end of an attempt that failed ([`WritesWithTheEnd`]).
/// The end function decides whether a retry follows, and its answer selects the
/// writes. Pure.
///
/// - It applied the end and gave no next attempt: the outcome of the step, its
///   row as failed, and the counters of the run.
/// - It gave a next attempt, now or for an earlier write of this end: the live
///   facts of the attempt leave the step row, and the step stays started. The
///   stored count of open steps has the step again, once: only the write that
///   takes the live facts away counts it.
/// - Any other answer: nothing.
fn failure_writes_sql(begun: &BegunInlineAttempt<'_>) -> String {
    let BegunInlineAttempt {
        run_leaf,
        steps_leaf,
        outcomes_leaf,
        ..
    } = *begun;
    format!(
        "step_outcome AS ( \
             INSERT INTO perennial.{outcomes_leaf} ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, \
                 error_code_id, outcome_kind, retention_class_id, envelope \
             ) \
             SELECT $27::uuid, ended.ended_at, NULL::bigint, $29::integer, \
                    $32::integer, 2::smallint, $28::smallint, $31::bytea \
             FROM ended \
             WHERE ended.write_status = 'APPLIED' AND ended.next_attempt IS NULL \
             ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING \
         ), failed_step AS ( \
             UPDATE perennial.{steps_leaf} s \
             SET state = 5::smallint, \
                 ended_at = ended.ended_at, \
                 ended_rank = $30, \
                 inline_attempt_claimed_at = NULL, \
                 inline_attempt_began_at = NULL, \
                 inline_attempt_claim_generation = NULL \
             FROM ended \
             WHERE ended.write_status = 'APPLIED' AND ended.next_attempt IS NULL \
               AND s.workflow_run_id = $27 AND s.step_seq = $29 AND s.retention_class_id = $28 \
               AND s.state = 3 \
         ), step_with_a_retry AS ( \
             UPDATE perennial.{steps_leaf} s \
             SET inline_attempt_claimed_at = NULL, \
                 inline_attempt_began_at = NULL, \
                 inline_attempt_claim_generation = NULL \
             FROM ended \
             WHERE ended.write_status IN ('APPLIED', 'ALREADY_APPLIED') \
               AND ended.next_attempt IS NOT NULL \
               AND s.workflow_run_id = $27 AND s.step_seq = $29 AND s.retention_class_id = $28 \
               AND s.state = 3 AND s.inline_attempt_claim_generation IS NOT NULL \
             RETURNING s.step_seq \
         ), change AS ( \
             SELECT 1 AS failed, 0 AS waits FROM ended \
             WHERE ended.write_status = 'APPLIED' AND ended.next_attempt IS NULL \
             UNION ALL \
             SELECT 0, 1 FROM step_with_a_retry \
         ), counted_run AS ( \
             UPDATE perennial.{run_leaf} r \
             SET open_steps = r.open_steps + change.waits, \
                 failed_steps = r.failed_steps + change.failed, \
                 next_ended_rank = greatest(r.next_ended_rank, $30 + change.failed) \
             FROM change \
             WHERE r.id = $27 AND r.retention_class_id = $28 \
         )"
    )
}

/// What the row and the outcome of a step hold when a failure ends the step.
#[derive(Debug, Clone, Copy)]
struct FailedStepEnd {
    ended_rank: i32,
    error_code_id: i32,
}

/// Ends the attempt `begun` with `failure` in one statement: the end of its task
/// run, or its superseded attempt, through the end function, and the writes of
/// [`failure_writes_sql`]. `step_end` is for a failure that ends the step.
///
/// Errors: a failed statement, which writes nothing; an answer that does not
/// decode.
async fn end_failure_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    failure: &InlineFailure,
    stored_error: &[u8],
    step_end: FailedStepEnd,
    deadline: WorkDeadline,
) -> Result<EndTaskRunItemOutcome, BrokerError> {
    let req = begun.req;
    let sql = failure_writes_sql(begun);
    let writes = WritesWithTheEnd {
        statement: END_FAILURE_STATEMENT,
        sql: &sql,
        parameter_types: &FAILURE_WRITES_TYPES,
        values: &[
            &req.workflow_run_id,
            &req.retention_class_id,
            &req.step_seq,
            &step_end.ended_rank,
            &stored_error,
            &step_end.error_code_id,
        ],
    };
    end_direct_step_task_with_writes_in_tx(tx, log, &begun.failed_end(failure), &writes, deadline)
        .await
        .map_err(BrokerError::from)
}

/// The ended rank of the step of `begun`, whose end an earlier write
/// committed. Reads in `tx` under the lock of the run.
///
/// Errors: a failed read; [`BrokerError::ReadContract`] for a step with no rank:
/// the end of an attempt writes the rank with the end of the task run.
async fn recorded_rank_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    const STATEMENT: &str = "durable_inline_read_recorded_rank";
    let sql = format!(
        "SELECT ended_rank FROM perennial.{steps_leaf} \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
        steps_leaf = begun.steps_leaf,
    );
    let rows = query_unnamed_in(
        tx,
        log,
        STATEMENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[
            &begun.req.workflow_run_id,
            &begun.req.step_seq,
            &begun.req.retention_class_id,
        ],
        deadline,
    )
    .await?;
    let rank: Option<i32> = match rows.first() {
        Some(row) => get_col(row, STATEMENT, "ended_rank")?,
        None => None,
    };
    rank.ok_or_else(|| {
        let step = format!(
            "step {} of workflow run {}, whose task run {} has an end,",
            begun.req.step_seq, begun.req.workflow_run_id, begun.task_run_id
        );
        ContractBreach::fact_missing(step, "ended rank").into()
    })
}

/// Writes the end of the attempt `begun` with its failure in one transaction:
/// the superseded attempt of a retry, or the end of the task run with the
/// failed step, its outcome, the counters of the run and the step's hook runs.
/// An end that an earlier write committed is answered, and nothing more is
/// written.
async fn finish_inline_failure_tx(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    failure: &InlineFailure,
    stored_error: Option<&[u8]>,
    deadline: WorkDeadline,
) -> Result<InlineFailureWrite, DurableBodyError> {
    let BegunInlineAttempt { req, run_leaf, .. } = *begun;

    let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let res = async {
        let lock_rows = lock_run_rows_in(&mut tx, log, (run_of(req), run_leaf), deadline).await?;
        let locked = match run_lock_of(&lock_rows)? {
            RunLock::Held(run) => run,
            RunLock::RunAbsent => return Ok(InlineFailureWrite::RunAbsent),
        };
        if !locked.is_claimed_by(req) {
            return Ok(InlineFailureWrite::LostClaim);
        }
        let next_rank = locked.next_ended_rank.max(req.next_ended_rank);
        let hooks = match stored_error {
            Some(_) => lock_inline_step_hooks_in(&mut tx, log, begun, deadline).await?,
            None => None,
        };

        // The id of the code, which this statement registers when the code is
        // new: the end of the attempt needs a registered code, and the outcome
        // of a step that ends stores the id.
        let err_id = lookup_error_code_id_in(&mut tx, log, &failure.error_code, deadline).await?;
        let step_end = FailedStepEnd {
            ended_rank: next_rank,
            error_code_id: err_id,
        };
        let end_res = end_failure_in(
            &mut tx,
            log,
            begun,
            failure,
            stored_error.unwrap_or(&[]),
            step_end,
            deadline,
        )
        .await?;

        // An earlier write of this end committed, and its reply was lost: the step ended
        // with it.
        if let EndTaskRunItemOutcome::AlreadyApplied {
            ended_at,
            next_attempt: None,
            ..
        } = end_res
        {
            let ended_rank = recorded_rank_in(&mut tx, log, begun, deadline).await?;
            return Ok(InlineFailureWrite::Ended {
                ended_at,
                ended_rank,
            });
        }
        let (ended_at, next_attempt, retry_due_at) = match end_res {
            EndTaskRunItemOutcome::Applied {
                ended_at,
                next_attempt,
                retry_due_at,
                ..
            }
            | EndTaskRunItemOutcome::AlreadyApplied {
                ended_at,
                next_attempt,
                retry_due_at,
            } => (ended_at, next_attempt, retry_due_at),
            // The wake-up no longer holds this step's attempt (the same rule as a task end).
            EndTaskRunItemOutcome::LostClaim { .. }
            | EndTaskRunItemOutcome::SourceStateConflict { .. }
            | EndTaskRunItemOutcome::TaskAbsent => return Ok(InlineFailureWrite::LostClaim),
            EndTaskRunItemOutcome::LeafGone { .. } => return Ok(InlineFailureWrite::RunAbsent),
            EndTaskRunItemOutcome::LeafNotMade { .. } => {
                return Err(defer_end_leaf(req.step_seq, begun.task_run_id));
            }
        };

        // A superseded attempt: the statement cleared the live facts, and the step stays started.
        if let (Some(next_att), Some(due_at)) = (next_attempt, retry_due_at) {
            return Ok(InlineFailureWrite::Retried {
                ended_at,
                next_attempt: next_att,
                retry_due_at: due_at,
            });
        }

        // The mark is read at the commit: only a step that ended has a span.
        tx.watch_spans(req.workflow_run_id, req.retention_class_id);
        let ended = (req.step_seq, ended_at);
        start_inline_step_hooks_in(&mut tx, log, hooks.as_ref(), ended, deadline).await?;

        Ok(InlineFailureWrite::Ended {
            ended_at,
            ended_rank: next_rank,
        })
    }
    .await;

    match res {
        Ok(InlineFailureWrite::RunAbsent) => {
            let _ = roll_back(tx, deadline).await;
            Ok(InlineFailureWrite::RunAbsent)
        }
        Ok(out) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(out)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

/// Defers a direct step end whose retention leaf is not made yet. Pure.
const fn defer_end_leaf(step_seq: i32, task_run_id: Uuid) -> DurableBodyError {
    DurableBodyError::CallDeferred {
        step_seq,
        cause: DeferredCallCause::TaskRunEndLeafMissing { task_run_id },
    }
}

// ---------------------------------------------------------------------------
// Lost inline attempt recovery (`ended_by = 2`) on the next wake-up
// ---------------------------------------------------------------------------

/// The leaves of one workflow run that the recovery of its lost inline
/// attempts reads and writes, named for its retention class and period.
pub struct LostInlineLeaves<'a> {
    pub run: &'a str,
    pub steps: &'a str,
    pub outcomes: &'a str,
    pub wake_ups: &'a str,
    pub task_runs: &'a str,
    pub superseded: &'a str,
}

/// The workflow run whose lost inline attempts a wake-up recovers: its id,
/// its retention class, the claim generation and the time of the wake-up that
/// recovers them, and its leaves.
pub(crate) struct LostInlineRun<'a> {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub(crate) current_claim_generation: i64,
    /// The time that this wake-up read under the run lock: the end time of the
    /// attempts that it recovers.
    pub(crate) recovered_at: DateTime<Utc>,
    pub leaves: LostInlineLeaves<'a>,
}

/// The step counters of now of the workflow run (`perennial_core_store::broker::run_counters`), which
/// the end of a lost attempt's step moves: `open_steps` has the step of the lost
/// attempt. The recovery writes them to the run row when no attempt is live any more,
/// and the caller keeps them for the rest of its wake-up.
pub(crate) struct RunStepCounters<'a> {
    pub next_ended_rank: &'a mut i32,
    pub open_steps: &'a mut i32,
    pub failed_steps: &'a mut i32,
}

/// Recovers any inline step whose `inline_attempt_claim_generation` belongs to
/// an older wake-up generation inside the caller's locked `X(R)` transaction.
///
/// The lost attempt takes the seat end of the wake-up record of its
/// generation ([`lost_inline_end`]): a record that names no end
/// (`ended_how = 15`) signals `QuarantineReason::WakeUpEndNotRecorded`
/// (`9`); a time limit of the wake-up records code `22`; a failed database
/// call of the wake-up records code `27`; a loss records the same code with
/// the exit facts of the record. It retries only when the stored retry
/// policy of its task run names its error code and attempts are left
/// ([`lost_attempt_retries`]).
///
/// [`LeafAnswer::LeafGone`]: the leaf of the wake-up records, of the task runs,
/// of the superseded attempts, of the task run ends or of the outcomes is gone.
/// The caller rolls back, which also
/// takes back the recovery of the steps before; `counters` and `steps` may hold
/// it still, so the caller does not use them after that.
///
/// Errors: a statement failed, or a stored fact broke its contract. The caller
/// rolls back.
pub(crate) async fn reconcile_lost_inline_steps_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    counters: &mut RunStepCounters<'_>,
    steps: &mut [RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<LeafAnswer<LostInlineRecoveryReport>, BrokerError> {
    let mut report = LostInlineRecoveryReport::default();
    for step in steps.iter_mut() {
        let Some(lost) = LostInlineAttempt::of_step(step, run.current_claim_generation) else {
            continue;
        };
        let generation = lost.generation;
        match recover_lost_inline_step(tx, log, run, counters, step, lost, deadline).await? {
            StepRecovery::LeafGone => return Ok(LeafAnswer::LeafGone),
            StepRecovery::EndNotRecorded => {
                report.wake_up_end_not_recorded_gen = Some(generation);
                return Ok(LeafAnswer::Answered(report));
            }
            StepRecovery::NotEnded => {}
            StepRecovery::RetryWaits => report.recovered_steps.push(step.step_seq),
            StepRecovery::StepFailed => {
                report.recovered_steps.push(step.step_seq);
                report.terminal_failed_steps.push(step.step_seq);
            }
        }
    }
    Ok(LeafAnswer::Answered(report))
}

/// The live facts of an inline attempt that an older wake-up began and did
/// not end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LostInlineAttempt {
    generation: i64,
    claimed_at: DateTime<Utc>,
    began_at: DateTime<Utc>,
    task_run_id: Uuid,
}

impl LostInlineAttempt {
    /// The lost attempt of `step`: a started inline step with a task run
    /// whose live attempt facts name a generation older than
    /// `current_generation`. `None` for every other step. Pure.
    fn of_step(step: &RecordedStepRow, current_generation: i64) -> Option<Self> {
        let started_inline = matches!(step.kind, DurableStepKind::InlineTask)
            && matches!(step.state, DurableStepState::Started);
        let (true, Some(generation), Some(claimed_at), Some(began_at), Some(task_run_id)) = (
            started_inline,
            step.inline_attempt_claim_generation,
            step.inline_attempt_claimed_at,
            step.inline_attempt_began_at,
            step.task_run_id,
        ) else {
            return None;
        };
        match generation < current_generation {
            true => Some(Self {
                generation,
                claimed_at,
                began_at,
                task_run_id,
            }),
            false => None,
        }
    }
}

/// What the recovery of one lost inline attempt did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepRecovery {
    /// The leaf of the wake-up records, of the task runs, of the superseded
    /// attempts, of the task run ends or of the outcomes is gone, and the
    /// transaction is aborted: nothing of the recovery is written, and the
    /// recovery stops.
    LeafGone,
    /// The wake-up record of the attempt's generation is missing from its
    /// leaf, or it names no end (a defect): the run is quarantined, and the
    /// recovery stops.
    EndNotRecorded,
    /// The attempt was not ended: its leaf has no row of its task run, or its
    /// end did not apply ([`LostAttemptWrite::NotApplied`]). The transaction
    /// can go on.
    NotEnded,
    /// The attempt ended, and its retry waits.
    RetryWaits,
    /// The attempt ended its task run, and its step failed with the code of
    /// the loss.
    StepFailed,
}

/// Recovers the lost attempt `lost` of `step`: reads the wake-up record of
/// its generation and its task run, writes its end (a retry when its policy
/// names its code and attempts are left), and clears its live facts or
/// fails its step. Writes in `tx`; it does not commit.
async fn recover_lost_inline_step(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    counters: &mut RunStepCounters<'_>,
    step: &mut RecordedStepRow,
    lost: LostInlineAttempt,
    deadline: WorkDeadline,
) -> Result<StepRecovery, BrokerError> {
    let record = match read_lost_wake_up_record(tx, log, run, lost.generation, deadline).await? {
        LeafAnswer::Answered(Some(record)) => record,
        // A missing wake-up record of an older inline attempt is defect 15.
        LeafAnswer::Answered(None) => return Ok(StepRecovery::EndNotRecorded),
        LeafAnswer::LeafGone => return Ok(StepRecovery::LeafGone),
    };
    let Some(end) = lost_attempt_end(&record, run.workflow_run_id, lost.generation)? else {
        return Ok(StepRecovery::EndNotRecorded);
    };
    let task = match read_lost_task_run(tx, log, run, lost.task_run_id, deadline).await? {
        LeafAnswer::Answered(Some(task)) => task,
        LeafAnswer::Answered(None) => return Ok(StepRecovery::NotEnded),
        LeafAnswer::LeafGone => return Ok(StepRecovery::LeafGone),
    };
    let prior = match count_superseded_attempts(tx, log, run, lost.task_run_id, deadline).await? {
        LeafAnswer::Answered(prior) => prior,
        LeafAnswer::LeafGone => return Ok(StepRecovery::LeafGone),
    };
    let facts = LostAttemptFacts {
        lost,
        record_worker_id: record.worker_id,
        record_seat_end: record.ended_how,
        end,
        task,
        attempt: prior.saturating_add(1).clamp(1, 32_767),
    };
    let message = facts.message();
    let _error_code_id =
        lookup_engine_error_code_id_in(tx, log, facts.end.code.as_str(), deadline).await?;
    let ended_at = match end_lost_attempt(tx, log, run, &facts, &message, deadline).await? {
        LeafAnswer::Answered(LostAttemptWrite::NotApplied) => return Ok(StepRecovery::NotEnded),
        LeafAnswer::Answered(LostAttemptWrite::RetryWaits) => None,
        LeafAnswer::Answered(LostAttemptWrite::Ended { ended_at }) => Some(ended_at),
        LeafAnswer::LeafGone => return Ok(StepRecovery::LeafGone),
    };
    step.inline_attempt_claimed_at = None;
    step.inline_attempt_began_at = None;
    step.inline_attempt_claim_generation = None;
    let Some(ended_at) = ended_at else {
        clear_inline_live_facts(tx, log, run, step.step_seq, deadline).await?;
        // The step is open with no live attempt now, so the stored count has it.
        write_run_step_counters(tx, log, run, counters, deadline).await?;
        return Ok(StepRecovery::RetryWaits);
    };
    let failure = LostStepFailure {
        ended_at,
        code: facts.end.code.as_str(),
        message: &message,
    };
    let fail = fail_step_of_lost_attempt(tx, log, run, counters, step, &failure, deadline);
    Ok(match fail.await? {
        LeafAnswer::Answered(()) => StepRecovery::StepFailed,
        LeafAnswer::LeafGone => StepRecovery::LeafGone,
    })
}

/// The end of a lost inline attempt: its seat end, its error code and the
/// exit facts of its child, when its seat end follows a child exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LostAttemptEnd {
    seat_end: SeatEndCode,
    code: BuiltInCode,
    exit_facts: Option<ExitFacts>,
}

/// The end of an inline attempt lost in the wake-up of `record`
/// (generation `generation` of `workflow_run_id`): [`lost_inline_end`],
/// with the exit facts of the record. `None` when the record names no end.
/// Pure.
///
/// Errors: a record of a wake-up that leaves no attempt in flight; a seat end
/// that follows a child exit, with no exit facts.
fn lost_attempt_end(
    record: &LostWakeUpRecord,
    workflow_run_id: Uuid,
    generation: i64,
) -> Result<Option<LostAttemptEnd>, ContractBreach> {
    let subject = || wake_up_record_text(workflow_run_id, generation);
    let (seat_end, code) = match lost_inline_end(record.ended_how) {
        LostInlineEnd::EndNotRecorded => return Ok(None),
        LostInlineEnd::Recorded { seat_end, code } => (seat_end, code),
        LostInlineEnd::LeavesNoAttempt => {
            return Err(ContractBreach::impossible(
                subject(),
                format!(
                    "it ended with {:?} and left an inline attempt in flight",
                    record.ended_how
                ),
            ))
        }
    };
    let exit_facts = match (seat_end.requires_exit_facts(), record.exit_facts) {
        (true, Some(facts)) => Some(facts),
        (true, None) => {
            let fact = format!("exit facts for its end {:?}", record.ended_how);
            return Err(ContractBreach::fact_missing(subject(), fact));
        }
        (false, _) => None,
    };
    Ok(Some(LostAttemptEnd {
        seat_end,
        code,
        exit_facts,
    }))
}

/// The record of the wake-up `generation` of `workflow_run_id` as the subject
/// of a breach. Pure.
fn wake_up_record_text(workflow_run_id: Uuid, generation: i64) -> String {
    format!("the record of wake-up {generation} of workflow run {workflow_run_id}")
}

/// The facts of a lost attempt's task run that its end needs.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LostTaskRun {
    task_name_id: i32,
    max_attempts: i16,
    stored_options: Vec<u8>,
}

/// What the recovery knows of one lost attempt when it writes its end.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LostAttemptFacts {
    lost: LostInlineAttempt,
    /// The worker of the wake-up record of the attempt's generation.
    record_worker_id: i32,
    /// The seat end of that wake-up record.
    record_seat_end: SeatEndCode,
    end: LostAttemptEnd,
    task: LostTaskRun,
    /// The number of the lost attempt: one more than its superseded
    /// attempts.
    attempt: i16,
}

impl LostAttemptFacts {
    /// The error message of the end. Pure.
    fn message(&self) -> String {
        format!(
            "recovered lost inline step attempt {} from wake-up generation {} (ended_how={})",
            self.attempt,
            self.lost.generation,
            self.record_seat_end.to_db_code()
        )
    }

    /// The end of the attempt for `run`, with `message`: a retry after the
    /// delay of its stored policy, when that names its code and attempts are
    /// left ([`lost_attempt_retries`]).
    fn task_end(&self, run: &LostInlineRun<'_>, message: &str) -> DirectStepTaskEnd {
        let count = LostAttemptCount {
            attempt: self.attempt,
            max_attempts: self.task.max_attempts,
        };
        let retry = match lost_attempt_retries(count, &self.task.stored_options, self.end.code) {
            LostAttemptRetry::Retries { delay } => Some(EndTaskRunRetry {
                delay,
                retry_route_id: None,
                next_suspect_count: None,
            }),
            LostAttemptRetry::Ends => None,
        };
        DirectStepTaskEnd {
            task_run_id: self.lost.task_run_id,
            workflow_run_id: run.workflow_run_id,
            retention_class_id: run.retention_class_id,
            invocation: 2,
            task_name_id: self.task.task_name_id,
            worker_id: self.record_worker_id,
            claim_generation: self.lost.generation,
            claimed_at: self.lost.claimed_at,
            began_at: self.lost.began_at,
            attempt: self.attempt,
            ended_by: AttemptEndedBy::Recovery,
            outcome: RunEndKind::Failed,
            ended_how: self.end.seat_end,
            exit_facts: self.end.exit_facts,
            error_code: Some(self.end.code.as_str().to_owned()),
            error_message: Some(message.to_owned()),
            error_data: None,
            retry,
            time: EndBatchTime::OfTheCallersRunLock {
                at: run.recovered_at,
            },
        }
    }
}

/// What the end write of a lost attempt gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostAttemptWrite {
    /// The end did not apply: another writer ended the task run, or this
    /// attempt of it, before. The end batch answers a missing leaf only for a
    /// task run with a queue entry, which an inline attempt does not have: its
    /// end statement fails when the leaf of the ends is gone
    /// ([`end_row_has_no_leaf`]).
    NotApplied,
    /// The attempt ended (now or in an earlier transaction), and its retry
    /// waits.
    RetryWaits,
    /// The attempt ended its task run at `ended_at` (now or earlier).
    Ended { ended_at: DateTime<Utc> },
}

/// The table of the ends of task runs, and the name that its partitions begin with.
const TASK_RUN_ENDS: &str = "perennial_task_run_ends";

/// Whether the server refused the end row of a task run of the class
/// `retention_class_id` because the leaf of the task run ends is gone. Pure.
///
/// The end function inserts the row into [`TASK_RUN_ENDS`] and names no leaf, so a
/// leaf that is gone is SQLSTATE 23514 there, and not 42P01. The error names the
/// table that has no partition for the row: the one of all classes, or the one of the
/// class. It names no constraint, and a row that breaks a CHECK gives an error that
/// names one. A 42P01 of the end function can name a table that is no leaf of the run,
/// so it is not this answer.
///
/// Errors: a class id that no partition name holds.
fn end_row_has_no_leaf(
    failure: &StatementFailure,
    retention_class_id: i16,
) -> Result<bool, ContractBreach> {
    let StatementFailure::StatementRefused {
        cause: RefusalCause::Server(error),
        ..
    } = failure
    else {
        return Ok(false);
    };
    let of_the_class = class_partition_name(TASK_RUN_ENDS, retention_class_id)?;
    let has_no_partition = error
        .table()
        .is_some_and(|table| table == TASK_RUN_ENDS || table == of_the_class.as_str());
    let is_a_check = error.constraint().is_some();
    Ok(*error.code() == SqlState::CHECK_VIOLATION && has_no_partition && !is_a_check)
}

/// Writes the end of the lost attempt of `facts` with `message`
/// ([`LostAttemptFacts::task_end`]). Writes in `tx`; it does not commit.
/// [`LeafAnswer::LeafGone`]: the leaf of the task run ends is gone.
///
/// Errors: the end statement failed for another cause, with that cause, so a
/// failure that may clear is seen as one; or the end broke the contract of the
/// end batch.
async fn end_lost_attempt(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    facts: &LostAttemptFacts,
    message: &str,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<LostAttemptWrite>, BrokerError> {
    let end = facts.task_end(run, message);
    let written = end_direct_step_task_in_tx(tx, log, &end, deadline).await;
    let outcome = match written.map_err(BrokerError::from) {
        Ok(outcome) => outcome,
        Err(BrokerError::Statement(failure)) => {
            return match end_row_has_no_leaf(&failure, run.retention_class_id)? {
                true => Ok(LeafAnswer::LeafGone),
                false => Err(BrokerError::Statement(failure)),
            };
        }
        Err(error) => return Err(error),
    };
    Ok(LeafAnswer::Answered(match outcome {
        EndTaskRunItemOutcome::Applied {
            ended_at,
            next_attempt,
            ..
        }
        | EndTaskRunItemOutcome::AlreadyApplied {
            ended_at,
            next_attempt,
            ..
        } => match next_attempt {
            Some(_) => LostAttemptWrite::RetryWaits,
            None => LostAttemptWrite::Ended { ended_at },
        },
        EndTaskRunItemOutcome::LeafGone { .. } => return Ok(LeafAnswer::LeafGone),
        EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. }
        | EndTaskRunItemOutcome::TaskAbsent
        | EndTaskRunItemOutcome::LeafNotMade { .. } => LostAttemptWrite::NotApplied,
    }))
}

/// The wake-up record of generation `generation` of the run (`None`: the leaf
/// has no record of it). A leaf that is gone is [`LeafAnswer::LeafGone`].
///
/// Errors: the read failed; as [`lost_wake_up_record`].
async fn read_lost_wake_up_record(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    generation: i64,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<LostWakeUpRecord>>, BrokerError> {
    let sql = format!(
        "SELECT worker_id, ended_how, exit_kind, exit_value \
         FROM perennial.{wake_ups_leaf} \
         WHERE workflow_run_id = $1 AND wake_up_generation = $2 AND retention_class_id = $3",
        wake_ups_leaf = run.leaves.wake_ups,
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "durable_inline_recover_read_wake_up",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8,
            ParameterType::Int2,
        ],
        &[&run.workflow_run_id, &generation, &run.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        // The leaf of the wake-up records is gone.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::from(err)),
    };
    let subject = wake_up_record_text(run.workflow_run_id, generation);
    let record = rows
        .first()
        .map(|row| lost_wake_up_record(row, &subject))
        .transpose()?;
    Ok(LeafAnswer::Answered(record))
}

/// The task run `task_run_id` of a lost attempt: its task name, its
/// attempts and its stored options (`None`: the leaf has no row of it). A leaf
/// that is gone is [`LeafAnswer::LeafGone`].
///
/// Errors: the read failed, or a column does not decode.
async fn read_lost_task_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<LostTaskRun>>, BrokerError> {
    const STATEMENT: &str = "durable_inline_recover_read_task";
    let sql = format!(
        "SELECT t.task_name_id, t.max_attempts, o.options \
         FROM perennial.{task_runs_leaf} t \
         JOIN perennial.perennial_task_options o ON o.options_id = t.options_id \
         WHERE t.id = $1 AND t.retention_class_id = $2",
        task_runs_leaf = run.leaves.task_runs,
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        STATEMENT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&task_run_id, &run.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        // The leaf of the task runs is gone.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::from(err)),
    };
    let Some(row) = rows.first() else {
        return Ok(LeafAnswer::Answered(None));
    };
    Ok(LeafAnswer::Answered(Some(LostTaskRun {
        task_name_id: get_col(row, STATEMENT, "task_name_id")?,
        max_attempts: get_col(row, STATEMENT, "max_attempts")?,
        stored_options: get_col(row, STATEMENT, "options")?,
    })))
}

/// The number of superseded attempts of `task_run_id`. A leaf that is gone is
/// [`LeafAnswer::LeafGone`], never a count.
///
/// Errors: the read failed, or the count does not decode.
async fn count_superseded_attempts(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<i16>, BrokerError> {
    const STATEMENT: &str = "durable_inline_recover_count_sup";
    let sql = format!(
        "SELECT count(*)::smallint AS cnt \
         FROM perennial.{superseded_leaf} \
         WHERE task_run_id = $1 AND retention_class_id = $2",
        superseded_leaf = run.leaves.superseded,
    );
    match query_unnamed_in(
        tx,
        log,
        STATEMENT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&task_run_id, &run.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => Ok(LeafAnswer::Answered(
            rows.first()
                .map(|row| get_col::<i16>(row, STATEMENT, "cnt"))
                .transpose()?
                .unwrap_or(0),
        )),
        Err(err) if is_undefined_table(&err) => Ok(LeafAnswer::LeafGone),
        Err(err) => Err(BrokerError::from(err)),
    }
}

/// Clears the live attempt facts of step `step_seq` of the run, whose lost
/// attempt's retry waits. Writes in `tx`; it does not commit.
async fn clear_inline_live_facts(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE perennial.{steps_leaf} \
         SET inline_attempt_claimed_at = NULL, \
             inline_attempt_began_at = NULL, \
             inline_attempt_claim_generation = NULL \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
        steps_leaf = run.leaves.steps,
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_inline_recover_clear_live",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[&run.workflow_run_id, &step_seq, &run.retention_class_id],
        deadline,
    )
    .await?;
    Ok(())
}

/// The failure of the step of a lost attempt that ended its task run: when
/// it ended, its error code and its message.
struct LostStepFailure<'a> {
    ended_at: DateTime<Utc>,
    code: &'static str,
    message: &'a str,
}

/// The ended step of a lost attempt: its number, its end and its ended
/// rank.
struct EndedLostStep {
    step_seq: i32,
    ended_at: DateTime<Utc>,
    rank: i32,
}

/// Fails `step`, whose lost attempt ended its task run with `failure`: its
/// failed outcome, the step row (state failed, its end and rank, no live
/// facts), and the run's step counters, which it moves in `counters` and
/// writes. Writes in `tx`; it does not commit. [`LeafAnswer::LeafGone`]: the leaf
/// of the outcomes is gone; `counters` moved all the same.
async fn fail_step_of_lost_attempt(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    counters: &mut RunStepCounters<'_>,
    step: &mut RecordedStepRow,
    failure: &LostStepFailure<'_>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    let error_code_id = lookup_engine_error_code_id_in(tx, log, failure.code, deadline).await?;
    let envelope = encode_step_error_envelope(failure.code, Some(failure.message), None);
    let rank = *counters.next_ended_rank;
    *counters.next_ended_rank += 1;
    *counters.open_steps = (*counters.open_steps - 1).max(0);
    *counters.failed_steps += 1;
    let ended = EndedLostStep {
        step_seq: step.step_seq,
        ended_at: failure.ended_at,
        rank,
    };
    let insert = insert_lost_step_outcome(tx, log, run, &ended, error_code_id, &envelope, deadline);
    let LeafAnswer::Answered(()) = insert.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    mark_lost_step_failed(tx, log, run, &ended, deadline).await?;
    write_run_step_counters(tx, log, run, counters, deadline).await?;
    step.state = DurableStepState::Failed;
    step.ended_at = Some(failure.ended_at);
    step.ended_rank = Some(rank);
    Ok(LeafAnswer::Answered(()))
}

/// Inserts the failed outcome of the ended step `ended` with the error code
/// `error_code_id` and the step error `envelope` (no second outcome of the
/// step). Writes in `tx`; it does not commit. [`LeafAnswer::LeafGone`]: the leaf
/// of the outcomes is gone.
async fn insert_lost_step_outcome(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    ended: &EndedLostStep,
    error_code_id: i32,
    envelope: &[u8],
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    let sql = format!(
        "INSERT INTO perennial.{outcomes_leaf} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, NULL, $3, $4, 2::smallint, $5, $6) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING",
        outcomes_leaf = run.leaves.outcomes,
    );
    let inserted = execute_unnamed_in(
        tx,
        log,
        "durable_inline_recover_insert_outcome",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &run.workflow_run_id,
            &ended.ended_at,
            &ended.step_seq,
            &error_code_id,
            &run.retention_class_id,
            &envelope,
        ],
        deadline,
    )
    .await;
    match inserted {
        Ok(()) => Ok(LeafAnswer::Answered(())),
        // The leaf of the outcomes is gone: the end of the step is not written.
        Err(failure) if is_undefined_table(&failure) => Ok(LeafAnswer::LeafGone),
        Err(failure) => Err(BrokerError::Statement(failure)),
    }
}

/// Marks the ended step `ended` failed (state 5, its end and rank, no live
/// attempt facts). Writes in `tx`; it does not commit.
async fn mark_lost_step_failed(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    ended: &EndedLostStep,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    tx.watch_spans(run.workflow_run_id, run.retention_class_id);
    let sql = format!(
        "UPDATE perennial.{steps_leaf} \
         SET state = 5::smallint, \
             ended_at = $4, \
             ended_rank = $5, \
             inline_attempt_claimed_at = NULL, \
             inline_attempt_began_at = NULL, \
             inline_attempt_claim_generation = NULL \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
        steps_leaf = run.leaves.steps,
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_inline_recover_mark_failed",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4,
        ],
        &[
            &run.workflow_run_id,
            &ended.step_seq,
            &run.retention_class_id,
            &ended.ended_at,
            &ended.rank,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

/// Writes the step counters `counters` to the run row. Writes in `tx`; it
/// does not commit.
async fn write_run_step_counters(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &LostInlineRun<'_>,
    counters: &RunStepCounters<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE perennial.{run_leaf} \
         SET open_steps = $3, failed_steps = $4, next_ended_rank = $5 \
         WHERE id = $1 AND retention_class_id = $2",
        run_leaf = run.leaves.run,
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_inline_recover_update_run",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &*counters.open_steps,
            &*counters.failed_steps,
            &*counters.next_ended_rank,
        ],
        deadline,
    )
    .await?;
    Ok(())
}

/// The wake-up record of the generation of a lost inline attempt: its
/// worker, its seat end and the exit facts of its child, when it has them.
struct LostWakeUpRecord {
    worker_id: i32,
    ended_how: SeatEndCode,
    exit_facts: Option<ExitFacts>,
}

/// The record `subject` of the row `row` of
/// `durable_inline_recover_read_wake_up`. Pure.
///
/// Errors: a column that does not decode; a seat end or an exit outside the
/// CHECKs of the wake-up records ([`BrokerError::ReadContract`]).
fn lost_wake_up_record(
    row: &perennial_core_db::db::Row,
    subject: &str,
) -> Result<LostWakeUpRecord, BrokerError> {
    const STATEMENT: &str = "durable_inline_recover_read_wake_up";
    let worker_id: i32 = get_col(row, STATEMENT, "worker_id")?;
    let ended_how: i16 = get_col(row, STATEMENT, "ended_how")?;
    let exit_kind: Option<i16> = get_col(row, STATEMENT, "exit_kind")?;
    let exit_value: Option<i32> = get_col(row, STATEMENT, "exit_value")?;
    let seat_end = SeatEndCode::from_db_code(ended_how)
        .ok_or_else(|| ContractBreach::outside_its_set(subject, "seat end", ended_how))?;
    let exit_facts = match exit_kind {
        None => None,
        Some(code) => {
            let kind = ChildProcessExitKind::from_db_code(code)
                .ok_or_else(|| ContractBreach::outside_its_set(subject, "exit kind", code))?;
            let facts = ExitFacts::new(kind, exit_value)
                .map_err(|refused| ContractBreach::does_not_decode(subject, refused))?;
            Some(facts)
        }
    };
    Ok(LostWakeUpRecord {
        worker_id,
        ended_how: seat_end,
        exit_facts,
    })
}

/// How the next wake-up records a lost inline attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostInlineEnd {
    /// The attempt ends with `seat_end` and its error code `code`.
    Recorded {
        seat_end: SeatEndCode,
        code: BuiltInCode,
    },
    /// The record names no end (a defect): the workflow run is quarantined
    /// with `WAKE_UP_END_NOT_RECORDED`.
    EndNotRecorded,
    /// The record breaks its contract. It is of a clean end (codes 1 to 6): a
    /// wake-up writes such an end only after each inline attempt that it began
    /// wrote its row. Or it holds an attempt code that no wake-up record holds
    /// (19, 20, 22, 23, 27).
    LeavesNoAttempt,
}

/// The end of an inline attempt lost in a wake-up whose record ends with
/// `record` (design 2.3 item 5): a loss or a kill keeps the code of the
/// record and its error code; a time limit of the wake-up is code 22, and an
/// engine that stopped at a database call, at a refused statement or at an
/// unreadable record is code 27. Pure.
fn lost_inline_end(record: SeatEndCode) -> LostInlineEnd {
    let same = |code: BuiltInCode| LostInlineEnd::Recorded {
        seat_end: record,
        code,
    };
    match record {
        SeatEndCode::WorkerShutdownDrainBound => same(BuiltInCode::AttemptLostAtWorkerShutdown),
        SeatEndCode::CrashedAloneInFreshChildProcess => {
            same(BuiltInCode::AttemptCrashedItsChildProcess)
        }
        SeatEndCode::WorkerLost => same(BuiltInCode::AttemptLostWithWorker),
        SeatEndCode::NotHeldByWorker => same(BuiltInCode::AttemptLostNotHeldByWorker),
        SeatEndCode::LostWithSharedChildProcess => {
            same(BuiltInCode::AttemptLostWithSharedChildProcess)
        }
        SeatEndCode::LostInReusedChildProcess => {
            same(BuiltInCode::AttemptLostWhenReusedChildProcessDied)
        }
        SeatEndCode::SeatOccupantLeaseExpired => same(BuiltInCode::AttemptLostSeatLeaseExpired),
        SeatEndCode::SeatDefect => same(BuiltInCode::AttemptLostSeatDefect),
        SeatEndCode::KilledAsNeighbourOfBlockedLoop => same(BuiltInCode::NeighbourBlockedLoop),
        SeatEndCode::KilledAsNeighbourOfStuckOccupant => same(BuiltInCode::NeighbourStuck),
        SeatEndCode::BlockedSharedEventLoop => same(BuiltInCode::TaskBlockedEventLoop),
        SeatEndCode::StuckChildKilled => same(BuiltInCode::TaskStuck),
        SeatEndCode::TimeLimitAloneInOwnCode
        | SeatEndCode::TimeLimitOnSharedSeat
        | SeatEndCode::TimeLimitInDatabaseCall => LostInlineEnd::Recorded {
            seat_end: SeatEndCode::InlineStepStoppedByWakeUpTimeLimit,
            code: BuiltInCode::InlineStepStoppedByWakeUpTimeLimit,
        },
        SeatEndCode::DatabaseCallFailed
        | SeatEndCode::DatabaseStatementRefused
        | SeatEndCode::RecordUnreadable
        | SeatEndCode::ResultRefusedByValueCodec => LostInlineEnd::Recorded {
            seat_end: SeatEndCode::InlineStepStoppedByDatabaseFailure,
            code: BuiltInCode::InlineStepStoppedByDatabaseFailure,
        },
        SeatEndCode::EndNotRecorded => LostInlineEnd::EndNotRecorded,
        SeatEndCode::Suspended
        | SeatEndCode::ReArmed
        | SeatEndCode::Yielded
        | SeatEndCode::WorkflowRunEnded
        | SeatEndCode::QuarantinedWorkflowRun
        | SeatEndCode::NewSegment
        | SeatEndCode::BodyEnded
        | SeatEndCode::StoppedAtStopRequest
        | SeatEndCode::InlineStepStoppedByWakeUpTimeLimit
        | SeatEndCode::InlineStepStoppedByDatabaseFailure
        | SeatEndCode::StoredInputUnreadable => LostInlineEnd::LeavesNoAttempt,
    }
}

/// The attempt number of a lost inline attempt and the attempts that its
/// task run allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LostAttemptCount {
    attempt: i16,
    max_attempts: i16,
}

/// Whether a lost inline attempt starts another attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostAttemptRetry {
    /// Attempts are left and the retry policy names the error code: the next
    /// attempt is due `delay` after the end.
    Retries { delay: Duration },
    /// The step ends failed with the error code of the loss.
    Ends,
}

/// Whether a lost inline attempt of `count` with the error code `code`
/// retries and after which delay: by the retry rule of a queued attempt
/// ([`admit_retry`], [`RetryRule::retry_delay`]), with
/// the retry policy of the stored options `stored_options` of its task run
/// (the task's declared `Retry`). Options that are not UTF-8 text
/// or hold no policy start no retry. Pure but for the jitter of the delay.
fn lost_attempt_retries(
    count: LostAttemptCount,
    stored_options: &[u8],
    code: BuiltInCode,
) -> LostAttemptRetry {
    let retry = stored_retry_of(stored_options);
    let admission = admit_retry(
        i32::from(count.attempt) - 1,
        i32::from(count.max_attempts) - 1,
        &retry,
        Some(code.as_str()),
    );
    match admission {
        RetryAdmission::Admitted(rule) => LostAttemptRetry::Retries {
            delay: rule.retry_delay(u32::try_from(count.attempt.max(1)).unwrap_or(1)),
        },
        RetryAdmission::RetriesSpent | RetryAdmission::NoPolicy | RetryAdmission::CodeNotListed => {
            LostAttemptRetry::Ends
        }
    }
}

/// The plan of the hooks that the end of the attempt `begun` starts, with the
/// limit key locks of its targets taken, before the end's first in-flight
/// write. `None`: the call made the step with no end hook, and nothing is read.
///
/// The begin of the call wrote the row of a new step with the end hooks of the
/// call, so the plan of a new step comes from the call. A step that an earlier
/// wake-up left open keeps the hooks of the call that made it: its plan comes
/// from its row, also when that row has no hook.
///
/// Errors: as [`read_step_hook_plan_in`]; a failed lock statement.
async fn lock_inline_step_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    deadline: WorkDeadline,
) -> Result<Option<StepHookPlan>, BrokerError> {
    let req = begun.req;
    let run = run_of(req);
    let plan = match (begun.step, &req.end_hooks) {
        (StepAtCall::New, DeclaredEndHooks::NoHooks) => return Ok(None),
        (StepAtCall::New, declared @ DeclaredEndHooks::Listed(_)) => {
            let of_the_call = (req.step_seq, declared);
            read_declared_step_hook_plan_in(tx, log, run, of_the_call, deadline).await?
        }
        (StepAtCall::OpenBefore, DeclaredEndHooks::NoHooks | DeclaredEndHooks::Listed(_)) => {
            let step = BTreeSet::from([req.step_seq]);
            read_step_hook_plan_in(tx, log, begun.steps_leaf, run, &step, deadline).await?
        }
    };
    plan.lock_limit_keys_in(tx, log, deadline).await?;
    Ok(Some(plan))
}

/// Starts the hook runs of the step `step_seq`, which the transaction ended at
/// `ended_at`, from the plan of [`lock_inline_step_hooks_in`]. A step with no
/// plan starts none.
///
/// Errors: a failed statement of a hook start.
async fn start_inline_step_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    hooks: Option<&StepHookPlan>,
    (step_seq, ended_at): (i32, DateTime<Utc>),
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    match hooks {
        None => Ok(()),
        Some(plan) => {
            let _reports = plan
                .start_for_ended_in(tx, log, &[step_seq], ended_at, deadline)
                .await?;
            Ok(())
        }
    }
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

#[cfg(test)]
mod lost_attempt_tests {
    use super::*;

    /// Stored options whose retry policy retries the loss in a shared child
    /// and the neighbour kill of a stuck occupant, twice.
    const RETRIES_TWO_LOSSES: &[u8] = br#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000,1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS","NEIGHBOUR_STUCK"]}}"#;

    /// A loss or a kill keeps the seat end of the wake-up record and its
    /// error code; a time limit of the wake-up is code 22; a failed database
    /// call of the wake-up is code 27; a record that names no end quarantines
    /// the run.
    #[test]
    fn a_lost_inline_attempt_takes_the_seat_end_of_its_wake_up_record_by_cause() {
        let same = [
            SeatEndCode::WorkerShutdownDrainBound,
            SeatEndCode::CrashedAloneInFreshChildProcess,
            SeatEndCode::WorkerLost,
            SeatEndCode::NotHeldByWorker,
            SeatEndCode::LostWithSharedChildProcess,
            SeatEndCode::LostInReusedChildProcess,
            SeatEndCode::SeatOccupantLeaseExpired,
            SeatEndCode::SeatDefect,
            SeatEndCode::KilledAsNeighbourOfBlockedLoop,
            SeatEndCode::KilledAsNeighbourOfStuckOccupant,
            SeatEndCode::BlockedSharedEventLoop,
            SeatEndCode::StuckChildKilled,
        ];
        for record in same {
            let code = record.attempt_built_in_code().expect("a loss has its code");
            assert_eq!(
                lost_inline_end(record),
                LostInlineEnd::Recorded {
                    seat_end: record,
                    code
                },
                "{record:?}"
            );
        }
        for record in [
            SeatEndCode::TimeLimitAloneInOwnCode,
            SeatEndCode::TimeLimitOnSharedSeat,
            SeatEndCode::TimeLimitInDatabaseCall,
        ] {
            assert_eq!(
                lost_inline_end(record),
                LostInlineEnd::Recorded {
                    seat_end: SeatEndCode::InlineStepStoppedByWakeUpTimeLimit,
                    code: BuiltInCode::InlineStepStoppedByWakeUpTimeLimit,
                },
                "{record:?}"
            );
        }
        for record in [
            SeatEndCode::DatabaseCallFailed,
            SeatEndCode::DatabaseStatementRefused,
            SeatEndCode::RecordUnreadable,
            SeatEndCode::ResultRefusedByValueCodec,
        ] {
            assert_eq!(
                lost_inline_end(record),
                LostInlineEnd::Recorded {
                    seat_end: SeatEndCode::InlineStepStoppedByDatabaseFailure,
                    code: BuiltInCode::InlineStepStoppedByDatabaseFailure,
                },
                "{record:?}"
            );
        }
        assert_eq!(
            lost_inline_end(SeatEndCode::EndNotRecorded),
            LostInlineEnd::EndNotRecorded
        );
    }

    /// A wake-up that ended cleanly leaves no inline attempt in flight, and a
    /// killed one has the exit facts of its child: a record that says otherwise
    /// is refused, and the refusal names the run and the wake-up.
    #[test]
    fn a_record_that_cannot_leave_a_lost_attempt_is_refused_with_its_run_and_wake_up() {
        let run = Uuid::from_u128(9);
        for (ended_how, what) in [
            (
                SeatEndCode::Suspended,
                "breaks its contract: it ended with Suspended and left an inline attempt in \
                 flight",
            ),
            (
                SeatEndCode::LostInReusedChildProcess,
                "has no exit facts for its end LostInReusedChildProcess",
            ),
        ] {
            let record = LostWakeUpRecord {
                worker_id: 3,
                ended_how,
                exit_facts: None,
            };
            let refused = lost_attempt_end(&record, run, 17).expect_err("a broken record");
            assert_eq!(
                refused.to_string(),
                format!("the record of wake-up 17 of workflow run {run} {what}")
            );
        }
    }

    /// The count of a lost attempt `attempt` of `max_attempts`.
    const fn count(attempt: i16, max_attempts: i16) -> LostAttemptCount {
        LostAttemptCount {
            attempt,
            max_attempts,
        }
    }

    /// A lost inline attempt retries only when its stored retry policy
    /// names its error code and attempts are left: an unnamed code, spent
    /// attempts, no policy and options that are not text each end the
    /// step.
    #[test]
    fn a_lost_inline_attempt_retries_only_when_its_policy_names_its_code_and_attempts_are_left() {
        let lost_shared = BuiltInCode::AttemptLostWithSharedChildProcess;
        let cases = [
            (
                count(1, 3),
                RETRIES_TWO_LOSSES,
                lost_shared,
                LostAttemptRetry::Retries {
                    delay: Duration::from_secs(1),
                },
            ),
            (
                count(1, 3),
                RETRIES_TWO_LOSSES,
                BuiltInCode::AttemptLostWithWorker,
                LostAttemptRetry::Ends,
            ),
            (
                count(3, 3),
                RETRIES_TWO_LOSSES,
                lost_shared,
                LostAttemptRetry::Ends,
            ),
            (
                count(1, 3),
                br#"{"timeout_micros": 1000000}"#.as_slice(),
                lost_shared,
                LostAttemptRetry::Ends,
            ),
            (
                count(1, 3),
                b"\xff\xfe".as_slice(),
                lost_shared,
                LostAttemptRetry::Ends,
            ),
        ];
        for (count, options, code, retry) in cases {
            assert_eq!(
                lost_attempt_retries(count, options, code),
                retry,
                "{count:?} {code:?} {}",
                String::from_utf8_lossy(options)
            );
        }
    }
}

#[cfg(test)]
mod cancel_grace_tests {
    use std::time::Duration;

    use super::cancel_grace_of;

    #[test]
    fn the_grace_of_a_stopped_body_is_the_one_of_the_stored_options_of_its_task() {
        for (options, grace) in [
            (
                br#"{"execution":"SHARED_ASYNC","cancel_grace_micros":1500000}"#.as_slice(),
                Duration::from_millis(1_500),
            ),
            (
                br#"{"execution":"SHARED_THREAD"}"#.as_slice(),
                Duration::ZERO,
            ),
            (b"not json".as_slice(), Duration::ZERO),
            (b"\xff\xfe".as_slice(), Duration::ZERO),
        ] {
            assert_eq!(
                cancel_grace_of(options),
                grace,
                "{}",
                String::from_utf8_lossy(options)
            );
        }
    }
}

#[cfg(test)]
mod attempt_timeout_tests {
    use std::future::Future;
    use std::time::{Duration, Instant};

    use tokio_util::sync::CancellationToken;

    use super::{
        run_body_in, BodyRunOutcome, EndedInlineBody, InlineAttemptBounds, InlineStepBodyError,
        WakeUpTimeLeft,
    };
    use crate::host::running_body::end_path::EndPathEntry;
    use crate::host::running_body::host_seat::HostSeatReport;
    use crate::host::running_body::run_work::{
        enter_end_path, run_cancel_signal, CancelCause, InlineAttemptScope, RunStopRequest,
    };
    use perennial_core_model::core::reported_work::STUCK_REPORT_DELAY;
    use perennial_core_model::core::task::TaskAttempt;
    use perennial_core_model::events::{AttemptNumber, MaxRetries};

    const TIMEOUT: Duration = Duration::from_secs(2);
    const GRACE: Duration = Duration::from_secs(5);
    /// How long a body that does not go on for its whole grace goes on.
    const PART_OF_THE_GRACE: Duration = Duration::from_secs(1);
    const WAKE_UP_TIME: Duration = Duration::from_secs(60);
    /// The most that a timer of the paused clock comes late.
    const TIMER_STEP: Duration = Duration::from_millis(10);

    /// Runs `body` in an attempt with [`TIMEOUT`] and the grace `cancel_grace`,
    /// in a wake-up that has [`WAKE_UP_TIME`] and that `stop` stops. Gives the
    /// end of the body, and the time to it on the paused clock.
    async fn run_to_its_end<Fut>(
        body: Fut,
        cancel_grace: Duration,
        stop: &CancellationToken,
    ) -> (EndedInlineBody, Duration)
    where
        Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send,
    {
        run_beside_its_run(body, std::future::pending(), cancel_grace, stop).await
    }

    /// As [`run_to_its_end`], in a run that asks its steps to stop when
    /// `run_asks_to_stop` ends.
    async fn run_beside_its_run<Fut>(
        body: Fut,
        run_asks_to_stop: impl Future<Output = ()>,
        cancel_grace: Duration,
        stop: &CancellationToken,
    ) -> (EndedInlineBody, Duration)
    where
        Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send,
    {
        let task_id = uuid::Uuid::new_v4();
        let work = InlineAttemptScope::new(TaskAttempt::new(
            task_id,
            task_id,
            AttemptNumber::SMALLEST,
            MaxRetries::SMALLEST,
        ));
        let time = WakeUpTimeLeft {
            limit: Instant::now() + WAKE_UP_TIME,
            stop,
        };
        let bounds = InlineAttemptBounds {
            timeout: Some(TIMEOUT),
            cancel_grace,
        };
        let started = tokio::time::Instant::now();
        let end = run_body_in(&work, body, run_asks_to_stop, &time, bounds).await;
        (end, started.elapsed())
    }

    /// Asserts that `end` is a timeout that came `after`, with `grace_left` for
    /// the work that the body left.
    fn assert_timed_out(
        (end, came_after): &(EndedInlineBody, Duration),
        after: Duration,
        grace_left: Duration,
    ) {
        assert!(
            matches!(end.outcome, BodyRunOutcome::StepTimedOut),
            "{end:?}"
        );
        assert!(
            (after..after + TIMER_STEP).contains(came_after),
            "{came_after:?} is not {after:?}"
        );
        assert!(
            end.grace_left <= grace_left && end.grace_left + TIMER_STEP >= grace_left,
            "{end:?} does not leave {grace_left:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_timed_out_body_is_dropped_when_its_cancel_grace_passed() {
        let stop = CancellationToken::new();
        let ended = run_to_its_end(std::future::pending(), GRACE, &stop).await;
        assert_timed_out(&ended, TIMEOUT + GRACE, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_timed_out_body_that_returns_in_its_grace_ends_then_with_the_timeout() {
        let stop = CancellationToken::new();
        let body = async {
            let stop_request = run_cancel_signal().expect("the body runs in its attempt");
            stop_request.cancelled().await;
            tokio::time::sleep(PART_OF_THE_GRACE).await;
            Ok::<_, InlineStepBodyError>(b"\"late\"".to_vec())
        };
        let ended = run_to_its_end(body, GRACE, &stop).await;
        assert_timed_out(
            &ended,
            TIMEOUT + PART_OF_THE_GRACE,
            GRACE - PART_OF_THE_GRACE,
        );
    }

    /// The stop of the worker in the cancel grace of a timed-out body changes
    /// nothing: the grace is short, and the drain of the worker bounds it.
    #[tokio::test(start_paused = true)]
    async fn a_worker_stop_leaves_a_timed_out_body_its_grace() {
        let stop = CancellationToken::new();
        let stops = async {
            tokio::time::sleep(TIMEOUT + PART_OF_THE_GRACE).await;
            stop.cancel();
        };
        let run = run_to_its_end(std::future::pending(), GRACE, &stop);
        let (ended, ()) = tokio::join!(run, stops);
        assert_timed_out(&ended, TIMEOUT + GRACE, Duration::ZERO);
    }

    /// The start of a seat of the host counts no time of the attempt. The timeout
    /// counts from the word that the seat is ready.
    #[tokio::test(start_paused = true)]
    async fn the_start_of_a_host_seat_does_not_count_against_the_timeout() {
        let seat_start = TIMEOUT * 5;
        let body_for = |runs: Duration| async move {
            let signal = run_cancel_signal().expect("the body runs in its attempt");
            signal.note_host_seat(HostSeatReport::Starting);
            tokio::time::sleep(seat_start).await;
            signal.note_host_seat(HostSeatReport::Ready);
            tokio::time::sleep(runs).await;
            Ok::<_, InlineStepBodyError>(b"1".to_vec())
        };
        let stop = CancellationToken::new();
        let (end, _came_after) = run_to_its_end(body_for(TIMEOUT / 2), GRACE, &stop).await;
        assert!(matches!(end.outcome, BodyRunOutcome::Ok(_)), "{end:?}");

        let too_long = TIMEOUT + PART_OF_THE_GRACE;
        let (end, _came_after) = run_to_its_end(body_for(too_long), GRACE, &stop).await;
        assert!(
            matches!(end.outcome, BodyRunOutcome::StepTimedOut),
            "{end:?}"
        );
    }

    /// The body reads the stop of the worker as a stop request, goes on, and its
    /// result counts.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_goes_on_after_a_worker_stop_keeps_its_result() {
        let stop = CancellationToken::new();
        stop.cancel();
        let body = async {
            let signal = run_cancel_signal().expect("the body runs in its attempt");
            signal.cancelled().await;
            let RunStopRequest::Requested { cause, .. } = signal.stop_request() else {
                panic!("the body sees no stop request");
            };
            assert_eq!(cause, CancelCause::WorkerDraining);
            tokio::time::sleep(PART_OF_THE_GRACE).await;
            Ok::<_, InlineStepBodyError>(b"\"done\"".to_vec())
        };
        let (end, _came_after) = run_to_its_end(body, GRACE, &stop).await;
        assert!(
            matches!(&end.outcome, BodyRunOutcome::Ok(output) if output == b"\"done\""),
            "{end:?}"
        );
    }

    /// The run asks the body to stop. The body reads the request with the cause
    /// of the run, and has its grace. What it returns then is dropped.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_returns_after_the_stop_of_its_run_leaves_its_attempt() {
        let stop = CancellationToken::new();
        let body = async {
            let signal = run_cancel_signal().expect("the body runs in its attempt");
            signal.cancelled().await;
            let RunStopRequest::Requested { cause, .. } = signal.stop_request() else {
                panic!("the body sees no stop request");
            };
            assert_eq!(cause, CancelCause::WorkflowEnding);
            tokio::time::sleep(PART_OF_THE_GRACE).await;
            Ok::<_, InlineStepBodyError>(b"\"late\"".to_vec())
        };
        let asks = tokio::time::sleep(PART_OF_THE_GRACE);
        let (end, came_after) = run_beside_its_run(body, asks, GRACE, &stop).await;
        assert!(
            matches!(end.outcome, BodyRunOutcome::LeftAtRunStop),
            "{end:?}"
        );
        assert!(came_after < PART_OF_THE_GRACE * 2 + TIMER_STEP);
    }

    /// A body that does not look at the stop request of its run is dropped when
    /// its grace passed, and its later timeout changes nothing.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_goes_on_after_the_stop_of_its_run_is_dropped_after_its_grace() {
        let stop = CancellationToken::new();
        let asks = tokio::time::sleep(PART_OF_THE_GRACE);
        let body = std::future::pending();
        let (end, came_after) = run_beside_its_run(body, asks, GRACE, &stop).await;
        assert!(
            matches!(end.outcome, BodyRunOutcome::LeftAtRunStop),
            "{end:?}"
        );
        let expected = PART_OF_THE_GRACE + GRACE;
        assert!(
            (expected..expected + TIMER_STEP).contains(&came_after),
            "{came_after:?} is not {expected:?}"
        );
    }

    /// A body that stops for the stop of its worker leaves its attempt; one that
    /// got no stop request fails.
    #[tokio::test(start_paused = true)]
    async fn a_body_leaves_its_attempt_only_at_a_worker_stop() {
        for stopped in [true, false] {
            let stop = CancellationToken::new();
            if stopped {
                stop.cancel();
            }
            let body = async { Err(InlineStepBodyError::StopRequested) };
            let (end, _came_after) = run_to_its_end(body, GRACE, &stop).await;
            let left = matches!(end.outcome, BodyRunOutcome::LeftAtWorkerStop);
            assert_eq!(left, stopped, "{end:?}");
        }
    }

    /// The grace of the task is longer than the wake-up: the body is dropped so
    /// early that a cancelled body stops before the time limit of the wake-up.
    #[tokio::test(start_paused = true)]
    async fn the_grace_of_a_timed_out_body_ends_before_the_time_limit_of_its_wake_up() {
        let stop = CancellationToken::new();
        let longer_than_the_wake_up = WAKE_UP_TIME * 10;
        let (end, came_after) =
            run_to_its_end(std::future::pending(), longer_than_the_wake_up, &stop).await;
        assert!(
            matches!(end.outcome, BodyRunOutcome::StepTimedOut),
            "{end:?}"
        );
        assert!(
            came_after > WAKE_UP_TIME / 2,
            "the body had no grace: {came_after:?}"
        );
        assert!(
            came_after < WAKE_UP_TIME - STUCK_REPORT_DELAY + TIMER_STEP,
            "the body went on up to the limit of its wake-up: {came_after:?}"
        );
    }

    /// The value of a body is encoded in the end path of its attempt, for longer
    /// than the timeout: the body returned in time, so its result counts.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_returned_before_its_timeout_keeps_its_result() {
        let stop = CancellationToken::new();
        let body = async {
            assert_eq!(enter_end_path(), Ok(EndPathEntry::Latched));
            tokio::time::sleep(TIMEOUT * 2).await;
            Ok::<_, InlineStepBodyError>(b"\"in time\"".to_vec())
        };
        let (end, _came_after) = run_to_its_end(body, GRACE, &stop).await;
        assert!(
            matches!(&end.outcome, BodyRunOutcome::Ok(output) if output == b"\"in time\""),
            "{end:?}"
        );
    }
}

#[cfg(test)]
mod claim_time_tests {
    use super::step_attempt_claimed_at;
    use chrono::{TimeZone, Utc};

    #[test]
    fn the_first_attempt_is_claimed_with_the_wake_up_and_a_retry_when_it_begins() {
        let wake_up_claimed_at = Utc.timestamp_opt(1_000, 0).single().expect("instant");
        // The recovery of the lost attempt 1 ended it after the claim of this
        // wake-up; attempt 2 began after that end.
        let began_at = Utc.timestamp_opt(1_001, 0).single().expect("instant");
        assert_eq!(
            step_attempt_claimed_at(1, wake_up_claimed_at, began_at),
            wake_up_claimed_at
        );
        assert_eq!(
            step_attempt_claimed_at(2, wake_up_claimed_at, began_at),
            began_at
        );
        assert_eq!(
            step_attempt_claimed_at(7, wake_up_claimed_at, began_at),
            began_at
        );
    }
}

#[cfg(test)]
mod attempt_facts_tests {
    use super::{step_attempt_facts, StepAttemptFactsRefused};

    /// The attempt facts of a step read their stored numbers; a number below
    /// its bound is refused, never read as attempt 1 or zero retries.
    #[test]
    fn the_attempt_facts_of_a_step_are_its_numbers_and_a_number_below_its_bound_is_refused() {
        let (attempt, retries) = step_attempt_facts(3, 5).expect("in bounds");
        assert_eq!((attempt.get(), retries.get()), (3, 4));
        assert_eq!(
            step_attempt_facts(0, 5).expect_err("attempt 0"),
            StepAttemptFactsRefused::AttemptBelowOne { attempt: 0 }
        );
        assert_eq!(
            step_attempt_facts(-4, 5).expect_err("a negative attempt"),
            StepAttemptFactsRefused::AttemptBelowOne { attempt: -4 }
        );
        assert_eq!(
            step_attempt_facts(1, 0).expect_err("no attempts allowed"),
            StepAttemptFactsRefused::MaxAttemptsBelowOne { max_attempts: 0 }
        );
        for (attempt, max_attempts) in [(0, 5), (1, 0)] {
            let err = super::checked_step_attempt_facts(uuid::Uuid::nil(), attempt, max_attempts)
                .expect_err("out-of-bounds attempt facts return an error, not a panic");
            assert!(
                matches!(
                    err,
                    super::DurableBodyError::Broker(super::BrokerError::ReadContract(_))
                ),
                "{err:?}"
            );
        }
    }
}

#[cfg(test)]
mod zero_copy_end_tests {
    use super::*;
    use chrono::TimeZone;
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    fn sample_request() -> InlineStepRequest {
        InlineStepRequest {
            workflow_run_id: Uuid::nil(),
            root_workflow_run_id: Uuid::nil(),
            retention_class_id: 1,
            worker_id: 7,
            claim_generation: 3,
            wake_up_claimed_at: Utc.timestamp_opt(1_700_000_000, 0).single().expect("ts"),
            segment: 0,
            step_seq: 4,
            next_ended_rank: 1,
            task_name: "demo.inline".to_owned(),
            task: ListedTask {
                task_name_id: 11,
                options_id: 12,
                stored_options: Vec::new(),
            },
            plain_input: Vec::new(),
            encoded_input: Vec::new(),
            input_digest: Uuid::nil(),
            config: InlineStepConfig::default(),
            stored_value_limit: 1_048_576,
            trace_id: None,
            trace_carrier: None,
            root_origin: AttemptOrigin::SentByCaller,
            end_hooks: DeclaredEndHooks::NoHooks,
        }
    }

    fn sample_begun(req: &InlineStepRequest, step: StepAtCall) -> BegunInlineAttempt<'_> {
        BegunInlineAttempt {
            req,
            step,
            run_leaf: "runs",
            steps_leaf: "steps",
            outcomes_leaf: "outcomes",
            ends_leaf: "ends",
            sup_leaf: "sup",
            task_run_id: Uuid::nil(),
            task_name_id: req.task.task_name_id,
            attempt: 1,
            began_at: req.wake_up_claimed_at,
        }
    }

    #[test]
    fn inline_succeeded_moves_plain_and_stored_without_copy() {
        let req = sample_request();
        let begun = sample_begun(&req, StepAtCall::New);
        let result = InlineResult {
            plain: vec![b'p'; 64 * 1024],
            stored: vec![b's'; 64 * 1024],
        };
        let plain_ptr = result.plain.as_ptr();
        let stored_ptr = result.stored.as_ptr();

        let before = alloc_count_of_this_thread();
        let outcome = begun.succeeded(result, req.wake_up_claimed_at, 9);
        let allocs = alloc_count_of_this_thread() - before;

        assert_eq!(
            allocs, 0,
            "begun.succeeded must move both buffers with 0 allocs"
        );
        match outcome {
            InlineStepOutcome::Succeeded {
                plain_output,
                stored_envelope,
                ended_rank,
                ..
            } => {
                assert_eq!(plain_output.as_ptr(), plain_ptr);
                assert_eq!(stored_envelope.as_ptr(), stored_ptr);
                assert_eq!(ended_rank, 9);
            }
            other => panic!("expected Succeeded, got {other:?}"),
        }
    }

    #[test]
    fn inline_failed_moves_the_failure_and_copies_only_its_code_and_message() {
        let req = sample_request();
        let begun = sample_begun(&req, StepAtCall::New);
        let failure = InlineFailure {
            cause: InlineFailureCause::BodyEnded,
            error_code: ErrorCodeText::engine_written("BOOM"),
            error_message: Some("m".repeat(64 * 1024)),
            error_data: Some(RecordedErrorData {
                plain: vec![b'd'; 64 * 1024],
                stored: vec![b'e'; 64 * 1024],
            }),
            after: AfterFailure::EndStep,
        };
        let stored_ptr = failure.error_data.as_ref().expect("data").stored.as_ptr();
        let msg_ptr = failure.error_message.as_ref().expect("msg").as_ptr();
        let plain_ptr = failure.error_data.as_ref().expect("data").plain.as_ptr();

        let before = alloc_count_of_this_thread();
        let outcome = begun.failed(failure, req.wake_up_claimed_at, 12);
        let allocs = alloc_count_of_this_thread() - before;

        // The code twice, the stored message (its text, then its bound), and the holder
        // of the shared data.
        assert!(
            allocs <= 5,
            "begun.failed copies more than the code and the message ({allocs})"
        );
        match outcome {
            InlineStepOutcome::Failed {
                error_code,
                error_message,
                error_data,
                stored_error,
                ended_rank,
                ..
            } => {
                assert_eq!(error_code, "BOOM");
                assert_eq!(error_message.as_deref().expect("msg").as_ptr(), msg_ptr);
                assert_eq!(error_data.as_deref().expect("data").as_ptr(), plain_ptr);
                assert_eq!(stored_error.data.expect("data").as_ptr(), stored_ptr);
                assert_eq!(ended_rank, 12);
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[test]
    fn new_step_retry_skips_envelope_and_hook_locks() {
        let req = sample_request();
        let new_step = sample_begun(&req, StepAtCall::New);
        let open_step = sample_begun(&req, StepAtCall::OpenBefore);

        let retrying = InlineFailure::of_built_in(
            InlineFailureCause::BodyEnded,
            BuiltInCode::UnhandledException,
            "transient".to_owned(),
            AfterFailure::RetryAfter(Duration::from_secs(5)),
        );
        let terminal = InlineFailure::of_built_in(
            InlineFailureCause::BodyEnded,
            BuiltInCode::UnhandledException,
            "fatal".to_owned(),
            AfterFailure::EndStep,
        );

        assert!(!failure_may_end_step(&new_step, &retrying));
        assert!(failure_may_end_step(&new_step, &terminal));
        assert!(failure_may_end_step(&open_step, &retrying));
    }
}
