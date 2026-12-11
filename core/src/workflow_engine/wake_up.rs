//! Workflow wake-up queue lifecycle operations: claim, begin, leaf-named
//! context loading, suspend/re-arm/yield/unhosted release, fresh-process
//! confirmation, blamed-crash quarantine vs transient-DB error accounting,
//! and lost-reply / reconnect reconciliation.
//!
//! Design invariants:
//! - Claimed wake-ups carry no wall-clock database lease; liveness is enforced
//!   by worker beats, dead-worker reaping, reconnect reconciliation via
//!   `horsies_wake_up_queue_claimed_by_worker`, and child-process seat-occupant
//!   leases.
//! - Every workflow-run leaf read names BOTH primary-key columns (`id` and
//!   `retention_class_id`) and handles missing leaves (`42P01`) explicitly.
//! - Blamed seat ends (`8`, `9`, `13`, `14`) increment `wake_up_crash_count`,
//!   latch `wake_up_placement = 2`, and quarantine the run with
//!   `QuarantineReason::WakeUpCrashLimitReached` once the configured
//!   `wake_up_crash_limit` is reached (preserving any run deadline/end-window
//!   timer on the isolated route for states `3` and `6`).
//! - Transient database, connection, lock, and statement-timeout errors NEVER
//!   increment `wake_up_crash_count`.

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

pub use crate::broker::claims::{
    claim_wake_ups, ClaimWakeUpsOutcome, ClaimWakeUpsRequest, ClaimedWakeUp, SkippedWorkflowRunIds,
    TooManySkippedWorkflowRuns, WakeUpClaimRouteInput, MAX_SKIPPED_WORKFLOW_RUN_IDS,
};
use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, first_row, one_row, query_in, query_on, query_unnamed_in,
    query_unnamed_on, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
pub use crate::broker::expiry_and_orphans::{
    run_wake_up_deadline_pass, run_workflow_arrival_pass, WakeUpDeadlinePassReport,
};
use crate::broker::registries::WorkflowForm;
use crate::catalog::{ChildProcessExitKind, SeatEndCode, WorkflowRunState};
use crate::core::defaults::{
    DEFAULT_WAKE_UP_LINGER_MS, DEFAULT_WAKE_UP_TIME_LIMIT_MS, DEFAULT_WAKE_UP_TIME_SLICE_MS,
};
use crate::db::{CorePool, IsolationLevel, ParameterType, TypedStatement};

/// Default cooperative cancel grace window for a wake-up turn (5 s).
pub const DEFAULT_WAKE_UP_CANCEL_GRACE_MS: u64 = 5_000;

// ---------------------------------------------------------------------------
// Prepared SQL statements
// ---------------------------------------------------------------------------

static CALL_ARM_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_call_arm_wake_up",
    "SELECT horsies.horsies_arm_wake_up($1, $2, $3, $4, $5, $6, $7) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Uuid,
    ],
);

static CALL_BEGIN_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_call_begin_wake_up",
    "SELECT \
         begin_status, \
         began_at, \
         run_state, \
         workflow_version_id, \
         pending_version_id, \
         form, \
         wake_up_placement, \
         wake_up_crash_count, \
         wake_up_suspect_count, \
         ended_at, \
         deadline, \
         end_window_ends_at, \
         had_older_running_defect \
     FROM horsies.horsies_begin_wake_up($1, $2, $3, $4, $5, $6)",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int4Array,
        ParameterType::Int2,
    ],
);

static CALL_RELEASE_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_call_release_wake_up",
    "SELECT horsies.horsies_release_wake_up( \
         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11 \
     ) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
    ],
);

static CALL_RELEASE_UNREACHED_CONFIRMATION: TypedStatement = TypedStatement::new(
    "wake_up_call_release_unreached_confirmation",
    "SELECT horsies.horsies_release_unreached_confirmation($1, $2, $3, $4) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static CALL_KEEP_FOR_FRESH_CONFIRMATION: TypedStatement = TypedStatement::new(
    "wake_up_call_keep_for_fresh_confirmation",
    "SELECT keep_status, new_claim_generation \
     FROM horsies.horsies_keep_wake_up_for_fresh_confirmation($1, $2, $3, $4, $5, $6, $7)",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int4,
    ],
);

static LOAD_WORKFLOW_INBOX: TypedStatement = TypedStatement::new(
    "wake_up_load_workflow_inbox",
    "SELECT \
         seq, \
         kind, \
         step_seq, \
         outcome_kind, \
         signal_seq, \
         command, \
         ending_task_policy, \
         other_run_id, \
         fact_kind \
     FROM horsies.horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
     ORDER BY seq ASC",
    &[ParameterType::Uuid],
);

static LOAD_WORKFLOW_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "wake_up_load_workflow_open_waits",
    "SELECT step_seq, kind, due_at \
     FROM horsies.horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

static LOAD_WORKFLOW_READY_STEPS: TypedStatement = TypedStatement::new(
    "wake_up_load_workflow_ready_steps",
    "SELECT step_seq \
     FROM horsies.horsies_workflow_run_ready_steps \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

static CALL_COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "wake_up_commit_waits_for_replication",
    "SELECT horsies.horsies_commit_waits_for_replication() AS waited",
    &[],
);

static PROBE_WAKE_UP_QUEUE_ROW: TypedStatement = TypedStatement::new(
    "wake_up_probe_queue_row",
    "SELECT state, worker_id, claim_generation \
     FROM horsies.horsies_wake_up_queue \
     WHERE workflow_run_id = $1",
    &[ParameterType::Uuid],
);

static LIST_WORKER_CLAIMED_WAKE_UPS: TypedStatement = TypedStatement::new(
    "wake_up_list_worker_claimed",
    "SELECT workflow_run_id, retention_class_id, claim_generation \
     FROM horsies.horsies_wake_up_queue \
     WHERE worker_id = $1 \
     ORDER BY workflow_run_id",
    &[ParameterType::Int4],
);

// ---------------------------------------------------------------------------
// Policy & configuration validation
// ---------------------------------------------------------------------------

/// Validation error returned when building a [`WakeUpPolicy`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WakeUpPolicyError {
    #[error("wake_up_crash_limit must be at least 1, got {0}")]
    CrashLimitNotPositive(i16),
    #[error("wake_up_time_slice must be greater than zero")]
    TimeSliceZero,
    #[error("cancel_grace must be greater than zero")]
    CancelGraceZero,
    #[error(
        "wake_up_time_limit ({time_limit:?}) must be strictly greater than \
         wake_up_time_slice ({time_slice:?}) + wake_up_linger ({linger:?})"
    )]
    TimeLimitTooShort {
        time_limit: Duration,
        time_slice: Duration,
        linger: Duration,
    },
}

/// Validated wake-up timing and crash-limit policy for a worker.
///
/// `wake_up_crash_limit` has no implicit silent disablement: callers supply an
/// explicit positive limit (`>= 1`), and `wake_up_time_limit` must strictly
/// exceed `wake_up_time_slice + wake_up_linger`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpPolicy {
    pub wake_up_time_limit: Duration,
    pub wake_up_time_slice: Duration,
    pub wake_up_linger: Duration,
    pub cancel_grace: Duration,
    pub wake_up_crash_limit: i16,
}

impl WakeUpPolicy {
    /// Constructs a [`WakeUpPolicy`] using locked engine timing defaults and
    /// an explicit positive `wake_up_crash_limit`.
    pub fn with_crash_limit(wake_up_crash_limit: i16) -> Result<Self, WakeUpPolicyError> {
        Self::new(
            Duration::from_millis(DEFAULT_WAKE_UP_TIME_LIMIT_MS),
            Duration::from_millis(DEFAULT_WAKE_UP_TIME_SLICE_MS),
            Duration::from_millis(DEFAULT_WAKE_UP_LINGER_MS),
            Duration::from_millis(DEFAULT_WAKE_UP_CANCEL_GRACE_MS),
            wake_up_crash_limit,
        )
    }

    /// Constructs and validates an explicit [`WakeUpPolicy`].
    pub fn new(
        wake_up_time_limit: Duration,
        wake_up_time_slice: Duration,
        wake_up_linger: Duration,
        cancel_grace: Duration,
        wake_up_crash_limit: i16,
    ) -> Result<Self, WakeUpPolicyError> {
        if wake_up_crash_limit < 1 {
            return Err(WakeUpPolicyError::CrashLimitNotPositive(
                wake_up_crash_limit,
            ));
        }
        if wake_up_time_slice.is_zero() {
            return Err(WakeUpPolicyError::TimeSliceZero);
        }
        if cancel_grace.is_zero() {
            return Err(WakeUpPolicyError::CancelGraceZero);
        }
        let budget = wake_up_time_slice.saturating_add(wake_up_linger);
        if wake_up_time_limit <= budget {
            return Err(WakeUpPolicyError::TimeLimitTooShort {
                time_limit: wake_up_time_limit,
                time_slice: wake_up_time_slice,
                linger: wake_up_linger,
            });
        }
        Ok(Self {
            wake_up_time_limit,
            wake_up_time_slice,
            wake_up_linger,
            cancel_grace,
            wake_up_crash_limit,
        })
    }
}

// ---------------------------------------------------------------------------
// Public request & outcome types
// ---------------------------------------------------------------------------

/// Outcome of [`arm_wake_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArmWakeUpOutcome {
    Armed,
    Updated,
    AlreadyArmed,
    AlreadyClaimed,
    ParkedForLimit,
}

/// Parameters for [`begin_wake_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginWakeUpRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    /// Optional set of workflow version ids served by this worker. When set,
    /// a run whose active or pending version is not served is released back to
    /// that version's claim route without starting its body.
    pub served_version_ids: Option<Vec<i32>>,
    /// Optional crash-limit guard checked defensively before starting a wake-up.
    pub crash_limit: Option<i16>,
}

/// Metadata returned when a wake-up has begun (freshly or idempotently).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BegunWakeUp {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub began_at: DateTime<Utc>,
    pub run_state: WorkflowRunState,
    pub workflow_version_id: i32,
    pub pending_version_id: Option<i32>,
    pub form: WorkflowForm,
    pub wake_up_placement: i16,
    pub wake_up_crash_count: i16,
    pub wake_up_suspect_count: i16,
    pub deadline: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    /// True when the previous wake-up had left `wake_up_state = 2` unrecorded
    /// and this `begin` closed it with `SeatEndCode::EndNotRecorded` (`15`).
    pub had_older_running_defect: bool,
}

/// Closed-set outcome of [`begin_wake_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeginWakeUpOutcome {
    /// Transitioned `wake_up_state 1 -> 2` in this transaction.
    Begun(BegunWakeUp),
    /// Already begun by this `(worker_id, claim_generation)`; replication wait
    /// enforced before returning so lost begin replies recover cleanly.
    AlreadyBegun(BegunWakeUp),
    /// Workflow run was already terminal (`state 7..=10`); stale wake-up entry
    /// deleted and permits returned.
    EndedOwedE2 {
        run_state: WorkflowRunState,
        ended_at: Option<DateTime<Utc>>,
    },
    /// Workflow run is in a stopped quarantined state (`3`, `5`, `6`) with no
    /// expired timer; entry re-armed to timer or deleted and permits returned.
    StoppedNoWakeUp { run_state: WorkflowRunState },
    /// Workflow run met or exceeded `crash_limit` before running and was
    /// quarantined with `QuarantineReason::WakeUpCrashLimitReached`.
    QuarantinedAtCrashLimit { run_state: WorkflowRunState },
    /// Run's target version is not in `served_version_ids`; entry moved to
    /// that version's route and permits returned.
    ReleasedToVersionRoute { target_version_id: i32 },
    /// Entry was absent or no longer claimed by `(worker_id, claim_generation)`.
    LostClaim,
    /// Workflow run row or its leaf partition does not exist.
    RunAbsent,
    /// A newer generation had already begun or another worker owns the generation.
    Defect,
}

/// One pending item in `horsies_workflow_run_inbox`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpInboxItem {
    pub seq: i64,
    pub kind: i16,
    pub step_seq: Option<i32>,
    pub outcome_kind: Option<i16>,
    pub signal_seq: Option<i64>,
    pub command: Option<i16>,
    pub ending_task_policy: Option<i16>,
    pub other_run_id: Option<Uuid>,
    pub fact_kind: Option<i16>,
}

/// One open wait entry in `horsies_workflow_run_open_waits`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpOpenWait {
    pub step_seq: i32,
    pub kind: i16,
    pub due_at: Option<DateTime<Utc>>,
}

/// Loaded workflow run context read from the exact `horsies_workflow_runs` leaf
/// plus pending inbox, open waits, and ready steps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpContext {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub workflow_version_id: i32,
    pub pending_version_id: Option<i32>,
    pub state: WorkflowRunState,
    pub form: WorkflowForm,
    pub input: Vec<u8>,
    pub open_steps: i32,
    pub failed_steps: i32,
    pub next_ended_rank: i32,
    pub segment: Option<i32>,
    pub segment_first_seq: Option<i32>,
    pub build_stage: Option<i16>,
    pub shape_id: Option<i32>,
    pub wake_up_state: i16,
    pub wake_up_generation: Option<i64>,
    pub wake_up_began_at: Option<DateTime<Utc>>,
    pub wake_up_worker_id: Option<i32>,
    pub wake_up_crash_count: i16,
    pub wake_up_suspect_count: i16,
    pub wake_up_placement: i16,
    pub deadline: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub inbox: Vec<WakeUpInboxItem>,
    pub open_waits: Vec<WakeUpOpenWait>,
    pub ready_step_seqs: Vec<i32>,
}

/// Outcome of [`load_wake_up_context`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeUpContextOutcome {
    Loaded(Box<WakeUpContext>),
    RunAbsent,
    MissingLeaf { leaf_name: String },
}

/// Child-process exit facts attached to seat-end codes that require them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpExitFacts {
    pub exit_kind: ChildProcessExitKind,
    pub exit_value: Option<i32>,
}

impl WakeUpExitFacts {
    /// Builds validated exit facts matching `horsies_workflow_run_wake_ups_exit_by_seat_end`.
    pub fn new(
        exit_kind: ChildProcessExitKind,
        exit_value: Option<i32>,
    ) -> Result<Self, BrokerError> {
        if exit_kind.requires_exit_value() != exit_value.is_some() {
            return Err(BrokerError::ClaimContract(format!(
                "invalid exit_value {exit_value:?} for exit_kind {}",
                exit_kind.as_str()
            )));
        }
        Ok(Self {
            exit_kind,
            exit_value,
        })
    }

    pub const fn os_signal(signal: i32) -> Self {
        Self {
            exit_kind: ChildProcessExitKind::OsSignal,
            exit_value: Some(signal),
        }
    }

    pub const fn exit_code(code: i32) -> Self {
        Self {
            exit_kind: ChildProcessExitKind::ExitCode,
            exit_value: Some(code),
        }
    }

    pub const fn core_stopped(code: i32) -> Self {
        Self {
            exit_kind: ChildProcessExitKind::CoreStopped,
            exit_value: Some(code),
        }
    }

    pub const fn protocol_violation() -> Self {
        Self {
            exit_kind: ChildProcessExitKind::ProtocolViolation,
            exit_value: None,
        }
    }

    pub const fn not_seen() -> Self {
        Self {
            exit_kind: ChildProcessExitKind::NotSeen,
            exit_value: None,
        }
    }
}

/// Outcome returned by `horsies_release_wake_up` wrappers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpReleaseOutcome {
    /// Entry deleted from `horsies_wake_up_queue` and permits returned (clean suspend with no pending work).
    Suspended,
    /// Entry moved back to waiting (`state = 1`) and permits returned.
    Released,
    /// Run quarantined with `QuarantineReason::WakeUpCrashLimitReached` and permits returned.
    Quarantined,
    /// Run was already terminal (`state 7..=10`); stale entry deleted and permits returned.
    AlreadyEnded,
    /// Claim fence did not match `(worker_id, claim_generation)`.
    LostClaim,
    /// Entry was already absent from `horsies_wake_up_queue`.
    WakeUpAbsent,
    /// Workflow run row or leaf was absent.
    RunAbsent,
    /// Newer generation had already begun or another worker held the same generation.
    Defect,
}

/// Parameters for [`suspend_wake_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuspendWakeUpRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub steps_recorded: i32,
    /// Optional future timer (e.g., sleep / wait / run deadline). When `None`
    /// and no inbox or ready steps exist, the entry is deleted.
    pub next_due_at: Option<DateTime<Utc>>,
    pub next_route_id: Option<i32>,
}

/// Parameters for [`rearm_wake_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RearmWakeUpRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub steps_recorded: i32,
    pub next_due_at: DateTime<Utc>,
    pub next_route_id: Option<i32>,
}

/// Parameters for [`yield_wake_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct YieldWakeUpRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub steps_recorded: i32,
    pub next_route_id: Option<i32>,
}

/// Parameters for [`keep_wake_up_for_fresh_confirmation`] (`SeatEndCode::LostInReusedChildProcess`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreshConfirmationRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub exit: WakeUpExitFacts,
    pub steps_recorded: i32,
}

/// Outcome of [`keep_wake_up_for_fresh_confirmation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreshConfirmationOutcome {
    /// Entry kept in `state = 2` with permits held and a new `claim_generation`
    /// so the worker immediately runs the wake-up alone in a fresh child process.
    Kept {
        new_claim_generation: i64,
    },
    AlreadyEnded,
    LostClaim,
    RunAbsent,
}

/// Classification of a wake-up failure passed to [`record_wake_up_crash_or_quarantine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeUpFailureKind {
    /// Certain culprit crash (`8`, `9`, `13`, `14`): increments
    /// `wake_up_crash_count`, latches `wake_up_placement = 2`, and quarantines
    /// once `wake_up_crash_count >= crash_limit`.
    BlamedCrash {
        ended_how: SeatEndCode,
        exit: Option<WakeUpExitFacts>,
        steps_recorded: i32,
        next_due_at: Option<DateTime<Utc>>,
        next_route_id: Option<i32>,
    },
    /// Unblamed seat end (`7`, `10`, `11`, `12`, `17`, `18`, `21`, `24`, `25`):
    /// NEVER increments `wake_up_crash_count`.
    UnblamedSeatEnd {
        ended_how: SeatEndCode,
        exit: Option<WakeUpExitFacts>,
        steps_recorded: i32,
        next_due_at: Option<DateTime<Utc>>,
        next_route_id: Option<i32>,
    },
    /// Transient database, connection, lock, or statement-timeout failure:
    /// recorded as unblamed `SeatEndCode::TimeLimitInDatabaseCall` (`18`) and
    /// NEVER increments `wake_up_crash_count`.
    TransientDatabaseError {
        steps_recorded: i32,
        retry_due_at: Option<DateTime<Utc>>,
    },
}

/// Parameters for [`record_wake_up_crash_or_quarantine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpCrashRecordRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub crash_limit: i16,
    pub failure: WakeUpFailureKind,
}

/// Result of reconciling an ambiguous / lost commit reply for one wake-up generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LostReplyResolution {
    /// The wake-up generation already settled (its wake-up fact row exists or
    /// the run is already terminal). Re-issuing the commit is unnecessary.
    AlreadySettled {
        wake_up_ended_how: Option<SeatEndCode>,
        run_state: WorkflowRunState,
        run_ended_at: Option<DateTime<Utc>>,
    },
    /// The commit rolled back; `(worker_id, claim_generation)` still holds the
    /// begun wake-up and may safely re-issue the final suspend/release/end.
    StillClaimedAndBegun {
        began_at: DateTime<Utc>,
        run_state: WorkflowRunState,
    },
    /// The entry is still claimed by `(worker_id, claim_generation)` but has
    /// not begun (`wake_up_state != 2` for this generation).
    StillClaimedNotBegun { run_state: WorkflowRunState },
    /// Another worker or generation now owns the entry (or the entry was moved).
    ClaimLostOrReclaimed {
        run_state: WorkflowRunState,
        current_wake_up_generation: Option<i64>,
    },
    /// Workflow run row does not exist in its leaf.
    RunAbsent,
    /// Workflow run leaf partition does not exist (`42P01`).
    MissingLeaf { leaf_name: String },
}

/// Summary returned by [`reconcile_worker_claimed_wake_ups`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconciledWorkerWakeUps {
    /// Claimed wake-up rows still hosted locally and left untouched.
    pub kept_hosted: usize,
    /// Unhosted claimed wake-up rows released back to `state = 1` (or dropped if ended).
    pub released_unhosted: usize,
    /// Unhosted claimed wake-up rows that had already changed before release.
    pub skipped: usize,
}

// ---------------------------------------------------------------------------
// Transient DB error classification
// ---------------------------------------------------------------------------

/// Returns `true` when `err` is a transient database, connection, lock-wait,
/// serialization, or statement-timeout failure that MUST NOT increment
/// `wake_up_crash_count`.
pub fn is_transient_wake_up_db_error(err: &BrokerError) -> bool {
    err.is_retryable()
}

// ---------------------------------------------------------------------------
// Internal decoding helpers
// ---------------------------------------------------------------------------

fn decode_workflow_run_state(
    statement: &'static str,
    code: i16,
) -> Result<WorkflowRunState, BrokerError> {
    WorkflowRunState::from_db_code(code).ok_or_else(|| {
        RowDecodeError::Shape {
            statement,
            reason: format!("unknown workflow run state code {code}"),
        }
        .into()
    })
}

fn decode_workflow_form(statement: &'static str, code: i16) -> Result<WorkflowForm, BrokerError> {
    WorkflowForm::from_i16(code).map_err(|_| {
        RowDecodeError::Shape {
            statement,
            reason: format!("unknown workflow form code {code}"),
        }
        .into()
    })
}

fn decode_release_outcome(raw: &str) -> Result<WakeUpReleaseOutcome, BrokerError> {
    match raw {
        "SUSPENDED" => Ok(WakeUpReleaseOutcome::Suspended),
        "RELEASED" => Ok(WakeUpReleaseOutcome::Released),
        "QUARANTINED" => Ok(WakeUpReleaseOutcome::Quarantined),
        "ALREADY_ENDED" => Ok(WakeUpReleaseOutcome::AlreadyEnded),
        "LOST_CLAIM" => Ok(WakeUpReleaseOutcome::LostClaim),
        "WAKE_UP_ABSENT" => Ok(WakeUpReleaseOutcome::WakeUpAbsent),
        "RUN_ABSENT" => Ok(WakeUpReleaseOutcome::RunAbsent),
        "DEFECT" => Ok(WakeUpReleaseOutcome::Defect),
        other => Err(RowDecodeError::Shape {
            statement: CALL_RELEASE_WAKE_UP.name(),
            reason: format!("unknown horsies_release_wake_up status {other:?}"),
        }
        .into()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn invoke_release_wake_up(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
    ended_how: SeatEndCode,
    exit: Option<WakeUpExitFacts>,
    steps_recorded: i32,
    next_due_at: Option<DateTime<Utc>>,
    next_route_id: Option<i32>,
    crash_limit: Option<i16>,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    if !ended_how.is_wake_up_code() {
        return Err(BrokerError::ClaimContract(format!(
            "seat end code {} is not valid for workflow wake-ups",
            ended_how.as_str()
        )));
    }
    if ended_how.requires_exit_facts() && exit.is_none() {
        return Err(BrokerError::ClaimContract(format!(
            "seat end code {} requires child exit facts",
            ended_how.as_str()
        )));
    }
    if !ended_how.allows_exit_facts() && exit.is_some() {
        return Err(BrokerError::ClaimContract(format!(
            "seat end code {} forbids child exit facts",
            ended_how.as_str()
        )));
    }
    if let Some(facts) = exit {
        let _ = WakeUpExitFacts::new(facts.exit_kind, facts.exit_value)?;
    }

    let ended_how_code = ended_how.to_db_code();
    let exit_kind_code = exit.map(|f| f.exit_kind.to_db_code());
    let exit_value = exit.and_then(|f| f.exit_value);
    let steps = steps_recorded.max(0);

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RELEASE_WAKE_UP, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let stmt = CALL_RELEASE_WAKE_UP
        .bind()
        .value(&workflow_run_id)
        .value(&retention_class_id)
        .value(&worker_id)
        .value(&claim_generation)
        .value(&ended_how_code)
        .value(&exit_kind_code)
        .value(&exit_value)
        .value(&steps)
        .value(&next_due_at)
        .value(&next_route_id)
        .value(&crash_limit)
        .finish();
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RELEASE_WAKE_UP)?;
    let status: String = column(&row, &CALL_RELEASE_WAKE_UP, "status")?;
    tx.commit(deadline).await?;
    decode_release_outcome(&status)
}

// ---------------------------------------------------------------------------
// Public SQL-backed wake-up operations
// ---------------------------------------------------------------------------

/// Arms or updates a waiting wake-up queue entry via `horsies_arm_wake_up`.
#[allow(clippy::too_many_arguments)]
pub async fn arm_wake_up(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    route_id: i32,
    priority: i16,
    due_at: DateTime<Utc>,
    run_limit: Option<(i32, Uuid)>,
) -> Result<ArmWakeUpOutcome, BrokerError> {
    let run_limit_id = run_limit.map(|(id, _)| id);
    let limit_key_digest = run_limit.map(|(_, digest)| digest);
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_ARM_WAKE_UP, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let stmt = CALL_ARM_WAKE_UP
        .bind()
        .value(&workflow_run_id)
        .value(&retention_class_id)
        .value(&route_id)
        .value(&priority)
        .value(&due_at)
        .value(&run_limit_id)
        .value(&limit_key_digest)
        .finish();
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_ARM_WAKE_UP)?;
    let status: String = column(&row, &CALL_ARM_WAKE_UP, "status")?;
    tx.commit(deadline).await?;

    match status.as_str() {
        "ARMED" => Ok(ArmWakeUpOutcome::Armed),
        "UPDATED" => Ok(ArmWakeUpOutcome::Updated),
        "ALREADY_ARMED" => Ok(ArmWakeUpOutcome::AlreadyArmed),
        "ALREADY_CLAIMED" => Ok(ArmWakeUpOutcome::AlreadyClaimed),
        "PARKED_FOR_LIMIT" => Ok(ArmWakeUpOutcome::ParkedForLimit),
        other => Err(RowDecodeError::Shape {
            statement: CALL_ARM_WAKE_UP.name(),
            reason: format!("unknown horsies_arm_wake_up status {other:?}"),
        }
        .into()),
    }
}

/// Begins a claimed wake-up in a synchronous transaction via `horsies_begin_wake_up`.
pub async fn begin_wake_up(
    pool: &CorePool,
    log: StatementLog,
    request: &BeginWakeUpRequest,
) -> Result<BeginWakeUpOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_BEGIN_WAKE_UP, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let stmt = CALL_BEGIN_WAKE_UP
        .bind()
        .value(&request.workflow_run_id)
        .value(&request.retention_class_id)
        .value(&request.worker_id)
        .value(&request.claim_generation)
        .value(&request.served_version_ids)
        .value(&request.crash_limit)
        .finish();
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_BEGIN_WAKE_UP)?;

    let status: String = column(&row, &CALL_BEGIN_WAKE_UP, "begin_status")?;
    let began_at: Option<DateTime<Utc>> = column(&row, &CALL_BEGIN_WAKE_UP, "began_at")?;
    let run_state_code: Option<i16> = column(&row, &CALL_BEGIN_WAKE_UP, "run_state")?;
    let workflow_version_id: Option<i32> =
        column(&row, &CALL_BEGIN_WAKE_UP, "workflow_version_id")?;
    let pending_version_id: Option<i32> = column(&row, &CALL_BEGIN_WAKE_UP, "pending_version_id")?;
    let form_code: Option<i16> = column(&row, &CALL_BEGIN_WAKE_UP, "form")?;
    let wake_up_placement: Option<i16> = column(&row, &CALL_BEGIN_WAKE_UP, "wake_up_placement")?;
    let wake_up_crash_count: Option<i16> =
        column(&row, &CALL_BEGIN_WAKE_UP, "wake_up_crash_count")?;
    let wake_up_suspect_count: Option<i16> =
        column(&row, &CALL_BEGIN_WAKE_UP, "wake_up_suspect_count")?;
    let ended_at: Option<DateTime<Utc>> = column(&row, &CALL_BEGIN_WAKE_UP, "ended_at")?;
    let run_deadline: Option<DateTime<Utc>> = column(&row, &CALL_BEGIN_WAKE_UP, "deadline")?;
    let end_window_ends_at: Option<DateTime<Utc>> =
        column(&row, &CALL_BEGIN_WAKE_UP, "end_window_ends_at")?;
    let had_older_running_defect: bool =
        column(&row, &CALL_BEGIN_WAKE_UP, "had_older_running_defect")?;

    tx.commit(deadline).await?;

    let build_begun = || -> Result<BegunWakeUp, BrokerError> {
        let began_at = began_at.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing began_at".to_owned(),
        })?;
        let state_code = run_state_code.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing run_state".to_owned(),
        })?;
        let version_id = workflow_version_id.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing workflow_version_id".to_owned(),
        })?;
        let form_val = form_code.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing form".to_owned(),
        })?;
        Ok(BegunWakeUp {
            workflow_run_id: request.workflow_run_id,
            retention_class_id: request.retention_class_id,
            worker_id: request.worker_id,
            claim_generation: request.claim_generation,
            began_at,
            run_state: decode_workflow_run_state(CALL_BEGIN_WAKE_UP.name(), state_code)?,
            workflow_version_id: version_id,
            pending_version_id,
            form: decode_workflow_form(CALL_BEGIN_WAKE_UP.name(), form_val)?,
            wake_up_placement: wake_up_placement.unwrap_or(1),
            wake_up_crash_count: wake_up_crash_count.unwrap_or(0),
            wake_up_suspect_count: wake_up_suspect_count.unwrap_or(0),
            deadline: run_deadline,
            end_window_ends_at,
            had_older_running_defect,
        })
    };

    match status.as_str() {
        "BEGUN" => Ok(BeginWakeUpOutcome::Begun(build_begun()?)),
        "ALREADY_BEGUN" => Ok(BeginWakeUpOutcome::AlreadyBegun(build_begun()?)),
        "ENDED_OWED_E2" => {
            let state_code = run_state_code.ok_or_else(|| RowDecodeError::Shape {
                statement: CALL_BEGIN_WAKE_UP.name(),
                reason: "ENDED_OWED_E2 row missing run_state".to_owned(),
            })?;
            Ok(BeginWakeUpOutcome::EndedOwedE2 {
                run_state: decode_workflow_run_state(CALL_BEGIN_WAKE_UP.name(), state_code)?,
                ended_at,
            })
        }
        "STOPPED_NO_WAKE_UP" => {
            let state_code = run_state_code.ok_or_else(|| RowDecodeError::Shape {
                statement: CALL_BEGIN_WAKE_UP.name(),
                reason: "STOPPED_NO_WAKE_UP row missing run_state".to_owned(),
            })?;
            Ok(BeginWakeUpOutcome::StoppedNoWakeUp {
                run_state: decode_workflow_run_state(CALL_BEGIN_WAKE_UP.name(), state_code)?,
            })
        }
        "QUARANTINED_AT_CRASH_LIMIT" => {
            let state_code = run_state_code.ok_or_else(|| RowDecodeError::Shape {
                statement: CALL_BEGIN_WAKE_UP.name(),
                reason: "QUARANTINED_AT_CRASH_LIMIT row missing run_state".to_owned(),
            })?;
            Ok(BeginWakeUpOutcome::QuarantinedAtCrashLimit {
                run_state: decode_workflow_run_state(CALL_BEGIN_WAKE_UP.name(), state_code)?,
            })
        }
        "RELEASED_TO_VERSION_ROUTE" => {
            let target = pending_version_id.or(workflow_version_id).ok_or_else(|| {
                RowDecodeError::Shape {
                    statement: CALL_BEGIN_WAKE_UP.name(),
                    reason: "RELEASED_TO_VERSION_ROUTE row missing version id".to_owned(),
                }
            })?;
            Ok(BeginWakeUpOutcome::ReleasedToVersionRoute {
                target_version_id: target,
            })
        }
        "LOST_CLAIM" => Ok(BeginWakeUpOutcome::LostClaim),
        "RUN_ABSENT" => Ok(BeginWakeUpOutcome::RunAbsent),
        "DEFECT" => Ok(BeginWakeUpOutcome::Defect),
        other => Err(RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: format!("unknown horsies_begin_wake_up status {other:?}"),
        }
        .into()),
    }
}

/// Loads the leaf-named `horsies_workflow_runs` row (predicating on BOTH
/// `(id, retention_class_id)`) together with pending inbox items, open waits,
/// and ready steps. Missing leaves (`42P01`) return [`WakeUpContextOutcome::MissingLeaf`].
pub async fn load_wake_up_context(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
) -> Result<WakeUpContextOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_WORKFLOW_INBOX, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&retention_class_id) else {
        return Ok(WakeUpContextOutcome::RunAbsent);
    };
    let leaf_name = retention_leaf_name(
        "horsies_workflow_runs",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;

    let run_sql = format!(
        "SELECT \
             workflow_version_id, \
             pending_version_id, \
             state, \
             form, \
             input, \
             open_steps, \
             failed_steps, \
             next_ended_rank, \
             segment, \
             segment_first_seq, \
             build_stage, \
             shape_id, \
             wake_up_state, \
             wake_up_generation, \
             wake_up_began_at, \
             wake_up_worker_id, \
             wake_up_crash_count, \
             wake_up_suspect_count, \
             wake_up_placement, \
             deadline, \
             end_window_ends_at, \
             ended_at \
         FROM horsies.{leaf_name} \
         WHERE id = $1 \
           AND retention_class_id = $2"
    );
    let run_rows = match query_unnamed_on(
        &mut conn,
        log,
        "wake_up_load_run_leaf",
        &run_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(WakeUpContextOutcome::MissingLeaf { leaf_name });
        }
        Err(err) => return Err(BrokerError::Statement(err)),
    };

    let Some(run_row) = first_row(run_rows) else {
        return Ok(WakeUpContextOutcome::RunAbsent);
    };

    let get_col = |name: &'static str| {
        move |cause: tokio_postgres::Error| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: "wake_up_load_run_leaf",
                column: name,
                cause,
            })
        }
    };

    let state_code: i16 = run_row.try_get("state").map_err(get_col("state"))?;
    let form_code: i16 = run_row.try_get("form").map_err(get_col("form"))?;

    let inbox_rows = query_on(
        &mut conn,
        log,
        &LOAD_WORKFLOW_INBOX.bind().value(&workflow_run_id).finish(),
        deadline,
    )
    .await?;
    let mut inbox = Vec::with_capacity(inbox_rows.len());
    for row in &inbox_rows {
        inbox.push(WakeUpInboxItem {
            seq: column(row, &LOAD_WORKFLOW_INBOX, "seq")?,
            kind: column(row, &LOAD_WORKFLOW_INBOX, "kind")?,
            step_seq: column(row, &LOAD_WORKFLOW_INBOX, "step_seq")?,
            outcome_kind: column(row, &LOAD_WORKFLOW_INBOX, "outcome_kind")?,
            signal_seq: column(row, &LOAD_WORKFLOW_INBOX, "signal_seq")?,
            command: column(row, &LOAD_WORKFLOW_INBOX, "command")?,
            ending_task_policy: column(row, &LOAD_WORKFLOW_INBOX, "ending_task_policy")?,
            other_run_id: column(row, &LOAD_WORKFLOW_INBOX, "other_run_id")?,
            fact_kind: column(row, &LOAD_WORKFLOW_INBOX, "fact_kind")?,
        });
    }

    let wait_rows = query_on(
        &mut conn,
        log,
        &LOAD_WORKFLOW_OPEN_WAITS
            .bind()
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    let mut open_waits = Vec::with_capacity(wait_rows.len());
    for row in &wait_rows {
        open_waits.push(WakeUpOpenWait {
            step_seq: column(row, &LOAD_WORKFLOW_OPEN_WAITS, "step_seq")?,
            kind: column(row, &LOAD_WORKFLOW_OPEN_WAITS, "kind")?,
            due_at: column(row, &LOAD_WORKFLOW_OPEN_WAITS, "due_at")?,
        });
    }

    let ready_rows = query_on(
        &mut conn,
        log,
        &LOAD_WORKFLOW_READY_STEPS
            .bind()
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    let mut ready_step_seqs = Vec::with_capacity(ready_rows.len());
    for row in &ready_rows {
        ready_step_seqs.push(column(row, &LOAD_WORKFLOW_READY_STEPS, "step_seq")?);
    }

    Ok(WakeUpContextOutcome::Loaded(Box::new(WakeUpContext {
        workflow_run_id,
        retention_class_id,
        workflow_version_id: run_row
            .try_get("workflow_version_id")
            .map_err(get_col("workflow_version_id"))?,
        pending_version_id: run_row
            .try_get("pending_version_id")
            .map_err(get_col("pending_version_id"))?,
        state: decode_workflow_run_state("wake_up_load_run_leaf", state_code)?,
        form: decode_workflow_form("wake_up_load_run_leaf", form_code)?,
        input: run_row.try_get("input").map_err(get_col("input"))?,
        open_steps: run_row
            .try_get("open_steps")
            .map_err(get_col("open_steps"))?,
        failed_steps: run_row
            .try_get("failed_steps")
            .map_err(get_col("failed_steps"))?,
        next_ended_rank: run_row
            .try_get("next_ended_rank")
            .map_err(get_col("next_ended_rank"))?,
        segment: run_row.try_get("segment").map_err(get_col("segment"))?,
        segment_first_seq: run_row
            .try_get("segment_first_seq")
            .map_err(get_col("segment_first_seq"))?,
        build_stage: run_row
            .try_get("build_stage")
            .map_err(get_col("build_stage"))?,
        shape_id: run_row.try_get("shape_id").map_err(get_col("shape_id"))?,
        wake_up_state: run_row
            .try_get("wake_up_state")
            .map_err(get_col("wake_up_state"))?,
        wake_up_generation: run_row
            .try_get("wake_up_generation")
            .map_err(get_col("wake_up_generation"))?,
        wake_up_began_at: run_row
            .try_get("wake_up_began_at")
            .map_err(get_col("wake_up_began_at"))?,
        wake_up_worker_id: run_row
            .try_get("wake_up_worker_id")
            .map_err(get_col("wake_up_worker_id"))?,
        wake_up_crash_count: run_row
            .try_get("wake_up_crash_count")
            .map_err(get_col("wake_up_crash_count"))?,
        wake_up_suspect_count: run_row
            .try_get("wake_up_suspect_count")
            .map_err(get_col("wake_up_suspect_count"))?,
        wake_up_placement: run_row
            .try_get("wake_up_placement")
            .map_err(get_col("wake_up_placement"))?,
        deadline: run_row.try_get("deadline").map_err(get_col("deadline"))?,
        end_window_ends_at: run_row
            .try_get("end_window_ends_at")
            .map_err(get_col("end_window_ends_at"))?,
        ended_at: run_row.try_get("ended_at").map_err(get_col("ended_at"))?,
        inbox,
        open_waits,
        ready_step_seqs,
    })))
}

/// Cleanly suspends a begun wake-up (`ended_how = 1`).
///
/// Resets `wake_up_crash_count = 0` while preserving `wake_up_suspect_count`
/// and `wake_up_placement`. If an inbox item or ready step (in active state)
/// arrived while this wake-up ran, `horsies_release_wake_up` immediately
/// re-arms the queue entry instead of deleting it and returns
/// [`WakeUpReleaseOutcome::Released`].
pub async fn suspend_wake_up(
    pool: &CorePool,
    log: StatementLog,
    request: &SuspendWakeUpRequest,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    invoke_release_wake_up(
        pool,
        log,
        request.workflow_run_id,
        request.retention_class_id,
        request.worker_id,
        request.claim_generation,
        SeatEndCode::Suspended,
        None,
        request.steps_recorded,
        request.next_due_at,
        request.next_route_id,
        None,
    )
    .await
}

/// Cleanly re-arms a begun wake-up (`ended_how = 2`) for a specific `next_due_at`.
pub async fn rearm_wake_up(
    pool: &CorePool,
    log: StatementLog,
    request: &RearmWakeUpRequest,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    invoke_release_wake_up(
        pool,
        log,
        request.workflow_run_id,
        request.retention_class_id,
        request.worker_id,
        request.claim_generation,
        SeatEndCode::ReArmed,
        None,
        request.steps_recorded,
        Some(request.next_due_at),
        request.next_route_id,
        None,
    )
    .await
}

/// Cleanly yields a begun wake-up (`ended_how = 3`) back to immediate waiting.
pub async fn yield_wake_up(
    pool: &CorePool,
    log: StatementLog,
    request: &YieldWakeUpRequest,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    invoke_release_wake_up(
        pool,
        log,
        request.workflow_run_id,
        request.retention_class_id,
        request.worker_id,
        request.claim_generation,
        SeatEndCode::Yielded,
        None,
        request.steps_recorded,
        None,
        request.next_route_id,
        None,
    )
    .await
}

/// Releases a claimed-not-begun (unhosted) wake-up back to `state = 1` without
/// writing a wake-up fact row or touching crash/suspect counters.
#[allow(clippy::too_many_arguments)]
pub async fn release_wake_up_unhosted(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
    next_due_at: Option<DateTime<Utc>>,
    next_route_id: Option<i32>,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    invoke_release_wake_up(
        pool,
        log,
        workflow_run_id,
        retention_class_id,
        worker_id,
        claim_generation,
        SeatEndCode::WorkerLost,
        None,
        0,
        next_due_at,
        next_route_id,
        None,
    )
    .await
}

/// Releases the begun fresh-process confirmation `claim_generation` of
/// `workflow_run_id`, which never reached its fresh child, with no wake-up
/// record (`horsies_release_unreached_confirmation`): the run's begun
/// generation goes back to the generation of its last record (the code-16
/// record of the loss), so the next begin of the run is again a
/// fresh-process confirmation; the entry waits again on its route, due at
/// once, with its permits returned.
///
/// Outcomes: `Released`; `AlreadyEnded` (the entry was deleted);
/// `LostClaim`, `WakeUpAbsent`, `RunAbsent` (nothing changed).
///
/// Errors: the checkout, the statement or its commit failed
/// ([`BrokerError`]); a failure before the commit changed nothing.
pub async fn release_unreached_confirmation(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RELEASE_UNREACHED_CONFIRMATION, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let stmt = CALL_RELEASE_UNREACHED_CONFIRMATION
        .bind()
        .value(&workflow_run_id)
        .value(&retention_class_id)
        .value(&worker_id)
        .value(&claim_generation)
        .finish();
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RELEASE_UNREACHED_CONFIRMATION)?;
    let status: String = column(&row, &CALL_RELEASE_UNREACHED_CONFIRMATION, "status")?;
    tx.commit(deadline).await?;
    match status.as_str() {
        "RELEASED" => Ok(WakeUpReleaseOutcome::Released),
        "ALREADY_ENDED" => Ok(WakeUpReleaseOutcome::AlreadyEnded),
        "LOST_CLAIM" => Ok(WakeUpReleaseOutcome::LostClaim),
        "WAKE_UP_ABSENT" => Ok(WakeUpReleaseOutcome::WakeUpAbsent),
        "RUN_ABSENT" => Ok(WakeUpReleaseOutcome::RunAbsent),
        other => Err(RowDecodeError::Shape {
            statement: CALL_RELEASE_UNREACHED_CONFIRMATION.name(),
            reason: format!("unknown horsies_release_unreached_confirmation status {other:?}"),
        }
        .into()),
    }
}

/// Records `SeatEndCode::LostInReusedChildProcess` (`16`) and keeps the entry
/// claimed in place with permits held and a freshly minted `claim_generation`
/// for immediate fresh-process confirmation.
pub async fn keep_wake_up_for_fresh_confirmation(
    pool: &CorePool,
    log: StatementLog,
    request: &FreshConfirmationRequest,
) -> Result<FreshConfirmationOutcome, BrokerError> {
    let _ = WakeUpExitFacts::new(request.exit.exit_kind, request.exit.exit_value)?;
    let exit_kind = request.exit.exit_kind.to_db_code();
    let steps = request.steps_recorded.max(0);
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_KEEP_FOR_FRESH_CONFIRMATION, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let stmt = CALL_KEEP_FOR_FRESH_CONFIRMATION
        .bind()
        .value(&request.workflow_run_id)
        .value(&request.retention_class_id)
        .value(&request.worker_id)
        .value(&request.claim_generation)
        .value(&exit_kind)
        .value(&request.exit.exit_value)
        .value(&steps)
        .finish();
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_KEEP_FOR_FRESH_CONFIRMATION)?;
    let status: String = column(&row, &CALL_KEEP_FOR_FRESH_CONFIRMATION, "keep_status")?;
    let new_gen: Option<i64> = column(
        &row,
        &CALL_KEEP_FOR_FRESH_CONFIRMATION,
        "new_claim_generation",
    )?;
    tx.commit(deadline).await?;

    match status.as_str() {
        "KEPT_FOR_FRESH_CONFIRMATION" => {
            let new_claim_generation = new_gen.ok_or_else(|| RowDecodeError::Shape {
                statement: CALL_KEEP_FOR_FRESH_CONFIRMATION.name(),
                reason: "KEPT_FOR_FRESH_CONFIRMATION missing new_claim_generation".to_owned(),
            })?;
            Ok(FreshConfirmationOutcome::Kept {
                new_claim_generation,
            })
        }
        "ALREADY_ENDED" => Ok(FreshConfirmationOutcome::AlreadyEnded),
        "LOST_CLAIM" => Ok(FreshConfirmationOutcome::LostClaim),
        "RUN_ABSENT" => Ok(FreshConfirmationOutcome::RunAbsent),
        other => Err(RowDecodeError::Shape {
            statement: CALL_KEEP_FOR_FRESH_CONFIRMATION.name(),
            reason: format!("unknown horsies_keep_wake_up_for_fresh_confirmation status {other:?}"),
        }
        .into()),
    }
}

/// Settles an abnormal wake-up end, strictly distinguishing blamed culprit
/// crashes (which increment `wake_up_crash_count` and quarantine at
/// `crash_limit`) from unblamed seat ends and transient database errors (which
/// NEVER increment `wake_up_crash_count`).
pub async fn record_wake_up_crash_or_quarantine(
    pool: &CorePool,
    log: StatementLog,
    request: &WakeUpCrashRecordRequest,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    if request.crash_limit < 1 {
        return Err(BrokerError::ClaimContract(format!(
            "wake_up_crash_limit must be at least 1, got {}",
            request.crash_limit
        )));
    }

    match &request.failure {
        WakeUpFailureKind::BlamedCrash {
            ended_how,
            exit,
            steps_recorded,
            next_due_at,
            next_route_id,
        } => {
            if !ended_how.is_blamed() {
                return Err(BrokerError::ClaimContract(format!(
                    "BlamedCrash requires a blamed seat end code (8, 9, 13, 14), got {}",
                    ended_how.as_str()
                )));
            }
            invoke_release_wake_up(
                pool,
                log,
                request.workflow_run_id,
                request.retention_class_id,
                request.worker_id,
                request.claim_generation,
                *ended_how,
                *exit,
                *steps_recorded,
                *next_due_at,
                *next_route_id,
                Some(request.crash_limit),
            )
            .await
        }
        WakeUpFailureKind::UnblamedSeatEnd {
            ended_how,
            exit,
            steps_recorded,
            next_due_at,
            next_route_id,
        } => {
            if ended_how.is_blamed() {
                return Err(BrokerError::ClaimContract(format!(
                    "UnblamedSeatEnd forbids blamed seat end code {}",
                    ended_how.as_str()
                )));
            }
            invoke_release_wake_up(
                pool,
                log,
                request.workflow_run_id,
                request.retention_class_id,
                request.worker_id,
                request.claim_generation,
                *ended_how,
                *exit,
                *steps_recorded,
                *next_due_at,
                *next_route_id,
                None,
            )
            .await
        }
        WakeUpFailureKind::TransientDatabaseError {
            steps_recorded,
            retry_due_at,
        } => {
            // Transient DB / connection / lock / timeout failures are NEVER
            // blamed and NEVER increment `wake_up_crash_count`.
            invoke_release_wake_up(
                pool,
                log,
                request.workflow_run_id,
                request.retention_class_id,
                request.worker_id,
                request.claim_generation,
                SeatEndCode::TimeLimitInDatabaseCall,
                None,
                *steps_recorded,
                *retry_due_at,
                None,
                None,
            )
            .await
        }
    }
}

/// Reconciles an ambiguous / lost commit reply (`OutcomeUnknown`) for one
/// `(workflow_run_id, worker_id, claim_generation)`.
///
/// Calls `horsies_commit_waits_for_replication()` before reading so primary
/// failover visibility is established, then probes the workflow run leaf, the
/// wake-up fact leaf, and `horsies_wake_up_queue` to determine whether the lost
/// transaction committed or rolled back.
pub async fn reconcile_lost_wake_up_reply(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
) -> Result<LostReplyResolution, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_COMMIT_WAITS_FOR_REPLICATION, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&retention_class_id) else {
        return Ok(LostReplyResolution::RunAbsent);
    };

    let run_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;
    let wake_leaf = retention_leaf_name(
        "horsies_workflow_run_wake_ups",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;

    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let _ = query_in(
        &mut tx,
        log,
        &CALL_COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
        deadline,
    )
    .await?;

    let run_sql = format!(
        "SELECT state, wake_up_state, wake_up_generation, wake_up_began_at, \
                wake_up_worker_id, ended_at \
         FROM horsies.{run_leaf} \
         WHERE id = $1 AND retention_class_id = $2"
    );
    let run_rows = match query_unnamed_in(
        &mut tx,
        log,
        "wake_up_reconcile_run_leaf",
        &run_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            roll_back(tx, deadline).await?;
            return Ok(LostReplyResolution::MissingLeaf {
                leaf_name: run_leaf,
            });
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            return Err(BrokerError::Statement(err));
        }
    };

    let Some(run_row) = first_row(run_rows) else {
        tx.commit(deadline).await?;
        return Ok(LostReplyResolution::RunAbsent);
    };

    let get_run_col = |name: &'static str| {
        move |cause: tokio_postgres::Error| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: "wake_up_reconcile_run_leaf",
                column: name,
                cause,
            })
        }
    };

    let state_code: i16 = run_row.try_get("state").map_err(get_run_col("state"))?;
    let run_state = decode_workflow_run_state("wake_up_reconcile_run_leaf", state_code)?;
    let wake_up_state: i16 = run_row
        .try_get("wake_up_state")
        .map_err(get_run_col("wake_up_state"))?;
    let wake_up_generation: Option<i64> = run_row
        .try_get("wake_up_generation")
        .map_err(get_run_col("wake_up_generation"))?;
    let wake_up_began_at: Option<DateTime<Utc>> = run_row
        .try_get("wake_up_began_at")
        .map_err(get_run_col("wake_up_began_at"))?;
    let wake_up_worker_id: Option<i32> = run_row
        .try_get("wake_up_worker_id")
        .map_err(get_run_col("wake_up_worker_id"))?;
    let run_ended_at: Option<DateTime<Utc>> = run_row
        .try_get("ended_at")
        .map_err(get_run_col("ended_at"))?;

    // Probe the wake-up fact leaf for this exact `(workflow_run_id, claim_generation, retention_class_id)`.
    let wake_sql = format!(
        "SELECT ended_how \
         FROM horsies.{wake_leaf} \
         WHERE workflow_run_id = $1 \
           AND wake_up_generation = $2 \
           AND retention_class_id = $3"
    );
    let wake_rows = match query_unnamed_in(
        &mut tx,
        log,
        "wake_up_reconcile_wake_leaf",
        &wake_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8,
            ParameterType::Int2,
        ],
        &[&workflow_run_id, &claim_generation, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            roll_back(tx, deadline).await?;
            return Ok(LostReplyResolution::MissingLeaf {
                leaf_name: wake_leaf,
            });
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            return Err(BrokerError::Statement(err));
        }
    };

    if let Some(wake_row) = first_row(wake_rows) {
        let ended_how_code: i16 = wake_row.try_get("ended_how").map_err(|cause| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: "wake_up_reconcile_wake_leaf",
                column: "ended_how",
                cause,
            })
        })?;
        let ended_how =
            SeatEndCode::from_db_code(ended_how_code).ok_or_else(|| RowDecodeError::Shape {
                statement: "wake_up_reconcile_wake_leaf",
                reason: format!("unknown wake-up ended_how code {ended_how_code}"),
            })?;
        tx.commit(deadline).await?;
        return Ok(LostReplyResolution::AlreadySettled {
            wake_up_ended_how: Some(ended_how),
            run_state,
            run_ended_at,
        });
    }

    if run_state.is_terminal() {
        tx.commit(deadline).await?;
        return Ok(LostReplyResolution::AlreadySettled {
            wake_up_ended_how: None,
            run_state,
            run_ended_at,
        });
    }

    let queue_rows = query_in(
        &mut tx,
        log,
        &PROBE_WAKE_UP_QUEUE_ROW
            .bind()
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    tx.commit(deadline).await?;

    let Some(q_row) = first_row(queue_rows) else {
        return Ok(LostReplyResolution::ClaimLostOrReclaimed {
            run_state,
            current_wake_up_generation: wake_up_generation,
        });
    };
    let q_state: i16 = column(&q_row, &PROBE_WAKE_UP_QUEUE_ROW, "state")?;
    let q_worker: Option<i32> = column(&q_row, &PROBE_WAKE_UP_QUEUE_ROW, "worker_id")?;
    let q_gen: Option<i64> = column(&q_row, &PROBE_WAKE_UP_QUEUE_ROW, "claim_generation")?;

    if q_state == 2 && q_worker == Some(worker_id) && q_gen == Some(claim_generation) {
        if wake_up_state == 2
            && wake_up_generation == Some(claim_generation)
            && wake_up_worker_id == Some(worker_id)
        {
            if let Some(began_at) = wake_up_began_at {
                return Ok(LostReplyResolution::StillClaimedAndBegun {
                    began_at,
                    run_state,
                });
            }
        }
        return Ok(LostReplyResolution::StillClaimedNotBegun { run_state });
    }

    Ok(LostReplyResolution::ClaimLostOrReclaimed {
        run_state,
        current_wake_up_generation: wake_up_generation,
    })
}

/// Scans `horsies_wake_up_queue` via `horsies_wake_up_queue_claimed_by_worker`
/// after a worker reconnects and releases any entries claimed by `worker_id`
/// whose runs `locally_held` does not name (the runs whose wake-ups the
/// worker holds, at any of its claim generations).
///
/// Locally held wake-ups stay untouched; unhosted claims are released cleanly
/// with `SeatEndCode::WorkerLost` (`10`) (recording code 10 if begun, or
/// releasing permits with no wake-up fact if never begun).
pub async fn reconcile_worker_claimed_wake_ups(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    locally_held: &HashSet<Uuid>,
) -> Result<ReconciledWorkerWakeUps, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_WORKER_CLAIMED_WAKE_UPS, deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &LIST_WORKER_CLAIMED_WAKE_UPS
            .bind()
            .value(&worker_id)
            .finish(),
        deadline,
    )
    .await?;
    drop(conn);

    let mut summary = ReconciledWorkerWakeUps::default();
    let mut to_release = Vec::new();
    let mut seen = BTreeSet::new();

    for row in &rows {
        let workflow_run_id: Uuid = column(row, &LIST_WORKER_CLAIMED_WAKE_UPS, "workflow_run_id")?;
        let retention_class_id: i16 =
            column(row, &LIST_WORKER_CLAIMED_WAKE_UPS, "retention_class_id")?;
        let claim_generation: Option<i64> =
            column(row, &LIST_WORKER_CLAIMED_WAKE_UPS, "claim_generation")?;
        let Some(gen_id) = claim_generation else {
            summary.skipped += 1;
            continue;
        };
        if locally_held.contains(&workflow_run_id) {
            summary.kept_hosted += 1;
            continue;
        }
        if seen.insert(workflow_run_id) {
            to_release.push((workflow_run_id, retention_class_id, gen_id));
        }
    }

    for (workflow_run_id, retention_class_id, gen_id) in to_release {
        let outcome = invoke_release_wake_up(
            pool,
            log,
            workflow_run_id,
            retention_class_id,
            worker_id,
            gen_id,
            SeatEndCode::WorkerLost,
            None,
            0,
            None,
            None,
            None,
        )
        .await?;

        match outcome {
            WakeUpReleaseOutcome::Released
            | WakeUpReleaseOutcome::Suspended
            | WakeUpReleaseOutcome::AlreadyEnded => {
                summary.released_unhosted += 1;
            }
            WakeUpReleaseOutcome::LostClaim
            | WakeUpReleaseOutcome::WakeUpAbsent
            | WakeUpReleaseOutcome::RunAbsent
            | WakeUpReleaseOutcome::Defect
            | WakeUpReleaseOutcome::Quarantined => {
                summary.skipped += 1;
            }
        }
    }

    Ok(summary)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::Utc;
    use uuid::Uuid;

    use super::*;
    use crate::broker::core_rows::StatementLog;
    use crate::broker::enqueue_task::NoticeDrain;
    use crate::broker::partition_maintenance::ensure_partition_coverage;
    use crate::broker::pools::core_pool_for_test_url;
    use crate::broker::registries::{
        register_worker, ClusterSettingsDeclaration, ExecutionMode, QueueDeclaration,
        RegistrationRequest, RetentionClassDeclaration, RetentionFamily, RetentionKind,
        RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, SegmentLimit,
        WorkerIdentity, WorkflowDeclaration, WorkflowForm, WorkflowVersionDeclaration,
        TEST_DURABLE_SEGMENT_LIMIT,
    };
    use crate::broker::workflow_start::{
        prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
        WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem,
    };
    use crate::catalog::{QuarantineReason, SeatEndCode, WorkflowRunState};
    use crate::core::history::commands::CoverageOptions;
    use crate::core::history::enqueue::DeclaredRunLimit;
    use crate::core::history::identity::uuid7::mint_task_id;
    use crate::db::{RefusalCause, StatementFailure};
    use crate::test_support::{raised_server_error, TestDatabase};

    async fn find_wake_up_route(
        client: &tokio_postgres::Client,
        vid: i32,
        mode: ExecutionMode,
    ) -> i32 {
        let row = client
            .query_one(
                "SELECT route_id FROM horsies.horsies_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = $2",
                &[&vid, &mode.as_i16()],
            )
            .await
            .unwrap();
        row.get::<_, i32>(0)
    }

    struct WakeUpFixture {
        db: TestDatabase,
        pool: Arc<CorePool>,
        worker_a: i32,
        worker_b: i32,
        period_class_id: i16,
        fast_queue_id: i16,
        capped_queue_id: i16,
        unlimited_queue_id: i16,
        v_fast_id: i32,
        v_capped_id: i32,
        v_unlimited_id: i32,
        v_limited_id: i32,
        route_fast_shared: i32,
        route_fast_isolated: i32,
        route_capped_shared: i32,
        route_capped_isolated: i32,
        route_unlimited_shared: i32,
        route_limited_shared: i32,
        wait_limit_id: i32,
    }

    async fn setup_wake_up_fixture() -> WakeUpFixture {
        let db = TestDatabase::create().await;
        let mut reg_client = crate::test_support::connect(db.url()).await;

        let period_rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 30 },
        };

        let make_req = |pid: i32, name: &str| RegistrationRequest {
            worker: WorkerIdentity {
                pid,
                hostname: "wu-host".to_owned(),
                process_name: name.to_owned(),
                capabilities: vec![1],
            },
            prefetch_buffer: 0,
            retention_classes: vec![period_rc],
            error_codes: vec!["APP_ERR".to_owned()],
            queues: vec![
                QueueDeclaration {
                    name: "fast".to_owned(),
                    priority: 10,
                    permit_limit: None,
                    stripe_count: None,
                },
                QueueDeclaration {
                    name: "capped".to_owned(),
                    priority: 20,
                    permit_limit: Some(2),
                    stripe_count: Some(2),
                },
                QueueDeclaration {
                    name: "unlimited".to_owned(),
                    priority: 30,
                    permit_limit: None,
                    stripe_count: None,
                },
            ],
            run_limits: vec![RunLimitDeclaration {
                name: "wu.wait_one".to_owned(),
                initial_max_open: 1,
                place_reuse_after: None,
                when_full: RunLimitWhenFull::Wait,
            }],
            tasks: vec![],
            workflows: vec![
                WorkflowDeclaration {
                    name: "wu.fast".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![],
                    published_value_names: vec![],
                },
                WorkflowDeclaration {
                    name: "wu.capped".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![],
                    published_value_names: vec![],
                },
                WorkflowDeclaration {
                    name: "wu.unlimited".to_owned(),
                    form: WorkflowForm::Graph,
                    signals: vec![],
                    published_value_names: vec![],
                },
                WorkflowDeclaration {
                    name: "wu.limited".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![],
                    published_value_names: vec![],
                },
            ],
            workflow_versions: vec![
                WorkflowVersionDeclaration {
                    workflow_name: "wu.fast".to_owned(),
                    segment_limit: TEST_DURABLE_SEGMENT_LIMIT,
                    version: 1,
                    wake_up_queue: "fast".to_owned(),
                    wake_up_priority: 25,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                    signals: vec![],
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wu.capped".to_owned(),
                    segment_limit: TEST_DURABLE_SEGMENT_LIMIT,
                    version: 1,
                    wake_up_queue: "capped".to_owned(),
                    wake_up_priority: 30,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                    signals: vec![],
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wu.unlimited".to_owned(),
                    segment_limit: SegmentLimit::NoSegments,
                    version: 1,
                    wake_up_queue: "unlimited".to_owned(),
                    wake_up_priority: 40,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                    signals: vec![],
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wu.limited".to_owned(),
                    segment_limit: TEST_DURABLE_SEGMENT_LIMIT,
                    version: 1,
                    wake_up_queue: "unlimited".to_owned(),
                    wake_up_priority: 40,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: Some(RunLimitBinding {
                        limit_name: "wu.wait_one".to_owned(),
                        scope: RunLimitScope::WholeLimit,
                    }),
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                    signals: vec![],
                },
            ],
            code_schedules: vec![],
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 8_388_608,
                cluster_cap: None,
                cluster_cap_stripes: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
            },
        };

        let ids_a = register_worker(&mut reg_client, &make_req(1001, "wu-worker-a"))
            .await
            .expect("register worker A");
        let ids_b = register_worker(&mut reg_client, &make_req(1002, "wu-worker-b"))
            .await
            .expect("register worker B");

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("provision workflow partitions");

        let period_class_id = *ids_a.retention_classes.get(&period_rc).unwrap();
        let fast_queue_id = ids_a.queues["fast"];
        let capped_queue_id = ids_a.queues["capped"];
        let unlimited_queue_id = ids_a.queues["unlimited"];
        let v_fast_id = ids_a.workflow_versions[&("wu.fast".to_owned(), 1)];
        let v_capped_id = ids_a.workflow_versions[&("wu.capped".to_owned(), 1)];
        let v_unlimited_id = ids_a.workflow_versions[&("wu.unlimited".to_owned(), 1)];
        let v_limited_id = ids_a.workflow_versions[&("wu.limited".to_owned(), 1)];
        let wait_limit_id = ids_a.run_limits["wu.wait_one"];

        let route_fast_shared =
            find_wake_up_route(db.client(), v_fast_id, ExecutionMode::SharedAsync).await;
        let route_fast_isolated =
            find_wake_up_route(db.client(), v_fast_id, ExecutionMode::Isolated).await;
        let route_capped_shared =
            find_wake_up_route(db.client(), v_capped_id, ExecutionMode::SharedAsync).await;
        let route_capped_isolated =
            find_wake_up_route(db.client(), v_capped_id, ExecutionMode::Isolated).await;
        let route_unlimited_shared =
            find_wake_up_route(db.client(), v_unlimited_id, ExecutionMode::SharedAsync).await;
        let route_limited_shared =
            find_wake_up_route(db.client(), v_limited_id, ExecutionMode::SharedAsync).await;

        WakeUpFixture {
            db,
            pool,
            worker_a: ids_a.worker_id,
            worker_b: ids_b.worker_id,
            period_class_id,
            fast_queue_id,
            capped_queue_id,
            unlimited_queue_id,
            v_fast_id,
            v_capped_id,
            v_unlimited_id,
            v_limited_id,
            route_fast_shared,
            route_fast_isolated,
            route_capped_shared,
            route_capped_isolated,
            route_unlimited_shared,
            route_limited_shared,
            wait_limit_id,
        }
    }

    async fn start_run(
        fx: &WakeUpFixture,
        name: &str,
        _form: WorkflowForm,
        deadline: Option<Duration>,
        delay: Option<Duration>,
        run_limit: Option<DeclaredRunLimit>,
    ) -> Uuid {
        let mut item =
            WorkflowStartItem::new(name, Some(1), fx.period_class_id, b"{\"k\":1}".to_vec());
        if let Some(d) = deadline {
            item.deadline = WorkflowStartDeadline::AfterDue(d);
        }
        if let Some(d) = delay {
            item.due = WorkflowStartDue::AfterDelay(d);
        }
        item.declared_run_limit = run_limit;
        let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
            .expect("prepare workflow start");
        let answer = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .expect("start workflow");
        match answer.item {
            crate::broker::workflow_start::StartWorkflowItemOutcome::Started {
                workflow_run_id,
                ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        }
    }

    #[test]
    fn wake_up_policy_validation_enforces_positive_crash_limit_and_budget_order() {
        let ok = WakeUpPolicy::with_crash_limit(3).expect("valid default policy");
        assert_eq!(ok.wake_up_crash_limit, 3);
        assert!(ok.wake_up_time_limit > ok.wake_up_time_slice + ok.wake_up_linger);

        assert_eq!(
            WakeUpPolicy::with_crash_limit(0),
            Err(WakeUpPolicyError::CrashLimitNotPositive(0))
        );
        assert_eq!(
            WakeUpPolicy::with_crash_limit(-1),
            Err(WakeUpPolicyError::CrashLimitNotPositive(-1))
        );
        assert!(matches!(
            WakeUpPolicy::new(
                Duration::from_secs(12),
                Duration::from_secs(10),
                Duration::from_secs(2),
                Duration::from_secs(1),
                2,
            ),
            Err(WakeUpPolicyError::TimeLimitTooShort { .. })
        ));
        assert_eq!(
            WakeUpPolicy::new(
                Duration::from_secs(60),
                Duration::ZERO,
                Duration::from_secs(2),
                Duration::from_secs(1),
                2,
            ),
            Err(WakeUpPolicyError::TimeSliceZero)
        );
        assert_eq!(
            WakeUpPolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(10),
                Duration::from_secs(2),
                Duration::ZERO,
                2,
            ),
            Err(WakeUpPolicyError::CancelGraceZero)
        );
    }

    #[tokio::test]
    async fn claim_wake_ups_honors_route_priority_pause_permits_skip_filter_and_generic_plan() {
        let fx = setup_wake_up_fixture().await;

        let fast_1 = start_run(
            &fx,
            "wu.fast",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;
        let capped_1 = start_run(
            &fx,
            "wu.capped",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;
        let capped_2 = start_run(
            &fx,
            "wu.capped",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;
        let capped_3 = start_run(
            &fx,
            "wu.capped",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;
        let unlim_1 = start_run(&fx, "wu.unlimited", WorkflowForm::Graph, None, None, None).await;
        let unlim_2 = start_run(&fx, "wu.unlimited", WorkflowForm::Graph, None, None, None).await;

        // 1. Pause `fast` queue; verify `fast_1` is gated out while `capped` (cap=2)
        //    takes at most 2 and `unlimited` fills remaining seats stripe-free.
        fx.db
            .client()
            .execute(
                "INSERT INTO horsies.horsies_queue_pauses (command_id, paused_at, queue_id) \
                 VALUES ($1, horsies.horsies_now(), $2)",
                &[&mint_task_id().unwrap(), &fx.fast_queue_id],
            )
            .await
            .unwrap();

        let all_routes = vec![
            WakeUpClaimRouteInput {
                route_id: fx.route_fast_shared,
                workflow_version_id: fx.v_fast_id,
                queue_id: fx.fast_queue_id,
                queue_priority: 10,
                execution_mode: ExecutionMode::SharedAsync,
            },
            WakeUpClaimRouteInput {
                route_id: fx.route_capped_shared,
                workflow_version_id: fx.v_capped_id,
                queue_id: fx.capped_queue_id,
                queue_priority: 20,
                execution_mode: ExecutionMode::SharedAsync,
            },
            WakeUpClaimRouteInput {
                route_id: fx.route_unlimited_shared,
                workflow_version_id: fx.v_unlimited_id,
                queue_id: fx.unlimited_queue_id,
                queue_priority: 30,
                execution_mode: ExecutionMode::SharedAsync,
            },
        ];

        // Skip `unlim_1` using `SkippedWorkflowRunIds`.
        let skipped = SkippedWorkflowRunIds::from_ids([unlim_1]).unwrap();
        let out = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: all_routes.clone(),
                limit: 5,
                skipped_workflow_run_ids: skipped,
            },
        )
        .await
        .expect("claim wake-ups");

        assert!(out.worker_live);
        assert!(!out.cluster_permits_exhausted);
        // Should claim: 2 from `capped` (capped at 2 permits, leaving capped_3),
        // 0 from paused `fast`, and 1 from `unlimited` (`unlim_2`, skipping `unlim_1`).
        assert_eq!(out.claimed.len(), 3);
        let claimed_ids: Vec<Uuid> = out.claimed.iter().map(|c| c.workflow_run_id).collect();
        assert!(!claimed_ids.contains(&fast_1));
        assert!(!claimed_ids.contains(&unlim_1));
        assert!(claimed_ids.contains(&unlim_2));
        // Capped queue claims appear before unlimited (priority 20 < 30) and hold queue_stripe.
        assert_eq!(out.claimed[0].queue_id, fx.capped_queue_id);
        assert_eq!(out.claimed[1].queue_id, fx.capped_queue_id);
        assert!(out.claimed[0].queue_stripe.is_some());
        assert!(out.claimed[1].queue_stripe.is_some());
        assert_eq!(out.claimed[2].workflow_run_id, unlim_2);
        assert_eq!(out.claimed[2].queue_stripe, None);

        // Verify capped queue permit stripes reached 0 free while third capped run stays waiting.
        let free_sum: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT coalesce(sum(s.free), 0) \
                 FROM horsies.horsies_queue_permit_stripes s \
                 JOIN horsies.horsies_queue_permit_pools p ON p.pool_id = s.pool_id \
                 WHERE p.kind = 1 AND p.queue_id = $1",
                &[&fx.capped_queue_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(free_sum, 0);

        // Next claim reports `capped_queue_id` exhausted and does not claim `capped_3`.
        let out_exhausted = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![all_routes[1]],
                limit: 2,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .expect("claim on exhausted capped queue");
        assert!(out_exhausted.claimed.is_empty());
        assert_eq!(out_exhausted.exhausted_queue_ids, vec![fx.capped_queue_id]);
        assert!(capped_1 != capped_2 && capped_2 != capped_3);

        // Unpause `fast` -> `fast_1` is claimed ahead of `unlim_1`.
        fx.db
            .client()
            .execute(
                "DELETE FROM horsies.horsies_queue_pauses WHERE queue_id = $1",
                &[&fx.fast_queue_id],
            )
            .await
            .unwrap();
        let out2 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: all_routes,
                limit: 2,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .expect("claim after unpause");
        assert_eq!(out2.claimed.len(), 2);
        assert_eq!(out2.claimed[0].workflow_run_id, fast_1);
        assert_eq!(out2.claimed[1].workflow_run_id, unlim_1);

        // Verify generic plan uses Index Scan on `horsies_wake_up_queue_claim` with
        // `NOT coalesce(e.workflow_run_id = ANY($skipped), false)`.
        let explain_client = fx.db.connect().await;
        explain_client
            .batch_execute(
                "SET enable_seqscan = off; \
                 SET plan_cache_mode = force_generic_plan; \
                 PREPARE wake_up_claim_plan(int4, int2, uuid[], int4) AS \
                 SELECT e.workflow_run_id, e.due_at \
                 FROM horsies.horsies_wake_up_queue e \
                 WHERE e.route_id = $1 \
                   AND e.priority = $2 \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= horsies.horsies_now() \
                   AND NOT coalesce(e.workflow_run_id = ANY($3), false) \
                 ORDER BY e.due_at, e.workflow_run_id \
                 LIMIT $4 \
                 FOR UPDATE OF e SKIP LOCKED;",
            )
            .await
            .expect("prepare wake-up claim generic plan");

        let explain_sql = format!(
            "EXPLAIN (COSTS OFF) EXECUTE wake_up_claim_plan({}, 25::smallint, ARRAY['{}']::uuid[], 10)",
            fx.route_fast_shared, fast_1
        );
        let plan_rows = explain_client
            .query(&explain_sql, &[])
            .await
            .expect("explain wake-up claim generic plan");
        let plan_text: String = plan_rows
            .iter()
            .map(|r| r.get::<_, String>(0))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan_text.contains("horsies_wake_up_queue_claim"),
            "generic plan must scan horsies_wake_up_queue_claim, got:\n{plan_text}"
        );
        assert!(
            plan_text.contains("Index Scan"),
            "generic plan must use Index Scan, got:\n{plan_text}"
        );

        fx.pool.close();
        drop(explain_client);
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn claim_wake_ups_two_workers_concurrent_skip_locked_isolation() {
        let fx = setup_wake_up_fixture().await;
        let mut expected = HashSet::new();
        for _ in 0..8 {
            expected.insert(
                start_run(&fx, "wu.unlimited", WorkflowForm::Graph, None, None, None).await,
            );
        }

        let route = WakeUpClaimRouteInput {
            route_id: fx.route_unlimited_shared,
            workflow_version_id: fx.v_unlimited_id,
            queue_id: fx.unlimited_queue_id,
            queue_priority: 30,
            execution_mode: ExecutionMode::SharedAsync,
        };

        let req_a = ClaimWakeUpsRequest {
            worker_id: fx.worker_a,
            routes: vec![route],
            limit: 4,
            skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
        };
        let req_b = ClaimWakeUpsRequest {
            worker_id: fx.worker_b,
            routes: vec![route],
            limit: 4,
            skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
        };

        let (res_a, res_b) = tokio::join!(
            claim_wake_ups(&fx.pool, StatementLog::Off, &req_a),
            claim_wake_ups(&fx.pool, StatementLog::Off, &req_b),
        );
        let out_a = res_a.expect("worker A claim");
        let out_b = res_b.expect("worker B claim");
        assert_eq!(out_a.claimed.len(), 4);
        assert_eq!(out_b.claimed.len(), 4);

        let set_a: HashSet<Uuid> = out_a.claimed.iter().map(|c| c.workflow_run_id).collect();
        let set_b: HashSet<Uuid> = out_b.claimed.iter().map(|c| c.workflow_run_id).collect();
        assert!(
            set_a.is_disjoint(&set_b),
            "SKIP LOCKED must isolate workers"
        );
        let union: HashSet<Uuid> = set_a.union(&set_b).copied().collect();
        assert_eq!(union, expected);

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn wake_up_begin_context_suspend_inbox_rearm_yield_and_unhosted_release() {
        let fx = setup_wake_up_fixture().await;
        let run_id = start_run(
            &fx,
            "wu.capped",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;

        let capped_route = WakeUpClaimRouteInput {
            route_id: fx.route_capped_shared,
            workflow_version_id: fx.v_capped_id,
            queue_id: fx.capped_queue_id,
            queue_priority: 20,
            execution_mode: ExecutionMode::SharedAsync,
        };

        // 1. Claim and test unserved version release -> ReleasedToVersionRoute (returns permits).
        let c1 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![capped_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        assert_eq!(c1.claimed.len(), 1);
        let wu1 = &c1.claimed[0];
        let unserved = begin_wake_up(
            &fx.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: wu1.workflow_run_id,
                retention_class_id: wu1.retention_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu1.claim_generation,
                served_version_ids: Some(vec![fx.v_fast_id]),
                crash_limit: Some(3),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            unserved,
            BeginWakeUpOutcome::ReleasedToVersionRoute {
                target_version_id: fx.v_capped_id
            }
        );

        // 2. Claim again -> release unhosted (writes zero wake-up fact rows & returns permits).
        let c2 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![capped_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu2 = &c2.claimed[0];
        let unhosted = release_wake_up_unhosted(
            &fx.pool,
            StatementLog::Off,
            wu2.workflow_run_id,
            wu2.retention_class_id,
            fx.worker_a,
            wu2.claim_generation,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(unhosted, WakeUpReleaseOutcome::Released);
        let wu_facts: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM horsies.horsies_workflow_run_wake_ups WHERE workflow_run_id = $1",
                &[&run_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(wu_facts, 0);

        // 3. Claim -> Begin (Begun) -> Begin again (AlreadyBegun idempotent).
        let c3 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![capped_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu3 = &c3.claimed[0];
        let beg_req = BeginWakeUpRequest {
            workflow_run_id: wu3.workflow_run_id,
            retention_class_id: wu3.retention_class_id,
            worker_id: fx.worker_a,
            claim_generation: wu3.claim_generation,
            served_version_ids: Some(vec![fx.v_capped_id]),
            crash_limit: Some(3),
        };
        let b1 = begin_wake_up(&fx.pool, StatementLog::Off, &beg_req)
            .await
            .unwrap();
        assert!(matches!(b1, BeginWakeUpOutcome::Begun(_)));
        let b2 = begin_wake_up(&fx.pool, StatementLog::Off, &beg_req)
            .await
            .unwrap();
        assert!(matches!(b2, BeginWakeUpOutcome::AlreadyBegun(_)));

        // Insert a pending inbox command so we test context load AND inbox-present immediate re-arm!
        fx.db
            .client()
            .execute(
                "INSERT INTO horsies.horsies_workflow_run_inbox \
                 (workflow_run_id, seq, other_run_id, signal_seq, step_seq, kind, outcome_kind, command, fact_kind, ending_task_policy) \
                 VALUES ($1, nextval('horsies.horsies_workflow_run_inbox_seq'), NULL, NULL, NULL, 4, NULL, 1, NULL, NULL)",
                &[&run_id],
            )
            .await
            .unwrap();

        let ctx = load_wake_up_context(&fx.pool, StatementLog::Off, run_id, fx.period_class_id)
            .await
            .unwrap();
        match ctx {
            WakeUpContextOutcome::Loaded(c) => {
                assert_eq!(c.workflow_run_id, run_id);
                assert_eq!(c.state, WorkflowRunState::Active);
                assert_eq!(c.wake_up_state, 2);
                assert_eq!(c.inbox.len(), 1);
                assert_eq!(c.inbox[0].kind, 4);
                assert_eq!(c.inbox[0].command, Some(1));
            }
            other => panic!("expected Loaded context, got {other:?}"),
        }

        // Suspend with pending inbox item MUST immediately re-arm (`Released`, not `Suspended`).
        let susp_inbox = suspend_wake_up(
            &fx.pool,
            StatementLog::Off,
            &SuspendWakeUpRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu3.claim_generation,
                steps_recorded: 1,
                next_due_at: None,
                next_route_id: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(susp_inbox, WakeUpReleaseOutcome::Released);

        // Clear inbox, claim + begin, yield (ended_how = 3), claim + begin, rearm (ended_how = 2),
        // then clean suspend (ended_how = 1 -> deletes entry).
        fx.db
            .client()
            .execute(
                "DELETE FROM horsies.horsies_workflow_run_inbox WHERE workflow_run_id = $1",
                &[&run_id],
            )
            .await
            .unwrap();

        let c4 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![capped_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu4 = &c4.claimed[0];
        let _ = begin_wake_up(
            &fx.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu4.claim_generation,
                served_version_ids: None,
                crash_limit: Some(3),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            yield_wake_up(
                &fx.pool,
                StatementLog::Off,
                &YieldWakeUpRequest {
                    workflow_run_id: run_id,
                    retention_class_id: fx.period_class_id,
                    worker_id: fx.worker_a,
                    claim_generation: wu4.claim_generation,
                    steps_recorded: 2,
                    next_route_id: None,
                },
            )
            .await
            .unwrap(),
            WakeUpReleaseOutcome::Released
        );

        let c5 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![capped_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu5 = &c5.claimed[0];
        let _ = begin_wake_up(
            &fx.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu5.claim_generation,
                served_version_ids: None,
                crash_limit: Some(3),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            rearm_wake_up(
                &fx.pool,
                StatementLog::Off,
                &RearmWakeUpRequest {
                    workflow_run_id: run_id,
                    retention_class_id: fx.period_class_id,
                    worker_id: fx.worker_a,
                    claim_generation: wu5.claim_generation,
                    steps_recorded: 0,
                    next_due_at: Utc::now() - chrono::TimeDelta::seconds(1),
                    next_route_id: None,
                },
            )
            .await
            .unwrap(),
            WakeUpReleaseOutcome::Released
        );

        let c6 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![capped_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu6 = &c6.claimed[0];
        let _ = begin_wake_up(
            &fx.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu6.claim_generation,
                served_version_ids: None,
                crash_limit: Some(3),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            suspend_wake_up(
                &fx.pool,
                StatementLog::Off,
                &SuspendWakeUpRequest {
                    workflow_run_id: run_id,
                    retention_class_id: fx.period_class_id,
                    worker_id: fx.worker_a,
                    claim_generation: wu6.claim_generation,
                    steps_recorded: 3,
                    next_due_at: None,
                    next_route_id: None,
                },
            )
            .await
            .unwrap(),
            WakeUpReleaseOutcome::Suspended
        );

        // Verify queue row deleted and capped queue permits fully returned (2 free).
        let q_cnt: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&run_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(q_cnt, 0);

        let free_sum: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT sum(s.free) \
                 FROM horsies.horsies_queue_permit_stripes s \
                 JOIN horsies.horsies_queue_permit_pools p ON p.pool_id = s.pool_id \
                 WHERE p.kind = 1 AND p.queue_id = $1",
                &[&fx.capped_queue_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(free_sum, 2);

        // Verify missing leaf (42P01) returns MissingLeaf cleanly.
        let far_past_id = Uuid::from_bytes([
            0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x01,
        ]);
        let missing =
            load_wake_up_context(&fx.pool, StatementLog::Off, far_past_id, fx.period_class_id)
                .await
                .unwrap();
        assert!(matches!(missing, WakeUpContextOutcome::MissingLeaf { .. }));

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn blamed_crashes_quarantine_at_crash_limit_while_transient_db_errors_never_count() {
        // Verify transient SQLSTATE classification first.
        for code in [
            "08006", "40001", "40P01", "53300", "55P03", "57014", "25006",
        ] {
            let db_err = raised_server_error(code, "simulated transient failure").await;
            let broker_err = BrokerError::Statement(StatementFailure::StatementRefused {
                statement: "test_stmt",
                cause: RefusalCause::Server(Box::new(db_err)),
            });
            assert!(
                is_transient_wake_up_db_error(&broker_err),
                "SQLSTATE {code} must be classified as transient"
            );
        }

        let fx = setup_wake_up_fixture().await;
        // Start with a 1-hour deadline so we also verify quarantine preserves the deadline timer!
        let run_id = start_run(
            &fx,
            "wu.capped",
            WorkflowForm::DurableFunction,
            Some(Duration::from_secs(3600)),
            None,
            None,
        )
        .await;

        let shared_route = WakeUpClaimRouteInput {
            route_id: fx.route_capped_shared,
            workflow_version_id: fx.v_capped_id,
            queue_id: fx.capped_queue_id,
            queue_priority: 20,
            execution_mode: ExecutionMode::SharedAsync,
        };
        let isolated_route = WakeUpClaimRouteInput {
            route_id: fx.route_capped_isolated,
            workflow_version_id: fx.v_capped_id,
            queue_id: fx.capped_queue_id,
            queue_priority: 20,
            execution_mode: ExecutionMode::Isolated,
        };

        // Repeat 3 transient DB errors: crash_count MUST remain 0 and placement MUST remain 1!
        for _ in 0..3 {
            let claimed = claim_wake_ups(
                &fx.pool,
                StatementLog::Off,
                &ClaimWakeUpsRequest {
                    worker_id: fx.worker_a,
                    routes: vec![shared_route],
                    limit: 1,
                    skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
                },
            )
            .await
            .unwrap();
            let wu = &claimed.claimed[0];
            let _ = begin_wake_up(
                &fx.pool,
                StatementLog::Off,
                &BeginWakeUpRequest {
                    workflow_run_id: run_id,
                    retention_class_id: fx.period_class_id,
                    worker_id: fx.worker_a,
                    claim_generation: wu.claim_generation,
                    served_version_ids: None,
                    crash_limit: Some(2),
                },
            )
            .await
            .unwrap();

            let res = record_wake_up_crash_or_quarantine(
                &fx.pool,
                StatementLog::Off,
                &WakeUpCrashRecordRequest {
                    workflow_run_id: run_id,
                    retention_class_id: fx.period_class_id,
                    worker_id: fx.worker_a,
                    claim_generation: wu.claim_generation,
                    crash_limit: 2,
                    failure: WakeUpFailureKind::TransientDatabaseError {
                        steps_recorded: 0,
                        retry_due_at: None,
                    },
                },
            )
            .await
            .unwrap();
            assert_eq!(res, WakeUpReleaseOutcome::Released);
        }

        let row = fx
            .db
            .client()
            .query_one(
                "SELECT state, wake_up_crash_count, wake_up_placement \
                 FROM horsies.horsies_workflow_runs WHERE id = $1 AND retention_class_id = $2",
                &[&run_id, &fx.period_class_id],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, i16>(0), WorkflowRunState::Active.to_db_code());
        assert_eq!(row.get::<_, i16>(1), 0);
        assert_eq!(row.get::<_, i16>(2), 1);

        // Blamed crash #1 (code 8) -> crash_count = 1, placement latches to 2 (isolated route), still Active.
        let c1 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![shared_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu1 = &c1.claimed[0];
        let _ = begin_wake_up(
            &fx.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu1.claim_generation,
                served_version_ids: None,
                crash_limit: Some(2),
            },
        )
        .await
        .unwrap();
        let r1 = record_wake_up_crash_or_quarantine(
            &fx.pool,
            StatementLog::Off,
            &WakeUpCrashRecordRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu1.claim_generation,
                crash_limit: 2,
                failure: WakeUpFailureKind::BlamedCrash {
                    ended_how: SeatEndCode::CrashedAloneInFreshChildProcess,
                    exit: Some(WakeUpExitFacts::os_signal(11)),
                    steps_recorded: 0,
                    next_due_at: None,
                    next_route_id: None,
                },
            },
        )
        .await
        .unwrap();
        assert_eq!(r1, WakeUpReleaseOutcome::Released);

        // Entry must now sit on the ISOLATED route of `wu.capped`!
        let q_route: i32 = fx
            .db
            .client()
            .query_one(
                "SELECT route_id FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&run_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(q_route, fx.route_capped_isolated);

        // Blamed crash #2 (code 9: TimeLimitAloneInOwnCode) -> hits crash_limit = 2 -> QUARANTINED!
        let c2 = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![isolated_route],
                limit: 1,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        let wu2 = &c2.claimed[0];
        let _ = begin_wake_up(
            &fx.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu2.claim_generation,
                served_version_ids: None,
                crash_limit: Some(2),
            },
        )
        .await
        .unwrap();
        let r2 = record_wake_up_crash_or_quarantine(
            &fx.pool,
            StatementLog::Off,
            &WakeUpCrashRecordRequest {
                workflow_run_id: run_id,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: wu2.claim_generation,
                crash_limit: 2,
                failure: WakeUpFailureKind::BlamedCrash {
                    ended_how: SeatEndCode::TimeLimitAloneInOwnCode,
                    exit: None,
                    steps_recorded: 0,
                    next_due_at: None,
                    next_route_id: None,
                },
            },
        )
        .await
        .unwrap();
        assert_eq!(r2, WakeUpReleaseOutcome::Quarantined);

        let q_row = fx
            .db
            .client()
            .query_one(
                "SELECT state, quarantine_reason, wake_up_crash_count, wake_up_placement, deadline \
                 FROM horsies.horsies_workflow_runs WHERE id = $1 AND retention_class_id = $2",
                &[&run_id, &fx.period_class_id],
            )
            .await
            .unwrap();
        assert_eq!(
            q_row.get::<_, i16>(0),
            WorkflowRunState::Quarantined.to_db_code()
        );
        assert_eq!(
            q_row.get::<_, Option<i16>>(1),
            Some(QuarantineReason::WakeUpCrashLimitReached.to_db_code())
        );
        assert_eq!(q_row.get::<_, i16>(2), 2);
        assert_eq!(q_row.get::<_, i16>(3), 2);
        let run_deadline: DateTime<Utc> = q_row.get(4);

        // Quarantine in state 3 MUST preserve the deadline timer in horsies_wake_up_queue!
        let timer_row = fx
            .db
            .client()
            .query_one(
                "SELECT state, route_id, due_at \
                 FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&run_id],
            )
            .await
            .unwrap();
        assert_eq!(timer_row.get::<_, i16>(0), 1);
        assert_eq!(timer_row.get::<_, i32>(1), fx.route_capped_isolated);
        assert_eq!(timer_row.get::<_, DateTime<Utc>>(2), run_deadline);

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn reconnect_reconciliation_recovers_lost_replies_and_unhosted_claims() {
        let fx = setup_wake_up_fixture().await;
        let run_settled = start_run(
            &fx,
            "wu.fast",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;
        let run_rolled_back = start_run(
            &fx,
            "wu.fast",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;
        let run_orphan = start_run(
            &fx,
            "wu.fast",
            WorkflowForm::DurableFunction,
            None,
            None,
            None,
        )
        .await;

        let route = WakeUpClaimRouteInput {
            route_id: fx.route_fast_shared,
            workflow_version_id: fx.v_fast_id,
            queue_id: fx.fast_queue_id,
            queue_priority: 10,
            execution_mode: ExecutionMode::SharedAsync,
        };

        let claimed = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![route],
                limit: 3,
                skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
            },
        )
        .await
        .unwrap();
        assert_eq!(claimed.claimed.len(), 3);

        let by_id = |id: Uuid| {
            claimed
                .claimed
                .iter()
                .find(|c| c.workflow_run_id == id)
                .unwrap()
                .claim_generation
        };
        let gen_settled = by_id(run_settled);
        let gen_rolled = by_id(run_rolled_back);
        let gen_orphan = by_id(run_orphan);

        for (id, g) in [(run_settled, gen_settled), (run_rolled_back, gen_rolled)] {
            let _ = begin_wake_up(
                &fx.pool,
                StatementLog::Off,
                &BeginWakeUpRequest {
                    workflow_run_id: id,
                    retention_class_id: fx.period_class_id,
                    worker_id: fx.worker_a,
                    claim_generation: g,
                    served_version_ids: None,
                    crash_limit: Some(3),
                },
            )
            .await
            .unwrap();
        }

        // Case 1: commit succeeded but reply was lost -> reconcile reports AlreadySettled(Suspended).
        assert_eq!(
            suspend_wake_up(
                &fx.pool,
                StatementLog::Off,
                &SuspendWakeUpRequest {
                    workflow_run_id: run_settled,
                    retention_class_id: fx.period_class_id,
                    worker_id: fx.worker_a,
                    claim_generation: gen_settled,
                    steps_recorded: 1,
                    next_due_at: None,
                    next_route_id: None,
                },
            )
            .await
            .unwrap(),
            WakeUpReleaseOutcome::Suspended
        );

        let res_settled = reconcile_lost_wake_up_reply(
            &fx.pool,
            StatementLog::Off,
            run_settled,
            fx.period_class_id,
            fx.worker_a,
            gen_settled,
        )
        .await
        .unwrap();
        assert_eq!(
            res_settled,
            LostReplyResolution::AlreadySettled {
                wake_up_ended_how: Some(SeatEndCode::Suspended),
                run_state: WorkflowRunState::Active,
                run_ended_at: None,
            }
        );

        // Case 2: commit never took effect -> reconcile reports StillClaimedAndBegun.
        let res_rolled = reconcile_lost_wake_up_reply(
            &fx.pool,
            StatementLog::Off,
            run_rolled_back,
            fx.period_class_id,
            fx.worker_a,
            gen_rolled,
        )
        .await
        .unwrap();
        assert!(matches!(
            res_rolled,
            LostReplyResolution::StillClaimedAndBegun {
                run_state: WorkflowRunState::Active,
                ..
            }
        ));

        // Case 3: worker reconnect reconciliation keeps `run_rolled_back` (locally hosted)
        // and releases `run_orphan` (not hosted) back to waiting (`state = 1`).
        let mut held = HashSet::new();
        held.insert(run_rolled_back);
        let recon =
            reconcile_worker_claimed_wake_ups(&fx.pool, StatementLog::Off, fx.worker_a, &held)
                .await
                .unwrap();
        assert_eq!(recon.kept_hosted, 1);
        assert_eq!(recon.released_unhosted, 1);
        assert_eq!(recon.skipped, 0);

        let orphan_state: i16 = fx
            .db
            .client()
            .query_one(
                "SELECT state FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&run_orphan],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(orphan_state, 1);
        let kept_state: i16 = fx
            .db
            .client()
            .query_one(
                "SELECT state FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&run_rolled_back],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(kept_state, 2);

        // Verify code-16 fresh confirmation keeps entry claimed with a new generation on isolated route.
        let kept = keep_wake_up_for_fresh_confirmation(
            &fx.pool,
            StatementLog::Off,
            &FreshConfirmationRequest {
                workflow_run_id: run_rolled_back,
                retention_class_id: fx.period_class_id,
                worker_id: fx.worker_a,
                claim_generation: gen_rolled,
                exit: WakeUpExitFacts::os_signal(9),
                steps_recorded: 0,
            },
        )
        .await
        .unwrap();
        let new_gen = match kept {
            FreshConfirmationOutcome::Kept {
                new_claim_generation,
            } => new_claim_generation,
            other => panic!("expected Kept, got {other:?}"),
        };
        assert!(new_gen > gen_rolled);
        let q_row = fx
            .db
            .client()
            .query_one(
                "SELECT state, route_id, claim_generation FROM horsies.horsies_wake_up_queue \
                 WHERE workflow_run_id = $1",
                &[&run_rolled_back],
            )
            .await
            .unwrap();
        assert_eq!(q_row.get::<_, i16>(0), 2);
        assert_eq!(q_row.get::<_, i32>(1), fx.route_fast_isolated);
        assert_eq!(q_row.get::<_, i64>(2), new_gen);

        assert_unreached_confirmation_keeps_the_loss(&fx, run_rolled_back, gen_rolled, new_gen)
            .await;
        let _ = gen_orphan;
        fx.pool.close();
        fx.db.drop().await;
    }

    /// The records of `run`, by generation, as `(generation, ended_how)`.
    async fn records_of(fx: &WakeUpFixture, run: Uuid) -> Vec<(i64, i16)> {
        fx.db
            .client()
            .query(
                "SELECT wake_up_generation, ended_how FROM horsies.horsies_workflow_run_wake_ups \
                 WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
                &[&run],
            )
            .await
            .unwrap()
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    }

    /// The confirmation `new_gen` of `run` (kept after the loss of
    /// `lost_gen` in a reused child) begins and never reaches its child:
    /// its release writes no record, the run's begun generation goes back to
    /// the generation of the loss, the entry waits again, and the probe of
    /// the next claim reads the loss (seat end 16) again.
    async fn assert_unreached_confirmation_keeps_the_loss(
        fx: &WakeUpFixture,
        run: Uuid,
        lost_gen: i64,
        new_gen: i64,
    ) {
        let before = records_of(fx, run).await;
        assert_eq!(
            before.last(),
            Some(&(lost_gen, SeatEndCode::LostInReusedChildProcess.to_db_code()))
        );
        let request = BeginWakeUpRequest {
            workflow_run_id: run,
            retention_class_id: fx.period_class_id,
            worker_id: fx.worker_a,
            claim_generation: new_gen,
            served_version_ids: None,
            crash_limit: Some(3),
        };
        let begun = begin_wake_up(&fx.pool, StatementLog::Off, &request)
            .await
            .unwrap();
        assert!(matches!(begun, BeginWakeUpOutcome::Begun(_)), "{begun:?}");
        let released = release_unreached_confirmation(
            &fx.pool,
            StatementLog::Off,
            run,
            fx.period_class_id,
            fx.worker_a,
            new_gen,
        )
        .await
        .unwrap();
        assert_eq!(released, WakeUpReleaseOutcome::Released);
        assert_eq!(records_of(fx, run).await, before, "no record was written");
        let row = fx
            .db
            .client()
            .query_one(
                "SELECT r.wake_up_state, r.wake_up_generation, q.state \
                 FROM horsies.horsies_workflow_runs r JOIN horsies.horsies_wake_up_queue q \
                   ON q.workflow_run_id = r.id WHERE r.id = $1",
                &[&run],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, i16>(0), 1, "no wake-up runs");
        assert_eq!(row.get::<_, Option<i64>>(1), Some(lost_gen));
        assert_eq!(row.get::<_, i16>(2), 1, "the entry waits");
        let probe = crate::broker::claims::read_replaced_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &[crate::broker::claims::ReplacedWakeUpKey {
                workflow_run_id: run,
                retention_class_id: fx.period_class_id,
            }],
        )
        .await
        .unwrap();
        assert!(probe.found[&run].needs_fresh_process_confirmation());
    }

    #[tokio::test]
    async fn state6_wake_up_deadline_pass_and_state7_arrival_pass() {
        let fx = setup_wake_up_fixture().await;
        let _ = fx.wait_limit_id;
        let limit = DeclaredRunLimit {
            limit_name: "wu.wait_one".to_owned(),
            scope: RunLimitScope::WholeLimit,
            limit_key_digest: Uuid::nil(),
        };

        // Holder fills the single `wu.wait_one` place (`max_open = 1`).
        let holder = start_run(
            &fx,
            "wu.limited",
            WorkflowForm::DurableFunction,
            None,
            None,
            Some(limit.clone()),
        )
        .await;
        // Waiter enters state 6 with a 5s deadline.
        let waiter = start_run(
            &fx,
            "wu.limited",
            WorkflowForm::DurableFunction,
            Some(Duration::from_secs(5)),
            None,
            Some(limit.clone()),
        )
        .await;
        // Delayed run enters state 7.
        let delayed = start_run(
            &fx,
            "wu.limited",
            WorkflowForm::DurableFunction,
            None,
            Some(Duration::from_secs(10)),
            Some(limit),
        )
        .await;

        let waiter_state: i16 = fx
            .db
            .client()
            .query_one(
                "SELECT state FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&waiter],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(waiter_state, 6);

        // Backdate waiter deadline so it is expired now.
        fx.db
            .client()
            .execute(
                "UPDATE horsies.horsies_wake_up_queue \
                 SET deadline = horsies.horsies_now() - interval '1 second' \
                 WHERE workflow_run_id = $1",
                &[&waiter],
            )
            .await
            .unwrap();

        let report = run_wake_up_deadline_pass(&fx.pool, StatementLog::Off, 16)
            .await
            .expect("run wake-up deadline pass");
        assert_eq!(report.expired_waiting_for_limit_place, 1);
        assert_eq!(report.total_ended(), 1);

        // Waiter ended expired (`state = 10`), removed from wait line & queue; holder still holds place!
        let w_run_state: i16 = fx
            .db
            .client()
            .query_one(
                "SELECT state FROM horsies.horsies_workflow_runs WHERE id = $1 AND retention_class_id = $2",
                &[&waiter, &fx.period_class_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(w_run_state, WorkflowRunState::Expired.to_db_code());
        let waiter_rows: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM horsies.horsies_run_limit_waiters WHERE subject_id = $1",
                &[&waiter],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(waiter_rows, 0);
        let holder_places: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM horsies.horsies_run_limit_places WHERE holder_id = $1",
                &[&holder],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(holder_places, 1);

        // Backdate delayed state-7 arrival and run `run_workflow_arrival_pass` -> transitions 7 -> 6 (limit still held).
        fx.db
            .client()
            .execute(
                "UPDATE horsies.horsies_wake_up_queue \
                 SET due_at = horsies.horsies_now() - interval '1 second', \
                     arrives_at = horsies.horsies_now() - interval '1 second' \
                 WHERE workflow_run_id = $1",
                &[&delayed],
            )
            .await
            .unwrap();

        let arr = run_workflow_arrival_pass(&fx.pool, StatementLog::Off, 16)
            .await
            .expect("run workflow arrival pass");
        assert_eq!(arr.queued_waiter, 1);
        let delayed_state: i16 = fx
            .db
            .client()
            .query_one(
                "SELECT state FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
                &[&delayed],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(delayed_state, 6);

        let _ = fx.route_limited_shared;
        fx.pool.close();
        fx.db.drop().await;
    }
}
