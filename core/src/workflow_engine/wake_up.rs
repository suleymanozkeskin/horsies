//! Workflow wake-up queue lifecycle operations: claim, begin, leaf-named
//! context loading, suspend/re-arm/yield/unhosted release, fresh-process
//! confirmation, blamed-crash quarantine vs transient-DB error accounting,
//! and lost-reply / reconnect reconciliation.
//!
//! Design invariants:
//! - Claimed wake-ups carry no wall-clock database lease; liveness is enforced
//!   by worker beats, dead-worker reaping, reconnect reconciliation via
//!   `perennial_wake_up_queue_claimed_by_worker`, and child-process seat-occupant
//!   leases.
//! - Every workflow-run leaf read names BOTH primary-key columns (`id` and
//!   `retention_class_id`) and handles missing leaves (`42P01`) explicitly.
//! - Blamed seat ends (`8`, `9`, `13`, `14`) increment `wake_up_crash_count`,
//!   latch `wake_up_placement = 2`, and quarantine the run with
//!   `QuarantineReason::WakeUpCrashLimitReached` once the configured
//!   `wake_up_crash_limit` is reached (preserving any run deadline/end-window
//!   timer on the declared route for states `3` and `6`). A wake-up that runs
//!   no code of its run takes the declared route, whatever the placement is.
//! - A refused statement (`28`) and an unreadable record (`29`) increment
//!   `wake_up_crash_count` too. They keep the placement, and the release
//!   quarantines nothing for them: the engine writes that quarantine itself, with
//!   its cause (`workflow_engine::engine_failure`).
//! - Transient database, connection, lock, and statement-timeout errors NEVER
//!   increment `wake_up_crash_count`.

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

#[cfg(test)]
pub use crate::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest, WakeUpClaimRouteInput};
#[cfg(test)]
use crate::broker::expiry_and_orphans::{run_wake_up_deadline_pass, run_workflow_arrival_pass};
#[cfg(test)]
use crate::core::defaults::{
    DEFAULT_WAKE_UP_LINGER_MICROS, DEFAULT_WAKE_UP_TIME_LIMIT_MICROS,
    DEFAULT_WAKE_UP_TIME_SLICE_MICROS,
};
use crate::test_runtime::{crash_site, CrashPoint};

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, first_row, one_row, query_in, query_on, query_unnamed_in, roll_back,
    RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{ChildProcessExitKind, SeatEndCode, WorkflowRunState};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::child_cascade::enter_ending_by_waiting_cancel_in;
use crate::workflow_engine::quarantine::WakeUpFence;

/// Default cooperative cancel grace window for a wake-up turn (5 s).
pub const DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS: u64 = 5_000_000;

// ---------------------------------------------------------------------------
// Prepared SQL statements
// ---------------------------------------------------------------------------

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
         had_older_running_defect, \
         run_trace_id, \
         run_span_id, \
         wake_up_span_id \
     FROM perennial.perennial_begin_wake_up($1, $2, $3, $4, $5, $6)",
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
    "SELECT perennial.perennial_release_wake_up( \
         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13 \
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
        ParameterType::Bool,
        ParameterType::Bool,
    ],
);

static CALL_RELEASE_UNREACHED_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_call_release_unreached_wake_up",
    "SELECT perennial.perennial_release_unreached_wake_up($1, $2, $3, $4, $5) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Bool,
    ],
);

static CALL_GIVE_BACK_UNBEGUN_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_call_give_back_unbegun_wake_up",
    "SELECT perennial.perennial_give_back_unbegun_wake_up( \
         $1, $2, $3, $4::bigint * interval '1 microsecond' \
     ) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static READ_RECORDED_STEPS: TypedStatement = TypedStatement::new(
    "wake_up_read_recorded_steps",
    "SELECT steps_recorded AS steps_of_record FROM perennial.perennial_workflow_run_wake_ups \
     WHERE workflow_run_id = $1 AND wake_up_generation = $2 AND retention_class_id = $3",
    &[
        ParameterType::Uuid,
        ParameterType::Int8,
        ParameterType::Int2,
    ],
);

static CALL_KEEP_FOR_FRESH_CONFIRMATION: TypedStatement = TypedStatement::new(
    "wake_up_call_keep_for_fresh_confirmation",
    "SELECT keep_status, new_claim_generation \
     FROM perennial.perennial_keep_wake_up_for_fresh_confirmation($1, $2, $3, $4, $5, $6, $7)",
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

static CALL_COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "wake_up_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication() AS waited",
    &[],
);

static PROBE_WAKE_UP_QUEUE_ROW: TypedStatement = TypedStatement::new(
    "wake_up_probe_queue_row",
    "SELECT state, worker_id, claim_generation \
     FROM perennial.perennial_wake_up_queue \
     WHERE workflow_run_id = $1",
    &[ParameterType::Uuid],
);

static LIST_WORKER_CLAIMED_WAKE_UPS: TypedStatement = TypedStatement::new(
    "wake_up_list_worker_claimed",
    "SELECT workflow_run_id, retention_class_id, claim_generation \
     FROM perennial.perennial_wake_up_queue \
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
    /// an explicit positive `wake_up_crash_limit`. The worker boot builds its
    /// policy with [`WakeUpPolicy::new`]; tests use the defaults.
    #[cfg(test)]
    pub fn with_crash_limit(wake_up_crash_limit: i16) -> Result<Self, WakeUpPolicyError> {
        Self::new(
            Duration::from_micros(DEFAULT_WAKE_UP_TIME_LIMIT_MICROS),
            Duration::from_micros(DEFAULT_WAKE_UP_TIME_SLICE_MICROS),
            Duration::from_micros(DEFAULT_WAKE_UP_LINGER_MICROS),
            Duration::from_micros(DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS),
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

/// Parameters for [`begin_wake_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginWakeUpRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    /// Optional set of workflow version ids served by this worker. When set,
    /// a run whose effective version (its pending version, or its version with
    /// no move pending) is not served is released to that version's claim route
    /// without starting its body.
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
    /// The trace id of the run span tree.
    pub run_trace_id: Uuid,
    /// The span id of the run span.
    pub run_span_id: i64,
    /// The span id of this wake-up.
    pub wake_up_span_id: i64,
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
    /// The wake-up cannot run `target_version_id`, the run's effective version:
    /// the entry was claimed on the route of another version (a version move was
    /// recorded, cleared or refused after the entry took its route), or
    /// `served_version_ids` does not hold that version. The entry moved to that
    /// version's route and its permits were returned.
    ReleasedToVersionRoute { target_version_id: i32 },
    /// Entry was absent or no longer claimed by `(worker_id, claim_generation)`.
    LostClaim,
    /// Workflow run row or its leaf partition does not exist.
    RunAbsent,
    /// A newer generation had already begun or another worker owns the generation.
    Defect,
}

/// Child-process exit facts attached to seat-end codes that require them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpExitFacts {
    pub exit_kind: ChildProcessExitKind,
    pub exit_value: Option<i32>,
}

impl WakeUpExitFacts {
    /// Builds validated exit facts matching `perennial_workflow_run_wake_ups_exit_by_seat_end`.
    pub fn new(
        exit_kind: ChildProcessExitKind,
        exit_value: Option<i32>,
    ) -> Result<Self, BrokerError> {
        if exit_kind.requires_exit_value() != exit_value.is_some() {
            return Err(BrokerError::ClaimContract(ContractBreach::impossible(
                "the exit of a wake-up",
                format!(
                    "it names the exit kind {} with the exit value {exit_value:?}",
                    exit_kind.as_str()
                ),
            )));
        }
        Ok(Self {
            exit_kind,
            exit_value,
        })
    }
}

/// The step count that the record of a wake-up stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepsRecorded {
    /// The count that the engine reported at the end of the wake-up.
    Known(i32),
    /// The wake-up ended before its engine reported a count: the server counts
    /// the steps that started or ended since the begin of the wake-up
    /// (`perennial_steps_recorded_since`).
    CountFromJournal,
}

impl StepsRecorded {
    /// The count for the record of a wake-up that ended with `ended_how` after
    /// the runs of its engine reported `reported` steps. An engine that ends its
    /// wake-up reports every step. After any other end (a time limit, a failed
    /// database call, a loss) the server counts. Pure.
    pub(crate) const fn at_end(ended_how: SeatEndCode, reported: i32) -> Self {
        match ended_how {
            SeatEndCode::Suspended
            | SeatEndCode::ReArmed
            | SeatEndCode::Yielded
            | SeatEndCode::WorkflowRunEnded
            | SeatEndCode::QuarantinedWorkflowRun
            | SeatEndCode::NewSegment => Self::Known(reported),
            SeatEndCode::WorkerShutdownDrainBound
            | SeatEndCode::CrashedAloneInFreshChildProcess
            | SeatEndCode::TimeLimitAloneInOwnCode
            | SeatEndCode::WorkerLost
            | SeatEndCode::LostWithSharedChildProcess
            | SeatEndCode::KilledAsNeighbourOfBlockedLoop
            | SeatEndCode::BlockedSharedEventLoop
            | SeatEndCode::StuckChildKilled
            | SeatEndCode::EndNotRecorded
            | SeatEndCode::LostInReusedChildProcess
            | SeatEndCode::TimeLimitOnSharedSeat
            | SeatEndCode::TimeLimitInDatabaseCall
            | SeatEndCode::BodyEnded
            | SeatEndCode::StoppedAtStopRequest
            | SeatEndCode::KilledAsNeighbourOfStuckOccupant
            | SeatEndCode::InlineStepStoppedByWakeUpTimeLimit
            | SeatEndCode::StoredInputUnreadable
            | SeatEndCode::SeatOccupantLeaseExpired
            | SeatEndCode::SeatDefect
            | SeatEndCode::DatabaseCallFailed
            | SeatEndCode::DatabaseStatementRefused
            | SeatEndCode::RecordUnreadable
            | SeatEndCode::ResultRefusedByValueCodec
            | SeatEndCode::InlineStepStoppedByDatabaseFailure => Self::CountFromJournal,
        }
    }

    /// The parameter `p_steps_recorded` of the statements that write a wake-up
    /// record: none asks the server to count. Pure.
    pub(crate) fn parameter(self) -> Option<i32> {
        match self {
            Self::Known(steps) => Some(steps.max(0)),
            Self::CountFromJournal => None,
        }
    }
}

/// The primary key of the record of one wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WakeUpRecordKey {
    pub run: WorkflowRunLocation,
    /// The claim generation under which the wake-up began.
    pub wake_up_generation: i64,
}

/// What a read of the step count of a wake-up record found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordedSteps {
    Counted(u64),
    /// The wake-up has no record: it never began, or its end is not written.
    NoRecord,
}

/// Outcome returned by `perennial_release_wake_up` wrappers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpReleaseOutcome {
    /// Entry deleted from `perennial_wake_up_queue` and permits returned (clean suspend with no pending work).
    Suspended,
    /// Entry moved back to waiting (`state = 1`) and permits returned.
    Released,
    /// Run quarantined with `QuarantineReason::WakeUpCrashLimitReached` and permits returned.
    Quarantined,
    /// Run was already terminal (`state 7..=10`); stale entry deleted and permits returned.
    AlreadyEnded,
    /// Claim fence did not match `(worker_id, claim_generation)`.
    LostClaim,
    /// Entry was already absent from `perennial_wake_up_queue`.
    WakeUpAbsent,
    /// Workflow run row or leaf was absent.
    RunAbsent,
    /// Newer generation had already begun or another worker held the same generation.
    Defect,
}

/// The answer of a clean release of a begun wake-up ([`suspend_wake_up`],
/// [`rearm_wake_up`], [`yield_wake_up`]: a clean end code and no crash
/// limit), as an engine acts on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanReleaseOutcome {
    /// `SUSPENDED` or `RELEASED`: the release applied the clean end.
    Applied,
    /// `LOST_CLAIM`: the entry waits again or another claim holds it; this
    /// wake-up wrote nothing at its release.
    LostClaim,
    /// `WAKE_UP_ABSENT`: the entry of the run is gone.
    WakeUpAbsent,
    /// `RUN_ABSENT`: the run row or its leaf is gone.
    RunAbsent,
    /// `ALREADY_ENDED`: the run had ended; the release deleted the claimed
    /// entry and returned its permits, and wrote no wake-up fact.
    RunEnded,
}

impl CleanReleaseOutcome {
    /// The clean release answer of `released`, the answer of the release of
    /// generation `claim_generation` of run `workflow_run_id`. Pure.
    ///
    /// Errors: [`BrokerError::ClaimContract`] naming the run and the
    /// generation for `QUARANTINED`, which `perennial_release_wake_up` answers
    /// only for a crash end under a crash limit, and for `DEFECT`: a newer
    /// generation of the run began or another worker holds this generation
    /// while this wake-up held its claim, so two wake-ups ran the run. The
    /// release moved the entry back to waiting and returned the permits; no
    /// end of this wake-up is written.
    pub fn of_release(
        workflow_run_id: Uuid,
        claim_generation: i64,
        released: WakeUpReleaseOutcome,
    ) -> Result<Self, BrokerError> {
        let never_answers = |what: &str| {
            let release = format!(
                "the clean release of the wake-up of workflow run {workflow_run_id} generation \
                 {claim_generation}"
            );
            Err(BrokerError::ClaimContract(ContractBreach::impossible(
                release, what,
            )))
        };
        match released {
            WakeUpReleaseOutcome::Suspended | WakeUpReleaseOutcome::Released => Ok(Self::Applied),
            WakeUpReleaseOutcome::LostClaim => Ok(Self::LostClaim),
            WakeUpReleaseOutcome::WakeUpAbsent => Ok(Self::WakeUpAbsent),
            WakeUpReleaseOutcome::RunAbsent => Ok(Self::RunAbsent),
            WakeUpReleaseOutcome::AlreadyEnded => Ok(Self::RunEnded),
            WakeUpReleaseOutcome::Quarantined => never_answers(
                "it answered QUARANTINED, which only a crash end under a crash limit answers",
            ),
            WakeUpReleaseOutcome::Defect => never_answers(
                "it answered DEFECT: a newer generation began or another worker holds this \
                 generation while this wake-up held its claim",
            ),
        }
    }
}

/// Parameters for [`suspend_wake_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuspendWakeUpRequest {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub steps_recorded: i32,
    /// The time at which the run is due again by itself: the end of a sleep, of a
    /// wait or of a retry delay, or its end window. When `None` and no inbox or ready
    /// steps exist, the entry is deleted.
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
    pub owed_work: OwedWork,
    pub next_route_id: Option<i32>,
}

/// What the work that a wake-up left (a ready step, an inbox item, a version
/// move) does to the due time of the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwedWork {
    /// The next wake-up is due at once: it can do the work.
    MakesTheRunDueNow,
    /// The work waits for the due time too: what stopped this wake-up would stop
    /// the next one at once.
    WaitsForTheDueTime,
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
    pub steps_recorded: StepsRecorded,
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

/// Why the engine of a wake-up stopped with an error, for a run that is due
/// again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineStopCause {
    /// A database call failed for a cause that can clear. It never increments
    /// `wake_up_crash_count`.
    DatabaseCallFailed,
    /// The database refused a statement for a cause that stays. It increments
    /// `wake_up_crash_count`.
    DatabaseStatementRefused,
    /// A stored row, or an answer of the database, broke the contract of its
    /// reader. It increments `wake_up_crash_count`.
    RecordUnreadable,
    /// The value codec of the app failed on the value that ends the run. It
    /// increments `wake_up_crash_count`.
    ResultRefusedByValueCodec,
}

impl EngineStopCause {
    /// The seat end of a wake-up whose engine stopped for this cause. Pure.
    pub const fn seat_end(self) -> SeatEndCode {
        match self {
            Self::DatabaseCallFailed => SeatEndCode::DatabaseCallFailed,
            Self::DatabaseStatementRefused => SeatEndCode::DatabaseStatementRefused,
            Self::RecordUnreadable => SeatEndCode::RecordUnreadable,
            Self::ResultRefusedByValueCodec => SeatEndCode::ResultRefusedByValueCodec,
        }
    }
}

/// Classification of a wake-up failure passed to [`record_wake_up_crash_or_quarantine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeUpFailureKind {
    /// Certain culprit crash (`8`, `9`, `13`, `14`): increments
    /// `wake_up_crash_count`, latches `wake_up_placement = 2`, and quarantines
    /// once `wake_up_crash_count >= crash_limit`. A wake-up that began before
    /// the ending of its run ran the body, which the ending does not run: its
    /// crash leaves the count.
    BlamedCrash {
        ended_how: SeatEndCode,
        exit: Option<WakeUpExitFacts>,
        steps_recorded: StepsRecorded,
        next_due_at: Option<DateTime<Utc>>,
        next_route_id: Option<i32>,
    },
    /// Unblamed seat end (`7`, `10`, `11`, `12`, `17`, `18`, `21`, `24`, `25`):
    /// NEVER increments `wake_up_crash_count`.
    UnblamedSeatEnd {
        ended_how: SeatEndCode,
        exit: Option<WakeUpExitFacts>,
        steps_recorded: StepsRecorded,
        next_due_at: Option<DateTime<Utc>>,
        next_route_id: Option<i32>,
    },
    /// The engine stopped with an error, and the run is due again: recorded with
    /// the seat end of `cause` (`26`, `28`, `29` or `30`). The next wake-up is due after
    /// the delay of `perennial_database_failure_delay`. It moves no run to another
    /// route and quarantines none. A time limit that fires inside a database call
    /// is an unblamed seat end of its own (`18`).
    EngineStopped {
        cause: EngineStopCause,
        steps_recorded: StepsRecorded,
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
    /// The claims of the rows in `released_unhosted`. One that had begun has a
    /// wake-up record, whose steps the server counted.
    pub(crate) released: Vec<WakeUpRecordKey>,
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

/// The answer `raw` of `perennial_release_wake_up`, as `statement` read it. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming `statement` for a status that the
/// function does not answer.
pub(crate) fn decode_release_outcome(
    statement: &'static str,
    raw: &str,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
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
            statement,
            reason: format!("unknown perennial_release_wake_up status {other:?}"),
        }
        .into()),
    }
}

/// What the release of a wake-up does to the `wake_up_crash_count` of its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrashCountRule {
    /// A clean end starts the count at 0 again. A blamed end, a refused statement
    /// and an unreadable record add one. Every other end leaves it.
    ByTheEnd,
    /// As `ByTheEnd`, and a blamed end that reaches this count quarantines the
    /// run.
    LimitedTo(i16),
    /// The count stays: the end is clean, and the wake-up did not reach the
    /// code that crashed.
    Stays,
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
    steps_recorded: StepsRecorded,
    next_due_at: Option<DateTime<Utc>>,
    next_route_id: Option<i32>,
    owed_work: OwedWork,
    crash_count: CrashCountRule,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    let refused = |what: &str| {
        let release = format!(
            "the release of the wake-up of workflow run {workflow_run_id} with the seat end {}",
            ended_how.as_str()
        );
        BrokerError::ClaimContract(ContractBreach::impossible(release, what))
    };
    if !ended_how.is_wake_up_code() {
        return Err(refused("this seat end is none of a wake-up"));
    }
    if ended_how.requires_exit_facts() && exit.is_none() {
        return Err(refused(
            "this seat end has exit facts, and the call has none",
        ));
    }
    if !ended_how.allows_exit_facts() && exit.is_some() {
        return Err(refused(
            "this seat end has no exit facts, and the call has them",
        ));
    }
    if let Some(facts) = exit {
        let _ = WakeUpExitFacts::new(facts.exit_kind, facts.exit_value)?;
    }

    let ended_how_code = ended_how.to_db_code();
    let exit_kind_code = exit.map(|f| f.exit_kind.to_db_code());
    let exit_value = exit.and_then(|f| f.exit_value);
    let steps = steps_recorded.parameter();

    let (crash_limit, keep_crash_count) = match crash_count {
        CrashCountRule::ByTheEnd => (None, false),
        CrashCountRule::LimitedTo(limit) => (Some(limit), false),
        CrashCountRule::Stays => (None, true),
    };
    let owed_work_waits = match owed_work {
        OwedWork::MakesTheRunDueNow => false,
        OwedWork::WaitsForTheDueTime => true,
    };

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RELEASE_WAKE_UP, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    tx.watch_spans(workflow_run_id, retention_class_id);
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
        .value(&keep_crash_count)
        .value(&owed_work_waits)
        .finish();
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RELEASE_WAKE_UP)?;
    let status: String = column(&row, &CALL_RELEASE_WAKE_UP, "status")?;
    let released = decode_release_outcome(CALL_RELEASE_WAKE_UP.name(), &status)?;
    if released == WakeUpReleaseOutcome::Quarantined {
        // A cancel of its parent can have arrived while the last wake-up of the run crashed.
        let run = WorkflowRunLocation {
            workflow_run_id,
            retention_class_id,
        };
        Box::pin(enter_ending_by_waiting_cancel_in(
            &mut tx, log, run, deadline,
        ))
        .await?;
    }
    crash_site(CrashPoint::ChildProcessDiesInWakeUp);
    crash_site(CrashPoint::BeforeWakeUpSliceCommit);
    tx.commit(deadline).await?;
    crash_site(CrashPoint::AfterWakeUpSliceCommit);
    Ok(released)
}

// ---------------------------------------------------------------------------
// Public SQL-backed wake-up operations
// ---------------------------------------------------------------------------

/// The status of a begin that did nothing, because its transaction is not
/// `READ COMMITTED`.
const NEEDS_TRANSACTION: &str = "NEEDS_TRANSACTION";

/// Begins a claimed wake-up via `perennial_begin_wake_up`: one statement in
/// autocommit, so one round trip. The function does all its writes in that
/// statement, which is one transaction.
///
/// A session at another isolation level than `READ COMMITTED` (behind PgBouncer
/// in transaction mode the core cannot set it) gets [`NEEDS_TRANSACTION`] and
/// nothing is written: the begin is sent again in a `READ COMMITTED`
/// transaction.
///
/// Errors: a failed statement or `COMMIT`, and a row that breaks the contract of
/// the function. After a lost reply it is unknown whether the wake-up began; a
/// repeat answers [`BeginWakeUpOutcome::AlreadyBegun`] then.
pub async fn begin_wake_up(
    pool: &CorePool,
    log: StatementLog,
    request: &BeginWakeUpRequest,
) -> Result<BeginWakeUpOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_BEGIN_WAKE_UP, deadline).await?;
    let stmt = CALL_BEGIN_WAKE_UP
        .bind()
        .value(&request.workflow_run_id)
        .value(&request.retention_class_id)
        .value(&request.worker_id)
        .value(&request.claim_generation)
        .value(&request.served_version_ids)
        .value(&request.crash_limit)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_BEGIN_WAKE_UP)?;
    let status: String = column(&row, &CALL_BEGIN_WAKE_UP, "begin_status")?;
    if status != NEEDS_TRANSACTION {
        return begin_outcome_of(request, &row);
    }
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let outcome = begin_outcome_of(request, &one_row(rows, &CALL_BEGIN_WAKE_UP)?)?;
    tx.commit(deadline).await?;
    Ok(outcome)
}

/// The outcome that the row `row` of `perennial_begin_wake_up` names for
/// `request`. Pure.
///
/// Errors: a status or a column that breaks the contract of the function, also
/// [`NEEDS_TRANSACTION`] from a `READ COMMITTED` transaction.
fn begin_outcome_of(
    request: &BeginWakeUpRequest,
    row: &Row,
) -> Result<BeginWakeUpOutcome, BrokerError> {
    let status: String = column(row, &CALL_BEGIN_WAKE_UP, "begin_status")?;
    let began_at: Option<DateTime<Utc>> = column(row, &CALL_BEGIN_WAKE_UP, "began_at")?;
    let run_state_code: Option<i16> = column(row, &CALL_BEGIN_WAKE_UP, "run_state")?;
    let workflow_version_id: Option<i32> = column(row, &CALL_BEGIN_WAKE_UP, "workflow_version_id")?;
    let pending_version_id: Option<i32> = column(row, &CALL_BEGIN_WAKE_UP, "pending_version_id")?;
    let form_code: Option<i16> = column(row, &CALL_BEGIN_WAKE_UP, "form")?;
    let wake_up_placement: Option<i16> = column(row, &CALL_BEGIN_WAKE_UP, "wake_up_placement")?;
    let wake_up_crash_count: Option<i16> = column(row, &CALL_BEGIN_WAKE_UP, "wake_up_crash_count")?;
    let wake_up_suspect_count: Option<i16> =
        column(row, &CALL_BEGIN_WAKE_UP, "wake_up_suspect_count")?;
    let ended_at: Option<DateTime<Utc>> = column(row, &CALL_BEGIN_WAKE_UP, "ended_at")?;
    let run_deadline: Option<DateTime<Utc>> = column(row, &CALL_BEGIN_WAKE_UP, "deadline")?;
    let end_window_ends_at: Option<DateTime<Utc>> =
        column(row, &CALL_BEGIN_WAKE_UP, "end_window_ends_at")?;
    let had_older_running_defect: bool =
        column(row, &CALL_BEGIN_WAKE_UP, "had_older_running_defect")?;
    let run_trace_id: Option<Uuid> = column(row, &CALL_BEGIN_WAKE_UP, "run_trace_id")?;
    let run_span_id: Option<i64> = column(row, &CALL_BEGIN_WAKE_UP, "run_span_id")?;
    let wake_up_span_id: Option<i64> = column(row, &CALL_BEGIN_WAKE_UP, "wake_up_span_id")?;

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
        // NOT NULL columns of the run row (`perennial_workflow_runs`).
        let placement = wake_up_placement.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing wake_up_placement".to_owned(),
        })?;
        let crash_count = wake_up_crash_count.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing wake_up_crash_count".to_owned(),
        })?;
        let suspect_count = wake_up_suspect_count.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing wake_up_suspect_count".to_owned(),
        })?;
        let run_trace_id = run_trace_id.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing run_trace_id".to_owned(),
        })?;
        let run_span_id = run_span_id.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing run_span_id".to_owned(),
        })?;
        let wake_up_span_id = wake_up_span_id.ok_or_else(|| RowDecodeError::Shape {
            statement: CALL_BEGIN_WAKE_UP.name(),
            reason: "BEGUN/ALREADY_BEGUN row missing wake_up_span_id".to_owned(),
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
            wake_up_placement: placement,
            wake_up_crash_count: crash_count,
            wake_up_suspect_count: suspect_count,
            deadline: run_deadline,
            end_window_ends_at,
            had_older_running_defect,
            run_trace_id,
            run_span_id,
            wake_up_span_id,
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
            reason: format!("unknown perennial_begin_wake_up status {other:?}"),
        }
        .into()),
    }
}

/// How a wake-up ends that leaves its run waiting, in both forms of a workflow: it
/// is re-armed when it gives the due time of the next one, and suspended when only an
/// event starts the next one. The deadline of the run is no such due time. Pure.
pub(crate) const fn end_of_waiting_wake_up(next_due_at: Option<DateTime<Utc>>) -> SeatEndCode {
    match next_due_at {
        Some(_) => SeatEndCode::ReArmed,
        None => SeatEndCode::Suspended,
    }
}

/// Cleanly ends a begun wake-up whose run waits ([`end_of_waiting_wake_up`]).
///
/// Resets `wake_up_crash_count = 0` while preserving `wake_up_suspect_count`
/// and `wake_up_placement`. If an inbox item or ready step (in active state)
/// arrived while this wake-up ran, or a version move was recorded that it did
/// not run, `perennial_release_wake_up` immediately re-arms the queue entry
/// instead of deleting it and returns [`WakeUpReleaseOutcome::Released`].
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
        end_of_waiting_wake_up(request.next_due_at),
        None,
        StepsRecorded::Known(request.steps_recorded),
        request.next_due_at,
        request.next_route_id,
        OwedWork::MakesTheRunDueNow,
        CrashCountRule::ByTheEnd,
    )
    .await
}

/// Suspends a begun wake-up that found the retry of its inline step not due
/// yet, as [`suspend_wake_up`] does, and keeps `wake_up_crash_count`. The body
/// did not get past the step. When the attempt before the retry crashed, the
/// retry can crash too, and the crash limit counts both.
pub(crate) async fn suspend_before_inline_retry(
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
        end_of_waiting_wake_up(request.next_due_at),
        None,
        StepsRecorded::Known(request.steps_recorded),
        request.next_due_at,
        request.next_route_id,
        OwedWork::MakesTheRunDueNow,
        CrashCountRule::Stays,
    )
    .await
}

/// Cleanly re-arms a begun wake-up (`ended_how = 2`) for a specific
/// `next_due_at`, or due now when this wake-up left work (an inbox item, a
/// ready step in active state or a version move that it did not run) and
/// `owed_work` says that the next one can do it.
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
        StepsRecorded::Known(request.steps_recorded),
        Some(request.next_due_at),
        request.next_route_id,
        request.owed_work,
        CrashCountRule::ByTheEnd,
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
        StepsRecorded::Known(request.steps_recorded),
        None,
        request.next_route_id,
        OwedWork::MakesTheRunDueNow,
        CrashCountRule::ByTheEnd,
    )
    .await
}

/// Releases a claimed-not-begun (unhosted) wake-up back to `state = 1` without
/// writing a wake-up fact row or touching crash/suspect counters. A begun one
/// gets its record, with `SeatEndCode::WorkerLost` and the steps that it
/// recorded.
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
        StepsRecorded::CountFromJournal,
        next_due_at,
        next_route_id,
        OwedWork::MakesTheRunDueNow,
        CrashCountRule::ByTheEnd,
    )
    .await
}

/// Releases the fresh-process confirmation `claim_generation` of
/// `workflow_run_id`, claimed or begun, which never reached its fresh child,
/// with no wake-up record (`perennial_release_unreached_wake_up`): the
/// begun generation of the run goes back to the generation of its last record
/// (the code-16 record of the loss), so the next begin of the run is again a
/// fresh-process confirmation; the entry waits on the `ISOLATED` route of the
/// run's effective version (on the declared one when the wake-up runs no code of
/// the run), due at once, with its permits returned.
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
    let claim = UnreachedClaim {
        workflow_run_id,
        retention_class_id,
        worker_id,
        claim_generation,
    };
    release_with_no_record(pool, log, &claim, UnreachedKind::Confirmation).await
}

/// Releases the begun wake-up `claim_generation` of `workflow_run_id`, which
/// no child process took, with no wake-up record
/// (`perennial_release_unreached_wake_up`): none of its code ran. The begun
/// generation of the run goes back to the generation of its last record, or
/// to none, so no read shows that it began; the entry waits again, due at
/// once, with its permits returned, on the route of the seat that it had, of
/// the run's effective version.
///
/// Outcomes and errors: as [`release_unreached_confirmation`].
pub async fn release_unreached_wake_up(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    let claim = UnreachedClaim {
        workflow_run_id,
        retention_class_id,
        worker_id,
        claim_generation,
    };
    release_with_no_record(pool, log, &claim, UnreachedKind::AnyOther).await
}

/// Gives the claim `claim_generation` of `workflow_run_id` back, whose begin did
/// not get the lock of its run (`perennial_give_back_unbegun_wake_up`): the entry
/// waits on its route, due `due_after` from now, with its permits returned. One
/// statement in autocommit; it takes no lock of the run.
///
/// Outcomes: `Released`; `LostClaim` (nothing changed).
///
/// Errors: the checkout or the statement failed ([`BrokerError`]). A statement
/// whose outcome is unknown can have given the claim back; else the entry stays
/// claimed. The claim lease does not end the claim of a worker that gives beats,
/// so the caller must give it back again; a reconcile
/// ([`reconcile_worker_claimed_wake_ups`]) releases it too.
pub async fn give_back_unbegun_wake_up(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    due_after: Duration,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    let statement = &CALL_GIVE_BACK_UNBEGUN_WAKE_UP;
    let due_after_micros = i64::try_from(due_after.as_micros()).unwrap_or(i64::MAX);
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let stmt = statement
        .bind()
        .value(&workflow_run_id)
        .value(&worker_id)
        .value(&claim_generation)
        .value(&due_after_micros)
        .finish();
    let row = one_row(query_on(&mut conn, log, &stmt, deadline).await?, statement)?;
    let status: String = column(&row, statement, "status")?;
    decode_release_outcome(statement.name(), &status)
}

/// [`give_back_unbegun_wake_up`] in the open transaction `tx`, for the claim that `fence`
/// names. Does not end `tx`.
///
/// Errors: the statement failed; `tx` is then aborted.
pub(crate) async fn give_back_unbegun_wake_up_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    fence: WakeUpFence,
    due_after: Duration,
    deadline: WorkDeadline,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    let statement = &CALL_GIVE_BACK_UNBEGUN_WAKE_UP;
    let due_after_micros = i64::try_from(due_after.as_micros()).unwrap_or(i64::MAX);
    let stmt = statement
        .bind()
        .value(&workflow_run_id)
        .value(&fence.worker_id)
        .value(&fence.claim_generation)
        .value(&due_after_micros)
        .finish();
    let row = one_row(query_in(tx, log, &stmt, deadline).await?, statement)?;
    let status: String = column(&row, statement, "status")?;
    decode_release_outcome(statement.name(), &status)
}

/// The claim of a wake-up that no child process took.
struct UnreachedClaim {
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
}

/// Which wake-up no child process took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnreachedKind {
    /// The wake-up after a loss in a reused child process: only a fresh
    /// isolated child runs it.
    Confirmation,
    /// The next wake-up takes the seat that this one had.
    AnyOther,
}

/// Releases `claim`, a wake-up of `kind` that no child process took, with no
/// wake-up record, in a transaction of its own, and reads its status.
async fn release_with_no_record(
    pool: &CorePool,
    log: StatementLog,
    claim: &UnreachedClaim,
    kind: UnreachedKind,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    let statement = &CALL_RELEASE_UNREACHED_WAKE_UP;
    let is_confirmation = kind == UnreachedKind::Confirmation;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let stmt = statement
        .bind()
        .value(&claim.workflow_run_id)
        .value(&claim.retention_class_id)
        .value(&claim.worker_id)
        .value(&claim.claim_generation)
        .value(&is_confirmation)
        .finish();
    let rows = query_in(&mut tx, log, &stmt, deadline).await?;
    let row = one_row(rows, statement)?;
    let status: String = column(&row, statement, "status")?;
    tx.commit(deadline).await?;
    match status.as_str() {
        "RELEASED" => Ok(WakeUpReleaseOutcome::Released),
        "ALREADY_ENDED" => Ok(WakeUpReleaseOutcome::AlreadyEnded),
        "LOST_CLAIM" => Ok(WakeUpReleaseOutcome::LostClaim),
        "WAKE_UP_ABSENT" => Ok(WakeUpReleaseOutcome::WakeUpAbsent),
        "RUN_ABSENT" => Ok(WakeUpReleaseOutcome::RunAbsent),
        other => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("unknown status {other:?} of a release with no record"),
        }
        .into()),
    }
}

/// Records `SeatEndCode::LostInReusedChildProcess` (`16`) and keeps the entry
/// claimed in place with permits held and a freshly minted `claim_generation`
/// for immediate fresh-process confirmation. The entry takes the `ISOLATED`
/// route of the version that it was claimed on, whose queue gave the permits;
/// the begin of the confirmation takes it to a version that a move named since.
pub async fn keep_wake_up_for_fresh_confirmation(
    pool: &CorePool,
    log: StatementLog,
    request: &FreshConfirmationRequest,
) -> Result<FreshConfirmationOutcome, BrokerError> {
    let _ = WakeUpExitFacts::new(request.exit.exit_kind, request.exit.exit_value)?;
    let exit_kind = request.exit.exit_kind.to_db_code();
    let steps = request.steps_recorded.parameter();
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_KEEP_FOR_FRESH_CONFIRMATION, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    tx.watch_spans(request.workflow_run_id, request.retention_class_id);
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
            reason: format!(
                "unknown perennial_keep_wake_up_for_fresh_confirmation status {other:?}"
            ),
        }
        .into()),
    }
}

/// Settles an abnormal wake-up end, strictly distinguishing blamed culprit
/// crashes (which increment `wake_up_crash_count` and quarantine at
/// `crash_limit`) from unblamed seat ends (which NEVER increment
/// `wake_up_crash_count`) and from an engine that stopped (which increments it by
/// its [`EngineStopCause`] and quarantines nothing here).
pub async fn record_wake_up_crash_or_quarantine(
    pool: &CorePool,
    log: StatementLog,
    request: &WakeUpCrashRecordRequest,
) -> Result<WakeUpReleaseOutcome, BrokerError> {
    let refused = |what: String| {
        let end = format!(
            "the abnormal end of the wake-up of workflow run {}",
            request.workflow_run_id
        );
        BrokerError::ClaimContract(ContractBreach::impossible(end, what))
    };
    if request.crash_limit < 1 {
        let limit = request.crash_limit;
        return Err(refused(format!("its crash limit is {limit}, below 1")));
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
                let code = ended_how.as_str();
                return Err(refused(format!(
                    "it is a blamed crash with the seat end {code}, which blames no run"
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
                OwedWork::MakesTheRunDueNow,
                CrashCountRule::LimitedTo(request.crash_limit),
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
                let code = ended_how.as_str();
                return Err(refused(format!(
                    "it blames no run with the seat end {code}, which blames its run"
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
                OwedWork::MakesTheRunDueNow,
                CrashCountRule::ByTheEnd,
            )
            .await
        }
        WakeUpFailureKind::EngineStopped {
            cause,
            steps_recorded,
        } => {
            invoke_release_wake_up(
                pool,
                log,
                request.workflow_run_id,
                request.retention_class_id,
                request.worker_id,
                request.claim_generation,
                cause.seat_end(),
                None,
                *steps_recorded,
                None,
                None,
                OwedWork::MakesTheRunDueNow,
                CrashCountRule::ByTheEnd,
            )
            .await
        }
    }
}

/// Reconciles an ambiguous / lost commit reply (`OutcomeUnknown`) for one
/// `(workflow_run_id, worker_id, claim_generation)`.
///
/// Calls `perennial_commit_waits_for_replication()` before reading so primary
/// failover visibility is established, then probes the workflow run leaf, the
/// wake-up fact leaf, and `perennial_wake_up_queue` to determine whether the lost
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
        "perennial_workflow_runs",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;
    let wake_leaf = retention_leaf_name(
        "perennial_workflow_run_wake_ups",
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
         FROM perennial.{run_leaf} \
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
         FROM perennial.{wake_leaf} \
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

/// Reads the step count in the wake-up record `key`, by its primary key.
///
/// Errors: the checkout or the statement failed; a row that does not decode.
pub(crate) async fn read_recorded_steps(
    pool: &CorePool,
    log: StatementLog,
    key: WakeUpRecordKey,
) -> Result<RecordedSteps, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &READ_RECORDED_STEPS, deadline).await?;
    let bound = READ_RECORDED_STEPS
        .bind()
        .value(&key.run.workflow_run_id)
        .value(&key.wake_up_generation)
        .value(&key.run.retention_class_id)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let Some(row) = first_row(rows) else {
        return Ok(RecordedSteps::NoRecord);
    };
    let steps: i32 = column(&row, &READ_RECORDED_STEPS, "steps_of_record")?;
    let steps = u64::try_from(steps).map_err(|_negative| RowDecodeError::Shape {
        statement: READ_RECORDED_STEPS.name(),
        reason: format!("a wake-up record with {steps} steps breaks its CHECK"),
    })?;
    Ok(RecordedSteps::Counted(steps))
}

/// Scans `perennial_wake_up_queue` via `perennial_wake_up_queue_claimed_by_worker`
/// after a worker reconnects or a wake-up claim, begin or end write errors,
/// and releases any entries claimed by `worker_id` whose runs `locally_held`
/// does not name (the runs whose wake-ups the worker holds, at any of its
/// claim generations).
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

    // The first release that waited for the lock of its run: the others go on.
    let mut behind_a_lock: Option<BrokerError> = None;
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
            StepsRecorded::CountFromJournal,
            None,
            None,
            OwedWork::MakesTheRunDueNow,
            CrashCountRule::ByTheEnd,
        )
        .await;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) if error.waited_in_the_server() => {
                let _first = behind_a_lock.get_or_insert(error);
                continue;
            }
            Err(error) => return Err(error),
        };

        match outcome {
            WakeUpReleaseOutcome::Released
            | WakeUpReleaseOutcome::Suspended
            | WakeUpReleaseOutcome::AlreadyEnded => {
                summary.released_unhosted += 1;
                summary.released.push(WakeUpRecordKey {
                    run: WorkflowRunLocation {
                        workflow_run_id,
                        retention_class_id,
                    },
                    wake_up_generation: gen_id,
                });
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

    match behind_a_lock {
        None => Ok(summary),
        Some(error) => Err(error),
    }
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
        RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WorkerIdentity,
        WorkflowDeclaration, WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration,
        TEST_CLAIM_LEASE, TEST_DEATH_SPAN, TEST_DURABLE_SEGMENT_STEPS, TEST_SETTLE_SPAN,
    };
    use crate::broker::workflow_start::{
        prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
        WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem,
    };
    use crate::catalog::{QuarantineReason, SeatEndCode, WorkflowRunState};
    use crate::core::history::commands::CoverageOptions;
    use crate::core::history::enqueue::{DeclaredRunLimitBinding, RunLimitKeying};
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
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = $2",
                &[&vid, &mode.to_db_code()],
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
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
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
                place_reuse: None,
                when_full: RunLimitWhenFull::Wait,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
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
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
                    version: 1,
                    wake_up_queue: "fast".to_owned(),
                    wake_up_priority: 25,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wu.capped".to_owned(),
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
                    version: 1,
                    wake_up_queue: "capped".to_owned(),
                    wake_up_priority: 30,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wu.unlimited".to_owned(),
                    body: WorkflowVersionBody::Graph,
                    version: 1,
                    wake_up_queue: "unlimited".to_owned(),
                    wake_up_priority: 40,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wu.limited".to_owned(),
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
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
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
            ],
            code_schedules: crate::CodeSchedules::NoSet,
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 8_388_608,
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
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
        run_limit: Option<DeclaredRunLimitBinding>,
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
    async fn claim_wake_ups_honors_route_priority_pause_permits_and_generic_plan() {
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
                "INSERT INTO perennial.perennial_queue_pauses (command_id, paused_at, queue_id) \
                 VALUES ($1, perennial.perennial_now(), $2)",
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

        let out = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: all_routes.clone(),
                limit: crate::broker::claims::ClaimLimit::from_constant(3),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .expect("claim wake-ups");

        assert!(out.worker_live);
        assert!(!out.cluster_permits_exhausted);
        // Should claim: 2 from `capped` (capped at 2 permits, leaving capped_3),
        // 0 from paused `fast`, and 1 from `unlimited` (`unlim_1`, the oldest due).
        assert_eq!(out.claimed.len(), 3);
        let claimed_ids: Vec<Uuid> = out.claimed.iter().map(|c| c.workflow_run_id).collect();
        assert!(!claimed_ids.contains(&fast_1));
        assert!(!claimed_ids.contains(&unlim_2));
        assert!(claimed_ids.contains(&unlim_1));
        // Capped queue claims appear before unlimited (priority 20 < 30) and hold queue_stripe.
        assert_eq!(out.claimed[0].queue_id, fx.capped_queue_id);
        assert_eq!(out.claimed[1].queue_id, fx.capped_queue_id);
        assert!(out.claimed[0].queue_stripe.is_some());
        assert!(out.claimed[1].queue_stripe.is_some());
        assert_eq!(out.claimed[2].workflow_run_id, unlim_1);
        assert_eq!(out.claimed[2].queue_stripe, None);

        // Verify capped queue permit stripes reached 0 free while third capped run stays waiting.
        let free_sum: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT coalesce(sum(s.free), 0) \
                 FROM perennial.perennial_queue_permit_stripes s \
                 JOIN perennial.perennial_queue_permit_pools p ON p.pool_id = s.pool_id \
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
                limit: crate::broker::claims::ClaimLimit::from_constant(2),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .expect("claim on exhausted capped queue");
        assert!(out_exhausted.claimed.is_empty());
        assert_eq!(out_exhausted.exhausted_queue_ids, vec![fx.capped_queue_id]);
        assert!(capped_1 != capped_2 && capped_2 != capped_3);

        // Unpause `fast` -> `fast_1` is claimed ahead of `unlim_2`.
        fx.db
            .client()
            .execute(
                "DELETE FROM perennial.perennial_queue_pauses WHERE queue_id = $1",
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
                limit: crate::broker::claims::ClaimLimit::from_constant(2),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .expect("claim after unpause");
        assert_eq!(out2.claimed.len(), 2);
        assert_eq!(out2.claimed[0].workflow_run_id, fast_1);
        assert_eq!(out2.claimed[1].workflow_run_id, unlim_2);

        // Verify the generic plan of the per-route read uses an Index Scan on
        // `perennial_wake_up_queue_claim`.
        let explain_client = fx.db.connect().await;
        explain_client
            .batch_execute(
                "SET enable_seqscan = off; \
                 SET plan_cache_mode = force_generic_plan; \
                 PREPARE wake_up_claim_plan(int4, int2, int4) AS \
                 SELECT e.workflow_run_id, e.due_at \
                 FROM perennial.perennial_wake_up_queue e \
                 WHERE e.route_id = $1 \
                   AND e.priority = $2 \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= perennial.perennial_now() \
                 ORDER BY e.due_at, e.workflow_run_id \
                 LIMIT $3 \
                 FOR UPDATE OF e SKIP LOCKED;",
            )
            .await
            .expect("prepare wake-up claim generic plan");

        let explain_sql = format!(
            "EXPLAIN (COSTS OFF) EXECUTE wake_up_claim_plan({}, 25::smallint, 10)",
            fx.route_fast_shared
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
            plan_text.contains("perennial_wake_up_queue_claim"),
            "generic plan must scan perennial_wake_up_queue_claim, got:\n{plan_text}"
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
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            runs_held_by_worker: Vec::new(),
        };
        let req_b = ClaimWakeUpsRequest {
            worker_id: fx.worker_b,
            routes: vec![route],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            runs_held_by_worker: Vec::new(),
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

    /// The claim skips the runs that the claiming worker still holds
    /// (`runs_held_by_worker`), on the statement of a queue with no permit
    /// limit and on the statement of a capped queue: a skipped entry stays
    /// due and unclaimed, and the next claim that does not name it takes it.
    #[tokio::test]
    async fn claim_wake_ups_skips_the_runs_that_the_worker_holds() {
        let fx = setup_wake_up_fixture().await;
        let unlimited_route = WakeUpClaimRouteInput {
            route_id: fx.route_unlimited_shared,
            workflow_version_id: fx.v_unlimited_id,
            queue_id: fx.unlimited_queue_id,
            queue_priority: 30,
            execution_mode: ExecutionMode::SharedAsync,
        };
        let capped_route = WakeUpClaimRouteInput {
            route_id: fx.route_capped_shared,
            workflow_version_id: fx.v_capped_id,
            queue_id: fx.capped_queue_id,
            queue_priority: 20,
            execution_mode: ExecutionMode::SharedAsync,
        };
        for (name, route) in [
            ("wu.unlimited", unlimited_route),
            ("wu.capped", capped_route),
        ] {
            let held = start_run(&fx, name, WorkflowForm::DurableFunction, None, None, None).await;
            let other = start_run(&fx, name, WorkflowForm::DurableFunction, None, None, None).await;
            let claim = |runs_held_by_worker: Vec<Uuid>| ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![route],
                limit: crate::broker::claims::ClaimLimit::from_constant(4),
                runs_held_by_worker,
            };

            let skipping = claim_wake_ups(&fx.pool, StatementLog::Off, &claim(vec![held]))
                .await
                .expect("the claim that skips the held run");
            let claimed: Vec<Uuid> = skipping.claimed.iter().map(|c| c.workflow_run_id).collect();
            assert_eq!(claimed, vec![other], "{name}: the held run is skipped");
            let waiting: bool = fx
                .db
                .client()
                .query_one(
                    "SELECT claimed_at IS NULL FROM perennial.perennial_wake_up_queue \
                     WHERE workflow_run_id = $1",
                    &[&held],
                )
                .await
                .expect("read the skipped entry")
                .get(0);
            assert!(waiting, "{name}: the skipped entry stays unclaimed");

            let next = claim_wake_ups(&fx.pool, StatementLog::Off, &claim(Vec::new()))
                .await
                .expect("the claim that names no held run");
            let claimed: Vec<Uuid> = next.claimed.iter().map(|c| c.workflow_run_id).collect();
            assert_eq!(claimed, vec![held], "{name}: the next claim takes it");
        }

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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1",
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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                "INSERT INTO perennial.perennial_workflow_run_inbox \
                 (workflow_run_id, seq, other_run_id, signal_seq, step_seq, kind, outcome_kind, command, fact_kind, ending_task_policy) \
                 VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, NULL, 4, NULL, 1, NULL, NULL)",
                &[&run_id],
            )
            .await
            .unwrap();

        let begun = match &b1 {
            BeginWakeUpOutcome::Begun(begun) => begun,
            other => panic!("expected Begun, got {other:?}"),
        };
        assert_eq!(begun.workflow_run_id, run_id);
        assert_eq!(begun.run_state, WorkflowRunState::Active);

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
                "DELETE FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1",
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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                    owed_work: OwedWork::MakesTheRunDueNow,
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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                "SELECT count(*) FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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
                 FROM perennial.perennial_queue_permit_stripes s \
                 JOIN perennial.perennial_queue_permit_pools p ON p.pool_id = s.pool_id \
                 WHERE p.kind = 1 AND p.queue_id = $1",
                &[&fx.capped_queue_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(free_sum, 2);

        fx.pool.close();
        fx.db.drop().await;
    }

    /// Ends `run` as completed and gives the time from which it held a place of
    /// its run limit, as the ended run keeps it.
    async fn place_time_after_the_end(fx: &WakeUpFixture, run: Uuid) -> Option<DateTime<Utc>> {
        let client = fx.db.client();
        let ended: String = client
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&run, &fx.period_class_id],
            )
            .await
            .expect("end the run")
            .get(0);
        assert_eq!(ended, "ENDED");
        client
            .query_one(
                "SELECT limit_place_taken_at FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("read the ended run")
            .get(0)
    }

    /// An ended run keeps the time from which it held its place, so the load of
    /// a limit over time counts it. A run that got its place from the end of
    /// another run has a later time; a run that ended in the line has none, and
    /// neither has a run with no limit.
    #[tokio::test]
    async fn an_ended_run_keeps_the_time_from_which_it_held_a_place_of_its_run_limit() {
        let fx = setup_wake_up_fixture().await;
        let limited = || Some(DeclaredRunLimitBinding::whole("wu.wait_one"));
        let form = WorkflowForm::DurableFunction;
        let holder = start_run(&fx, "wu.limited", form, None, None, limited()).await;
        let next = start_run(&fx, "wu.limited", form, None, None, limited()).await;
        let in_line = start_run(&fx, "wu.limited", form, None, None, limited()).await;
        let unlimited = start_run(&fx, "wu.unlimited", form, None, None, None).await;
        let held_since: DateTime<Utc> = fx
            .db
            .client()
            .query_one(
                "SELECT taken_from FROM perennial.perennial_run_limit_places WHERE holder_id = $1",
                &[&holder],
            )
            .await
            .expect("read the place of the holder")
            .get(0);

        assert_eq!(place_time_after_the_end(&fx, in_line).await, None);
        assert_eq!(place_time_after_the_end(&fx, unlimited).await, None);
        assert_eq!(
            place_time_after_the_end(&fx, holder).await,
            Some(held_since)
        );
        let next_held_since = place_time_after_the_end(&fx, next)
            .await
            .expect("the next run held the place");
        assert!(next_held_since > held_since, "{next_held_since}");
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
                broker_err.is_retryable(),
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
                    limit: crate::broker::claims::ClaimLimit::from_constant(1),
                    runs_held_by_worker: Vec::new(),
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
                    failure: WakeUpFailureKind::EngineStopped {
                        cause: EngineStopCause::DatabaseCallFailed,
                        steps_recorded: StepsRecorded::Known(0),
                    },
                },
            )
            .await
            .unwrap();
            assert_eq!(res, WakeUpReleaseOutcome::Released);
            // The wake-up after a database failure waits: its delay passes.
            let moved = fx
                .db
                .client()
                .execute(
                    "UPDATE perennial.perennial_wake_up_queue SET due_at = perennial.perennial_now() \
                     WHERE workflow_run_id = $1 AND state = 1",
                    &[&run_id],
                )
                .await
                .unwrap();
            assert_eq!(moved, 1);
        }

        let row = fx
            .db
            .client()
            .query_one(
                "SELECT state, wake_up_crash_count, wake_up_placement \
                 FROM perennial.perennial_workflow_runs WHERE id = $1 AND retention_class_id = $2",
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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                    exit: Some(
                        WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(11))
                            .expect("an OS signal carries its number"),
                    ),
                    steps_recorded: StepsRecorded::Known(0),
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
                "SELECT route_id FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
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
                    steps_recorded: StepsRecorded::Known(0),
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
                 FROM perennial.perennial_workflow_runs WHERE id = $1 AND retention_class_id = $2",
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

        // Quarantine in state 3 MUST preserve the deadline timer in perennial_wake_up_queue!
        let timer_row = fx
            .db
            .client()
            .query_one(
                "SELECT state, route_id, due_at \
                 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&run_id],
            )
            .await
            .unwrap();
        assert_eq!(timer_row.get::<_, i16>(0), 1);
        // The wake-up of the timer only moves the run to its ending.
        assert_eq!(timer_row.get::<_, i32>(1), fx.route_capped_shared);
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
                limit: crate::broker::claims::ClaimLimit::from_constant(3),
                runs_held_by_worker: Vec::new(),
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
                "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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
                "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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
                exit: WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(9))
                    .expect("an OS signal carries its number"),
                steps_recorded: StepsRecorded::Known(0),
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
                "SELECT state, route_id, claim_generation FROM perennial.perennial_wake_up_queue \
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
                "SELECT wake_up_generation, ended_how FROM perennial.perennial_workflow_run_wake_ups \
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
                 FROM perennial.perennial_workflow_runs r JOIN perennial.perennial_wake_up_queue q \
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

    /// The pass settles each waiter in its own transaction. A waiter whose
    /// stored facts refuse its end does not hold back the waiters after it, and
    /// the pass reports the failure.
    #[tokio::test]
    async fn a_waiter_whose_end_is_refused_does_not_hold_back_the_waiters_after_it() {
        let fx = setup_wake_up_fixture().await;
        let limit = DeclaredRunLimitBinding {
            limit_name: "wu.wait_one".to_owned(),
            keying: RunLimitKeying::WholeLimit,
            limit_key_digest: Uuid::nil(),
        };
        let mut runs = Vec::new();
        for _ in 0..3 {
            let form = WorkflowForm::DurableFunction;
            let limited = Some(limit.clone());
            runs.push(start_run(&fx, "wu.limited", form, None, None, limited).await);
        }
        let (refused, after) = (runs[1], runs[2]);
        let client = fx.db.client();
        // An ending with the cause of a fail cannot end as expired.
        let ending = client
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET state = 4, intended_end = 8, ending_task_policy = 2, ending_cause = 9, \
                     ending_started_at = perennial.perennial_now() \
                 WHERE id = $1",
                &[&refused],
            )
            .await
            .expect("store an ending of the first waiter");
        let expired = client
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET deadline = perennial.perennial_now() \
                     - CASE WHEN workflow_run_id = $1 THEN interval '2 s' ELSE interval '1 s' END \
                 WHERE state = 6",
                &[&refused],
            )
            .await
            .expect("move both deadlines to the past");
        assert_eq!((ending, expired), (1, 2));

        let pass = run_wake_up_deadline_pass(&fx.pool, StatementLog::Off, 16).await;
        assert!(pass.is_err(), "the pass reports the refused end: {pass:?}");
        let states = client
            .query_one(
                "SELECT (SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1), \
                        (SELECT state FROM perennial.perennial_workflow_runs WHERE id = $2)",
                &[&refused, &after],
            )
            .await
            .expect("read both runs");
        let states: (i16, i16) = (states.get(0), states.get(1));
        assert_eq!(states, (4, WorkflowRunState::Expired.to_db_code()));
        fx.pool.close();
        fx.db.drop().await;
    }

    /// The state of the entry of `run`.
    async fn entry_state(fx: &WakeUpFixture, run: Uuid) -> i16 {
        fx.db
            .client()
            .query_one(
                "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the entry")
            .get(0)
    }

    /// Moves the claim of the wake-up of `run` and the last beat of its worker `ago`
    /// seconds into the past, and runs one lease expiry pass.
    async fn lease_pass_after(fx: &WakeUpFixture, run: Uuid, claimed_ago: i32, beat_ago: i32) {
        let client = fx.db.client();
        let aged = client
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET claimed_at = perennial.perennial_now() - $2::integer * interval '1 second' \
                 WHERE workflow_run_id = $1 AND state = 2",
                &[&run, &claimed_ago],
            )
            .await
            .expect("age the claim");
        assert_eq!(aged, 1);
        let _workers = client
            .execute(
                "UPDATE perennial.perennial_workers SET \
                     booted_at = perennial.perennial_now() - interval '1 day', \
                     alive_at = perennial.perennial_now() - $1::integer * interval '1 second'",
                &[&beat_ago],
            )
            .await
            .expect("age the last beat");
        let batch = crate::broker::expiry_and_orphans::PassBatchSize::from_constant(64);
        let _returned = crate::broker::expiry_and_orphans::run_lease_expiry_pass(
            &fx.pool,
            StatementLog::Off,
            batch,
        )
        .await
        .expect("the lease expiry pass");
    }

    /// A run whose wake-up worker A claimed and did not begin.
    async fn claimed_run(fx: &WakeUpFixture) -> (Uuid, crate::broker::claims::ClaimedWakeUp) {
        let run = start_run(fx, "wu.unlimited", WorkflowForm::Graph, None, None, None).await;
        let route = WakeUpClaimRouteInput {
            route_id: fx.route_unlimited_shared,
            workflow_version_id: fx.v_unlimited_id,
            queue_id: fx.unlimited_queue_id,
            queue_priority: 30,
            execution_mode: ExecutionMode::SharedAsync,
        };
        let mut claimed = claim_wake_ups(
            &fx.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: fx.worker_a,
                routes: vec![route],
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .expect("claim the wake-up");
        (run, claimed.claimed.pop().expect("one wake-up is claimed"))
    }

    /// A worker that dies between the claim of a wake-up and its begin started
    /// no code of the run. The claim ends with the claim lease, as the claim of
    /// an attempt does, and not with the death span of the worker.
    #[tokio::test]
    async fn a_wake_up_claim_that_never_began_goes_back_when_the_claim_lease_ended() {
        let fx = setup_wake_up_fixture().await;
        let (run, _claimed) = claimed_run(&fx).await;

        lease_pass_after(&fx, run, 61, 59).await;
        assert_eq!(entry_state(&fx, run).await, 2, "its worker gave a beat");
        lease_pass_after(&fx, run, 61, 61).await;
        assert_eq!(entry_state(&fx, run).await, 1, "the lease ended");

        fx.pool.close();
        fx.db.drop().await;
    }

    /// The begin of `claimed` by worker A.
    async fn begin_of(
        fx: &WakeUpFixture,
        claimed: &crate::broker::claims::ClaimedWakeUp,
    ) -> BeginWakeUpOutcome {
        let request = BeginWakeUpRequest {
            workflow_run_id: claimed.workflow_run_id,
            retention_class_id: claimed.retention_class_id,
            worker_id: fx.worker_a,
            claim_generation: claimed.claim_generation,
            served_version_ids: None,
            crash_limit: None,
        };
        begin_wake_up(&fx.pool, StatementLog::Off, &request)
            .await
            .expect("the begin answers")
    }

    /// A worker that was declared dead renews no claim: the wake-up that it never
    /// began goes back at once. The one that it began stays with it until its
    /// settle span passed.
    #[tokio::test]
    async fn the_claim_of_a_dead_worker_ends_at_once_and_its_begun_wake_up_stays() {
        let fx = setup_wake_up_fixture().await;
        let (begun, claimed) = claimed_run(&fx).await;
        assert!(matches!(
            begin_of(&fx, &claimed).await,
            BeginWakeUpOutcome::Begun(_)
        ));
        let (unbegun, _claimed) = claimed_run(&fx).await;
        lease_pass_after(&fx, unbegun, 1, 1).await;
        assert_eq!(entry_state(&fx, unbegun).await, 2, "its worker lives");
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_workers \
                 SET dead_at = greatest(perennial.perennial_now(), alive_at) WHERE worker_id = $1",
                &[&fx.worker_a],
            )
            .await
            .expect("declare worker A dead");

        lease_pass_after(&fx, unbegun, 1, 1).await;
        assert_eq!(entry_state(&fx, unbegun).await, 1);
        assert_eq!(entry_state(&fx, begun).await, 2);

        fx.pool.close();
        fx.db.drop().await;
    }

    /// The child process of a begun wake-up can still run, so its claim lasts while its
    /// worker lives. A begin that comes after the end of the lease is refused.
    #[tokio::test]
    async fn the_lease_pass_leaves_a_begun_wake_up_and_a_late_begin_has_lost_its_claim() {
        let fx = setup_wake_up_fixture().await;
        let (begun, claimed) = claimed_run(&fx).await;
        assert!(matches!(
            begin_of(&fx, &claimed).await,
            BeginWakeUpOutcome::Begun(_)
        ));
        lease_pass_after(&fx, begun, 3600, 3600).await;
        assert_eq!(entry_state(&fx, begun).await, 2, "the wake-up began");

        let (late, claimed) = claimed_run(&fx).await;
        lease_pass_after(&fx, late, 61, 61).await;
        let refused = begin_of(&fx, &claimed).await;
        assert!(
            matches!(refused, BeginWakeUpOutcome::LostClaim),
            "{refused:?}"
        );
        assert_eq!(entry_state(&fx, late).await, 1);

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn state6_wake_up_deadline_pass_and_state7_arrival_pass() {
        let fx = setup_wake_up_fixture().await;
        let _ = fx.wait_limit_id;
        let limit = DeclaredRunLimitBinding {
            limit_name: "wu.wait_one".to_owned(),
            keying: RunLimitKeying::WholeLimit,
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
                "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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
                "UPDATE perennial.perennial_wake_up_queue \
                 SET deadline = perennial.perennial_now() - interval '1 second' \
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
                "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1 AND retention_class_id = $2",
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
                "SELECT count(*) FROM perennial.perennial_run_limit_waiters WHERE subject_id = $1",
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
                "SELECT count(*) FROM perennial.perennial_run_limit_places WHERE holder_id = $1",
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
                "UPDATE perennial.perennial_wake_up_queue \
                 SET due_at = perennial.perennial_now() - interval '1 second', \
                     arrives_at = perennial.perennial_now() - interval '1 second' \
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
                "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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

#[cfg(test)]
mod begin_isolation_tests;
#[cfg(test)]
mod database_failure_tests;
#[cfg(test)]
mod route_tests;
#[cfg(test)]
mod steps_recorded_tests;

#[cfg(test)]
mod clean_release_tests {
    use super::*;

    fn run() -> Uuid {
        Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0077)
    }

    fn of(released: WakeUpReleaseOutcome) -> Result<CleanReleaseOutcome, BrokerError> {
        CleanReleaseOutcome::of_release(run(), 41, released)
    }

    #[test]
    fn each_answer_of_a_clean_release_keeps_its_own_outcome() {
        for (released, expected) in [
            (
                WakeUpReleaseOutcome::Suspended,
                CleanReleaseOutcome::Applied,
            ),
            (WakeUpReleaseOutcome::Released, CleanReleaseOutcome::Applied),
            (
                WakeUpReleaseOutcome::LostClaim,
                CleanReleaseOutcome::LostClaim,
            ),
            (
                WakeUpReleaseOutcome::WakeUpAbsent,
                CleanReleaseOutcome::WakeUpAbsent,
            ),
            (
                WakeUpReleaseOutcome::RunAbsent,
                CleanReleaseOutcome::RunAbsent,
            ),
            (
                WakeUpReleaseOutcome::AlreadyEnded,
                CleanReleaseOutcome::RunEnded,
            ),
        ] {
            assert_eq!(of(released).expect("an outcome"), expected, "{released:?}");
        }
    }

    /// The graph engine once took both answers as the clean end it asked for.
    #[test]
    fn a_defect_or_a_quarantine_answer_is_a_contract_error_not_a_clean_end() {
        for (released, word) in [
            (WakeUpReleaseOutcome::Defect, "DEFECT"),
            (WakeUpReleaseOutcome::Quarantined, "QUARANTINED"),
        ] {
            match of(released).expect_err("refused") {
                BrokerError::ClaimContract(breach) => {
                    let text = breach.to_string();
                    assert!(text.contains(word), "{text}");
                    assert!(text.contains(&run().to_string()), "{text}");
                    assert!(text.contains("generation 41"), "{text}");
                }
                other => panic!("expected a claim contract error, got {other}"),
            }
        }
    }
}

#[cfg(test)]
mod unreached_release_tests;
