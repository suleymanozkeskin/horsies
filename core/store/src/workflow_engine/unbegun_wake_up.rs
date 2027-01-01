//! The claim of a wake-up that goes back without a run of its body: the release
//! of a claim that no process hosts, and the give-back of a claim whose begin did
//! not get the lock of its run.
//!
//! The facts of a begun wake-up ([`BegunWakeUp`]) and the statement that ends a
//! claim ([`invoke_release_wake_up`]) are here too: the ends of a wake-up that ran
//! its body (`workflow_engine::wake_up`) call the same statement.

use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, column, one_row, query_in, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::waiting_cancel::enter_ending_by_waiting_cancel_in;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{ChildProcessExitKind, SeatEndCode, WorkflowRunState};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::crash_points::{crash_site, CrashPoint};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::length::postgres_millis_setting;
use perennial_core_model::core::wake_up_fence::WakeUpFence;

use crate::broker::migrations::SET_LOCAL_LOCK_TIMEOUT;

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

static CALL_GIVE_BACK_UNBEGUN_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_call_give_back_unbegun_wake_up",
    "SELECT perennial.perennial_give_back_unbegun_wake_up( \
         $1, $2, $3, $4::bigint::float8 * interval '1 microsecond' \
     ) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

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
    pub const fn at_end(ended_how: SeatEndCode, reported: i32) -> Self {
        match ended_how {
            SeatEndCode::Suspended
            | SeatEndCode::ReArmed
            | SeatEndCode::Yielded
            | SeatEndCode::WorkflowRunEnded
            | SeatEndCode::QuarantinedWorkflowRun
            | SeatEndCode::NewSegment => Self::Known(reported),
            SeatEndCode::WorkerShutdownDrainBound
            | SeatEndCode::CrashedAloneInFreshChildProcess
            | SeatEndCode::MemoryLimitAloneInFreshChildProcess
            | SeatEndCode::TimeLimitAloneInOwnCode
            | SeatEndCode::WorkerLost
            | SeatEndCode::NotHeldByWorker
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
    pub fn parameter(self) -> Option<i32> {
        match self {
            Self::Known(steps) => Some(steps.max(0)),
            Self::CountFromJournal => None,
        }
    }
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

/// The answer `raw` of `perennial_release_wake_up`, as `statement` read it. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming `statement` for a status that the
/// function does not answer.
pub fn decode_release_outcome(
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
pub enum CrashCountRule {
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

/// How long a release waits for a lock that another session holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockWait {
    /// Until the deadline of the release.
    UntilTheDeadline,
    /// At most this time for each lock (`lock_timeout`), which costs one statement more.
    AtMost(Duration),
}

/// [`invoke_release_wake_up_waiting`] with a deadline of its own, one runner heartbeat
/// interval from now, and [`LockWait::UntilTheDeadline`].
#[allow(clippy::too_many_arguments)]
pub async fn invoke_release_wake_up(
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
    invoke_release_wake_up_waiting(
        pool,
        log,
        workflow_run_id,
        retention_class_id,
        worker_id,
        claim_generation,
        ended_how,
        exit,
        steps_recorded,
        next_due_at,
        next_route_id,
        owed_work,
        crash_count,
        LockWait::UntilTheDeadline,
        pool.worker_parent_work_deadline(),
    )
    .await
}

/// Ends the claim `claim_generation` of `worker_id` on a wake-up in one transaction
/// (`perennial_release_wake_up`). It waits for the session that holds the run or the entry
/// as `lock_wait` says, and never past `deadline`: a statement that still runs then gets a
/// cancel request of the core, and its transaction rolls back. A release can
/// take up to three locks, one after the other: the run row, the lock of the run, the entry.
///
/// Errors: arguments that contradict each other; a checkout or a statement that failed
/// ([`BrokerError::waited_in_the_server`] for a lock that did not come). The claim stays
/// then, but for an unknown outcome of the commit.
#[allow(clippy::too_many_arguments)]
#[compiled_once]
pub async fn invoke_release_wake_up_waiting(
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
    lock_wait: LockWait,
    deadline: WorkDeadline,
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

    let mut conn = checkout_batch(pool, &CALL_RELEASE_WAKE_UP, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    tx.watch_spans(workflow_run_id, retention_class_id);
    match lock_wait {
        LockWait::UntilTheDeadline => {}
        LockWait::AtMost(wait) => {
            let wait = postgres_millis_setting(wait);
            let bound = SET_LOCAL_LOCK_TIMEOUT.bind().value(&wait).finish();
            let _set = query_in(&mut tx, log, &bound, deadline).await?;
        }
    }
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
    let status: &str = column(&row, &CALL_RELEASE_WAKE_UP, "status")?;
    let released = decode_release_outcome(CALL_RELEASE_WAKE_UP.name(), status)?;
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
/// ([`release_unheld_wake_ups`]) releases it too.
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
    let status: &str = column(&row, statement, "status")?;
    decode_release_outcome(statement.name(), status)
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
    let status: &str = column(&row, statement, "status")?;
    decode_release_outcome(statement.name(), status)
}
