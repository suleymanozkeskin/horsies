//! The quarantine of a workflow run: the engine stops a run that it cannot
//! continue, and only a command, the run deadline or the end window moves the
//! run on. A quarantine never fails the run on its own.
//!
//! One transition, in the transaction that met the reason, under the run row
//! lock and lock X(R) (`perennial_quarantine_workflow_run`):
//! - the run row facts: the stopped state, the reason, the detail, the
//!   quarantine id (the seq of the typed "quarantined" event) and the
//!   quarantine time (read under the run's lock: the order key of the
//!   quarantine list);
//! - the typed event (kind 2, code the reason, data the event form of the
//!   detail) and its feed row;
//! - the current quarantine row of `perennial_workflow_run_quarantines`;
//! - the wake-up entry re-armed to the run's next timer, or deleted;
//! - the wake-up record of a fenced wake-up (ended how 5).
//!
//! The state that a reason enters depends on the state of the run:
//! - active: quarantined (every reason);
//! - paused: quarantined while paused, with the pause kept (the crash limit,
//!   an unreadable record, a wake-up end not recorded, a refused statement);
//! - ending: quarantined while ending, with the intended end and the ending
//!   policy kept (the same four reasons);
//! - a reason of an active run only (a raising code, a step start and the
//!   other active-run reasons) that meets a paused or ending run writes
//!   nothing and keeps the run's state: a command can move a run to paused or
//!   ending while its wake-up still runs, and the wake-up's raise must not
//!   quarantine it then.
//!
//! Every transaction that lifts a quarantine deletes the current quarantine
//! row: an unblock, a cancel or a fail (`workflow_engine::lifecycle`), the
//! cancel of the run's parent (`workflow_engine::child_cascade`), the begin
//! that enters ending at a timer, and the end of the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{QuarantineReason, WorkflowRunState};
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::child_cascade::enter_ending_by_waiting_cancel_in;
use crate::workflow_engine::wake_up::StepsRecorded;

mod commit;
pub mod detail;
pub mod list;
pub mod live_call;

pub(crate) use commit::{commit_quarantine, commit_quarantine_at_crash_limit, LastWriteQuarantine};
pub use detail::{
    render_quarantine_detail, CodePlace, DetailProblem, DetailTarget, DetailText, NextCall,
    QuarantineDetail, QuarantineDetailUnreadable, ReturnFault, SentCall, StepCallKind,
    StepDefinitionMiss, UnreadableRecord,
};

static QUARANTINE_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "quarantine_workflow_run",
    "SELECT write_status, run_state, quarantine_event_seq, quarantined_at \
     FROM perennial.perennial_quarantine_workflow_run($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Bytea,
        ParameterType::Int2,
    ],
);

/// The status of a quarantine that has a crash limit and that this wake-up does
/// not reach.
const BELOW_THE_CRASH_LIMIT: &str = "BELOW_THE_CRASH_LIMIT";

/// The first statement of a transaction that quarantines a run.
pub(crate) fn first_statement() -> &'static TypedStatement {
    &QUARANTINE_WORKFLOW_RUN
}

/// The id of one quarantine of a workflow run: the seq of its typed
/// "quarantined" event. The event seq never repeats, so a quarantine id never
/// becomes current again; the compare-and-swap unblock names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct QuarantineId(i64);

impl QuarantineId {
    /// The quarantine whose typed event has this seq.
    pub const fn from_event_seq(event_seq: i64) -> Self {
        Self(event_seq)
    }

    /// The seq of the typed "quarantined" event of this quarantine.
    pub const fn event_seq(self) -> i64 {
        self.0
    }
}

/// The three stopped states of a quarantine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum QuarantinedState {
    /// Stopped while active (state 3).
    Quarantined,
    /// Stopped while paused (state 6): the pause is kept.
    QuarantinedWhilePaused,
    /// Stopped while ending (state 5): the intended end and the policy are kept.
    QuarantinedWhileEnding,
}

impl QuarantinedState {
    /// The run state of this stopped state. Pure.
    pub const fn run_state(self) -> WorkflowRunState {
        match self {
            Self::Quarantined => WorkflowRunState::Quarantined,
            Self::QuarantinedWhilePaused => WorkflowRunState::QuarantinedWhilePaused,
            Self::QuarantinedWhileEnding => WorkflowRunState::QuarantinedWhileEnding,
        }
    }
}

/// Where a run stands for a quarantine: the read of its state. Pure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineStanding {
    /// The run runs wake-ups: active, paused or ending.
    RunsWakeUps(RunningState),
    /// The run is in one of the three quarantined states.
    Quarantined(QuarantinedState),
    /// The run has ended.
    Ended(WorkflowRunState),
}

/// The three states in which wake-ups run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunningState {
    Active,
    Paused,
    Ending,
}

impl QuarantineStanding {
    /// The standing of a run state. Pure.
    pub const fn of(state: WorkflowRunState) -> Self {
        match state {
            WorkflowRunState::Active => Self::RunsWakeUps(RunningState::Active),
            WorkflowRunState::Paused => Self::RunsWakeUps(RunningState::Paused),
            WorkflowRunState::Ending => Self::RunsWakeUps(RunningState::Ending),
            WorkflowRunState::Quarantined => Self::Quarantined(QuarantinedState::Quarantined),
            WorkflowRunState::QuarantinedWhilePaused => {
                Self::Quarantined(QuarantinedState::QuarantinedWhilePaused)
            }
            WorkflowRunState::QuarantinedWhileEnding => {
                Self::Quarantined(QuarantinedState::QuarantinedWhileEnding)
            }
            WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired => Self::Ended(state),
        }
    }
}

/// Which runs a quarantine reason can stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineReach {
    /// The reason stops an active run only: its cause is code or a step start,
    /// which only an active run runs.
    ActiveRunOnly,
    /// The reason stops any run whose wake-ups run: active, paused or ending.
    AnyRunThatRunsWakeUps,
}

/// The runs that a reason can stop. Pure.
pub const fn reach_of(reason: QuarantineReason) -> QuarantineReach {
    match reason {
        QuarantineReason::WakeUpCrashLimitReached
        | QuarantineReason::RecordUnreadable
        | QuarantineReason::WakeUpEndNotRecorded
        | QuarantineReason::DatabaseStatementRefused => QuarantineReach::AnyRunThatRunsWakeUps,
        QuarantineReason::WorkflowCodeRaised
        | QuarantineReason::JournalMismatch
        | QuarantineReason::StepInputChanged
        | QuarantineReason::StepNotInDefinitions
        | QuarantineReason::SentRunNotInDefinitions
        | QuarantineReason::ObservedRunNotInDefinitions
        | QuarantineReason::SegmentFull
        | QuarantineReason::GraphBuildRefused
        | QuarantineReason::EndHookTargetNotInDefinitions
        | QuarantineReason::NewSegmentVersionNotRegistered
        | QuarantineReason::NewSegmentDropsBufferedSignal
        | QuarantineReason::NewSegmentChangesRunLimit
        | QuarantineReason::ReturnTypeMismatch
        | QuarantineReason::ReturnNotATaskResult
        | QuarantineReason::ReturnValueNotStorable
        | QuarantineReason::ReturnTextNotJson
        | QuarantineReason::ResultDoesNotReadBack
        | QuarantineReason::ResultRefusedByValueCodec
        | QuarantineReason::DurableSuspendSwallowed
        | QuarantineReason::StepStartDeploymentProblem => QuarantineReach::ActiveRunOnly,
    }
}

/// What a quarantine reason does to a run in a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineEntry {
    /// The run enters this stopped state.
    Enters(QuarantinedState),
    /// The reason cannot stop a run in this state: a defect of its caller.
    ReasonStopsOnlyAnActiveRun(RunningState),
    /// The run is quarantined already; nothing changes.
    AlreadyQuarantined(QuarantinedState),
    /// The run has ended; nothing changes.
    AlreadyEnded(WorkflowRunState),
}

/// The transition of a quarantine reason from a run state. Pure.
pub const fn quarantine_entry(from: WorkflowRunState, reason: QuarantineReason) -> QuarantineEntry {
    let running = match QuarantineStanding::of(from) {
        QuarantineStanding::RunsWakeUps(running) => running,
        QuarantineStanding::Quarantined(state) => {
            return QuarantineEntry::AlreadyQuarantined(state)
        }
        QuarantineStanding::Ended(state) => return QuarantineEntry::AlreadyEnded(state),
    };
    match (running, reach_of(reason)) {
        (
            RunningState::Active,
            QuarantineReach::ActiveRunOnly | QuarantineReach::AnyRunThatRunsWakeUps,
        ) => QuarantineEntry::Enters(QuarantinedState::Quarantined),
        (RunningState::Paused, QuarantineReach::AnyRunThatRunsWakeUps) => {
            QuarantineEntry::Enters(QuarantinedState::QuarantinedWhilePaused)
        }
        (RunningState::Ending, QuarantineReach::AnyRunThatRunsWakeUps) => {
            QuarantineEntry::Enters(QuarantinedState::QuarantinedWhileEnding)
        }
        (RunningState::Paused | RunningState::Ending, QuarantineReach::ActiveRunOnly) => {
            QuarantineEntry::ReasonStopsOnlyAnActiveRun(running)
        }
    }
}

/// The begun wake-up that quarantines a run: the write applies only while it
/// still holds its claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpFence {
    pub worker_id: i32,
    pub claim_generation: i64,
}

/// One quarantine of a run. Its reason is the variant of its detail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuarantineRequest<'a> {
    pub run: WorkflowRunLocation,
    pub detail: &'a QuarantineDetail,
    pub fence: WakeUpFence,
    /// The steps that the fenced wake-up recorded before it met the reason.
    pub steps_recorded: StepsRecorded,
}

/// The current quarantine of a run: its id and its time (read under the run's
/// lock by the transaction that wrote it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CurrentQuarantine {
    pub state: QuarantinedState,
    pub quarantine: QuarantineId,
    pub quarantined_at: DateTime<Utc>,
}

/// What the quarantine transition did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineWrite {
    /// The run entered a quarantined state with this quarantine.
    Quarantined(CurrentQuarantine),
    /// The run was quarantined already; nothing was written.
    AlreadyQuarantined(CurrentQuarantine),
    /// The run has ended; nothing was written.
    AlreadyEnded(WorkflowRunState),
    /// A reason of an active run met a paused or ending run: nothing was
    /// written and the run keeps this state.
    StateKept(WorkflowRunState),
    /// The wake-up no longer holds the claim; nothing was written.
    LostClaim,
    /// No run row; nothing was written.
    RunAbsent,
}

/// What a quarantine at the crash limit of a run did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuarantineAtCrashLimit {
    /// The wake-up does not bring the crash count of its run to the limit: a resume
    /// or the ending of the run came while it ran. Nothing was written.
    BelowTheLimit,
    /// The limit is reached: what the quarantine did.
    Reached(QuarantineWrite),
}

/// Quarantines one run inside the caller's transaction. The caller commits.
/// When a cancel of its parent waits in the inbox of the run, the run enters
/// its ending in the same transaction
/// ([`enter_ending_by_waiting_cancel_in`]); the answer is the quarantine.
///
/// Errors: a failed statement or an undecodable row ([`BrokerError`]); an
/// answer outside the function's contract ([`BrokerError::ReadContract`]).
///
/// Panics (a defect, with the run and the cause): a detail whose stored form
/// is outside the column bound.
pub(crate) async fn quarantine_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &QuarantineRequest<'_>,
    deadline: WorkDeadline,
) -> Result<QuarantineWrite, BrokerError> {
    let stop = RunStop::of_a_begun_wake_up(request);
    let answer = ask_for_quarantine_in(tx, log, stop, deadline).await?;
    settle_quarantine_in(tx, log, stop, &answer, deadline).await
}

/// As [`quarantine_run_in`], only when the fenced wake-up brings the crash count
/// of its run to `crash_limit`. The database decides under the lock of the run,
/// by the rule by which the release of a wake-up counts its end.
///
/// Errors and panics: as [`quarantine_run_in`].
pub(crate) async fn quarantine_run_at_crash_limit_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &QuarantineRequest<'_>,
    crash_limit: i16,
    deadline: WorkDeadline,
) -> Result<QuarantineAtCrashLimit, BrokerError> {
    let stop = RunStop {
        crash_limit: Some(crash_limit),
        ..RunStop::of_a_begun_wake_up(request)
    };
    let answer = ask_for_quarantine_in(tx, log, stop, deadline).await?;
    if answer.status == BELOW_THE_CRASH_LIMIT {
        return Ok(QuarantineAtCrashLimit::BelowTheLimit);
    }
    let written = settle_quarantine_in(tx, log, stop, &answer, deadline).await?;
    Ok(QuarantineAtCrashLimit::Reached(written))
}

/// [`quarantine_run_in`] for the run `run`, whose claimed wake-up did not begin. The
/// caller holds the lock of the run and its entry in `tx`, so the write needs no fence.
///
/// Errors and panics: as [`quarantine_run_in`].
pub(crate) async fn quarantine_unbegun_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    detail: &QuarantineDetail,
    deadline: WorkDeadline,
) -> Result<QuarantineWrite, BrokerError> {
    let stop = RunStop {
        run,
        detail,
        // Counted only for a begun wake-up.
        steps_recorded: StepsRecorded::CountFromJournal,
        fence: None,
        crash_limit: None,
    };
    let answer = Box::pin(ask_for_quarantine_in(tx, log, stop, deadline)).await?;
    Box::pin(settle_quarantine_in(tx, log, stop, &answer, deadline)).await
}

/// One call of `perennial_quarantine_workflow_run`.
#[derive(Clone, Copy)]
struct RunStop<'a> {
    run: WorkflowRunLocation,
    detail: &'a QuarantineDetail,
    steps_recorded: StepsRecorded,
    /// The begun wake-up that must still hold its claim. `None`: no wake-up began.
    fence: Option<WakeUpFence>,
    /// The parameter `p_crash_limit`. `None`: the quarantine at any crash count.
    crash_limit: Option<i16>,
}

impl<'a> RunStop<'a> {
    /// The stop of `request`, at any crash count. Pure.
    fn of_a_begun_wake_up(request: &QuarantineRequest<'a>) -> Self {
        Self {
            run: request.run,
            detail: request.detail,
            steps_recorded: request.steps_recorded,
            fence: Some(request.fence),
            crash_limit: None,
        }
    }
}

/// Calls `perennial_quarantine_workflow_run`.
async fn ask_for_quarantine_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    stop: RunStop<'_>,
    deadline: WorkDeadline,
) -> Result<QuarantineAnswerRow, BrokerError> {
    tx.watch_spans(stop.run.workflow_run_id, stop.run.retention_class_id);
    let run_id = stop.run.workflow_run_id;
    let worker_id = stop.fence.map(|fence| fence.worker_id);
    let claim_generation = stop.fence.map(|fence| fence.claim_generation);
    let reason = stop.detail.reason().to_db_code();
    let stored = stop.detail.encode();
    let event_data = stop.detail.event_data();
    let steps_recorded = stop.steps_recorded.parameter();
    let statement = QUARANTINE_WORKFLOW_RUN
        .bind()
        .value(&run_id)
        .value(&stop.run.retention_class_id)
        .value(&reason)
        .value(&stored)
        .value(&worker_id)
        .value(&claim_generation)
        .value(&steps_recorded)
        .value(&event_data)
        .value(&stop.crash_limit)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let row = one_row(rows, &QUARANTINE_WORKFLOW_RUN)?;
    Ok(QuarantineAnswerRow {
        status: column(&row, &QUARANTINE_WORKFLOW_RUN, "write_status")?,
        run_state: column(&row, &QUARANTINE_WORKFLOW_RUN, "run_state")?,
        event_seq: column(&row, &QUARANTINE_WORKFLOW_RUN, "quarantine_event_seq")?,
        quarantined_at: column(&row, &QUARANTINE_WORKFLOW_RUN, "quarantined_at")?,
    })
}

/// Decodes `answer`. A run that the call quarantined enters its ending when a
/// cancel of its parent waits in its inbox.
async fn settle_quarantine_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    stop: RunStop<'_>,
    answer: &QuarantineAnswerRow,
    deadline: WorkDeadline,
) -> Result<QuarantineWrite, BrokerError> {
    let written = decode_quarantine_answer(stop.run, stop.detail, answer)?;
    match written {
        QuarantineWrite::Quarantined(_) => {
            Box::pin(enter_ending_by_waiting_cancel_in(
                tx, log, stop.run, deadline,
            ))
            .await?;
        }
        QuarantineWrite::AlreadyQuarantined(_)
        | QuarantineWrite::AlreadyEnded(_)
        | QuarantineWrite::StateKept(_)
        | QuarantineWrite::LostClaim
        | QuarantineWrite::RunAbsent => {}
    }
    Ok(written)
}

/// The row of `perennial_quarantine_workflow_run`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QuarantineAnswerRow {
    pub status: String,
    pub run_state: Option<i16>,
    pub event_seq: Option<i64>,
    pub quarantined_at: Option<DateTime<Utc>>,
}

/// Decodes the answer of the quarantine function. Pure.
///
/// Errors, with the run and the answer: an unknown status or state code; a
/// quarantine with no id; a stopped state that the reason cannot enter; a
/// reason that the run's state does not admit.
pub(crate) fn decode_quarantine_answer(
    run: WorkflowRunLocation,
    detail: &QuarantineDetail,
    answer: &QuarantineAnswerRow,
) -> Result<QuarantineWrite, ContractBreach> {
    let reason = detail.reason();
    let broken = |what: String| {
        let run_id = run.workflow_run_id;
        ContractBreach::impossible(format!("the quarantine of workflow run {run_id}"), what)
    };
    let state = || -> Result<WorkflowRunState, ContractBreach> {
        let code = answer
            .run_state
            .ok_or_else(|| broken(format!("the answer {answer:?} has no run state")))?;
        WorkflowRunState::from_db_code(code)
            .ok_or_else(|| broken(format!("the answer {answer:?} names an unknown state")))
    };
    let current = |state: WorkflowRunState| -> Result<CurrentQuarantine, ContractBreach> {
        let QuarantineStanding::Quarantined(quarantined) = QuarantineStanding::of(state) else {
            let what = format!("the answer {answer:?} names a state that is not quarantined");
            return Err(broken(what));
        };
        let (Some(event_seq), Some(quarantined_at)) = (answer.event_seq, answer.quarantined_at)
        else {
            return Err(broken(format!(
                "the answer {answer:?} has no quarantine id"
            )));
        };
        Ok(CurrentQuarantine {
            state: quarantined,
            quarantine: QuarantineId::from_event_seq(event_seq),
            quarantined_at,
        })
    };
    match answer.status.as_str() {
        "QUARANTINED" => {
            let written = current(state()?)?;
            match written.state == QuarantinedState::Quarantined
                || reach_of(reason) == QuarantineReach::AnyRunThatRunsWakeUps
            {
                true => Ok(QuarantineWrite::Quarantined(written)),
                false => Err(broken(format!(
                    "the reason {reason:?}, which stops only an active run, entered {:?}",
                    written.state
                ))),
            }
        }
        "ALREADY_QUARANTINED" => Ok(QuarantineWrite::AlreadyQuarantined(current(state()?)?)),
        "ALREADY_ENDED" => Ok(QuarantineWrite::AlreadyEnded(state()?)),
        "LOST_CLAIM" => Ok(QuarantineWrite::LostClaim),
        "RUN_ABSENT" => Ok(QuarantineWrite::RunAbsent),
        "REASON_NOT_ALLOWED_IN_STATE" => {
            let kept = state()?;
            match matches!(kept, WorkflowRunState::Paused | WorkflowRunState::Ending) {
                true => Ok(QuarantineWrite::StateKept(kept)),
                false => Err(broken(format!(
                    "the reason {reason:?} was refused in the state {kept:?}, and only a paused \
                     or an ending run refuses one"
                ))),
            }
        }
        other => Err(broken(format!(
            "perennial_quarantine_workflow_run answered the unknown status {other:?}"
        ))),
    }
}

#[cfg(test)]
mod pure_tests;
#[cfg(test)]
mod tests;
