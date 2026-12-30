//! 0.9.0 worker claim -> missing-body check -> pre-begin input read & codec
//! decode -> parent batch `begin` pass.
//!
//! Each pass executes strictly in the worker parent before any frame is sent to
//! a child process:
//! 1. Claim due attempts from `perennial_attempt_queue` via [`claim_attempts`].
//! 2. Release any attempt whose `task_name_id` has no body registered on this
//!    worker (`NO_BODY_RELEASE_DELAY_SECS`, zero attempt charged) so the caller
//!    records it in [`crate::worker::claim_skips::LearnedSkips`]. A run keeps the
//!    route of the build that sent it, and a deploy can change the mode of its
//!    task. An attempt whose body the seats of its route do not run goes to the
//!    `ISOLATED` route of its queue, which the isolated children of this worker
//!    serve; on a worker with no isolated child it is released as an attempt
//!    with no body ([`Hosting`]).
//! 3. Read `perennial_task_runs` input bytes and options from exact leaf tables
//!    via [`read_task_run_inputs`] and decode with [`ValueCodec`] BEFORE `begin`:
//!    - Codec refusal (`CodecMissingForEncodedValue` / `CodecPanicked`): do NOT
//!      begin; release unstarted with backoff delay so zero attempt is charged.
//!    - A stored record that cannot be read (its row, its options, its input,
//!      also with a `MalformedHeader`, or a row that it names): do NOT begin;
//!      count the failed begin ([`count_failed_begin`]). At the `max_attempts` of the run the count ends
//!      it `FAILED` with `TASK_RUN_RECORD_UNREADABLE`. Until then the attempt is
//!      released with the same delay.
//!    - [`ValueCodecError::Erased`]: mark `erased_input = true`, proceed through
//!      `begin`, and return in `erased_input_begun` for immediate finalization
//!      with `ended_how = 23` (`STORED_INPUT_UNREADABLE`) without launching a child.
//! 4. Run synchronous parent batch `begin` via [`begin_attempt_batch`] (Group A
//!    and Group B) for the attempts that a seat takes now ([`BeginRoom`]). An
//!    attempt claimed beyond the free seats (claim-ahead) is not begun: it stays
//!    claimed and is returned in `claimed_ahead`, to be begun by
//!    [`begin_claimed_ahead`] once a seat takes it. A begin that the database
//!    refuses for a value of the run's own row counts as in step 3, and the run
//!    ends with `TASK_RUN_BEGIN_REFUSED`. After any other refusal the attempt is
//!    released with the same delay and nothing is counted: the cause meets every
//!    run, so it must end none. The pass logs these once, by SQLSTATE.
//! 5. Deliver begun attempts ready for Protocol v11 hand-off to child seats
//!    (and route any `AlreadyBegun` with `state = 5` stop request directly to
//!    `stopped_before_launch` without running user code).
//!
//! Once the claim committed, a pass does not fail: it gives back every claim
//! that it took. A begin that got no reply goes to `begin_unanswered`, and the
//! worker sends the same begin again: it answers `AlreadyBegun` when the first
//! one committed. A claim that the pass did not begin (the worker stops, a read
//! or a release failed, the server refused the begin) goes to `unbegun`, and
//! the worker releases it. The worker holds each claim ([`HeldClaims`]) from
//! here on, so its next claim skips the run.
//!
//! One claimed attempt does not hold back the others. A read refused for good
//! is sent again for each run alone, and a refused begin for each attempt alone
//! ([`Begins`]). After a failure that may clear, the pass sends no more read
//! and no more release: the next one would wait for the same cause.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::claim_release::{log_claim_release, ClaimRelease};
use crate::worker::executor::slots::{AttemptLog, Settlement, TerminalState, WrittenEnd};
use crate::worker::held_claims::{HeldClaim, HeldClaims};
use crate::worker::probation::needs_fresh_isolated_process;
use perennial_core_db::db::{CorePool, StatementFailure};
use perennial_core_durable::durable::engine_failure::EngineFailure;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_model::catalog::{BuiltInCode, WorkflowRunState};
use perennial_core_model::core::crash_points::{crash_site, CrashPoint};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::{AttemptLineage, TaskRunOrigin};
use perennial_core_model::core::value_codec::{
    decode_owned_stored_bytes, CodecContext, CodecRoot, ValueCodec, ValueCodecError,
};
use perennial_core_model::core::worker_bounds::UNHOSTED_OR_CODEC_RELEASE_DELAY;
use perennial_core_store::broker::claim_plan::{ClaimPlan, ClaimRoute};
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, count_failed_begin,
    read_replaced_wake_ups, read_task_run_inputs, release_attempt,
    release_attempt_to_isolated_route, send_attempts_alone, BeginAttemptItem, BeginAttemptOutcome,
    BeginBatchResult, ClaimAttemptsRequest, ClaimWakeUpsRequest, ClaimedAttempt, ClaimedPlacement,
    ClaimedWakeUp, FailedBeginCause, FailedBeginOutcome, FailedRead, HeldClaim, LeftInRoutes,
    RefusedForItsRow, ReleaseAttemptOutcome, ReleaseDue, ReplacedAttempt, ReplacedWakeUpKey,
    ReplacedWakeUpRead, SendAloneOutcome, SentAlone, StopRequestFacts, TaskRunInputKey,
    TaskRunInputReadOutcome, TaskRunInputRow, UnbegunClassification, UnbegunClassificationFailure,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::terminalization::RunKey;
use perennial_core_store::workflow_engine::hooks::input_text::EndHookInputTextError;
use perennial_core_store::workflow_engine::hooks::model::HookRun;
use perennial_core_store::workflow_engine::hooks::resolve::{
    resolve_end_hook_input_text, StoredHookInput,
};
use perennial_core_store::workflow_engine::quarantine::QuarantineDetail;
use perennial_core_store::workflow_engine::stored_input::{StoredInputForm, StoredTaskInputOwner};
use perennial_core_store::workflow_engine::unbegun_wake_up::release_wake_up_unhosted;
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;

#[cfg(test)]
mod broken_row_tests;
#[cfg(test)]
mod kept_claim_tests;
#[cfg(test)]
mod locked_run_tests;
#[cfg(test)]
mod missing_partition_tests;
#[cfg(test)]
mod owed_permit_tests;
#[cfg(test)]
mod permit_return_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod unreadable_record_tests;

#[cfg(test)]
mod refused_begin_tests;

#[cfg(test)]
mod refused_wake_up_tests;

/// When an attempt is due after its release whose read or begin failed after
/// `waited`: after the release delay, or after `waited` when that is longer. So
/// an attempt that waits for a lock at every claim takes at most half of the
/// time of a claim loop. Pure.
pub(crate) fn due_after_a_failure(waited: Duration) -> ReleaseDue {
    ReleaseDue::After(waited.max(UNHOSTED_OR_CODEC_RELEASE_DELAY))
}

/// Set of `task_name_id`s whose bodies are registered in this worker process,
/// each with the execution mode that this build declares.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredTaskBodies {
    by_id: HashMap<i32, ExecutionMode>,
}

/// Whether `claimed` waits on a shared route and its task wants its attempts
/// alone. Pure.
const fn wants_to_leave(claimed: &ClaimedAttempt) -> bool {
    match (claimed.placement, claimed.execution_mode) {
        (ClaimedPlacement::SharesProcess, _)
        | (ClaimedPlacement::RunsAlone, ExecutionMode::Isolated) => false,
        (ClaimedPlacement::RunsAlone, ExecutionMode::SharedAsync | ExecutionMode::SharedThread) => {
            true
        }
    }
}

/// Where the attempts of a task that wait on one route run on a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hosting {
    /// Nowhere: the worker registers no body of the task.
    NoBody,
    /// On the seats that take the claims of the route.
    SeatsOfTheRoute,
    /// On an isolated seat of the worker only. The build declares the task
    /// `declared`, and the seats of the route do not run such a body: an async
    /// seat runs no blocking body, a thread seat no async one, and no shared
    /// seat runs an isolated task.
    IsolatedSeat { declared: ExecutionMode },
    /// As [`Hosting::IsolatedSeat`], on a worker with no isolated child.
    NoSeat { declared: ExecutionMode },
}

/// A task whose body no seat of the worker runs for the attempts that wait on
/// the routes of `route_mode` ([`Hosting::NoSeat`]). The attempts of the task
/// on the route of its declared mode have their seats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskWithoutSeat {
    pub task_name_id: i32,
    pub route_mode: ExecutionMode,
}

impl RegisteredTaskBodies {
    pub fn from_ids(ids: impl IntoIterator<Item = (i32, ExecutionMode)>) -> Self {
        Self {
            by_id: ids.into_iter().collect(),
        }
    }

    /// The tasks that the worker has a body for, in id order. Pure.
    pub fn task_name_ids(&self) -> Vec<i32> {
        let mut ids: Vec<i32> = self.by_id.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Where the attempts of the task `task_name_id` that wait on a route of
    /// `route_mode` run on a worker of the plan `plan`. An isolated seat runs
    /// every body; a shared seat runs the bodies that the build declares for its
    /// mode. Pure.
    pub fn hosting(
        &self,
        task_name_id: i32,
        route_mode: ExecutionMode,
        plan: ClaimPlan,
    ) -> Hosting {
        let Some(&declared) = self.by_id.get(&task_name_id) else {
            return Hosting::NoBody;
        };
        let isolated = plan.route(ExecutionMode::Isolated);
        match (plan.route(route_mode), isolated) {
            (ClaimRoute::ServedBy(ExecutionMode::Isolated), _) => Hosting::SeatsOfTheRoute,
            (ClaimRoute::ServedBy(seats), _) if seats == declared => Hosting::SeatsOfTheRoute,
            (ClaimRoute::ServedBy(_), ClaimRoute::ServedBy(_)) => {
                Hosting::IsolatedSeat { declared }
            }
            (ClaimRoute::ServedBy(_), ClaimRoute::NotServed) => Hosting::NoSeat { declared },
            // The pass finds no place for the attempt and releases its claim
            // ([`PlaceTaken::NotServed`]).
            (ClaimRoute::NotServed, _) => Hosting::SeatsOfTheRoute,
        }
    }
}

/// One attempt that committed `begin` (`state = 3` or `5`) in the worker parent
/// and is ready for either child hand-off or immediate parent finalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedBegunAttempt {
    /// The hold of the worker on the claim of the attempt.
    pub hold: HeldClaim,
    pub task_run_id: Uuid,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub attempt: i16,
    pub max_attempts: i16,
    /// The attempt that this attempt replaces, as its superseded attempt
    /// row stores it.
    pub replaced_attempt: ReplacedAttempt,
    pub origin: i16,
    pub retention_class_id: i16,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub task_name_id: i32,
    pub task_name: String,
    pub priority: i16,
    pub claims: i16,
    pub suspect_count: i16,
    /// Whether a claim sent this attempt alone because of its task.
    pub sent_alone: SentAlone,
    /// When the attempt was due: the start of its queue wait, which ends at
    /// `claimed_at` (both on the database clock).
    pub due_at: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    pub begun_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub workflow_run_id: Option<Uuid>,
    pub step_seq: Option<i32>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub rerun_root_task_run_id: Option<Uuid>,
    /// The rerun epoch, the origin and the root origin of the task run.
    pub lineage: AttemptLineage,
    /// The codec root of the task run's tree
    /// ([`perennial_core_model::core::value_codec::value_tree_root`]): every value that the
    /// attempt writes is encoded under it.
    pub tree_root: CodecRoot,
    /// The idempotency key of the task run, for its end.
    pub key: RunKey,
    pub options_id: i32,
    pub options_encoded: Vec<u8>,
    /// Present when `AlreadyBegun` observed `state = 5` before launch.
    pub stop_requested_before_launch: Option<StopRequestFacts>,
}

/// A begun attempt for a child, and its input. The input stands beside the
/// attempt: the worker keeps the facts of a begun attempt until its end is
/// written, and gives the input to its child once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BegunForChild {
    pub attempt: PreparedBegunAttempt,
    /// The decoded input.
    pub input: Vec<u8>,
}

impl PreparedBegunAttempt {
    /// The log fields of this attempt.
    pub fn log(&self) -> AttemptLog {
        let step = LoggedStep::of_columns(self.workflow_run_id, self.step_seq);
        AttemptLog::of_columns(self.attempt, step, self.trace_id)
    }

    /// Whether this attempt runs alone in a fresh isolated child: it is the
    /// fresh-process confirmation of an attempt lost in a reused child
    /// (seat end 16, read from the stored superseded attempt rows behind
    /// the worker losses, so any worker keeps the rule, also after a
    /// restart of the worker that saw the loss), an attempt that a claim sent
    /// alone because of its task, or the last try of a task with retries on the
    /// `ISOLATED` route of its queue (its route's mode, `execution_mode`). Pure.
    pub fn needs_fresh_isolated_child(&self) -> bool {
        needs_fresh_isolated_process(
            self.replaced_attempt.needs_fresh_process_confirmation(),
            self.sent_alone,
            self.attempt,
            self.max_attempts,
            self.execution_mode,
        )
    }
}

/// A claimed attempt with its task run read before its begin: the facts
/// that its begun attempt takes from the read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadAttempt {
    pub claimed: ClaimedAttempt,
    /// The hold of the worker on the claim `claimed`.
    pub hold: HeldClaim,
    pub options_id: i32,
    pub options_encoded: Vec<u8>,
    pub max_attempts: i16,
    pub deadline_scope: Option<i16>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub rerun_root_task_run_id: Option<Uuid>,
    /// The rerun epoch, the origin and the root origin of the task run.
    pub lineage: AttemptLineage,
    /// The codec root of the task run's tree.
    pub tree_root: CodecRoot,
    /// The idempotency key of the task run, for its end.
    pub key: RunKey,
    pub step_seq: Option<i32>,
    /// The attempt that this attempt replaces, as its superseded attempt
    /// row stores it.
    pub replaced_attempt: ReplacedAttempt,
}

impl ReadAttempt {
    /// The claim of an attempt that the pass does not begin.
    fn into_claim(self) -> ClaimInPass {
        ClaimInPass {
            claimed: self.claimed,
            hold: self.hold,
        }
    }

    /// The log fields of this attempt.
    pub fn log(&self) -> AttemptLog {
        let step = LoggedStep::of_columns(self.claimed.workflow_run_id, self.step_seq);
        AttemptLog::of_columns(self.claimed.attempt, step, self.trace_id)
    }
}

/// The fresh-process confirmation of an attempt lost in a reused child
/// (the walk back over the superseded rows of the attempts it replaces
/// finds seat end 16 behind the worker losses, or reaches its bound),
/// claimed by this worker and not begun: it is begun only once its fresh
/// isolated child is ready ([`begin_attempt_confirmation`]). Its decoded
/// input is UTF-8 text, so a child can take it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptConfirmation {
    pub read: ReadAttempt,
    pub input: String,
}

/// What the begin of a task confirmation gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptConfirmationBegun {
    /// The attempt began: it goes to its fresh child.
    Begun(PreparedBegunAttempt),
    /// The attempt was already begun with a stop request on it: it ends
    /// stopped before its launch, with no child.
    StoppedBeforeLaunch(PreparedBegunAttempt),
    /// The attempt is not due yet: the begin wrote nothing, and the worker
    /// still holds the claim.
    NotDue,
    /// The begin began no attempt and wrote what its case owes (the claim
    /// was lost, the lease or the deadline passed, the run is paused,
    /// quarantined or ending, the leaf is missing, ...).
    NotBegun(BeginAttemptOutcome),
}

/// An attempt claimed beyond the free seats of its class (claim-ahead): its
/// task run is read and its input decoded, and it is claimed, not begun. It
/// begins when a seat takes it ([`begin_claimed_ahead`]), so its task run
/// reads `claimed` while it waits and its dispatch phase (claim to begin)
/// covers the wait. An attempt whose begin got no reply waits in the same
/// form for the same begin again; its row is claimed or begun.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedAheadAttempt {
    pub read: ReadAttempt,
    /// The decoded input: an attempt whose input was erased is never held
    /// ahead (it reaches no child).
    pub input: Vec<u8>,
}

/// A claim that a claim pass ended with no begin that it knows of: no child
/// took the attempt, and the worker releases it. Its row is claimed, or begun
/// when a begin committed and its reply was lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnbegunClaim {
    pub claimed: ClaimedAttempt,
    /// The hold of the worker on the claim `claimed`.
    pub hold: HeldClaim,
    /// When the attempt is due again after its release.
    pub due: ReleaseDue,
    /// Why the worker does not begin it.
    pub reason: ClaimReleaseReason,
}

impl UnbegunClaim {
    /// The claim of `attempt`, which waited for a seat or for the answer of
    /// its begin, and which the worker does not begin any more for `reason`: due
    /// at once for any worker. Pure.
    pub fn of_waiting(attempt: ClaimedAheadAttempt, reason: ClaimReleaseReason) -> Self {
        Self {
            claimed: attempt.read.claimed,
            hold: attempt.read.hold,
            due: ReleaseDue::AtOnce,
            reason,
        }
    }
}

/// How a claim pass ended.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ClaimPassEnd {
    /// The pass did every step for every claim that it took.
    #[default]
    Complete,
    /// The worker stops: the pass began no claim after it saw the stop.
    CutAtStop,
    /// A step after the claim failed: the claims that it left are in the
    /// lists of the outcome that name them.
    Failed(ClaimPassFailure),
}

/// The last failure of a claim pass after its claim. The pass logs every
/// failure with the attempts that it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimPassFailure {
    pub cause: String,
    /// The condition may clear ([`BrokerError::is_retryable`]).
    pub retryable: bool,
}

/// The attempts that the seats of each serving budget take now: the free
/// seats of the pools when a claim pass runs, paired with the worker's
/// [`ClaimPlan`]. Each claimed attempt that reaches a child routes through
/// [`ClaimPlan::route`] and takes one place of its serving budget; one with
/// no place left is returned claimed, not begun ([`ClaimedAheadAttempt`]),
/// and one whose mode has no serving budget is released unstarted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BeginRoom {
    pub isolated: usize,
    pub shared_async: usize,
    pub shared_thread: usize,
    pub plan: ClaimPlan,
}

/// Whether a place of a [`BeginRoom`] was taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlaceTaken {
    Taken,
    NoPlaceLeft,
    NotServed,
}

impl BeginRoom {
    /// The free places of each budget under `plan`.
    pub const fn for_plan(
        isolated: usize,
        shared_async: usize,
        shared_thread: usize,
        plan: ClaimPlan,
    ) -> Self {
        Self {
            isolated,
            shared_async,
            shared_thread,
            plan,
        }
    }

    /// Free places where every mode runs directly in its own budget.
    pub fn for_direct_modes(isolated: usize, shared_async: usize, shared_thread: usize) -> Self {
        Self::for_plan(
            isolated,
            shared_async,
            shared_thread,
            ClaimPlan::for_children(1, 1, 1),
        )
    }

    /// A room that every claimed attempt fits: the pass begins them all.
    #[cfg(any(test, feature = "test-support"))]
    pub fn unbounded() -> Self {
        Self::for_direct_modes(usize::MAX, usize::MAX, usize::MAX)
    }

    /// Takes one place of the budget serving `mode` under `self.plan`.
    fn take(&mut self, mode: ExecutionMode) -> PlaceTaken {
        let budget = match self.plan.route(mode) {
            ClaimRoute::ServedBy(budget) => budget,
            ClaimRoute::NotServed => return PlaceTaken::NotServed,
        };
        let places = match budget {
            ExecutionMode::Isolated => &mut self.isolated,
            ExecutionMode::SharedAsync => &mut self.shared_async,
            ExecutionMode::SharedThread => &mut self.shared_thread,
        };
        match places.checked_sub(1) {
            Some(left) => {
                *places = left;
                PlaceTaken::Taken
            }
            None => PlaceTaken::NoPlaceLeft,
        }
    }
}

/// What a claim pass reads besides its claim request: the task bodies of
/// the worker, the value codec, the places that the seats give now, and the
/// held claims of the worker, where it holds each claim that it takes.
#[derive(Clone, Copy)]
pub(crate) struct ClaimPassScope<'a> {
    pub registered_bodies: &'a RegisteredTaskBodies,
    pub codec: Option<&'a dyn ValueCodec>,
    pub(crate) begin_room: BeginRoom,
    pub(crate) held_claims: &'a HeldClaims,
}

/// Why the worker dropped a claim at its begin without a child. Each cause
/// is an answer of the end statement that no claim fence loss explains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DroppedClaimCause {
    /// The task run is in a state that forbids the end that the begin owed.
    SourceStateConflict,
    /// No task run and no end row exist for the id.
    TaskAbsent,
}

impl DroppedClaimCause {
    /// The cause that `outcome` names; `None` for an outcome that is not a
    /// dropped claim of this kind. Pure.
    pub fn of(outcome: &BeginAttemptOutcome) -> Option<Self> {
        match outcome {
            BeginAttemptOutcome::SourceStateConflict => Some(Self::SourceStateConflict),
            BeginAttemptOutcome::TaskAbsent => Some(Self::TaskAbsent),
            BeginAttemptOutcome::Begun { .. }
            | BeginAttemptOutcome::AlreadyBegun { .. }
            | BeginAttemptOutcome::LostClaim
            | BeginAttemptOutcome::AlreadyEnded { .. }
            | BeginAttemptOutcome::MissingLeaf { .. }
            | BeginAttemptOutcome::LeaseExpired
            | BeginAttemptOutcome::NotDue { .. }
            | BeginAttemptOutcome::DeadlinePassed { .. }
            | BeginAttemptOutcome::RunPaused
            | BeginAttemptOutcome::RunQuarantined
            | BeginAttemptOutcome::RunEnding { .. } => None,
        }
    }

    /// The value of the `reason` label of `perennial.task.claims.released`, and
    /// the name that the log line of the drop carries.
    pub const fn reason(self) -> ClaimReleaseReason {
        match self {
            Self::SourceStateConflict => ClaimReleaseReason::SourceStateConflict,
            Self::TaskAbsent => ClaimReleaseReason::TaskAbsent,
        }
    }
}

/// One claim that the worker dropped at its begin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DroppedClaim {
    pub task_run_id: Uuid,
    /// The log fields of the claimed attempt.
    pub log: AttemptLog,
    pub cause: DroppedClaimCause,
}

/// Complete outcome of one [`run_claim_and_begin_pass`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClaimPassOutcome {
    /// Begun attempts with their decoded input, ready for their child.
    pub ready_to_dispatch: Vec<BegunForChild>,
    /// The claimed fresh-process confirmations, not begun: each begins only
    /// once its fresh isolated child is ready.
    pub confirmations: Vec<AttemptConfirmation>,
    /// The attempts claimed beyond the free seats, with their input read
    /// and decoded, not begun: each begins once a seat takes it
    /// ([`begin_claimed_ahead`]).
    pub claimed_ahead: Vec<ClaimedAheadAttempt>,
    /// The attempts whose begin got no reply, so it may have committed (the
    /// failure is logged): the worker sends the same begin again
    /// ([`begin_claimed_ahead`]).
    pub begin_unanswered: Vec<ClaimedAheadAttempt>,
    /// The claims that the pass did not begin: the worker releases each.
    pub unbegun: Vec<UnbegunClaim>,
    /// Begun attempts whose stored input was erased (`ValueErased`); finalize
    /// immediately with `ended_how = 23` (`STORED_INPUT_UNREADABLE`), no child launch.
    pub erased_input_begun: Vec<PreparedBegunAttempt>,
    /// Attempts already in `state = 5` before child launch; finalize immediately
    /// with `ended_how = 20`, no child launch.
    pub stopped_before_launch: Vec<PreparedBegunAttempt>,
    /// Distinct `task_name_id`s released because this worker has no body for them.
    pub missing_body_task_name_ids: Vec<i32>,
    /// Why the pass released each claim that it did not begin: one entry for each
    /// release that the database confirmed.
    pub released: Vec<ClaimReleaseReason>,
    /// The tasks whose claims were released because no seat of this worker runs
    /// their body for the claimed route, each once.
    pub tasks_without_seat: Vec<TaskWithoutSeat>,
    /// The claims released to the `ISOLATED` route of their queue
    /// ([`Hosting::IsolatedSeat`]): each attempt is due as before.
    pub moved_to_isolated_route: usize,
    /// `task_run_id`s released unstarted because `ValueCodec` refused decoding.
    pub codec_refused_task_run_ids: Vec<Uuid>,
    /// The task runs whose stored record cannot be read, whose failed begin is
    /// counted: each waits again, or ended with
    /// [`BuiltInCode::TaskRunRecordUnreadable`]. An ended one is also counted in
    /// `settled_without_dispatch`.
    pub unreadable_task_run_ids: Vec<Uuid>,
    /// The task runs whose begin the database refused for a value of their own row, in a
    /// pass that began another run, and whose failed begin is counted: each waits again, or ended with
    /// [`BuiltInCode::TaskRunBeginRefused`]. An ended one is also counted in
    /// `settled_without_dispatch`.
    pub refused_task_run_ids: Vec<Uuid>,
    /// The attempts whose begin the database refused with nothing counted, by SQLSTATE:
    /// the cause is not of their row, or no begin of the pass showed that it is. Each
    /// waits again after the release delay, and comes back until the cause is gone.
    pub refused_begins: BTreeMap<String, usize>,
    /// The partitions that attempts of the pass need and the database does not have, by
    /// name. The claim of each such attempt is in `unbegun`: it waits again after the
    /// release delay, with nothing counted, and comes back until the partition is there.
    pub missing_partitions: BTreeMap<String, MissingPartition>,
    /// Entries reconciled cleanly without dispatch (lost claim, expired, paused, etc.).
    pub reconciled_without_dispatch: usize,
    /// The claims whose begin left nothing to run and nothing that is due again
    /// at once: the entry was parked, its run or its task run ended, or the
    /// claim was lost. Each is also counted in `reconciled_without_dispatch`.
    pub settled_without_dispatch: usize,
    /// The claims that the worker dropped at their begin because the end
    /// statement answered a state conflict or an absent task run. Each is
    /// also counted in `reconciled_without_dispatch`.
    pub dropped_claims: Vec<DroppedClaim>,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
    /// What the claim of the pass left in its routes.
    pub left: LeftInRoutes,
    pub claimed_count: usize,
    pub end: ClaimPassEnd,
}

/// The attempts of one pass that need the same missing partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingPartition {
    pub attempts: usize,
    /// The first of these attempts, which the log line names.
    pub first_task_run_id: Uuid,
    pub first_log: AttemptLog,
}

/// One claimed attempt that the pass works on, held by the worker.
struct ClaimInPass {
    claimed: ClaimedAttempt,
    hold: HeldClaim,
}

/// An attempt ready for the batch begin: its read and its decoded input
/// (none when the codec erased it).
struct ReadyForBegin {
    read: ReadAttempt,
    decoded_input: Option<Vec<u8>>,
}

impl ReadyForBegin {
    /// The claim of an attempt that the pass does not begin.
    fn into_claim(self) -> ClaimInPass {
        self.read.into_claim()
    }
}

/// The stored input of a claimed attempt, before its decode.
struct StoredClaimInput {
    /// The stored form: the header byte and the value.
    input: Vec<u8>,
    /// The name of the schedule that fired the task run (origin 2): the input
    /// is under the schedule's synthetic codec root.
    schedule_name: Option<String>,
}

/// Runs one claim -> body check -> pre-begin input/codec check -> batch `begin` pass.
///
/// Errors: the claim itself failed ([`BrokerError`]). It may have committed;
/// its attempts then wait for their claim lease, with no attempt used. A
/// failure after the claim does not fail the pass ([`ClaimPassEnd::Failed`]).
pub(crate) async fn run_claim_and_begin_pass(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimAttemptsRequest,
    scope: ClaimPassScope<'_>,
    drain: NoticeDrain<'_>,
    stop: &CancellationToken,
) -> Result<ClaimPassOutcome, BrokerError> {
    if stop.is_cancelled() {
        return Ok(ClaimPassOutcome {
            worker_live: true,
            end: ClaimPassEnd::CutAtStop,
            ..Default::default()
        });
    }

    let claim = claim_attempts(pool, log, request).await?;
    let claims: Vec<ClaimInPass> = claim
        .claimed
        .into_iter()
        .map(|claimed| ClaimInPass {
            hold: scope
                .held_claims
                .hold(claimed.task_run_id, claimed.claim_generation),
            claimed,
        })
        .collect();
    if !claims.is_empty() {
        crash_site(CrashPoint::AfterClaimCommit);
    }
    let mut outcome = ClaimPassOutcome {
        worker_live: claim.worker_live,
        cluster_permits_exhausted: claim.cluster_permits_exhausted,
        exhausted_queue_ids: claim.exhausted_queue_ids,
        left: claim.left,
        claimed_count: claims.len(),
        ..Default::default()
    };
    let pass = ClaimPass {
        pool,
        log,
        worker_id: request.worker_id,
        scope,
        drain,
        stop,
    };
    pass.begin_claims(claims, &mut outcome).await;
    log_missing_partitions(request.worker_id, &outcome.missing_partitions);
    Ok(outcome)
}

/// What the steps of one claim pass share after its claim.
struct ClaimPass<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    worker_id: i32,
    scope: ClaimPassScope<'a>,
    drain: NoticeDrain<'a>,
    stop: &'a CancellationToken,
}

/// Whether a claim pass works on the claims that are left in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassState {
    /// It does.
    Open,
    /// It sends no more statement: each claim that is left goes to `unbegun`,
    /// due again as this says.
    Closed(ReleaseDue),
}

impl ClaimPass<'_> {
    /// Takes `claims` through the steps between the claim and the dispatch,
    /// and puts each into the list of `outcome` that says what became of it.
    async fn begin_claims(&self, claims: Vec<ClaimInPass>, outcome: &mut ClaimPassOutcome) {
        let hosted = self.release_unhosted(claims, outcome).await;
        let mut ready_for_begin = Vec::with_capacity(hosted.len());
        let mut begin_room = self.scope.begin_room;
        for (claim, input_row) in self.read_hosted(hosted, outcome).await {
            let Some(claim) = self.go_on_with(claim, outcome) else {
                continue;
            };
            let Some(ready) = self.decode(claim, input_row, outcome).await else {
                continue;
            };
            ready_for_begin.extend(self.place(ready, &mut begin_room, outcome).await);
        }
        if ready_for_begin.is_empty() {
            return;
        }
        match self.state(outcome) {
            PassState::Closed(due) => {
                let claims = ready_for_begin.into_iter().map(ReadyForBegin::into_claim);
                outcome.give_back(claims, due, ClaimReleaseReason::ClaimPassEndedEarly);
            }
            PassState::Open => {
                let begins = Begins {
                    pool: self.pool,
                    log: self.log,
                    worker_id: self.worker_id,
                    drain: self.drain,
                    stop: self.stop,
                };
                begins.begin(ready_for_begin, outcome).await;
                log_refused_begins(self.worker_id, &outcome.refused_begins);
            }
        }
    }

    /// The state of the pass, for a claim that is left in it: closed once the
    /// worker stops (noted in `outcome`), or after a failure that may clear.
    fn state(&self, outcome: &mut ClaimPassOutcome) -> PassState {
        if self.stop.is_cancelled() {
            outcome.note_stop();
            return PassState::Closed(ReleaseDue::AtOnce);
        }
        match &outcome.end {
            ClaimPassEnd::Failed(failure) if failure.retryable => {
                PassState::Closed(ReleaseDue::After(UNHOSTED_OR_CODEC_RELEASE_DELAY))
            }
            ClaimPassEnd::Failed(_) | ClaimPassEnd::Complete | ClaimPassEnd::CutAtStop => {
                PassState::Open
            }
        }
    }

    /// `claim` while the pass is open; `None` once it is closed: the claim is
    /// given back in `outcome`.
    fn go_on_with(
        &self,
        claim: ClaimInPass,
        outcome: &mut ClaimPassOutcome,
    ) -> Option<ClaimInPass> {
        match self.state(outcome) {
            PassState::Open => Some(claim),
            PassState::Closed(due) => {
                outcome.give_back([claim], due, ClaimReleaseReason::ClaimPassEndedEarly);
                None
            }
        }
    }

    /// Releases each claim of `claims` that the seats of its route do not run
    /// on this worker ([`Hosting`]); gives the others. A claim whose task has no
    /// body, or a body with no seat, is released with the release delay, and its
    /// task is noted. A claim whose body an isolated seat runs goes to the
    /// `ISOLATED` route of its queue.
    async fn release_unhosted(
        &self,
        claims: Vec<ClaimInPass>,
        outcome: &mut ClaimPassOutcome,
    ) -> Vec<ClaimInPass> {
        let mut hosted = Vec::with_capacity(claims.len());
        let mut leaving = Vec::new();
        let mut missing_body_seen: HashSet<i32> = HashSet::new();
        for claim in claims {
            let Some(claim) = self.go_on_with(claim, outcome) else {
                continue;
            };
            let task_name_id = claim.claimed.task_name_id;
            let route_mode = claim.claimed.execution_mode;
            let plan = self.scope.begin_room.plan;
            match self
                .scope
                .registered_bodies
                .hosting(task_name_id, route_mode, plan)
            {
                Hosting::SeatsOfTheRoute => match wants_to_leave(&claim.claimed) {
                    true => leaving.push(claim),
                    false => hosted.push(claim),
                },
                Hosting::IsolatedSeat { declared } => {
                    self.release_to_isolated_route(claim, declared, outcome)
                        .await;
                }
                Hosting::NoSeat { declared } => {
                    outcome.note_without_seat(&claim.claimed, declared);
                    self.release_later(claim, ClaimReleaseReason::NoSeat, outcome)
                        .await;
                }
                Hosting::NoBody => {
                    self.release_later(claim, ClaimReleaseReason::NoBody, outcome)
                        .await;
                    if missing_body_seen.insert(task_name_id) {
                        outcome.missing_body_task_name_ids.push(task_name_id);
                    }
                }
            }
        }
        hosted.extend(self.send_alone(leaving, outcome).await);
        hosted
    }

    /// Sends `claims`, whose tasks want their attempts alone, to the `ISOLATED` routes
    /// of their queues, in one call. Gives back each claim whose task has its one open
    /// test already, or owes none any more: it begins on its shared seat then. A send that
    /// failed is handled as in [`Self::settle_failed_release`]. No call for no claim.
    async fn send_alone(
        &self,
        claims: Vec<ClaimInPass>,
        outcome: &mut ClaimPassOutcome,
    ) -> Vec<ClaimInPass> {
        if claims.is_empty() {
            return Vec::new();
        }
        let sent = Instant::now();
        let held: Vec<HeldClaim> = claims
            .iter()
            .map(|claim| HeldClaim {
                task_run_id: claim.claimed.task_run_id,
                claim_generation: claim.claimed.claim_generation,
            })
            .collect();
        let answers =
            match send_attempts_alone(self.pool, self.log, self.worker_id, &held, self.drain).await
            {
                Ok(answers) => answers,
                Err(error) => {
                    Self::settle_failed_release(claims, &error, sent.elapsed(), outcome);
                    return Vec::new();
                }
            };
        let mut shared = Vec::new();
        for claim in claims {
            match answers[&claim.claimed.task_run_id] {
                SendAloneOutcome::Shares => shared.push(claim),
                SendAloneOutcome::Ended(released) => {
                    if released == ReleaseAttemptOutcome::Released {
                        outcome.moved_to_isolated_route += 1;
                    }
                    let reason = ClaimReleaseReason::MovedToIsolatedRoute;
                    Self::settle_release(claim, reason, (Ok(released), sent.elapsed()), outcome);
                }
            }
        }
        shared
    }

    /// Releases `claim`, whose task this build declares `declared`, to the
    /// `ISOLATED` route of its queue, where it keeps its due time, and logs what
    /// came of it. A release that failed is handled as in
    /// [`Self::settle_release`].
    async fn release_to_isolated_route(
        &self,
        claim: ClaimInPass,
        declared: ExecutionMode,
        outcome: &mut ClaimPassOutcome,
    ) {
        let log = AttemptLog::of_claim(&claim.claimed);
        tracing::info!(
            task_run_id = %claim.claimed.task_run_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            "a run of task '{}' waits on a {} route, and this worker declares the task \
             {declared}; the worker releases its claim to the ISOLATED route of the queue",
            claim.claimed.task_name,
            claim.claimed.execution_mode,
        );
        let sent = Instant::now();
        let released = release_attempt_to_isolated_route(
            self.pool,
            self.log,
            claim.claimed.task_run_id,
            self.worker_id,
            claim.claimed.claim_generation,
            self.drain,
        )
        .await;
        if matches!(released, Ok(ReleaseAttemptOutcome::Released)) {
            outcome.moved_to_isolated_route += 1;
        }
        let reason = ClaimReleaseReason::MovedToIsolatedRoute;
        Self::settle_release(claim, reason, (released, sent.elapsed()), outcome);
    }

    /// Releases `claim`, which the pass does not begin, due after the release
    /// delay ([`Self::settle_release`]), for `reason`.
    async fn release_later(
        &self,
        claim: ClaimInPass,
        reason: ClaimReleaseReason,
        outcome: &mut ClaimPassOutcome,
    ) {
        let sent = Instant::now();
        let released = release_attempt(
            self.pool,
            self.log,
            claim.claimed.task_run_id,
            self.worker_id,
            claim.claimed.claim_generation,
            Some(UNHOSTED_OR_CODEC_RELEASE_DELAY),
            self.drain,
        )
        .await;
        Self::settle_release(claim, reason, (released, sent.elapsed()), outcome);
    }

    /// Settles `claim`, released for `reason`, by what its release came to and
    /// after which wait, notes the reason of a confirmed release, and logs it ([`log_claim_release`]). A release that failed is logged, and
    /// the claim goes to `unbegun`: the worker sends it again.
    fn settle_release(
        claim: ClaimInPass,
        reason: ClaimReleaseReason,
        (released, waited): (Result<ReleaseAttemptOutcome, BrokerError>, Duration),
        outcome: &mut ClaimPassOutcome,
    ) {
        match released {
            Ok(answer) => {
                if matches!(answer, ReleaseAttemptOutcome::Released) {
                    outcome.released.push(reason);
                }
                let release = ClaimRelease::of_unbegun(answer);
                let named = AttemptLog::of_claim(&claim.claimed);
                log_claim_release(claim.claimed.task_run_id, named, &release);
                claim.hold.settled_as(release.settlement());
            }
            Err(error) => Self::settle_failed_release(vec![claim], &error, waited, outcome),
        }
    }

    /// Logs the release of `claims` that failed with `error` after `waited`, and keeps
    /// the claims for the next try.
    fn settle_failed_release(
        claims: Vec<ClaimInPass>,
        error: &BrokerError,
        waited: Duration,
        outcome: &mut ClaimPassOutcome,
    ) {
        for claim in &claims {
            let named = AttemptLog::of_claim(&claim.claimed);
            tracing::warn!(
                task_run_id = %claim.claimed.task_run_id,
                attempt = named.attempt.get(),
                workflow_run_id = named.step.run_field(),
                step_seq = named.step.seq_field(),
                %error,
                "the release of a claimed attempt failed ({error}); it is sent again"
            );
        }
        outcome.failed(claims, error, waited);
    }

    /// Reads the task runs of `hosted` from their exact leaves, before the
    /// begin; gives each claim with its row ([`Self::found_rows`]). When the read of
    /// several runs is refused for good, one of them can be the only cause, so
    /// each is read alone. A claim whose read alone failed is settled by
    /// [`Self::settle_failed_read`].
    async fn read_hosted(
        &self,
        hosted: Vec<ClaimInPass>,
        outcome: &mut ClaimPassOutcome,
    ) -> Vec<(ClaimInPass, TaskRunInputRow)> {
        let mut claims = Vec::with_capacity(hosted.len());
        for claim in hosted {
            claims.extend(self.go_on_with(claim, outcome));
        }
        if claims.is_empty() {
            return Vec::new();
        }
        let sent = Instant::now();
        let error = match self.read_rows(&claims).await {
            Ok(read) => return self.found_rows(claims, read, outcome).await,
            Err(error) => error,
        };
        tracing::warn!(
            worker_id = self.worker_id,
            claimed = claims.len(),
            %error,
            "the read of the task runs of {} claimed attempts failed ({error})",
            claims.len()
        );
        if error.is_retryable() {
            outcome.failed(claims, &error, sent.elapsed());
            return Vec::new();
        }
        if claims.len() == 1 {
            for claim in claims {
                self.settle_failed_read(claim, &error, sent.elapsed(), outcome)
                    .await;
            }
            return Vec::new();
        }
        let mut read = Vec::with_capacity(claims.len());
        for claim in claims {
            read.extend(self.read_alone(claim, outcome).await);
        }
        read
    }

    /// `claim` with its row, from a read of its task run alone. `None` when the
    /// pass is closed, when the read failed ([`Self::settle_failed_read`]), or
    /// when the run has no row to read ([`Self::found_rows`]).
    async fn read_alone(
        &self,
        claim: ClaimInPass,
        outcome: &mut ClaimPassOutcome,
    ) -> Option<(ClaimInPass, TaskRunInputRow)> {
        let claim = self.go_on_with(claim, outcome)?;
        let sent = Instant::now();
        match self.read_rows(std::slice::from_ref(&claim)).await {
            Ok(row) => self.found_rows(vec![claim], row, outcome).await.pop(),
            Err(error) => {
                self.settle_failed_read(claim, &error, sent.elapsed(), outcome)
                    .await;
                None
            }
        }
    }

    /// Each claim of `claims` with its row of `read` ([`with_rows`]). The begin of
    /// a claim whose task run has no row is counted as failed.
    async fn found_rows(
        &self,
        claims: Vec<ClaimInPass>,
        read: TaskRunInputReadOutcome,
        outcome: &mut ClaimPassOutcome,
    ) -> Vec<(ClaimInPass, TaskRunInputRow)> {
        let ReadClaims { with_row, absent } = with_rows(claims, read, outcome);
        for claim in absent {
            let Some(claim) = self.go_on_with(claim, outcome) else {
                continue;
            };
            let subject = format!("task run {}", claim.claimed.task_run_id);
            let breach = ContractBreach::row_missing(subject, "perennial_task_runs");
            self.count_unreadable(claim, &breach.to_string(), outcome)
                .await;
        }
        with_row
    }

    /// Settles `claim`, whose stored record a read of its task run alone did not
    /// give: `error` came after `waited`. The begin of a record that cannot be read
    /// is counted as failed; after another failure, which is logged, the claim goes
    /// to `unbegun`.
    async fn settle_failed_read(
        &self,
        claim: ClaimInPass,
        error: &BrokerError,
        waited: Duration,
        outcome: &mut ClaimPassOutcome,
    ) {
        match FailedRead::of(error) {
            FailedRead::RecordUnreadable => {
                self.count_unreadable(claim, &error.to_string(), outcome)
                    .await;
            }
            FailedRead::OtherCause => {
                let named = AttemptLog::of_claim(&claim.claimed);
                tracing::warn!(
                    task_run_id = %claim.claimed.task_run_id,
                    attempt = named.attempt.get(),
                    workflow_run_id = named.step.run_field(),
                    step_seq = named.step.seq_field(),
                    %error,
                    "the read of the task run of a claimed attempt failed ({error}); the worker \
                     releases its claim"
                );
                outcome.failed([claim], error, waited);
            }
        }
    }

    /// Counts the failed begin of `claim`, whose stored record cannot be read for
    /// `cause` ([`FailedBegins::count`]).
    async fn count_unreadable(
        &self,
        claim: ClaimInPass,
        cause: &str,
        outcome: &mut ClaimPassOutcome,
    ) {
        let counts = FailedBegins {
            pool: self.pool,
            log: self.log,
            worker_id: self.worker_id,
            drain: self.drain,
        };
        let cause = FailedBeginCause::RecordUnreadable(cause.to_owned());
        counts.count(claim, &cause, outcome).await;
    }

    /// The rows of the task runs of `claims`, in one read.
    async fn read_rows(
        &self,
        claims: &[ClaimInPass],
    ) -> Result<TaskRunInputReadOutcome, BrokerError> {
        let keys: Vec<TaskRunInputKey> = claims
            .iter()
            .map(|claim| TaskRunInputKey::of_claimed(&claim.claimed))
            .collect();
        read_task_run_inputs(self.pool, self.log, &keys).await
    }

    /// Decodes the input of `claim` from its row `input_row`: the attempt as a
    /// begin takes it. `None` when the codec does not decode the input now
    /// (logged): the claim is released with the release delay. `None` also when the
    /// stored input is in no stored form, or its read failed
    /// ([`Self::settle_failed_read`]).
    async fn decode(
        &self,
        claim: ClaimInPass,
        input_row: TaskRunInputRow,
        outcome: &mut ClaimPassOutcome,
    ) -> Option<ReadyForBegin> {
        let (read, stored) = read_attempt_of(claim, input_row);
        let sent = Instant::now();
        let input = claimed_input(self.pool, self.log, &read, stored, self.scope.codec).await;
        let decoded_input = match input {
            Ok(ClaimedInput::Decoded(plain)) => Some(plain),
            Ok(ClaimedInput::Erased) => None,
            Ok(ClaimedInput::NotDecoded(err)) => {
                let claimed = &read.claimed;
                let named = read.log();
                tracing::warn!(
                    task_run_id = %claimed.task_run_id,
                    attempt = named.attempt.get(),
                    workflow_run_id = named.step.run_field(),
                    step_seq = named.step.seq_field(),
                    trace_id = named.trace_id.log_field(),
                    error = %err,
                    "ValueCodec refused input before begin ({err}); releasing claim unstarted"
                );
                outcome.codec_refused_task_run_ids.push(claimed.task_run_id);
                let claim = read.into_claim();
                self.release_later(claim, ClaimReleaseReason::ValueCodecRefused, outcome)
                    .await;
                return None;
            }
            Ok(ClaimedInput::NoStoredForm(cause)) => {
                self.count_unreadable(read.into_claim(), &cause, outcome)
                    .await;
                return None;
            }
            Err(error) => {
                self.settle_failed_read(read.into_claim(), &error, sent.elapsed(), outcome)
                    .await;
                return None;
            }
        };
        Some(ReadyForBegin {
            read,
            decoded_input,
        })
    }

    /// Takes a place of `begin_room` for `ready` and gives it back for the
    /// batch begin. `None` for an attempt that the batch does not begin: a
    /// fresh-process confirmation begins on its ready fresh child, an attempt
    /// beyond the places waits claimed ahead of the seats, and one whose mode
    /// has no serving budget is released with the release delay.
    async fn place(
        &self,
        ready: ReadyForBegin,
        begin_room: &mut BeginRoom,
        outcome: &mut ClaimPassOutcome,
    ) -> Option<ReadyForBegin> {
        let (read, decoded_input) = match begin_form_of(ready.read, ready.decoded_input) {
            BeginForm::Confirmation(confirmation) => {
                outcome.confirmations.push(confirmation);
                return None;
            }
            BeginForm::Batch {
                read,
                decoded_input,
            } => (read, decoded_input),
        };
        let place = begin_room.take(read.claimed.execution_mode);
        match (decoded_input, place) {
            (decoded_input, PlaceTaken::NotServed) => {
                let named = read.log();
                tracing::warn!(
                    task_run_id = %read.claimed.task_run_id,
                    attempt = named.attempt.get(),
                    workflow_run_id = named.step.run_field(),
                    step_seq = named.step.seq_field(),
                    trace_id = named.trace_id.log_field(),
                    execution_mode = %read.claimed.execution_mode,
                    "claimed attempt mode has no serving budget on this worker; releasing claim unstarted"
                );
                let unserved = ReadyForBegin {
                    read,
                    decoded_input,
                };
                let claim = unserved.into_claim();
                self.release_later(claim, ClaimReleaseReason::NoSeat, outcome)
                    .await;
                outcome.reconciled_without_dispatch += 1;
                None
            }
            (Some(input), PlaceTaken::NoPlaceLeft) => {
                outcome
                    .claimed_ahead
                    .push(ClaimedAheadAttempt { read, input });
                None
            }
            (decoded_input @ Some(_), PlaceTaken::Taken)
            | (decoded_input @ None, PlaceTaken::Taken | PlaceTaken::NoPlaceLeft) => {
                Some(ReadyForBegin {
                    read,
                    decoded_input,
                })
            }
        }
    }
}

/// The claims that one read of their task runs answered.
struct ReadClaims {
    with_row: Vec<(ClaimInPass, TaskRunInputRow)>,
    /// The claims whose task run has no row in its leaf.
    absent: Vec<ClaimInPass>,
}

/// The claims of `claims` by what `read` gave them. A claim whose leaf is
/// missing goes back ([`ClaimPassOutcome::partition_missing`]).
fn with_rows(
    claims: Vec<ClaimInPass>,
    read: TaskRunInputReadOutcome,
    outcome: &mut ClaimPassOutcome,
) -> ReadClaims {
    let TaskRunInputReadOutcome {
        mut found,
        missing_leaves,
        absent: _,
    } = read;
    let mut with_row = Vec::with_capacity(claims.len());
    let mut without_row = Vec::new();
    for claim in claims {
        let id = claim.claimed.task_run_id;
        match (missing_leaves.get(&id), found.remove(&id)) {
            (Some(leaf_name), _) => {
                outcome.partition_missing(claim, leaf_name);
            }
            (None, Some(row)) => with_row.push((claim, row)),
            (None, None) => without_row.push(claim),
        }
    }
    ReadClaims {
        with_row,
        absent: without_row,
    }
}

/// The claimed attempt `claim` with the facts of its task run row
/// `input_row`, and the stored input of the row. Moves every value out of the
/// row. Pure.
fn read_attempt_of(
    claim: ClaimInPass,
    input_row: TaskRunInputRow,
) -> (ReadAttempt, StoredClaimInput) {
    let stored = StoredClaimInput {
        input: input_row.input,
        schedule_name: input_row.schedule_name,
    };
    let read = ReadAttempt {
        claimed: claim.claimed,
        hold: claim.hold,
        options_id: input_row.options_id,
        options_encoded: input_row.options_encoded,
        max_attempts: input_row.max_attempts,
        deadline_scope: input_row.deadline_scope,
        trace_id: input_row.trace_id,
        trace_carrier: input_row.trace_carrier,
        rerun_root_task_run_id: input_row.rerun_root_task_run_id,
        lineage: input_row.lineage,
        tree_root: input_row.tree_root,
        key: input_row.key,
        step_seq: input_row.step_seq,
        replaced_attempt: input_row.replaced_attempt,
    };
    (read, stored)
}

impl ClaimPassOutcome {
    /// Notes that the pass saw the stop of the worker with claims that it does
    /// not begin. A failure that it noted before stays.
    fn note_stop(&mut self) {
        match self.end {
            ClaimPassEnd::Complete => self.end = ClaimPassEnd::CutAtStop,
            ClaimPassEnd::CutAtStop | ClaimPassEnd::Failed(_) => {}
        }
    }

    /// Notes the failure `error` of a step after the claim.
    fn note_failure(&mut self, error: &BrokerError) {
        self.end = ClaimPassEnd::Failed(ClaimPassFailure {
            cause: error.to_string(),
            retryable: error.is_retryable(),
        });
    }

    /// Notes that a statement for `claims` failed with `error` after `waited`:
    /// each is released ([`due_after_a_failure`]). A failure that may clear ends
    /// the pass; another one is a refusal of these claims alone.
    fn failed(
        &mut self,
        claims: impl IntoIterator<Item = ClaimInPass>,
        error: &BrokerError,
        waited: Duration,
    ) {
        self.note_failure(error);
        let reason = if error.is_retryable() {
            ClaimReleaseReason::ClaimPassEndedEarly
        } else {
            ClaimReleaseReason::DatabaseRefused
        };
        self.give_back(claims, due_after_a_failure(waited), reason);
    }

    /// Keeps `item`, whose begin got no reply, for the same begin again. One
    /// whose input was erased reaches no child, so no seat waits for it: it is
    /// released, and the claim that begins it next ends it.
    fn begin_again(&mut self, item: ReadyForBegin) {
        match item.decoded_input {
            Some(input) => self.begin_unanswered.push(ClaimedAheadAttempt {
                read: item.read,
                input,
            }),
            None => self.give_back(
                [item.into_claim()],
                ReleaseDue::After(UNHOSTED_OR_CODEC_RELEASE_DELAY),
                ClaimReleaseReason::ClaimPassEndedEarly,
            ),
        }
    }

    /// Notes the task of `claimed`, which this build declares `declared`: no
    /// seat of the worker runs its body for the claimed route. The first claim
    /// of the task in the pass logs it.
    fn note_without_seat(&mut self, claimed: &ClaimedAttempt, declared: ExecutionMode) {
        let task = TaskWithoutSeat {
            task_name_id: claimed.task_name_id,
            route_mode: claimed.execution_mode,
        };
        if self.tasks_without_seat.contains(&task) {
            return;
        }
        let log = AttemptLog::of_claim(claimed);
        tracing::warn!(
            task_run_id = %claimed.task_run_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            "a run of task '{}' waits on a {} route, this worker declares the task {declared}, and \
             it has no isolated child process for such a run; the worker releases its claim",
            claimed.task_name,
            claimed.execution_mode,
        );
        self.tasks_without_seat.push(task);
    }

    /// Notes `claims` to release for `reason`, each due again as `due` says.
    fn give_back(
        &mut self,
        claims: impl IntoIterator<Item = ClaimInPass>,
        due: ReleaseDue,
        reason: ClaimReleaseReason,
    ) {
        self.unbegun
            .extend(claims.into_iter().map(|claim| UnbegunClaim {
                claimed: claim.claimed,
                hold: claim.hold,
                due,
                reason,
            }));
    }

    /// Notes that the database does not have the partition `leaf_name`, which the attempt
    /// of `claim` needs, and gives the claim back, due again after the release delay. The
    /// cause is not of the run, so nothing is counted for it and the run does not end.
    fn partition_missing(&mut self, claim: ClaimInPass, leaf_name: &str) {
        match self.missing_partitions.get_mut(leaf_name) {
            Some(missing) => missing.attempts += 1,
            None => {
                let first = MissingPartition {
                    attempts: 1,
                    first_task_run_id: claim.claimed.task_run_id,
                    first_log: AttemptLog::of_claim(&claim.claimed),
                };
                let _absent = self.missing_partitions.insert(leaf_name.to_owned(), first);
            }
        }
        let due = due_after_a_failure(Duration::ZERO);
        self.give_back([claim], due, ClaimReleaseReason::PartitionMissing);
        self.reconciled_without_dispatch += 1;
    }

    /// Notes that the begin of `item` alone was refused with `state`, with nothing counted:
    /// the attempt waits until `due`.
    fn refused_uncounted(&mut self, item: ReadyForBegin, state: String, due: ReleaseDue) {
        *self.refused_begins.entry(state).or_default() += 1;
        self.give_back(
            [item.into_claim()],
            due,
            ClaimReleaseReason::DatabaseRefused,
        );
    }

    /// Takes `item`, whose begin alone was refused: gives it back when its row can be the
    /// cause, for [`Begins::settle_refused_for_a_row`]; every other one is released, due
    /// again as `due` says.
    fn refused_alone(
        &mut self,
        item: ReadyForBegin,
        refusal: Refusal,
        due: ReleaseDue,
    ) -> Option<RefusedForARow> {
        match refusal {
            Refusal::ForItsRow(refused) => Some(RefusedForARow { item, refused, due }),
            Refusal::MayClear(state) | Refusal::ForGood(state) => {
                self.refused_uncounted(item, state, due);
                None
            }
        }
    }

    /// Whether the pass began an attempt. Pure.
    fn has_begun_one(&self) -> bool {
        !self.ready_to_dispatch.is_empty()
            || !self.erased_input_begun.is_empty()
            || !self.stopped_before_launch.is_empty()
    }

    /// Puts the begun attempt `attempt` into the list that says what comes
    /// next: its immediate end when a stop request reached it or its input was
    /// erased, else its dispatch.
    fn begun(&mut self, attempt: PreparedBegunAttempt, decoded_input: Option<Vec<u8>>) {
        let stopped = attempt.stop_requested_before_launch.is_some();
        match (stopped, decoded_input) {
            (true, _) => self.stopped_before_launch.push(attempt),
            (false, None) => self.erased_input_begun.push(attempt),
            (false, Some(input)) => self
                .ready_to_dispatch
                .push(BegunForChild { attempt, input }),
        }
    }

    /// Notes that the failed begin of `run` for `cause` is counted.
    fn note_counted(&mut self, run: Uuid, cause: &FailedBeginCause) {
        match cause {
            FailedBeginCause::RecordUnreadable(_) => self.unreadable_task_run_ids.push(run),
            FailedBeginCause::Refused(_) => self.refused_task_run_ids.push(run),
        }
    }

    /// Notes that the task run of `claim` ended for `cause`, and logs its end. No
    /// attempt began.
    fn ended_unbegun(&mut self, claim: &ClaimInPass, cause: &FailedBeginCause) {
        let named = AttemptLog::of_claim(&claim.claimed);
        let code = cause.code().as_str();
        let text = cause.text();
        tracing::error!(
            task_run_id = %claim.claimed.task_run_id,
            attempt = named.attempt.get(),
            workflow_run_id = named.step.run_field(),
            step_seq = named.step.seq_field(),
            code,
            cause = text.as_str(),
            "a task run ended FAILED with {code} at the last claim of its attempts: {text}"
        );
        self.note_counted(claim.claimed.task_run_id, cause);
        self.reconciled_without_dispatch += 1;
        self.settled_without_dispatch += 1;
        let ended = WrittenEnd::Terminal(TerminalState::Failed);
        claim.hold.settled_as(Settlement::Written(ended));
    }

    /// Counts the attempt `item`, whose claim the worker dropped at its begin
    /// for `cause`.
    fn dropped(&mut self, item: &ReadyForBegin, cause: DroppedClaimCause) {
        self.dropped_claims.push(DroppedClaim {
            task_run_id: item.read.claimed.task_run_id,
            log: item.read.log(),
            cause,
        });
        self.reconciled_without_dispatch += 1;
        self.settled_without_dispatch += 1;
    }
}

/// The counts of the begins that failed because of the task run itself.
struct FailedBegins<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    worker_id: i32,
    drain: NoticeDrain<'a>,
}

impl FailedBegins<'_> {
    /// Counts the failed begin of `claim` for `cause` ([`count_failed_begin`]), and
    /// logs the cause and what came of it. A count that was not written is handled
    /// as a release that failed ([`ClaimPass::settle_release`]).
    async fn count(
        &self,
        claim: ClaimInPass,
        cause: &FailedBeginCause,
        outcome: &mut ClaimPassOutcome,
    ) {
        let named = AttemptLog::of_claim(&claim.claimed);
        let text = cause.text();
        tracing::error!(
            task_run_id = %claim.claimed.task_run_id,
            attempt = named.attempt.get(),
            workflow_run_id = named.step.run_field(),
            step_seq = named.step.seq_field(),
            cause = text.as_str(),
            "the attempt of a claimed task run does not begin: {text}"
        );
        let sent = Instant::now();
        let counted = count_failed_begin(
            self.pool,
            self.log,
            &claim.claimed,
            self.worker_id,
            cause,
            UNHOSTED_OR_CODEC_RELEASE_DELAY,
            self.drain,
        )
        .await;
        let release = match counted {
            Ok(FailedBeginOutcome::Ended) => {
                outcome.ended_unbegun(&claim, cause);
                return;
            }
            Ok(FailedBeginOutcome::Counted) => {
                outcome.note_counted(claim.claimed.task_run_id, cause);
                Ok(ReleaseAttemptOutcome::Released)
            }
            Ok(FailedBeginOutcome::NotCounted) => Ok(ReleaseAttemptOutcome::Released),
            Ok(FailedBeginOutcome::LostClaim) => Ok(ReleaseAttemptOutcome::LostClaim),
            Ok(FailedBeginOutcome::TaskAbsent) => Ok(ReleaseAttemptOutcome::TaskAbsent),
            Ok(FailedBeginOutcome::SourceStateConflict) => {
                Ok(ReleaseAttemptOutcome::SourceStateConflict)
            }
            Err(error) => Err(error),
        };
        let settled = (release, sent.elapsed());
        ClaimPass::settle_release(claim, cause.release_reason(), settled, outcome);
    }
}

/// The begins of one batch of claimed attempts, and what they share.
struct Begins<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    worker_id: i32,
    drain: NoticeDrain<'a>,
    stop: &'a CancellationToken,
}

/// An attempt whose begin failed.
struct FailedBegin {
    item: ReadyForBegin,
    failure: BeginFailure,
}

/// An attempt whose begin alone was refused with a code that a value of its row gives.
struct RefusedForARow {
    item: ReadyForBegin,
    refused: RefusedForItsRow,
    due: ReleaseDue,
}

impl Begins<'_> {
    /// Begins `ready` and routes each attempt into `outcome`: a begun attempt
    /// to its dispatch or its end ([`route_begin_outcome`]), an attempt whose
    /// begin got no reply to the same begin again. One attempt can be the only
    /// cause of a refusal, so the attempts of a refused begin are begun alone,
    /// and an attempt whose own begin is refused is released, or counted as failed
    /// ([`Self::settle_refused_for_a_row`]).
    async fn begin(&self, ready: Vec<ReadyForBegin>, outcome: &mut ClaimPassOutcome) {
        let sent = Instant::now();
        let sent_alone = ready.len() == 1;
        let mut refused = Vec::new();
        let mut for_a_row = Vec::new();
        for FailedBegin { item, failure } in self.begin_batch(ready, outcome).await {
            match failure {
                BeginFailure::NoReply => outcome.begin_again(item),
                BeginFailure::Refused(refusal) => refused.push((item, refusal)),
            }
        }
        match (refused.pop(), refused.is_empty()) {
            (None, _) => {}
            // The refusal of a begin of several attempts does not say whose row it is
            // about, so an attempt that is left alone begins once more alone.
            (Some((item, Refusal::ForItsRow(_))), true) if !sent_alone => {
                for_a_row = self.begin_each_alone(vec![item], outcome).await;
            }
            (Some((item, refusal)), true) => {
                let due = due_after_a_failure(sent.elapsed());
                for_a_row.extend(outcome.refused_alone(item, refusal, due));
            }
            (Some(last), false) => {
                refused.push(last);
                let items = refused.into_iter().map(|(item, _)| item).collect();
                for_a_row = self.begin_each_alone(items, outcome).await;
            }
        }
        self.settle_refused_for_a_row(for_a_row, outcome).await;
    }

    /// Settles the attempts `refused`, at the end of the begins of a pass.
    ///
    /// When the pass began another run, the begin works, and the cause belongs to the run
    /// that it refuses: the failed begin is counted and may end the run
    /// ([`FailedBegins::count`]). When the pass began none, the cause can be one that meets
    /// every run (a trigger, a defect of the begin). Nothing is counted then: each attempt
    /// is released, and its SQLSTATE is in the outcome of the pass, for the metric and the
    /// log line.
    ///
    /// The price: a refused run that is alone in each of its passes comes back until a run
    /// begins beside it, one claim for each release delay. The limit: a cause that refuses
    /// every run of one task ends them while runs of other tasks begin in the same passes.
    async fn settle_refused_for_a_row(
        &self,
        refused: Vec<RefusedForARow>,
        outcome: &mut ClaimPassOutcome,
    ) {
        let counts = FailedBegins {
            pool: self.pool,
            log: self.log,
            worker_id: self.worker_id,
            drain: self.drain,
        };
        let the_begin_works = outcome.has_begun_one();
        for RefusedForARow { item, refused, due } in refused {
            if the_begin_works {
                let cause = FailedBeginCause::Refused(refused);
                counts.count(item.into_claim(), &cause, outcome).await;
            } else {
                outcome.refused_uncounted(item, refused.sqlstate().to_owned(), due);
            }
        }
    }

    /// Begins each attempt of `refused` in a begin of its own. An attempt that
    /// needs a lock of one whose own begin was refused, for a cause that may
    /// clear, is released with that one and sends no begin: it would wait for
    /// the same lock. No begin is sent once the worker stops, or after one that
    /// got no reply.
    ///
    /// Gives the attempts that were refused with a code that a value of their row gives:
    /// they are not settled yet.
    async fn begin_each_alone(
        &self,
        refused: Vec<ReadyForBegin>,
        outcome: &mut ClaimPassOutcome,
    ) -> Vec<RefusedForARow> {
        let mut for_a_row = Vec::new();
        let mut busy: Vec<(BeginLocks, ReleaseDue)> = Vec::new();
        let mut left = refused.into_iter();
        while let Some(item) = left.next() {
            if self.stop.is_cancelled() {
                outcome.note_stop();
                let claims = std::iter::once(item)
                    .chain(left)
                    .map(ReadyForBegin::into_claim);
                outcome.give_back(
                    claims,
                    ReleaseDue::AtOnce,
                    ClaimReleaseReason::ClaimPassEndedEarly,
                );
                return for_a_row;
            }
            let locks = BeginLocks::of(&item.read.claimed);
            let same_lock = busy.iter().find(|(held, _)| held.share_one_with(locks));
            if let Some((_, due)) = same_lock {
                outcome.give_back(
                    [item.into_claim()],
                    *due,
                    ClaimReleaseReason::DatabaseRefused,
                );
                continue;
            }
            let sent = Instant::now();
            let not_begun = self.begin_batch(vec![item], outcome).await.pop();
            let due = due_after_a_failure(sent.elapsed());
            let Some(FailedBegin { item, failure }) = not_begun else {
                continue;
            };
            match failure {
                BeginFailure::NoReply => {
                    for item in std::iter::once(item).chain(left) {
                        outcome.begin_again(item);
                    }
                    return for_a_row;
                }
                BeginFailure::Refused(refusal) => {
                    if matches!(refusal, Refusal::MayClear(_)) {
                        busy.push((locks, due));
                    }
                    for_a_row.extend(outcome.refused_alone(item, refusal, due));
                }
            }
        }
        for_a_row
    }

    /// Sends one begin for `ready` and routes each attempt that it answers into
    /// `outcome` ([`route_begin_outcome`]); gives the attempts that a failure
    /// names. An answered attempt waits for no begin any more, so its lease is
    /// not renewed. Each failure is logged.
    async fn begin_batch(
        &self,
        ready: Vec<ReadyForBegin>,
        outcome: &mut ClaimPassOutcome,
    ) -> Vec<FailedBegin> {
        let begin_items: Vec<BeginAttemptItem> = ready
            .iter()
            .map(|r| BeginAttemptItem::from_claimed(&r.read.claimed, r.read.deadline_scope))
            .collect();
        let batch = begin_attempt_batch(
            self.pool,
            self.log,
            self.worker_id,
            &begin_items,
            self.drain,
        )
        .await;
        if batch.is_ok() && !begin_items.is_empty() {
            crash_site(CrashPoint::AfterBeginCommit);
        }
        let (outcomes, failures) = match batch {
            Ok(BeginBatchResult { outcomes, unbegun }) => (outcomes, unbegun.into_failures()),
            Err(cause) => (
                HashMap::new(),
                vec![UnbegunClassificationFailure {
                    not_classified: begin_items.iter().map(|item| item.task_run_id).collect(),
                    cause,
                }],
            ),
        };
        let mut failed: HashMap<Uuid, BeginFailure> = HashMap::new();
        for failure in failures {
            let means = BeginFailure::of(&failure.cause);
            // A refusal for the row of one run says nothing of the database: the pass
            // goes on as for an unreadable record.
            if !matches!(means, BeginFailure::Refused(Refusal::ForItsRow(_))) {
                outcome.note_failure(&failure.cause);
            }
            log_begin_with_no_reply(self.worker_id, &failure, &means);
            failed.extend(
                failure
                    .not_classified
                    .into_iter()
                    .map(|id| (id, means.clone())),
            );
        }
        let mut not_answered = Vec::new();
        for item in ready {
            let id = item.read.claimed.task_run_id;
            match (outcomes.get(&id), failed.remove(&id)) {
                (Some(begin), _) => {
                    item.read.hold.stop_renewing();
                    route_begin_outcome(self.worker_id, item, begin, outcome);
                }
                (None, Some(failure)) => not_answered.push(FailedBegin { item, failure }),
                (None, None) => outcome.reconciled_without_dispatch += 1,
            }
        }
        not_answered
    }
}

/// Logs the failure `failure` of a begin of the worker `worker_id` that got no reply. A
/// refused begin is logged once for the pass ([`log_refused_begins`]) or with its
/// count ([`FailedBegins::count`]).
fn log_begin_with_no_reply(
    worker_id: i32,
    failure: &UnbegunClassificationFailure,
    means: &BeginFailure,
) {
    match means {
        BeginFailure::NoReply => {}
        BeginFailure::Refused(_) => return,
    }
    let UnbegunClassificationFailure {
        not_classified,
        cause,
    } = failure;
    tracing::warn!(
        worker_id,
        attempts = not_classified.len(),
        error = %cause,
        "the begin of {} claimed attempt(s) failed ({cause}); it may have committed, and the same \
         begin is sent again",
        not_classified.len()
    );
}

/// Logs the begins that the database refused in one pass of the worker `worker_id`,
/// one line for the pass: each SQLSTATE and its attempts. They are not counted for
/// their runs, so they come back until the cause is gone.
fn log_refused_begins(worker_id: i32, refused: &BTreeMap<String, usize>) {
    if refused.is_empty() {
        return;
    }
    let attempts: usize = refused.values().sum();
    let by_state = refused
        .iter()
        .map(|(state, attempts)| format!("{state}: {attempts}"))
        .collect::<Vec<_>>()
        .join(", ");
    tracing::warn!(
        worker_id,
        attempts,
        by_state = by_state.as_str(),
        "the database refused the begin of {attempts} claimed attempt(s) ({by_state}); each waits \
         again after the release delay, with no attempt used"
    );
}

/// Logs the partitions that attempts of one pass of the worker `worker_id` need and the
/// database does not have, one line for each partition with its first attempt.
fn log_missing_partitions(worker_id: i32, missing: &BTreeMap<String, MissingPartition>) {
    for (partition, found) in missing {
        tracing::warn!(
            worker_id,
            partition = partition.as_str(),
            attempts = found.attempts,
            task_run_id = %found.first_task_run_id,
            attempt = found.first_log.attempt.get(),
            workflow_run_id = found.first_log.step.run_field(),
            step_seq = found.first_log.step.seq_field(),
            "the partition perennial.{partition} is missing, and {} claimed attempt(s) need it, \
             the first of task run {}; each waits again after the release delay until the \
             partition is there",
            found.attempts,
            found.first_task_run_id
        );
    }
}

/// What a failed begin says of its attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BeginFailure {
    /// No reply came, or the begin did not reach the server. It may have
    /// committed; the same begin sent again tells.
    NoReply,
    /// A reply came and it began nothing that the worker can read: the server
    /// refused the begin, or the reply breaks the contract of the statement.
    /// The same begin of the same attempts would end the same way.
    Refused(Refusal),
}

/// Why the server refused a begin, and whether the refusal lasts. The text of the
/// first two is the SQLSTATE, or [`BEGIN_REPLY_BROKEN`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The cause may clear: another session held a lock that the begin needs,
    /// a deadlock, a state of the server.
    MayClear(String),
    /// No send of the same begin can succeed until someone changes the database or
    /// the worker. The begin of every other run can meet the same cause.
    ForGood(String),
    /// No send of the same begin can succeed: its code is one that a value of the row of
    /// one of its runs gives.
    ForItsRow(RefusedForItsRow),
}

/// What stands for the SQLSTATE of a begin whose reply breaks the contract of the
/// statement: the server refused nothing.
const BEGIN_REPLY_BROKEN: &str = "reply";

impl BeginFailure {
    /// The SQLSTATE of a refusal, or [`BEGIN_REPLY_BROKEN`]; `None` with no reply. Pure.
    pub(crate) fn refused_with(&self) -> Option<&str> {
        match self {
            Self::NoReply => None,
            Self::Refused(Refusal::MayClear(state) | Refusal::ForGood(state)) => Some(state),
            Self::Refused(Refusal::ForItsRow(refused)) => Some(refused.sqlstate()),
        }
    }

    /// What `error`, the failure of a begin, says. Pure.
    pub fn of(error: &BrokerError) -> Self {
        let BrokerError::Statement(StatementFailure::StatementRefused { cause, .. }) = error else {
            return match error.is_retryable() {
                true => Self::NoReply,
                false => Self::Refused(Refusal::ForGood(BEGIN_REPLY_BROKEN.to_owned())),
            };
        };
        let state = cause.server_error().code().code().to_owned();
        Self::Refused(match (error.is_retryable(), RefusedForItsRow::of(error)) {
            (true, _) => Refusal::MayClear(state),
            (false, Some(refused)) => Refusal::ForItsRow(refused),
            (false, None) => Refusal::ForGood(state),
        })
    }
}

/// The locks that the begin of one attempt shares with other attempts: the
/// workflow run of a step, and the limit key of a limited attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BeginLocks {
    workflow_run: Option<Uuid>,
    limit_key: Option<(i32, Uuid)>,
}

impl BeginLocks {
    /// The locks of the begin of `claimed`. Pure.
    fn of(claimed: &ClaimedAttempt) -> Self {
        Self {
            workflow_run: claimed.workflow_run_id,
            limit_key: claimed.run_limit_id.zip(claimed.limit_key_digest),
        }
    }

    /// Whether one lock is in both. Pure.
    fn share_one_with(self, other: Self) -> bool {
        let same_run = self.workflow_run.is_some() && self.workflow_run == other.workflow_run;
        let same_key = self.limit_key.is_some() && self.limit_key == other.limit_key;
        same_run || same_key
    }
}

/// Routes the outcome `begin` that a begin gave `item` into `outcome`: a begun
/// attempt with a decoded input to dispatch, one with an erased input or a stop
/// request before its launch to its immediate end, a dropped claim to its list, an
/// attempt that is not due or whose partition is missing to its release, every other
/// case to the reconciled count. It does no I/O.
fn route_begin_outcome(
    worker_id: i32,
    item: ReadyForBegin,
    begin: &BeginAttemptOutcome,
    outcome: &mut ClaimPassOutcome,
) {
    match begin {
        BeginAttemptOutcome::Begun {
            begun_at,
            effective_deadline,
        } => {
            let begin = BeginFacts {
                begun_at: *begun_at,
                effective_deadline: *effective_deadline,
                stop_requested_before_launch: None,
            };
            outcome.begun(
                build_prepared(worker_id, item.read, begin),
                item.decoded_input,
            );
        }
        BeginAttemptOutcome::AlreadyBegun {
            begun_at,
            effective_deadline,
            stop_requested,
        } => {
            let begin = BeginFacts {
                begun_at: *begun_at,
                effective_deadline: *effective_deadline,
                stop_requested_before_launch: *stop_requested,
            };
            outcome.begun(
                build_prepared(worker_id, item.read, begin),
                item.decoded_input,
            );
        }
        BeginAttemptOutcome::MissingLeaf { leaf_name } => {
            outcome.partition_missing(item.into_claim(), leaf_name);
        }
        BeginAttemptOutcome::SourceStateConflict => {
            outcome.dropped(&item, DroppedClaimCause::SourceStateConflict);
        }
        BeginAttemptOutcome::TaskAbsent => {
            item.read.hold.settled();
            outcome.dropped(&item, DroppedClaimCause::TaskAbsent);
        }
        // The begin wrote nothing, and the claim stays: the attempt waits for
        // its due time in the queue, not in this worker.
        BeginAttemptOutcome::NotDue { .. } => {
            let claims = [item.into_claim()];
            outcome.give_back(claims, ReleaseDue::AtOnce, ClaimReleaseReason::NotDue);
            outcome.reconciled_without_dispatch += 1;
        }
        BeginAttemptOutcome::LostClaim
        | BeginAttemptOutcome::AlreadyEnded { .. }
        | BeginAttemptOutcome::LeaseExpired
        | BeginAttemptOutcome::DeadlinePassed { .. }
        | BeginAttemptOutcome::RunPaused
        | BeginAttemptOutcome::RunQuarantined
        | BeginAttemptOutcome::RunEnding { .. } => {
            item.read.hold.settled();
            outcome.reconciled_without_dispatch += 1;
            outcome.settled_without_dispatch += 1;
        }
    }
}

/// Begins the attempts `attempts` that were claimed ahead of the free
/// seats, or whose earlier begin got no reply, now that seats take them, as a
/// claim pass of the worker `worker_id` does ([`Begins::begin`]). A case that
/// begins no attempt (the claim was lost, the lease or the deadline passed, the
/// run is paused, ...) wrote what it owes and is counted in
/// `reconciled_without_dispatch`. An attempt whose begin got no reply is in
/// `begin_unanswered`, and one whose begin was refused is in `unbegun`.
pub(crate) async fn begin_claimed_ahead(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    attempts: Vec<ClaimedAheadAttempt>,
    drain: NoticeDrain<'_>,
    stop: &CancellationToken,
) -> ClaimPassOutcome {
    let claimed_count = attempts.len();
    let ready = attempts
        .into_iter()
        .map(|attempt| ReadyForBegin {
            read: attempt.read,
            decoded_input: Some(attempt.input),
        })
        .collect();
    let mut outcome = ClaimPassOutcome {
        worker_live: true,
        claimed_count,
        ..Default::default()
    };
    let begins = Begins {
        pool,
        log,
        worker_id,
        drain,
        stop,
    };
    begins.begin(ready, &mut outcome).await;
    log_refused_begins(worker_id, &outcome.refused_begins);
    log_missing_partitions(worker_id, &outcome.missing_partitions);
    outcome
}

/// The input of a claimed attempt, as its host receives it.
enum ClaimedInput {
    /// The plain input value; for a hook task run, its end hook input text.
    Decoded(Vec<u8>),
    /// The codec erased the input, or a value of a hook's subject: the input
    /// can never be read.
    Erased,
    /// The codec cannot decode the input now; the cause, for the log.
    NotDecoded(String),
    /// A stored value is in no form that this build knows: it has no bytes, or
    /// its header names no form; the cause. A newer build can know the form only
    /// on a database of a newer schema version, where [`count_failed_begin`]
    /// counts nothing.
    NoStoredForm(String),
}

impl ClaimedInput {
    /// The input whose stored value `refused` does not give; `text` is the
    /// refusal in words. Pure.
    fn refused(refused: &ValueCodecError, text: String) -> Self {
        match refused {
            ValueCodecError::Erased(_) => Self::Erased,
            ValueCodecError::MalformedHeader { header: None } => {
                Self::NoStoredForm(format!("a stored value of its input has no bytes ({text})"))
            }
            ValueCodecError::MalformedHeader { header: Some(_) } => Self::NoStoredForm(format!(
                "a stored value of its input has the header of no known form ({text})"
            )),
            ValueCodecError::StoredSizeExceeded { .. }
            | ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }
            | ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecReturnedFailure { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. } => Self::NotDecoded(text),
        }
    }
}

/// The input of `read` from its stored input `stored`, by the one rule of
/// [`perennial_core_store::workflow_engine::stored_input`]. A hook task run (origins 5 and
/// 6) stores a reference to its subject: its input is the end hook input
/// text that the reference resolves to, each value decoded with `codec`
/// ([`perennial_core_store::workflow_engine::hooks::input_text`]). A scheduled task run
/// (origin 2) stores its schedule's input, decoded under the schedule's
/// synthetic root. Any other task run's input is its stored value decoded
/// under its tree's root. Reads only.
///
/// Errors: a failed statement; a row of the task run or of a hook's subject
/// that breaks its contract ([`BrokerError::ReadContract`]).
async fn claimed_input(
    pool: &CorePool,
    log: StatementLog,
    read: &ReadAttempt,
    stored: StoredClaimInput,
    codec: Option<&dyn ValueCodec>,
) -> Result<ClaimedInput, BrokerError> {
    let entry = &read.claimed;
    let Some(origin) = TaskRunOrigin::from_db_code(entry.origin) else {
        let subject = format!("task run {}", entry.task_run_id);
        return Err(ContractBreach::outside_its_set(subject, "origin", entry.origin).into());
    };
    let owner = StoredTaskInputOwner {
        task_run_id: entry.task_run_id,
        origin,
        tree_root: read.tree_root,
        schedule_name: stored.schedule_name.as_deref(),
    };
    match owner.input_form()? {
        StoredInputForm::HookSubject => {
            let input = StoredHookInput {
                hook_run: HookRun::Task(entry.task_run_id),
                stored: &stored.input,
            };
            let text = resolve_end_hook_input_text(pool, log, input, codec).await?;
            Ok(match text {
                Ok(text) => ClaimedInput::Decoded(text),
                Err(refused) => {
                    let text = refused.to_string();
                    match refused {
                        EndHookInputTextError::ValueErased { .. } => ClaimedInput::Erased,
                        EndHookInputTextError::ValueNotDecoded { cause, .. } => {
                            ClaimedInput::refused(&cause, text)
                        }
                    }
                }
            })
        }
        StoredInputForm::Value(ctx) => Ok(decoded_claimed_input(codec, stored.input, &ctx)),
    }
}

/// The claimed input of the stored value `stored` decoded under `ctx`. A plain
/// value keeps its allocation. Pure.
fn decoded_claimed_input(
    codec: Option<&dyn ValueCodec>,
    stored: Vec<u8>,
    ctx: &CodecContext,
) -> ClaimedInput {
    match decode_owned_stored_bytes(codec, stored, ctx) {
        Ok(plain) => ClaimedInput::Decoded(plain),
        Err(refused) => ClaimedInput::refused(&refused, refused.to_string()),
    }
}

/// How a claimed attempt is begun.
enum BeginForm {
    /// In the batch begin of the claim pass, with its decoded input.
    Batch {
        read: ReadAttempt,
        decoded_input: Option<Vec<u8>>,
    },
    /// As a fresh-process confirmation, on its ready fresh child.
    Confirmation(AttemptConfirmation),
}

/// The begin form of `read`: a confirmation when its replaced attempts need
/// a fresh-process confirmation and its decoded input is UTF-8 text; else the
/// batch begin (an erased input or one that is not text reaches no child,
/// so it needs no fresh child). Pure.
fn begin_form_of(read: ReadAttempt, decoded_input: Option<Vec<u8>>) -> BeginForm {
    match (
        read.replaced_attempt.needs_fresh_process_confirmation(),
        decoded_input,
    ) {
        (true, Some(bytes)) => match String::from_utf8(bytes) {
            Ok(input) => BeginForm::Confirmation(AttemptConfirmation { read, input }),
            Err(not_text) => BeginForm::Batch {
                read,
                decoded_input: Some(not_text.into_bytes()),
            },
        },
        (true, None) => BeginForm::Batch {
            read,
            decoded_input: None,
        },
        (false, decoded_input) => BeginForm::Batch {
            read,
            decoded_input,
        },
    }
}

/// The facts that the begin of an attempt committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BeginFacts {
    begun_at: DateTime<Utc>,
    effective_deadline: Option<DateTime<Utc>>,
    stop_requested_before_launch: Option<StopRequestFacts>,
}

/// The begun attempt of `read` that the worker `worker_id` began with
/// `begin`. Pure.
fn build_prepared(worker_id: i32, read: ReadAttempt, begin: BeginFacts) -> PreparedBegunAttempt {
    let ReadAttempt {
        claimed,
        hold,
        options_id,
        options_encoded,
        max_attempts,
        deadline_scope: _,
        trace_id,
        trace_carrier,
        rerun_root_task_run_id,
        lineage,
        tree_root,
        key,
        step_seq,
        replaced_attempt,
    } = read;
    let BeginFacts {
        begun_at,
        effective_deadline,
        stop_requested_before_launch,
    } = begin;
    PreparedBegunAttempt {
        hold,
        task_run_id: claimed.task_run_id,
        worker_id,
        claim_generation: claimed.claim_generation,
        attempt: claimed.attempt,
        max_attempts,
        replaced_attempt,
        origin: claimed.origin,
        retention_class_id: claimed.retention_class_id,
        route_id: claimed.route_id,
        queue_id: claimed.queue_id,
        execution_mode: claimed.execution_mode,
        task_name_id: claimed.task_name_id,
        task_name: claimed.task_name,
        priority: claimed.priority,
        claims: claimed.claims,
        suspect_count: claimed.suspect_count,
        sent_alone: claimed.sent_alone,
        due_at: claimed.due_at,
        claimed_at: claimed.claimed_at,
        begun_at,
        lease_until: claimed.lease_until,
        deadline: effective_deadline,
        workflow_run_id: claimed.workflow_run_id,
        step_seq,
        trace_id,
        trace_carrier,
        rerun_root_task_run_id,
        lineage,
        tree_root,
        key,
        options_id,
        options_encoded,
        stop_requested_before_launch,
    }
}

/// Begins the claimed attempt `read`, a fresh-process confirmation, of the worker
/// `worker_id` in its own begin transaction: the isolated slot calls it once
/// the fresh child of the confirmation is ready. Sent again after a begin that
/// committed, it answers with the begun attempt.
///
/// Errors: the begin failed ([`BrokerError`]); the entry is claimed, or begun
/// when the begin committed and its reply was lost.
///
/// # Panics
///
/// When the begin batch of the one item gives no outcome for it: the batch
/// answers each item.
pub(crate) async fn begin_attempt_confirmation(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    read: &ReadAttempt,
    drain: NoticeDrain<'_>,
) -> Result<AttemptConfirmationBegun, BrokerError> {
    let item = BeginAttemptItem::from_claimed(&read.claimed, read.deadline_scope);
    let id = read.claimed.task_run_id;
    let batch =
        begin_attempt_batch(pool, log, worker_id, std::slice::from_ref(&item), drain).await?;
    if let UnbegunClassification::Failed(mut failures) = batch.unbegun {
        if let Some(failure) = failures.drain(..).next() {
            return Err(failure.cause);
        }
    }
    let Some(outcome) = batch.outcomes.get(&id) else {
        panic!("the begin of the task confirmation of task run {id} gave no outcome for it");
    };
    let begun = |begin: BeginFacts| build_prepared(worker_id, read.clone(), begin);
    Ok(match outcome {
        BeginAttemptOutcome::Begun {
            begun_at,
            effective_deadline,
        }
        | BeginAttemptOutcome::AlreadyBegun {
            begun_at,
            effective_deadline,
            stop_requested: None,
        } => AttemptConfirmationBegun::Begun(begun(BeginFacts {
            begun_at: *begun_at,
            effective_deadline: *effective_deadline,
            stop_requested_before_launch: None,
        })),
        BeginAttemptOutcome::AlreadyBegun {
            begun_at,
            effective_deadline,
            stop_requested: stop @ Some(_),
        } => AttemptConfirmationBegun::StoppedBeforeLaunch(begun(BeginFacts {
            begun_at: *begun_at,
            effective_deadline: *effective_deadline,
            stop_requested_before_launch: *stop,
        })),
        BeginAttemptOutcome::NotDue { .. } => AttemptConfirmationBegun::NotDue,
        other @ (BeginAttemptOutcome::LostClaim
        | BeginAttemptOutcome::SourceStateConflict
        | BeginAttemptOutcome::TaskAbsent
        | BeginAttemptOutcome::AlreadyEnded { .. }
        | BeginAttemptOutcome::MissingLeaf { .. }
        | BeginAttemptOutcome::LeaseExpired
        | BeginAttemptOutcome::DeadlinePassed { .. }
        | BeginAttemptOutcome::RunPaused
        | BeginAttemptOutcome::RunQuarantined
        | BeginAttemptOutcome::RunEnding { .. }) => {
            AttemptConfirmationBegun::NotBegun(other.clone())
        }
    })
}

// ---------------------------------------------------------------------------
// Wake-up claim -> version check -> begin pass
// ---------------------------------------------------------------------------

/// Set of `workflow_version_id`s served by this worker process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredWorkflowVersions {
    by_id: HashMap<i32, ExecutionMode>,
}

impl RegisteredWorkflowVersions {
    pub fn from_ids(ids: impl IntoIterator<Item = (i32, ExecutionMode)>) -> Self {
        Self {
            by_id: ids.into_iter().collect(),
        }
    }

    pub fn contains(&self, workflow_version_id: i32) -> bool {
        self.by_id.contains_key(&workflow_version_id)
    }

    pub fn version_ids(&self) -> Vec<i32> {
        let mut ids: Vec<i32> = self.by_id.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

/// One claimed and begun workflow wake-up ready for child wake-up seat hand-off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedBegunWakeUp {
    pub workflow_run_id: Uuid,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub retention_class_id: i16,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub workflow_version_id: i32,
    pub pending_version_id: Option<i32>,
    pub workflow_name: String,
    pub workflow_version: i16,
    pub form: WorkflowForm,
    pub run_state: WorkflowRunState,
    pub priority: i16,
    pub claimed_at: DateTime<Utc>,
    pub began_at: DateTime<Utc>,
    pub wake_up_placement: i16,
    pub wake_up_crash_count: i16,
    pub wake_up_suspect_count: i16,
    pub deadline: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    pub had_older_running_defect: bool,
    pub run_trace_id: Uuid,
    pub run_span_id: i64,
    pub wake_up_span_id: i64,
}

/// The statement of the pass that the database refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusedStatement {
    /// The begin of the wake-up.
    Begin,
    /// The release of a wake-up whose version this worker does not serve. No begin was
    /// tried, so it says nothing of the run and is not counted.
    Release,
}

/// A claimed wake-up whose begin or release the database refused for a cause that stays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedWakeUp {
    pub claimed: ClaimedWakeUp,
    pub refused: RefusedStatement,
    /// The SQLSTATE of the refusal.
    pub sqlstate: String,
    /// The statement, the SQLSTATE and the text of the server, for the quarantine of the run.
    pub detail: QuarantineDetail,
}

impl RefusedWakeUp {
    /// The refusal of the statement `refused` for `claimed` that `error` tells. `None`: the
    /// cause can clear, or the statement can have committed. Pure.
    fn of(claimed: &ClaimedWakeUp, refused: RefusedStatement, error: &BrokerError) -> Option<Self> {
        let BrokerError::Statement(StatementFailure::StatementRefused { cause, .. }) = error else {
            return None;
        };
        match EngineFailure::of(error) {
            EngineFailure::DatabaseFailed
            | EngineFailure::RecordUnreadable(_)
            | EngineFailure::EndNotEncoded(_) => None,
            EngineFailure::StatementRefused(detail) => Some(Self {
                claimed: claimed.clone(),
                refused,
                sqlstate: cause.server_error().code().code().to_owned(),
                detail,
            }),
        }
    }
}

/// Complete outcome of one [`run_wake_up_claim_and_begin_pass`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WakeUpClaimPassOutcome {
    pub ready_to_dispatch: Vec<PreparedBegunWakeUp>,
    /// The claimed fresh-process confirmations (the record of the run's last
    /// begun wake-up has seat end 16), not begun: each begins only once its
    /// fresh isolated child is ready.
    pub confirmations: Vec<ClaimedWakeUp>,
    /// The claimed entries that the pass did not begin because the worker
    /// stops: the worker releases each.
    pub unbegun: Vec<ClaimedWakeUp>,
    /// The claimed entries whose begin waited for the lock of the run until the
    /// bound of the begin: the worker gives each back.
    pub behind_a_lock: Vec<ClaimedWakeUp>,
    /// The claimed entries whose begin the database refused for a cause that stays: nothing
    /// of the begin is written, and the worker settles each.
    pub refused: Vec<RefusedWakeUp>,
    /// A begin failed after others began: it and the entries after it stay
    /// claimed, and the worker reconciles them.
    pub left_claimed: bool,
    /// The workflow versions, each once, whose wake-ups the pass gave back
    /// because this worker does not serve them.
    pub released_unserved_version_ids: Vec<i32>,
    pub reconciled_without_dispatch: usize,
    /// The claims whose begin left nothing to run and nothing that is due again
    /// at once: the run ended, was stopped or was quarantined, or the claim was
    /// lost. Each is also counted in `reconciled_without_dispatch`.
    pub settled_without_dispatch: usize,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
    /// What the claim of the pass left in its routes.
    pub left: LeftInRoutes,
    pub claimed_count: usize,
}

/// Runs one wake-up claim -> version check -> probe of the replaced wake-up
/// -> synchronous `begin_wake_up` pass.
///
/// Zero prefetch: callers set `request.limit` to the exact number of currently
/// free wake-up seats of the routes' execution mode. Before the begins, one
/// probe per pair of leaves reads the record of each claimed run's last
/// begun wake-up ([`read_replaced_wake_ups`]): the stored fact of the
/// fresh-process rule. A claimed entry whose replaced wake-ups need a
/// fresh-process confirmation (seat end 16 behind the worker losses, or the
/// bound of the walk reached) is not begun here: it goes to
/// `confirmations`, and begins only once its fresh isolated child is
/// ready. So is an entry whose stored wake-up records break their contract: the
/// breach is logged. Once the stop is requested, the pass begins no entry any
/// more, and the entries claimed and not begun are in `unbegun`.
///
/// An entry whose run another session holds goes to `behind_a_lock`, and one whose
/// begin the database refused for a cause that stays goes to `refused`. The pass goes on
/// with the next one.
///
/// Errors: the claim, the probe, a release or a begin failed
/// ([`BrokerError`]) and the pass began nothing; the entries claimed and not yet
/// begun stay claimed by the worker. The worker reconciles them at the start of
/// its next claim pass, after a listener reconnect, or the reaper releases them.
/// After such a failure of a later entry the pass gives what it began, with
/// `left_claimed`.
pub async fn run_wake_up_claim_and_begin_pass(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimWakeUpsRequest,
    registered_versions: &RegisteredWorkflowVersions,
    crash_limit: Option<i16>,
    stop: &CancellationToken,
) -> Result<WakeUpClaimPassOutcome, BrokerError> {
    if stop.is_cancelled() {
        return Ok(WakeUpClaimPassOutcome {
            worker_live: true,
            ..Default::default()
        });
    }

    let claim = claim_wake_ups(pool, log, request).await?;
    if !claim.claimed.is_empty() {
        crash_site(CrashPoint::AfterWakeUpClaimCommit);
    }
    let mut outcome = WakeUpClaimPassOutcome {
        worker_live: claim.worker_live,
        cluster_permits_exhausted: claim.cluster_permits_exhausted,
        exhausted_queue_ids: claim.exhausted_queue_ids,
        left: claim.left,
        claimed_count: claim.claimed.len(),
        ..Default::default()
    };
    if claim.claimed.is_empty() {
        return Ok(outcome);
    }
    if stop.is_cancelled() {
        outcome.unbegun = claim.claimed;
        return Ok(outcome);
    }
    let keys: Vec<ReplacedWakeUpKey> = claim
        .claimed
        .iter()
        .map(|entry| ReplacedWakeUpKey {
            workflow_run_id: entry.workflow_run_id,
            retention_class_id: entry.retention_class_id,
        })
        .collect();
    let replaced = read_replaced_wake_ups(pool, log, &keys).await?;
    let begins = WakeUpBegins {
        pool,
        log,
        worker_id: request.worker_id,
        registered_versions,
        crash_limit,
        replaced: &replaced,
    };
    let mut unserved_seen: HashSet<i32> = HashSet::new();
    let mut entries = claim.claimed.into_iter();
    while let Some(entry) = entries.next() {
        if stop.is_cancelled() {
            outcome.unbegun.push(entry);
            outcome.unbegun.extend(entries);
            break;
        }
        let begun = begins
            .begin_claimed(entry, &mut unserved_seen, &mut outcome)
            .await;
        match begun {
            Ok(()) => {}
            Err(error) if outcome.holds_nothing_for_the_worker() => return Err(error),
            Err(error) => {
                tracing::warn!(
                    %error,
                    "a claimed wake-up did not begin ({error}); the worker runs the wake-ups \
                     that began before it, and reconciles the others"
                );
                outcome.left_claimed = true;
                break;
            }
        }
    }
    Ok(outcome)
}

impl WakeUpClaimPassOutcome {
    /// Puts `claimed`, whose statement `refused` failed with `error`, into the refused
    /// entries when the database refused it for a cause that stays: that says nothing of the
    /// next entry.
    ///
    /// Errors: every other failure, as it came.
    fn note_refused(
        &mut self,
        claimed: &ClaimedWakeUp,
        refused: RefusedStatement,
        error: BrokerError,
    ) -> Result<(), BrokerError> {
        let refusal = RefusedWakeUp::of(claimed, refused, &error).ok_or(error)?;
        self.refused.push(refusal);
        Ok(())
    }

    /// Whether an error can take the place of this outcome: the worker has
    /// nothing to run and nothing to give back. Pure.
    fn holds_nothing_for_the_worker(&self) -> bool {
        self.ready_to_dispatch.is_empty()
            && self.confirmations.is_empty()
            && self.behind_a_lock.is_empty()
            && self.refused.is_empty()
    }
}

/// What the begins of one wake-up claim pass share.
struct WakeUpBegins<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    worker_id: i32,
    registered_versions: &'a RegisteredWorkflowVersions,
    crash_limit: Option<i16>,
    /// The probe of the replaced wake-ups of the claimed entries.
    replaced: &'a ReplacedWakeUpRead,
}

impl WakeUpBegins<'_> {
    /// Begins the claimed `entry` into `outcome`: a fresh-process
    /// confirmation of a served version is kept not begun; an entry of a
    /// version that this worker does not serve is released unhosted; a
    /// begun one is ready to dispatch; one whose run another session holds goes
    /// to the entries behind a lock; every other answer of the begin is counted
    /// as reconciled without dispatch.
    ///
    /// Errors: a release or the begin failed ([`BrokerError`]), and the database did not
    /// refuse it for a cause that stays ([`WakeUpClaimPassOutcome::note_refused`]).
    async fn begin_claimed(
        &self,
        entry: ClaimedWakeUp,
        unserved_seen: &mut HashSet<i32>,
        outcome: &mut WakeUpClaimPassOutcome,
    ) -> Result<(), BrokerError> {
        let versions = self.registered_versions;
        let run = entry.workflow_run_id;
        let confirmation = self.replaced.needs_fresh_process_confirmation(run);
        if confirmation && (versions.is_empty() || versions.contains(entry.workflow_version_id)) {
            self.log_broken_records(&entry);
            outcome.confirmations.push(entry);
            return Ok(());
        }
        if !versions.is_empty() && !versions.contains(entry.workflow_version_id) {
            let released = release_wake_up_unhosted(
                self.pool,
                self.log,
                entry.workflow_run_id,
                entry.retention_class_id,
                self.worker_id,
                entry.claim_generation,
                None,
                None,
            )
            .await;
            if let Err(error) = released {
                return outcome.note_refused(&entry, RefusedStatement::Release, error);
            }
            if unserved_seen.insert(entry.workflow_version_id) {
                outcome
                    .released_unserved_version_ids
                    .push(entry.workflow_version_id);
            }
            outcome.reconciled_without_dispatch += 1;
            return Ok(());
        }
        let served_ids = match versions.is_empty() {
            true => None,
            false => Some(versions.version_ids()),
        };
        let begin_res = begin_wake_up(
            self.pool,
            self.log,
            &BeginWakeUpRequest {
                workflow_run_id: entry.workflow_run_id,
                retention_class_id: entry.retention_class_id,
                worker_id: self.worker_id,
                claim_generation: entry.claim_generation,
                served_version_ids: served_ids,
                crash_limit: self.crash_limit,
            },
        )
        .await;
        let begin_res = match begin_res {
            Ok(answer) => answer,
            Err(error) if error.waited_in_the_server() => {
                outcome.behind_a_lock.push(entry);
                return Ok(());
            }
            Err(error) => return outcome.note_refused(&entry, RefusedStatement::Begin, error),
        };
        crash_site(CrashPoint::AfterWakeUpBeginCommit);
        self.note_begin(entry, begin_res, unserved_seen, outcome);
        Ok(())
    }

    /// Logs the breach of the stored wake-up records of `entry`, when the probe
    /// found one: the wake-up runs in a fresh process because they do not say
    /// whether it needs one.
    fn log_broken_records(&self, entry: &ClaimedWakeUp) {
        let Some(breach) = self.replaced.broken.get(&entry.workflow_run_id) else {
            return;
        };
        tracing::error!(
            workflow_run_id = %entry.workflow_run_id,
            wake_up_generation = entry.claim_generation,
            cause = %breach,
            "a claimed run has a broken wake-up record ({breach}); its next wake-up runs alone in \
             a fresh process",
        );
    }

    /// Notes the answer `begin_res` of the begin of `entry` in `outcome`.
    fn note_begin(
        &self,
        entry: ClaimedWakeUp,
        begin_res: BeginWakeUpOutcome,
        unserved_seen: &mut HashSet<i32>,
        outcome: &mut WakeUpClaimPassOutcome,
    ) {
        match begin_res {
            BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => {
                outcome
                    .ready_to_dispatch
                    .push(prepared_wake_up_of(entry, &begun));
            }
            BeginWakeUpOutcome::ReleasedToVersionRoute { target_version_id } => {
                let versions = self.registered_versions;
                let served = versions.is_empty() || versions.contains(target_version_id);
                if !served && unserved_seen.insert(target_version_id) {
                    outcome
                        .released_unserved_version_ids
                        .push(target_version_id);
                }
                outcome.reconciled_without_dispatch += 1;
            }
            BeginWakeUpOutcome::EndedOwedE2 { .. }
            | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
            | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
            | BeginWakeUpOutcome::LostClaim
            | BeginWakeUpOutcome::RunAbsent => {
                outcome.reconciled_without_dispatch += 1;
                outcome.settled_without_dispatch += 1;
            }
            // The begin gave the entry back, due at once.
            BeginWakeUpOutcome::Defect => outcome.reconciled_without_dispatch += 1,
        }
    }
}

/// The begun wake-up of the claimed entry `claimed`, whose begin answered
/// `begun`. Its code is the code of the claimed version: the begin answers
/// begun only when that is the version to run. Pure.
pub fn prepared_wake_up_of(
    claimed: ClaimedWakeUp,
    begun: &perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp,
) -> PreparedBegunWakeUp {
    PreparedBegunWakeUp {
        workflow_run_id: claimed.workflow_run_id,
        worker_id: begun.worker_id,
        claim_generation: claimed.claim_generation,
        retention_class_id: claimed.retention_class_id,
        route_id: claimed.route_id,
        run_trace_id: begun.run_trace_id,
        run_span_id: begun.run_span_id,
        wake_up_span_id: begun.wake_up_span_id,
        queue_id: claimed.queue_id,
        execution_mode: claimed.execution_mode,
        workflow_version_id: begun.workflow_version_id,
        pending_version_id: begun.pending_version_id,
        workflow_name: claimed.workflow_name,
        workflow_version: claimed.workflow_version,
        form: begun.form,
        run_state: begun.run_state,
        priority: claimed.priority,
        claimed_at: claimed.claimed_at,
        began_at: begun.began_at,
        wake_up_placement: begun.wake_up_placement,
        wake_up_crash_count: begun.wake_up_crash_count,
        wake_up_suspect_count: begun.wake_up_suspect_count,
        deadline: begun.deadline,
        end_window_ends_at: begun.end_window_ends_at,
        had_older_running_defect: begun.had_older_running_defect,
    }
}
