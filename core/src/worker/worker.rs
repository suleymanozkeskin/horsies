//! 0.9.0 worker coordinator wiring claim -> parent batch begin -> child
//! probation & draining FSM -> live output / published values -> unified
//! 64-item end batch -> dead-worker recovery & task maintenance passes.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant as StdInstant};

use chrono::Utc;
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{
    ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsRequest, SkippedWorkflowRunIds,
    WakeUpClaimRouteInput,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::broker::registries::ExecutionMode;
use crate::broker::terminalization::{
    EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use crate::catalog::{BuiltInCode, SeatEndCode};
use crate::core::defaults::RELAY_BATCH;
use crate::core::lifecycle::{decide_solo_probation, AttemptFence, ExitFacts};
use crate::core::task::options::RetryConfig;
use crate::core::value_codec::ValueCodec;
use crate::db::CorePool;
use crate::events::SpanEndState;
use crate::worker::cancel_router::LiveWakeUps;
use crate::worker::claim_pass::{
    run_claim_and_begin_pass, run_unified_claim_pass, run_wake_up_claim_and_begin_pass,
    PreparedBegunAttempt, PreparedBegunWakeUp, RegisteredTaskBodies, RegisteredWorkflowVersions,
};
use crate::worker::claim_skips::LearnedSkips;
use crate::worker::draining_child::{
    DrainingAction, DrainingChildConfig, DrainingChildFsm, OccupantNotFound,
};
use crate::worker::end_write_span::{write_held_end, HeldEndWrite};
use crate::worker::executor::slots::outcome::compute_retry_delay;
use crate::worker::executor::slots::{ClaimedTask, STOPPED_AT_STOP_REQUEST_CODE};
use crate::worker::finalize_batch::{
    CloseReport, CoreEndBatchWriter, EndBatchWriteError, FinalizeBatcher,
    FINALIZE_BATCH_CLOSE_TIMEOUT,
};
use crate::worker::held_ends::{ClaimGate, HeldEnds};
use crate::worker::liveness::EndPathStop;
use crate::worker::probation::{
    classify_child_exit, classify_wake_up_child_exit, record_child_process_incident,
    ChildExitTrigger, ChildOccupantFacts, ChildProcessIncidentDraft, ProbationError,
    ProbationTracker, ProbationVerdict, RecordedIncident, WakeUpOccupantFacts,
    WakeUpProbationRouting, WakeUpProbationTracker,
};
use crate::worker::recovery::{
    run_reaper_pass, OwnerDeathTracker, ReaperPassError, ReaperPassOptions, ReaperPassReport,
    ReaperRelayInputs, TaskEndDeadWorkerReleaser,
};
use crate::worker::relay::{
    log_relay_failures, relay_same_db_commands, AppOutboxListenStopped, AppOutboxRelays,
    RelayError, RelayLoopInputs, RelayPassReport, RelaySource, RELAY_LISTEN_SAFETY_PASS_EVERY,
};
use crate::worker::retry::{evaluate_retry_config, RetryConfigDecision};
use crate::workflow_engine::wake_up::{
    keep_wake_up_for_fresh_confirmation, reconcile_worker_claimed_wake_ups,
    record_wake_up_crash_or_quarantine, release_wake_up_unhosted, FreshConfirmationOutcome,
    FreshConfirmationRequest, ReconciledWorkerWakeUps, WakeUpCrashRecordRequest, WakeUpExitFacts,
    WakeUpFailureKind, WakeUpPolicy, WakeUpReleaseOutcome,
};

/// Configuration for constructing a [`WorkerCoordinator`].
#[derive(Debug, Clone)]
pub struct WorkerCoordinatorConfig {
    pub worker_id: i32,
    pub routes: Vec<ClaimRouteInput>,
    /// Mapping from `queue_id` to its `ISOLATED` claim `route_id` for solo-at-once probation.
    pub isolated_routes: HashMap<i16, i32>,
    pub registered_bodies: RegisteredTaskBodies,
    /// Wake-up claim routes served by this worker (empty for task-only workers).
    pub wake_up_routes: Vec<WakeUpClaimRouteInput>,
    /// Mapping from `workflow_version_id` to its `ISOLATED` wake-up `route_id`.
    pub wake_up_isolated_routes: HashMap<i32, i32>,
    /// Workflow versions served by this worker.
    pub registered_workflow_versions: RegisteredWorkflowVersions,
    /// Validated wake-up timing & crash-limit policy (`None` for task-only workers).
    pub wake_up_policy: Option<WakeUpPolicy>,
    pub claim_limit: usize,
    pub claim_lease: Duration,
    pub end_batch_flushers: NonZeroUsize,
    pub end_batch_queue_capacity: usize,
    pub end_batch_options: EndBatchOptions,
    /// The held end store of the worker: every end write of the coordinator
    /// is held in it and sent by the one resend rule of the end path; its
    /// confirmations of liveness after a loss are the end batcher's.
    pub held_ends: HeldEnds,
    pub owner_death_span: Duration,
    pub reaper_options: ReaperPassOptions,
}

/// Dispatchable wake-up returned by [`WorkerCoordinator::run_wake_up_claim_turn`]
/// or [`WorkerCoordinator::run_unified_claim_turn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchableWakeUp {
    pub wake_up: PreparedBegunWakeUp,
    /// True when the wake-up must execute alone in a fresh isolated child
    /// (`occupants_done == 0`), e.g. code-16 fresh confirmation.
    pub requires_fresh_isolated_process: bool,
}

/// Outcome of one [`WorkerCoordinator::run_wake_up_claim_turn`] execution.
#[derive(Debug, Clone, Default)]
pub struct WorkerWakeUpClaimTurn {
    pub ready_to_dispatch: Vec<DispatchableWakeUp>,
    pub released_unserved_version_ids: Vec<i32>,
    pub reconciled_without_dispatch: usize,
    pub worker_live: bool,
    pub cut_at_stop: bool,
}

/// Outcome of one [`WorkerCoordinator::run_unified_claim_turn`] execution
/// (wake-ups prioritized strictly ahead of task attempts).
#[derive(Debug, Clone, Default)]
pub struct UnifiedWorkerClaimTurn {
    pub wake_ups: WorkerWakeUpClaimTurn,
    pub attempts: WorkerClaimTurn,
}

/// Per-occupant outcome of settling a dead or killed wake-up child process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeUpExitOutcome {
    Released(WakeUpReleaseOutcome),
    KeptForFreshConfirmation(FreshConfirmationOutcome),
}

/// Outcome of settling a dead or killed child process holding wake-up occupants.
#[derive(Debug, Clone)]
pub struct WakeUpChildExitSettlement {
    pub outcomes: Vec<(Uuid, WakeUpExitOutcome)>,
    pub incident: Option<RecordedIncident>,
}

/// Dispatchable attempt returned by [`WorkerCoordinator::run_claim_turn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchableAttempt {
    pub attempt: PreparedBegunAttempt,
    /// True when the attempt must run alone in a fresh isolated child
    /// (`occupants_done == 0`), e.g. code-16 fresh confirmation or final try.
    pub requires_fresh_isolated_process: bool,
}

/// Outcome of one [`WorkerCoordinator::run_claim_turn`] execution.
#[derive(Debug, Clone, Default)]
pub struct WorkerClaimTurn {
    pub ready_to_dispatch: Vec<DispatchableAttempt>,
    pub erased_input_settled: Vec<(Uuid, HeldEndWrite)>,
    pub stopped_before_launch_settled: Vec<(Uuid, HeldEndWrite)>,
    pub missing_body_task_name_ids: Vec<i32>,
    pub codec_refused_task_run_ids: Vec<Uuid>,
    pub missing_leaf_task_run_ids: Vec<(Uuid, String)>,
    pub worker_live: bool,
    pub cut_at_stop: bool,
}

/// One occupant of an exited child: the facts of the exit about it, its
/// begun attempt, and its claimed task (its retry facts and stored retry
/// policy).
#[derive(Debug, Clone)]
pub struct ExitedOccupant {
    pub facts: ChildOccupantFacts,
    pub attempt: PreparedBegunAttempt,
    pub task: ClaimedTask,
}

/// The exit of one child, as [`WorkerCoordinator::settle_child_exit`]
/// takes it: the execution mode of the child, the occupants it finished
/// before, the trigger of the exit, and every occupant that it ended.
#[derive(Debug, Clone, Copy)]
pub struct ChildExitInput<'a> {
    pub execution_mode: ExecutionMode,
    pub occupants_done: u64,
    pub trigger: ChildExitTrigger,
    pub occupants: &'a [ExitedOccupant],
    /// What the worker saw of the loss of the child: the error message of
    /// each occupant's end.
    pub loss: &'a str,
}

/// Whether the settlement of a child exit recorded its incident.
#[derive(Debug)]
pub enum IncidentRecord {
    /// The exit owes no incident: fewer than 2 shared suspects.
    NotOwed,
    Recorded(RecordedIncident),
    /// The record failed; the ends were written all the same.
    NotWritten(ProbationError),
}

/// Outcome of settling a dead or killed child process via
/// [`WorkerCoordinator::settle_child_exit`]: each occupant's end write, and
/// the incident record.
#[derive(Debug)]
pub struct ChildExitSettlement {
    pub outcomes: Vec<(Uuid, HeldEndWrite)>,
    pub incident: IncidentRecord,
}

/// The occupant `task_run_id` of `occupants`.
///
/// # Panics
///
/// When no occupant has that id: the classification gives one verdict per
/// occupant it was given, so a verdict for another task run is a defect.
fn exited_occupant(occupants: &[ExitedOccupant], task_run_id: Uuid) -> &ExitedOccupant {
    match occupants
        .iter()
        .find(|occupant| occupant.facts.task_run_id == task_run_id)
    {
        Some(occupant) => occupant,
        None => panic!("the verdict of an exited child names task run {task_run_id}, which no occupant of the exit is"),
    }
}

/// Errors returned by [`WorkerCoordinator`] operations.
#[derive(Debug, thiserror::Error)]
pub enum WorkerCoordinatorError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Probation(#[from] ProbationError),
    #[error(transparent)]
    Reaper(#[from] ReaperPassError),
    #[error("invalid attempt fence for task_run_id {task_run_id}: {detail}")]
    InvalidFence { task_run_id: Uuid, detail: String },
    /// A send of the end failed with an error that no resend can clear;
    /// the row waits for recovery.
    #[error(
        "the end write of task_run_id {task_run_id} was refused after {sends} sends \
         ({left:?}): {error}"
    )]
    EndWriteFailed {
        task_run_id: Uuid,
        error: EndBatchWriteError,
        sends: u32,
        left: SpanEndState,
    },
    /// The end was held for `T_self` and no send applied: the worker stops
    /// by the liveness rule, and the reaper recovers the row.
    #[error(
        "the end of task_run_id {task_run_id} was not written after {sends} sends ({left:?}); \
         the worker stops: {stop}"
    )]
    EndHeldPastSelfStop {
        task_run_id: Uuid,
        stop: EndPathStop,
        sends: u32,
        left: SpanEndState,
    },
    /// The end batcher closed at the worker stop before a send applied.
    #[error(
        "the end batcher closed before the end of task_run_id {task_run_id} was written \
         ({sends} sends, {left:?})"
    )]
    EndBatcherClosed {
        task_run_id: Uuid,
        sends: u32,
        left: SpanEndState,
    },
    /// The end did not fit the held end store: nothing was sent, and the
    /// worker stops by the liveness rule.
    #[error("the end of task_run_id {task_run_id} was not held; the worker stops: {stop}")]
    HeldEndsAtBound {
        task_run_id: Uuid,
        stop: EndPathStop,
    },
}

/// Cohesive 0.9.0 worker parent coordinator wiring claim -> parent batch begin
/// -> probation & draining child FSM -> unified 64-item end batch -> recovery.
pub struct WorkerCoordinator {
    worker_id: i32,
    main_pool: Arc<CorePool>,
    session_pool: Arc<CorePool>,
    log: StatementLog,
    codec: Option<Arc<dyn ValueCodec>>,
    notice_pump: Option<Arc<OpenPools>>,
    /// The relays of the app's separate app databases (each its pool, its
    /// outbox and its wake); their pools close at shutdown.
    app_outboxes: AppOutboxRelays,
    routes: Vec<ClaimRouteInput>,
    isolated_routes: HashMap<i16, i32>,
    registered_bodies: RegisteredTaskBodies,
    wake_up_routes: Vec<WakeUpClaimRouteInput>,
    wake_up_isolated_routes: HashMap<i32, i32>,
    registered_workflow_versions: RegisteredWorkflowVersions,
    wake_up_policy: Option<WakeUpPolicy>,
    claim_limit: usize,
    claim_lease: Duration,
    held_ends: HeldEnds,
    batcher: FinalizeBatcher<CoreEndBatchWriter>,
    releaser: TaskEndDeadWorkerReleaser,
    learned_skips: Mutex<LearnedSkips>,
    probation: Mutex<ProbationTracker>,
    wake_up_probation: Mutex<WakeUpProbationTracker>,
    live_wake_ups: LiveWakeUps,
    draining_children: Mutex<HashMap<i32, DrainingChildFsm>>,
    death_tracker: Mutex<OwnerDeathTracker>,
    reaper_options: ReaperPassOptions,
}

impl WorkerCoordinator {
    /// Creates a new [`WorkerCoordinator`] backed by a unified 64-item
    /// [`FinalizeBatcher`] and [`TaskEndDeadWorkerReleaser`]. The coordinator
    /// owns `app_outboxes`, started with their wakes
    /// ([`AppOutboxRelays::start`]): [`WorkerCoordinator::run_app_outbox_relays`]
    /// relays their outboxes, and [`WorkerCoordinator::shutdown`] closes their
    /// pools.
    pub fn new(
        main_pool: Arc<CorePool>,
        session_pool: Arc<CorePool>,
        log: StatementLog,
        codec: Option<Arc<dyn ValueCodec>>,
        notice_pump: Option<Arc<OpenPools>>,
        app_outboxes: AppOutboxRelays,
        config: WorkerCoordinatorConfig,
    ) -> Self {
        let regains = config.held_ends.regains().clone();
        let writer = CoreEndBatchWriter::new(
            Arc::clone(&main_pool),
            log,
            codec.clone(),
            config.end_batch_options,
            notice_pump.clone(),
        );
        let batcher = FinalizeBatcher::new(
            writer,
            config.end_batch_flushers,
            config.end_batch_queue_capacity,
            regains,
        );
        let releaser = TaskEndDeadWorkerReleaser::new(notice_pump.clone());

        Self {
            worker_id: config.worker_id,
            main_pool,
            session_pool,
            log,
            codec,
            notice_pump,
            app_outboxes,
            routes: config.routes,
            isolated_routes: config.isolated_routes,
            registered_bodies: config.registered_bodies,
            wake_up_routes: config.wake_up_routes,
            wake_up_isolated_routes: config.wake_up_isolated_routes,
            registered_workflow_versions: config.registered_workflow_versions,
            wake_up_policy: config.wake_up_policy,
            claim_limit: config.claim_limit.max(1),
            claim_lease: config.claim_lease,
            held_ends: config.held_ends,
            batcher,
            releaser,
            learned_skips: Mutex::new(LearnedSkips::new()),
            probation: Mutex::new(ProbationTracker::new()),
            wake_up_probation: Mutex::new(WakeUpProbationTracker::new()),
            live_wake_ups: LiveWakeUps::new(),
            draining_children: Mutex::new(HashMap::new()),
            death_tracker: Mutex::new(OwnerDeathTracker::new(config.owner_death_span)),
            reaper_options: config.reaper_options,
        }
    }

    pub const fn worker_id(&self) -> i32 {
        self.worker_id
    }

    pub fn batcher(&self) -> &FinalizeBatcher<CoreEndBatchWriter> {
        &self.batcher
    }

    /// Live held workflow wake-ups registry (for lease updates, linger/cancel
    /// routing, and post-reconnect reconciliation).
    pub fn live_wake_ups(&self) -> &LiveWakeUps {
        &self.live_wake_ups
    }

    /// Whether a claim turn may claim now: closed while the liveness gate
    /// is closed or the held ends reach the worker's bounds
    /// ([`HeldEnds::claim_gate`]). The claim loop reads it before each
    /// turn. Never waits.
    pub fn claim_gate(&self) -> ClaimGate {
        self.held_ends.claim_gate()
    }

    /// The held end store of the worker.
    pub fn held_ends(&self) -> &HeldEnds {
        &self.held_ends
    }

    /// Registers a child process FSM keyed by OS `pid`.
    pub fn register_child(&self, pid: i32, config: DrainingChildConfig, booted_at: StdInstant) {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        children.insert(pid, DrainingChildFsm::new(config, booted_at));
    }

    /// Places an active occupant onto a tracked child process FSM.
    pub fn place_child_occupant(
        &self,
        pid: i32,
        occupant: ChildOccupantFacts,
    ) -> Result<(), crate::worker::draining_child::DispatchRefused> {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(fsm) = children.get_mut(&pid) else {
            return Err(crate::worker::draining_child::DispatchRefused::NoFreeSeats);
        };
        fsm.place_occupant(occupant)
    }

    /// Marks an occupant on child `pid` as stuck, driving `Serving -> Draining`
    /// and returning any immediate [`DrainingAction`]s (replacement spawn / kill).
    pub fn mark_child_occupant_stuck(
        &self,
        pid: i32,
        task_run_id: Uuid,
        now: StdInstant,
    ) -> Result<Vec<DrainingAction>, OccupantNotFound> {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(fsm) = children.get_mut(&pid) else {
            return Err(OccupantNotFound { task_run_id });
        };
        fsm.mark_occupant_stuck(task_run_id, now)
    }

    /// Advances all tracked draining child FSMs at `now`, returning `(pid, actions)`
    /// for every child that emitted timer-driven actions (`max_drain_time` kill,
    /// `KilledExitNotSeen` transition, or lease-bound release).
    pub fn tick_draining_children(&self, now: StdInstant) -> Vec<(i32, Vec<DrainingAction>)> {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut out = Vec::new();
        for (&pid, fsm) in children.iter_mut() {
            let actions = fsm.tick(now);
            if !actions.is_empty() {
                out.push((pid, actions));
            }
        }
        out
    }

    /// Executes one claim -> missing-body check -> pre-begin input decode ->
    /// parent batch begin pass, immediately finalizing erased-input and
    /// stopped-before-launch attempts through the unified 64-item end batcher.
    /// The pass claims at most `room` attempts, and never more than the
    /// claim limit of the coordinator: the claim loop gives the seats that
    /// take a task at once.
    pub async fn run_claim_turn(
        &self,
        stop: &CancellationToken,
        room: NonZeroUsize,
    ) -> Result<WorkerClaimTurn, WorkerCoordinatorError> {
        let now_tokio = TokioInstant::now();
        let skipped = {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            skips.current(now_tokio)
        };

        let request = ClaimAttemptsRequest {
            worker_id: self.worker_id,
            routes: self.routes.clone(),
            limit: self.claim_limit.min(room.get()),
            lease: self.claim_lease,
            skipped_task_name_ids: skipped,
        };

        let pass = run_claim_and_begin_pass(
            &self.main_pool,
            self.log,
            &request,
            &self.registered_bodies,
            self.codec.as_deref(),
            self.notice_pump.as_ref(),
            stop,
        )
        .await?;

        if !pass.missing_body_task_name_ids.is_empty() {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let _ =
                skips.learn_missing_bodies(&pass.missing_body_task_name_ids, TokioInstant::now());
        }

        // Immediately finalize erased-input attempts (ended_how = 23, non-retryable).
        let mut erased_input_settled = Vec::with_capacity(pass.erased_input_begun.len());
        for attempt in pass.erased_input_begun {
            let item = stored_input_unreadable_item(&attempt, StoredInputUnreadable::Erased)?;
            let out = write_held_end(&self.batcher, &self.held_ends, item).await;
            erased_input_settled.push((attempt.task_run_id, out));
        }

        // Immediately finalize attempts already in state = 5 before child launch.
        let mut stopped_before_launch_settled =
            Vec::with_capacity(pass.stopped_before_launch.len());
        for attempt in pass.stopped_before_launch {
            let fence = attempt_fence_of(&attempt)?;
            let item = EndTaskRunItem::worker_failed(
                fence,
                attempt.retention_class_id,
                SeatEndCode::StoppedAtStopRequest,
                None,
                STOPPED_AT_STOP_REQUEST_CODE,
                None,
                None,
                None,
            );
            let out = write_held_end(&self.batcher, &self.held_ends, item).await;
            stopped_before_launch_settled.push((attempt.task_run_id, out));
        }

        // Tag each dispatchable attempt with whether probation requires a fresh isolated child.
        let ready_to_dispatch = {
            let probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pass.ready_to_dispatch
                .into_iter()
                .map(|attempt| {
                    let requires_fresh = probation.requires_fresh_process(
                        attempt.task_run_id,
                        attempt.attempt,
                        attempt.max_attempts,
                    );
                    DispatchableAttempt {
                        attempt,
                        requires_fresh_isolated_process: requires_fresh,
                    }
                })
                .collect()
        };

        Ok(WorkerClaimTurn {
            ready_to_dispatch,
            erased_input_settled,
            stopped_before_launch_settled,
            missing_body_task_name_ids: pass.missing_body_task_name_ids,
            codec_refused_task_run_ids: pass.codec_refused_task_run_ids,
            missing_leaf_task_run_ids: pass.missing_leaf_task_run_ids,
            worker_live: pass.worker_live,
            cut_at_stop: pass.cut_at_stop,
        })
    }

    /// Settles a completed attempt through the unified 64-item end batcher and
    /// clears any probation entry for the task run.
    pub async fn settle_completed(
        &self,
        attempt: &PreparedBegunAttempt,
        plain_result: Option<Vec<u8>>,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let fence = attempt_fence_of(attempt)?;
        let item =
            EndTaskRunItem::worker_completed(fence, attempt.retention_class_id, plain_result)
                .with_codec_root(attempt.rerun_root_task_run_id);

        let outcome = self.submit_checked(attempt.task_run_id, item).await?;
        if outcome.is_applied_or_already() {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            probation.clear_terminal(attempt.task_run_id);
        }
        Ok(outcome)
    }

    /// Evaluates retry admission (`RetryConfig`) and solo-at-once probation, then
    /// settles a failed attempt through the unified 64-item end batcher.
    #[allow(clippy::too_many_arguments)]
    pub async fn settle_failed(
        &self,
        attempt: &PreparedBegunAttempt,
        seat_end: SeatEndCode,
        exit_facts: Option<ExitFacts>,
        error_code: impl Into<String>,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        retry_config: &RetryConfig,
        retry_after: Option<Duration>,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let fence = attempt_fence_of(attempt)?;
        let error_code = error_code.into();
        let current_suspect = u8::try_from(attempt.suspect_count.max(0)).unwrap_or(0);
        let probation_decision = decide_solo_probation(current_suspect, seat_end);

        let retry = match evaluate_retry_config(
            retry_config,
            attempt.attempt,
            attempt.max_attempts,
            seat_end,
            &error_code,
            retry_after,
            Utc::now(),
            attempt.deadline,
        ) {
            RetryConfigDecision::Retry { delay, .. } => {
                let retry_route_id = if probation_decision.uses_isolated_route() {
                    self.isolated_routes.get(&attempt.queue_id).copied()
                } else {
                    None
                };
                Some(EndTaskRunRetry {
                    delay,
                    retry_route_id,
                    next_suspect_count: Some(i16::from(probation_decision.next_suspect_count())),
                })
            }
            RetryConfigDecision::Terminal(_) => None,
        };

        let item = EndTaskRunItem::worker_failed(
            fence,
            attempt.retention_class_id,
            seat_end,
            exit_facts,
            error_code,
            error_message,
            error_data,
            retry,
        )
        .with_codec_root(attempt.rerun_root_task_run_id);

        let outcome = self.submit_checked(attempt.task_run_id, item).await?;
        if !outcome.is_retry() && outcome.is_applied_or_already() {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            probation.clear_terminal(attempt.task_run_id);
        } else if seat_end == SeatEndCode::BodyEnded {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let _ = probation.record_clean_solo_outcome(attempt.task_run_id);
        }
        Ok(outcome)
    }

    /// Settles the exit of a child that ended `exit.occupants`, once for all
    /// of them: classifies the exit under solo-at-once probation and the
    /// certain-culprit blame rules ([`classify_child_exit`]), records the
    /// child process incident when 2 or more shared suspects died
    /// unexplained (`horsies_child_process_incidents`), notes each verdict in
    /// the probation tracker (the code-16 fresh confirmation, the solo
    /// suspects), and writes each occupant's end through the held end path,
    /// with the retry that its stored retry policy admits for its code.
    ///
    /// Never fails: an incident record that could not be written is logged
    /// with its cause and reported ([`IncidentRecord::NotWritten`]); each
    /// end write reports how its sends ended. A verdict for no occupant of
    /// `exit` is a defect: it crashes loud.
    pub async fn settle_child_exit(&self, exit: &ChildExitInput<'_>) -> ChildExitSettlement {
        let facts: Vec<ChildOccupantFacts> = exit
            .occupants
            .iter()
            .map(|occupant| occupant.facts.clone())
            .collect();
        let classification = classify_child_exit(
            exit.execution_mode,
            exit.occupants_done,
            exit.trigger,
            &facts,
        );
        let incident = self.record_incident(classification.incident.as_ref()).await;
        {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for verdict in &classification.verdicts {
                probation.record_verdict(verdict);
            }
        }
        let mut handles = Vec::with_capacity(classification.verdicts.len());
        for verdict in classification.verdicts {
            let occupant = exited_occupant(exit.occupants, verdict.task_run_id);
            let item = self.child_exit_end_item(occupant, &verdict, exit.loss);
            let batcher = self.batcher.clone();
            let held_ends = self.held_ends.clone();
            let id = verdict.task_run_id;
            handles.push(tokio::spawn(async move {
                (id, write_held_end(&batcher, &held_ends, item).await)
            }));
        }
        let mut outcomes = Vec::with_capacity(handles.len());
        for handle in handles {
            match handle.await {
                Ok(pair) => outcomes.push(pair),
                Err(join) => {
                    panic!("the end write of an occupant of an exited child did not finish: {join}")
                }
            }
        }
        ChildExitSettlement { outcomes, incident }
    }

    /// Records the incident `draft` of a child exit, when the exit owes one.
    /// A failed record is logged with its cause.
    async fn record_incident(&self, draft: Option<&ChildProcessIncidentDraft>) -> IncidentRecord {
        let Some(draft) = draft else {
            return IncidentRecord::NotOwed;
        };
        match record_child_process_incident(&self.main_pool, self.log, self.worker_id, draft).await
        {
            Ok(recorded) => IncidentRecord::Recorded(recorded),
            Err(error) => {
                tracing::error!(
                    worker_id = self.worker_id,
                    suspects = draft.suspect_count,
                    %error,
                    "the child process incident of {} suspects was not recorded ({error}); \
                     their ends are written",
                    draft.suspect_count
                );
                IncidentRecord::NotWritten(error)
            }
        }
    }

    /// The end of `occupant` of an exited child by `verdict`: its seat end,
    /// the exit facts, its built-in code, and the retry that its stored
    /// retry policy admits for the code (on the queue's `ISOLATED` route
    /// when the probation routes it there), unless a stop request reached
    /// it. Its error message is `loss`.
    fn child_exit_end_item(
        &self,
        occupant: &ExitedOccupant,
        verdict: &ProbationVerdict,
        loss: &str,
    ) -> EndTaskRunItem {
        let attempt = &occupant.attempt;
        let fence = match attempt_fence_of(attempt) {
            Ok(fence) => fence,
            Err(refused) => panic!("a begun attempt of an exited child has no fence: {refused}"),
        };
        let code = verdict.built_in_code.as_str();
        let delay = match verdict.retry_eligible_by_state {
            true => compute_retry_delay(&occupant.task, Some(code)),
            false => None,
        };
        let retry = delay.map(|delay| EndTaskRunRetry {
            delay,
            retry_route_id: match verdict.routing.uses_isolated_route() {
                true => self.isolated_routes.get(&attempt.queue_id).copied(),
                false => None,
            },
            next_suspect_count: Some(i16::from(verdict.routing.next_suspect_count())),
        });
        EndTaskRunItem::worker_failed(
            fence,
            attempt.retention_class_id,
            verdict.seat_end,
            Some(verdict.exit_facts),
            code,
            Some(loss.to_owned()),
            None,
            retry,
        )
        .with_codec_root(attempt.rerun_root_task_run_id)
    }

    /// Executes one wake-up claim -> version check -> begin pass on the
    /// wake-up routes whose execution mode is one of `modes` (the routes that
    /// one seat budget serves), strictly up to `free_seats` (zero prefetch).
    pub async fn run_wake_up_claim_turn(
        &self,
        modes: &[ExecutionMode],
        free_seats: usize,
        stop: &CancellationToken,
    ) -> Result<WorkerWakeUpClaimTurn, WorkerCoordinatorError> {
        let routes: Vec<WakeUpClaimRouteInput> = self
            .wake_up_routes
            .iter()
            .filter(|route| modes.contains(&route.execution_mode))
            .cloned()
            .collect();
        if free_seats == 0 || routes.is_empty() {
            return Ok(WorkerWakeUpClaimTurn {
                worker_live: true,
                cut_at_stop: stop.is_cancelled(),
                ..Default::default()
            });
        }
        let req = ClaimWakeUpsRequest {
            worker_id: self.worker_id,
            routes,
            limit: free_seats,
            skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
        };
        let crash_limit = self.wake_up_policy.map(|p| p.wake_up_crash_limit);
        let pass = run_wake_up_claim_and_begin_pass(
            &self.main_pool,
            self.log,
            &req,
            &self.registered_workflow_versions,
            crash_limit,
            stop,
        )
        .await?;

        let ready_to_dispatch = {
            let probation = self
                .wake_up_probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pass.ready_to_dispatch
                .into_iter()
                .map(|wake_up| {
                    let requires_fresh = probation.requires_fresh_process(wake_up.workflow_run_id);
                    DispatchableWakeUp {
                        wake_up,
                        requires_fresh_isolated_process: requires_fresh,
                    }
                })
                .collect()
        };

        Ok(WorkerWakeUpClaimTurn {
            ready_to_dispatch,
            released_unserved_version_ids: pass.released_unserved_version_ids,
            reconciled_without_dispatch: pass.reconciled_without_dispatch,
            worker_live: pass.worker_live,
            cut_at_stop: pass.cut_at_stop,
        })
    }

    /// Executes one unified claim turn prioritizing workflow wake-ups ahead of
    /// task attempts (wake-ups claim strictly into `free_seats` with zero
    /// prefetch; remaining seats + `attempt_prefetch_buffer` serve task attempts).
    pub async fn run_unified_claim_turn(
        &self,
        free_seats: usize,
        attempt_prefetch_buffer: usize,
        stop: &CancellationToken,
    ) -> Result<UnifiedWorkerClaimTurn, WorkerCoordinatorError> {
        let now_tokio = TokioInstant::now();
        let skipped = {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            skips.current(now_tokio)
        };

        let wu_req = (!self.wake_up_routes.is_empty()).then(|| ClaimWakeUpsRequest {
            worker_id: self.worker_id,
            routes: self.wake_up_routes.clone(),
            limit: free_seats,
            skipped_workflow_run_ids: SkippedWorkflowRunIds::none(),
        });
        let att_req = (!self.routes.is_empty()).then(|| ClaimAttemptsRequest {
            worker_id: self.worker_id,
            routes: self.routes.clone(),
            limit: self.claim_limit,
            lease: self.claim_lease,
            skipped_task_name_ids: skipped,
        });
        let crash_limit = self.wake_up_policy.map(|p| p.wake_up_crash_limit);

        let unified = run_unified_claim_pass(
            &self.main_pool,
            self.log,
            free_seats,
            attempt_prefetch_buffer,
            wu_req.as_ref(),
            &self.registered_workflow_versions,
            crash_limit,
            att_req.as_ref(),
            &self.registered_bodies,
            self.codec.as_deref(),
            self.notice_pump.as_ref(),
            stop,
        )
        .await?;

        if !unified.attempts.missing_body_task_name_ids.is_empty() {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let _ = skips.learn_missing_bodies(
                &unified.attempts.missing_body_task_name_ids,
                TokioInstant::now(),
            );
        }

        let ready_wake_ups = {
            let probation = self
                .wake_up_probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            unified
                .wake_ups
                .ready_to_dispatch
                .into_iter()
                .map(|wake_up| {
                    let requires_fresh = probation.requires_fresh_process(wake_up.workflow_run_id);
                    DispatchableWakeUp {
                        wake_up,
                        requires_fresh_isolated_process: requires_fresh,
                    }
                })
                .collect()
        };

        let ready_attempts = {
            let probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            unified
                .attempts
                .ready_to_dispatch
                .into_iter()
                .map(|attempt| {
                    let requires_fresh = probation.requires_fresh_process(
                        attempt.task_run_id,
                        attempt.attempt,
                        attempt.max_attempts,
                    );
                    DispatchableAttempt {
                        attempt,
                        requires_fresh_isolated_process: requires_fresh,
                    }
                })
                .collect()
        };

        Ok(UnifiedWorkerClaimTurn {
            wake_ups: WorkerWakeUpClaimTurn {
                ready_to_dispatch: ready_wake_ups,
                released_unserved_version_ids: unified.wake_ups.released_unserved_version_ids,
                reconciled_without_dispatch: unified.wake_ups.reconciled_without_dispatch,
                worker_live: unified.wake_ups.worker_live,
                cut_at_stop: unified.wake_ups.cut_at_stop,
            },
            attempts: WorkerClaimTurn {
                ready_to_dispatch: ready_attempts,
                erased_input_settled: Vec::new(),
                stopped_before_launch_settled: Vec::new(),
                missing_body_task_name_ids: unified.attempts.missing_body_task_name_ids,
                codec_refused_task_run_ids: unified.attempts.codec_refused_task_run_ids,
                missing_leaf_task_run_ids: unified.attempts.missing_leaf_task_run_ids,
                worker_live: unified.attempts.worker_live,
                cut_at_stop: unified.attempts.cut_at_stop,
            },
        })
    }

    /// Classifies a dead or killed child process holding workflow wake-ups under
    /// solo-at-once probation, persists `horsies_child_process_incidents` +
    /// kind-9 feed event when `>= 2` shared suspects died unexpectedly, updates
    /// [`WakeUpProbationTracker`], and settles each wake-up via
    /// `horsies_keep_wake_up_for_fresh_confirmation` (code `16`) or
    /// `record_wake_up_crash_or_quarantine`.
    pub async fn settle_wake_up_child_exit(
        &self,
        execution_mode: ExecutionMode,
        occupants_done: u64,
        trigger: ChildExitTrigger,
        occupants: &[WakeUpOccupantFacts],
        wake_ups_by_id: &HashMap<Uuid, PreparedBegunWakeUp>,
    ) -> Result<WakeUpChildExitSettlement, WorkerCoordinatorError> {
        let classification =
            classify_wake_up_child_exit(execution_mode, occupants_done, trigger, occupants);

        let incident = match &classification.incident {
            Some(draft) => Some(
                record_child_process_incident(&self.main_pool, self.log, self.worker_id, draft)
                    .await?,
            ),
            None => None,
        };

        {
            let mut probation = self
                .wake_up_probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for verdict in &classification.verdicts {
                probation.record_verdict(verdict);
            }
        }

        let crash_limit = self
            .wake_up_policy
            .map_or(3, |p| p.wake_up_crash_limit.max(1));
        let mut outcomes = Vec::with_capacity(classification.verdicts.len());

        for verdict in classification.verdicts {
            let Some(wu) = wake_ups_by_id.get(&verdict.workflow_run_id) else {
                continue;
            };
            let exit = WakeUpExitFacts::new(verdict.exit_facts.kind, verdict.exit_facts.value)?;
            if matches!(
                verdict.routing,
                WakeUpProbationRouting::KeepForFreshConfirmation { .. }
            ) {
                let kept = keep_wake_up_for_fresh_confirmation(
                    &self.main_pool,
                    self.log,
                    &FreshConfirmationRequest {
                        workflow_run_id: wu.workflow_run_id,
                        retention_class_id: wu.retention_class_id,
                        worker_id: self.worker_id,
                        claim_generation: wu.claim_generation,
                        exit,
                        steps_recorded: 0,
                    },
                )
                .await?;
                outcomes.push((
                    wu.workflow_run_id,
                    WakeUpExitOutcome::KeptForFreshConfirmation(kept),
                ));
                continue;
            }

            let next_route_id = if verdict.routing.uses_isolated_route() {
                self.wake_up_isolated_routes
                    .get(&wu.workflow_version_id)
                    .copied()
            } else {
                None
            };
            let failure = if verdict.blamed {
                WakeUpFailureKind::BlamedCrash {
                    ended_how: verdict.seat_end,
                    exit: Some(exit),
                    steps_recorded: 0,
                    next_due_at: None,
                    next_route_id,
                }
            } else {
                WakeUpFailureKind::UnblamedSeatEnd {
                    ended_how: verdict.seat_end,
                    exit: Some(exit),
                    steps_recorded: 0,
                    next_due_at: None,
                    next_route_id,
                }
            };
            let settled = record_wake_up_crash_or_quarantine(
                &self.main_pool,
                self.log,
                &WakeUpCrashRecordRequest {
                    workflow_run_id: wu.workflow_run_id,
                    retention_class_id: wu.retention_class_id,
                    worker_id: self.worker_id,
                    claim_generation: wu.claim_generation,
                    crash_limit,
                    failure,
                },
            )
            .await?;
            outcomes.push((wu.workflow_run_id, WakeUpExitOutcome::Released(settled)));
        }

        Ok(WakeUpChildExitSettlement { outcomes, incident })
    }

    /// Releases the begun wake-up `wake_up` that no child seat had: back to
    /// waiting, due at once on its route, with no crash or suspect count
    /// (`release_wake_up_unhosted`, seat end `WorkerLost`).
    ///
    /// Errors: [`WorkerCoordinatorError::Broker`] when the statement failed;
    /// the entry stays claimed by this worker for the reaper.
    pub async fn release_unhosted_wake_up(
        &self,
        wake_up: &PreparedBegunWakeUp,
    ) -> Result<WakeUpReleaseOutcome, WorkerCoordinatorError> {
        release_wake_up_unhosted(
            &self.main_pool,
            self.log,
            wake_up.workflow_run_id,
            wake_up.retention_class_id,
            self.worker_id,
            wake_up.claim_generation,
            None,
            None,
        )
        .await
        .map_err(WorkerCoordinatorError::from)
    }

    /// Reconciles `horsies_wake_up_queue` rows claimed by this worker after a
    /// database reconnect, releasing any unhosted claims while keeping every
    /// wake-up still held in [`Self::live_wake_ups`] untouched.
    pub async fn reconcile_wake_ups_after_reconnect(
        &self,
    ) -> Result<ReconciledWorkerWakeUps, WorkerCoordinatorError> {
        let held = self.live_wake_ups.held_keys();
        reconcile_worker_claimed_wake_ups(&self.main_pool, self.log, self.worker_id, &held)
            .await
            .map_err(WorkerCoordinatorError::from)
    }

    /// Executes one full recovery & maintenance turn using this worker's
    /// [`OwnerDeathTracker`] and [`TaskEndDeadWorkerReleaser`].
    pub async fn run_recovery_turn(
        &self,
        now: StdInstant,
    ) -> Result<ReaperPassReport, WorkerCoordinatorError> {
        let mut tracker_snapshot = {
            let guard = self
                .death_tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.clone()
        };

        let report = run_reaper_pass(
            &self.main_pool,
            &self.session_pool,
            self.log,
            &mut tracker_snapshot,
            now,
            Some(self.worker_id),
            &self.reaper_options,
            Some(&self.releaser),
            ReaperRelayInputs {
                codec: self.codec.as_deref(),
            },
        )
        .await?;

        {
            let mut guard = self
                .death_tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = tracker_snapshot;
        }

        Ok(report)
    }

    /// One bounded relay pass of the held commands of the horsies database
    /// (at most [`RELAY_BATCH`] answers): the pass that a relay notice or a
    /// reconnect of the listener wakes. The notices that the applied
    /// commands owe (the doorbells of their sends and starts) are sent after
    /// their commits by the pump of the worker. Each failed command is logged
    /// and stays queued. The recovery turn relays the same commands at its
    /// interval, which catches a notice lost otherwise.
    ///
    /// Errors: [`RelayError`] when the pass failed before a command row was
    /// locked; each command answered before it is committed.
    pub async fn relay_held_commands(&self) -> Result<RelayPassReport, RelayError> {
        let report = relay_same_db_commands(
            &self.main_pool,
            self.log,
            self.notice_pump.as_ref(),
            self.codec.as_deref(),
            RELAY_BATCH,
        )
        .await?;
        log_relay_failures(RelaySource::HorsiesDatabase, &report);
        Ok(report)
    }

    /// Relays the outbox of each separate app database until `stop` is
    /// cancelled, each database on its own, woken as its relay wake says: at
    /// each notice and every [`RELAY_LISTEN_SAFETY_PASS_EVERY`] with no
    /// notice for a listening relay, at each interval for a polling one. Each
    /// relay starts with one pass. Failures of a pass are logged and leave
    /// their rows in the outbox.
    ///
    /// Errors: [`AppOutboxListenStopped`] when the listener of a relay stopped
    /// while the relays ran; every relay ended then.
    pub async fn run_app_outbox_relays(
        &self,
        stop: &CancellationToken,
    ) -> Result<(), AppOutboxListenStopped> {
        let inputs = RelayLoopInputs {
            horsies_pool: Arc::clone(&self.main_pool),
            log: self.log,
            codec: self.codec.clone(),
            safety_pass_every: RELAY_LISTEN_SAFETY_PASS_EVERY,
        };
        self.app_outboxes
            .run_until_stopped(inputs, stop.clone())
            .await
    }

    /// The relays of the app's separate app databases, for the tests that
    /// read the report of each pass.
    #[cfg(test)]
    pub(crate) fn app_outbox_relays(&self) -> &AppOutboxRelays {
        &self.app_outboxes
    }

    /// Ends a begun attempt whose decoded input is not the text that a
    /// child takes (not UTF-8) as `STORED_INPUT_UNREADABLE` (seat end 23,
    /// no retry), held and sent by the one resend rule of the end path. No
    /// child runs it.
    ///
    /// Errors: [`WorkerCoordinatorError`] as [`Self::settle_completed`].
    pub async fn settle_input_not_text(
        &self,
        attempt: &PreparedBegunAttempt,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let item = stored_input_unreadable_item(attempt, StoredInputUnreadable::NotText)?;
        self.submit_checked(attempt.task_run_id, item).await
    }

    /// Gracefully stops the end path: waits until no attempt end is in
    /// flight ([`HeldEnds::ends_in_flight`]: held, or handed over to its
    /// writer) or until `T_self` ([`HeldEnds::self_stop_after`]) passed,
    /// polling every [`ENDS_IN_FLIGHT_POLL`]; then drains and closes the
    /// unified end batcher, then closes the relay pools of the separate app
    /// databases: a later checkout on them fails with `PoolClosed`. Each held
    /// end is resent at most until `T_self` after its hold, so the wait ends
    /// with every end written, refused, or past its self-stop bound.
    pub async fn shutdown(&self) -> CoordinatorStopped {
        let ends = self.wait_for_ends_in_flight().await;
        let batcher = self.batcher.close(FINALIZE_BATCH_CLOSE_TIMEOUT).await;
        self.app_outboxes.close();
        CoordinatorStopped { ends, batcher }
    }

    /// Waits until no end is in flight, at most `T_self`.
    async fn wait_for_ends_in_flight(&self) -> EndsAtStop {
        let deadline = TokioInstant::now() + self.held_ends.self_stop_after();
        loop {
            let in_flight = self.held_ends.ends_in_flight();
            if in_flight == 0 {
                return EndsAtStop::AllSettled;
            }
            if TokioInstant::now() >= deadline {
                return EndsAtStop::StillInFlight { count: in_flight };
            }
            tokio::time::sleep(ENDS_IN_FLIGHT_POLL).await;
        }
    }

    /// Hold `item` and send it by the one resend rule of the end path
    /// ([`write_held_end`]); every outcome but a written one is an error
    /// with the task run and its cause.
    async fn submit_checked(
        &self,
        task_run_id: Uuid,
        item: EndTaskRunItem,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        match write_held_end(&self.batcher, &self.held_ends, item).await {
            HeldEndWrite::Written(outcome) => Ok(outcome),
            HeldEndWrite::Refused { error, sends, left } => {
                Err(WorkerCoordinatorError::EndWriteFailed {
                    task_run_id,
                    error,
                    sends,
                    left,
                })
            }
            HeldEndWrite::ReachedSelfStop { stop, sends, left } => {
                Err(WorkerCoordinatorError::EndHeldPastSelfStop {
                    task_run_id,
                    stop,
                    sends,
                    left,
                })
            }
            HeldEndWrite::BatcherClosed { sends, left } => {
                Err(WorkerCoordinatorError::EndBatcherClosed {
                    task_run_id,
                    sends,
                    left,
                })
            }
            HeldEndWrite::StoreAtBound(stop) => {
                Err(WorkerCoordinatorError::HeldEndsAtBound { task_run_id, stop })
            }
        }
    }
}

/// How often the graceful stop reads the ends in flight.
pub const ENDS_IN_FLIGHT_POLL: Duration = Duration::from_millis(20);

/// The attempt ends at the graceful stop of the end path, before the
/// batcher closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndsAtStop {
    /// No end was in flight: every end was written, refused, or past its
    /// self-stop bound (which asked the liveness self-stop).
    AllSettled,
    /// `T_self` passed with `count` ends still in flight; the closed batcher
    /// ends their sends, and their rows wait for recovery.
    StillInFlight { count: usize },
}

/// What the graceful stop of the end path did.
#[derive(Debug)]
pub struct CoordinatorStopped {
    pub ends: EndsAtStop,
    pub batcher: CloseReport,
}

/// Why the stored input of a begun attempt cannot reach a child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoredInputUnreadable {
    /// The value codec reported the stored input erased.
    Erased,
    /// The decoded input is not UTF-8 text.
    NotText,
}

/// The `STORED_INPUT_UNREADABLE` end of `attempt` (seat end 23, no retry),
/// with the message of `cause`.
///
/// Errors: [`WorkerCoordinatorError::InvalidFence`].
fn stored_input_unreadable_item(
    attempt: &PreparedBegunAttempt,
    cause: StoredInputUnreadable,
) -> Result<EndTaskRunItem, WorkerCoordinatorError> {
    let message = match cause {
        StoredInputUnreadable::Erased => "stored task input was erased before execution",
        StoredInputUnreadable::NotText => "stored task input is not UTF-8 text",
    };
    Ok(EndTaskRunItem::worker_failed(
        attempt_fence_of(attempt)?,
        attempt.retention_class_id,
        SeatEndCode::StoredInputUnreadable,
        None,
        BuiltInCode::StoredInputUnreadable.as_str(),
        Some(message.to_owned()),
        None,
        None,
    ))
}

fn attempt_fence_of(
    attempt: &PreparedBegunAttempt,
) -> Result<AttemptFence, WorkerCoordinatorError> {
    AttemptFence::new(
        attempt.task_run_id,
        attempt.claim_generation,
        attempt.worker_id,
        attempt.attempt,
    )
    .map_err(|err| WorkerCoordinatorError::InvalidFence {
        task_run_id: attempt.task_run_id,
        detail: err.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::enqueue_task::{send_task, SendItemOutcome, SendMode};
    use crate::broker::output_chunks::{
        append_output_chunk, read_output_chunks, AppendOutputChunkRequest, OutputChunkData,
        ReadOutputChunksRequest, ReadOutputOutcome,
    };
    use crate::broker::pools::session_core_pool_for_test_url;
    use crate::broker::published_values::{
        publish_task_value, read_published_value, PublishTaskValueRequest, PublishedValueData,
        ReadPublishedValueOutcome,
    };
    use crate::catalog::{ChildProcessExitKind, RunEndKind};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use crate::worker::retry::read_stored_options;

    #[tokio::test]
    async fn worker_coordinator_end_to_end_claim_output_publish_probation_and_settle() {
        let fx = TaskSendFixture::new().await;
        for (i, code) in BuiltInCode::ALL.iter().enumerate() {
            sql::query(
                "INSERT INTO horsies_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(7000 + i as i32)
            .bind(code.as_str())
            .execute(&fx.pool)
            .await
            .unwrap();
        }
        sql::query(
            "INSERT INTO horsies_error_codes (error_code_id, code) \
             VALUES (7999, 'TASK_CANCELLED') ON CONFLICT (code) DO NOTHING",
        )
        .execute(&fx.pool)
        .await
        .unwrap();

        let queue_id = fx.ids.queues["default"];
        let plain_task_id = fx.ids.task_names["plain_task"];
        let isolated_route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
        let shared_route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::SharedAsync)];

        // Register a published value name for plain_task.
        let value_name_id: i32 = sql::query_scalar(
            "INSERT INTO horsies_value_names (value_name_id, owner_kind, task_name_id, name) \
             VALUES (7701, 1, $1, 'status') RETURNING value_name_id",
        )
        .bind(plain_task_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let main_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 6));
        let session_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));

        let mut isolated_routes = HashMap::new();
        isolated_routes.insert(queue_id, isolated_route_id);

        let coord = WorkerCoordinator::new(
            Arc::clone(&main_pool),
            session_pool,
            StatementLog::Off,
            None,
            None,
            AppOutboxRelays::none(),
            WorkerCoordinatorConfig {
                worker_id: fx.ids.worker_id,
                routes: vec![
                    ClaimRouteInput {
                        route_id: isolated_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::Isolated,
                    },
                    ClaimRouteInput {
                        route_id: shared_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::SharedAsync,
                    },
                ],
                isolated_routes,
                registered_bodies: RegisteredTaskBodies::from_ids([(
                    plain_task_id,
                    ExecutionMode::Isolated,
                )]),
                wake_up_routes: Vec::new(),
                wake_up_isolated_routes: HashMap::new(),
                registered_workflow_versions: RegisteredWorkflowVersions::default(),
                wake_up_policy: None,
                claim_limit: 16,
                claim_lease: Duration::from_secs(60),
                end_batch_flushers: NonZeroUsize::new(2).unwrap(),
                end_batch_queue_capacity: 128,
                end_batch_options: EndBatchOptions::default(),
                held_ends: crate::worker::held_ends::test_held_ends(),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
            },
        );

        // Send 3 tasks: task 0 completes after output chunk + publish; tasks 1 & 2 hit shared child death.
        let cfg = PrepareSendConfig::default();
        let mut ids = Vec::new();
        for i in 0..3 {
            let mut item = TaskSendItem::new(
                "plain_task",
                fx.period_14d_class,
                format!("{{\"i\":{i}}}").into_bytes(),
            );
            item.max_attempts = 3;
            let prepared = prepare_task_send(&item, &cfg).unwrap();
            let id = match send_task(
                &fx.core,
                StatementLog::Off,
                None,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .unwrap()
            .item
            {
                SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
                other => panic!("expected Sent, got {other:?}"),
            };
            ids.push(id);
        }

        let stop = CancellationToken::new();
        let turn = coord
            .run_claim_turn(&stop, NonZeroUsize::new(16).unwrap())
            .await
            .unwrap();
        assert!(turn.worker_live);
        assert_eq!(turn.ready_to_dispatch.len(), 3);

        let by_id: HashMap<Uuid, PreparedBegunAttempt> = turn
            .ready_to_dispatch
            .iter()
            .map(|d| (d.attempt.task_run_id, d.attempt.clone()))
            .collect();

        // Task 0: append live output chunk, publish value, then complete via unified batcher!
        let a0 = &by_id[&ids[0]];
        let fence0 = attempt_fence_of(a0).unwrap();
        let _ = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence: fence0,
                retention_class_id: fx.period_14d_class,
                seq: 1,
                data: b"step-1-log".to_vec(),
                codec_root: None,
            },
            None,
        )
        .await
        .unwrap();
        let _ = publish_task_value(
            &fx.core,
            StatementLog::Off,
            &PublishTaskValueRequest {
                fence: fence0,
                retention_class_id: fx.period_14d_class,
                value_name_id,
                value: b"\"halfway\"".to_vec(),
                codec_root: None,
                stored_value_limit: None,
            },
            None,
        )
        .await
        .unwrap();

        let ok0 = coord
            .settle_completed(a0, Some(b"\"final\"".to_vec()))
            .await
            .unwrap();
        assert!(matches!(
            ok0,
            EndTaskRunItemOutcome::Applied {
                next_attempt: None,
                ..
            }
        ));

        // Verify live output chunk and published value remain readable after end.
        let out_read = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest {
                task_run_id: ids[0],
                retention_class_id: fx.period_14d_class,
                attempt: 1,
                after_seq: 0,
                max_chunks: 10,
                max_bytes: 1024,
                codec_root: None,
            },
            None,
        )
        .await
        .unwrap();
        match out_read {
            ReadOutputOutcome::Chunks {
                chunks,
                attempt_ended,
                ..
            } => {
                assert!(attempt_ended);
                assert_eq!(chunks.len(), 1);
                assert_eq!(
                    chunks[0].data,
                    OutputChunkData::Decoded(b"step-1-log".to_vec())
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        let pub_read = read_published_value(
            &fx.core,
            StatementLog::Off,
            ids[0],
            fx.period_14d_class,
            value_name_id,
            None,
            None,
        )
        .await
        .unwrap();
        match pub_read {
            ReadPublishedValueOutcome::Found(row) => {
                assert_eq!(row.publish_count, 1);
                assert_eq!(
                    row.value,
                    PublishedValueData::Decoded(b"\"halfway\"".to_vec())
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        // Tasks 1 & 2: unexplained shared child process SIGSEGV -> incident row + both retry solo on ISOLATED!
        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
        let occs = [
            ChildOccupantFacts {
                task_run_id: ids[1],
                task_name_id: plain_task_id,
                task_name: "plain_task".to_owned(),
                attempt: 1,
                max_attempts: 3,
                current_suspect_count: 0,
                is_stuck: false,
                is_stop_requested: false,
                own_timeout_passed: false,
            },
            ChildOccupantFacts {
                task_run_id: ids[2],
                task_name_id: plain_task_id,
                task_name: "plain_task".to_owned(),
                attempt: 1,
                max_attempts: 3,
                current_suspect_count: 0,
                is_stuck: false,
                is_stop_requested: false,
                own_timeout_passed: false,
            },
        ];
        // Each suspect's stored retry policy names the code of a suspect.
        let options = read_stored_options(Some(
            r#"{"retry_policy":{"max_retries":2,"intervals_seconds":[1,2],"backoff_strategy":"fixed","jitter":false,"retry_for":["ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"]}}"#,
        ));
        let exited: Vec<ExitedOccupant> = occs
            .iter()
            .map(|facts| {
                let attempt = by_id[&facts.task_run_id].clone();
                let task = ClaimedTask {
                    task_id: attempt.task_run_id,
                    task_name: attempt.task_name.clone(),
                    queue_name: "default".to_owned(),
                    claimed_at: attempt.claimed_at,
                    claim_generation: attempt.claim_generation,
                    begun_at: attempt.begun_at,
                    retention_class_id: attempt.retention_class_id,
                    origin: attempt.origin,
                    execution: crate::core::task::Execution::SharedAsync,
                    task_origin: crate::worker::executor::slots::TaskOrigin::Plain,
                    retry: crate::worker::executor::slots::RetryFacts {
                        retry_count: 0,
                        max_retries: 2,
                    },
                    options: options.clone(),
                    trace: crate::events::RunTrace::NoCarrier,
                    trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
                };
                ExitedOccupant {
                    facts: facts.clone(),
                    attempt,
                    task,
                }
            })
            .collect();

        let exit_settle = coord
            .settle_child_exit(&ChildExitInput {
                execution_mode: ExecutionMode::SharedAsync,
                occupants_done: 5,
                trigger: ChildExitTrigger::UnexpectedDeath {
                    exit_facts: sigsegv,
                },
                occupants: &exited,
                loss: "Worker child lost: child died: killed by signal 11",
            })
            .await;
        assert!(matches!(exit_settle.incident, IncidentRecord::Recorded(_)));
        assert_eq!(exit_settle.outcomes.len(), 2);
        for (_, out) in &exit_settle.outcomes {
            assert!(matches!(
                out,
                HeldEndWrite::Written(EndTaskRunItemOutcome::Applied {
                    next_attempt: Some(2),
                    ..
                })
            ));
        }

        // Verify both suspects moved onto ISOLATED route with suspect_count = 1!
        for id in [ids[1], ids[2]] {
            let (route_id, suspect_count, attempt): (i32, i16, i16) = sql::query_as(
                "SELECT route_id, suspect_count, attempt \
                 FROM horsies_attempt_queue WHERE task_run_id = $1",
            )
            .bind(id)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
            assert_eq!(
                (route_id, suspect_count, attempt),
                (isolated_route_id, 1, 2)
            );
        }

        let end0_outcome: i16 = sql::query_scalar(
            "SELECT outcome FROM horsies_task_run_ends \
             WHERE task_run_id = $1 AND retention_class_id = $2",
        )
        .bind(ids[0])
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(end0_outcome, RunEndKind::Completed.to_db_code());

        assert_eq!(coord.shutdown().await.batcher, CloseReport::FlushersDrained);
    }

    #[tokio::test]
    async fn worker_coordinator_unified_wake_up_claim_probation_and_reconnect() {
        use crate::broker::partition_maintenance::ensure_partition_coverage;
        use crate::broker::registries::{
            register_worker, ClusterSettingsDeclaration, QueueDeclaration, RegistrationRequest,
            RetentionClassDeclaration, RetentionFamily, RetentionKind, WorkerIdentity,
            WorkflowDeclaration, WorkflowForm, WorkflowVersionDeclaration,
        };
        use crate::broker::workflow_start::{
            prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
            WorkflowStartItem,
        };
        use crate::core::history::commands::CoverageOptions;
        use crate::test_support::TestDatabase;
        use crate::worker::cancel_router::{CancelBell, WakeUpFenceKey};

        let db = TestDatabase::create().await;
        let mut reg_client = crate::test_support::connect(db.url()).await;
        let rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        };
        let ids = register_worker(
            &mut reg_client,
            &RegistrationRequest {
                worker: WorkerIdentity {
                    pid: 8811,
                    hostname: "coord-wu-host".to_owned(),
                    process_name: "coord-wu-worker".to_owned(),
                    capabilities: vec![1],
                },
                prefetch_buffer: 0,
                retention_classes: vec![rc],
                error_codes: vec![],
                queues: vec![QueueDeclaration {
                    name: "default".to_owned(),
                    priority: 50,
                    permit_limit: Some(4),
                    stripe_count: Some(2),
                }],
                run_limits: vec![],
                tasks: vec![],
                workflows: vec![WorkflowDeclaration {
                    name: "coord.wf".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![],
                    published_value_names: vec![],
                }],
                workflow_versions: vec![WorkflowVersionDeclaration {
                    workflow_name: "coord.wf".to_owned(),
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                    signals: vec![],
                }],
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
            },
        )
        .await
        .unwrap();

        let main_pool = Arc::new(session_core_pool_for_test_url(db.url(), 6));
        let session_pool = Arc::new(session_core_pool_for_test_url(db.url(), 2));
        ensure_partition_coverage(&main_pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .unwrap();

        let rc_id = ids.retention_classes[&rc];
        let vid = ids.workflow_versions[&("coord.wf".to_owned(), 1)];
        let qid = ids.queues["default"];
        let shared_route: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM horsies_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 2",
                &[&vid],
            )
            .await
            .unwrap()
            .get(0);
        let isolated_route: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM horsies_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 1",
                &[&vid],
            )
            .await
            .unwrap()
            .get(0);

        let mut wu_isolated = HashMap::new();
        wu_isolated.insert(vid, isolated_route);

        let coord = WorkerCoordinator::new(
            Arc::clone(&main_pool),
            session_pool,
            StatementLog::Off,
            None,
            None,
            AppOutboxRelays::none(),
            WorkerCoordinatorConfig {
                worker_id: ids.worker_id,
                routes: Vec::new(),
                isolated_routes: HashMap::new(),
                registered_bodies: RegisteredTaskBodies::default(),
                wake_up_routes: vec![
                    WakeUpClaimRouteInput {
                        route_id: isolated_route,
                        workflow_version_id: vid,
                        queue_id: qid,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::Isolated,
                    },
                    WakeUpClaimRouteInput {
                        route_id: shared_route,
                        workflow_version_id: vid,
                        queue_id: qid,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::SharedAsync,
                    },
                ],
                wake_up_isolated_routes: wu_isolated,
                registered_workflow_versions: RegisteredWorkflowVersions::from_ids([(
                    vid,
                    ExecutionMode::SharedAsync,
                )]),
                wake_up_policy: Some(WakeUpPolicy::with_crash_limit(3).unwrap()),
                claim_limit: 8,
                claim_lease: Duration::from_secs(60),
                end_batch_flushers: NonZeroUsize::new(1).unwrap(),
                end_batch_queue_capacity: 64,
                end_batch_options: EndBatchOptions::default(),
                held_ends: crate::worker::held_ends::test_held_ends(),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
            },
        );

        // Start 3 runs; claim 3 via unified turn.
        let mut run_ids = Vec::new();
        for _ in 0..3 {
            let item = WorkflowStartItem::new("coord.wf", Some(1), rc_id, b"{}".to_vec());
            let prep =
                prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
            let ans = start_workflow(&main_pool, StatementLog::Off, None, &prep, StartMode::Fresh)
                .await
                .unwrap();
            match ans.item {
                crate::broker::workflow_start::StartWorkflowItemOutcome::Started {
                    workflow_run_id,
                    ..
                } => run_ids.push(workflow_run_id),
                other => panic!("expected Started, got {other:?}"),
            }
        }

        let stop = CancellationToken::new();
        let turn = coord.run_unified_claim_turn(3, 0, &stop).await.unwrap();
        assert!(turn.wake_ups.worker_live);
        assert_eq!(turn.wake_ups.ready_to_dispatch.len(), 3);

        // Hold run 0 locally in LiveWakeUps; runs 1 & 2 suffer shared child crash -> solo ISOLATED + incident!
        let by_id: HashMap<Uuid, PreparedBegunWakeUp> = turn
            .wake_ups
            .ready_to_dispatch
            .into_iter()
            .map(|d| (d.wake_up.workflow_run_id, d.wake_up))
            .collect();
        let held_0 = coord
            .live_wake_ups()
            .hold(
                WakeUpFenceKey::new(run_ids[0], by_id[&run_ids[0]].claim_generation),
                CancelBell::default(),
                None,
            )
            .unwrap();

        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
        let occs = vec![
            WakeUpOccupantFacts {
                workflow_run_id: run_ids[1],
                workflow_version_id: vid,
                workflow_name: "coord.wf".to_owned(),
                current_suspect_count: 0,
                current_placement: 1,
                is_stuck: false,
                own_time_limit_passed: false,
            },
            WakeUpOccupantFacts {
                workflow_run_id: run_ids[2],
                workflow_version_id: vid,
                workflow_name: "coord.wf".to_owned(),
                current_suspect_count: 0,
                current_placement: 1,
                is_stuck: false,
                own_time_limit_passed: false,
            },
        ];
        let settled = coord
            .settle_wake_up_child_exit(
                ExecutionMode::SharedAsync,
                5,
                ChildExitTrigger::UnexpectedDeath {
                    exit_facts: sigsegv,
                },
                &occs,
                &by_id,
            )
            .await
            .unwrap();
        assert!(settled.incident.is_some());
        assert_eq!(settled.outcomes.len(), 2);

        // Verify runs 1 & 2 moved onto ISOLATED wake-up route with wake_up_suspect_count = 1!
        for id in [run_ids[1], run_ids[2]] {
            let route_now: i32 = db
                .client()
                .query_one(
                    "SELECT route_id FROM horsies_wake_up_queue WHERE workflow_run_id = $1",
                    &[&id],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(route_now, isolated_route);
            let suspect_now: i16 = db
                .client()
                .query_one(
                    "SELECT wake_up_suspect_count FROM horsies_workflow_runs \
                     WHERE id = $1 AND retention_class_id = $2",
                    &[&id, &rc_id],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(suspect_now, 1);
        }

        // Reconnect reconciliation keeps run 0 (hosted in LiveWakeUps) and releases nothing else.
        let recon = coord.reconcile_wake_ups_after_reconnect().await.unwrap();
        assert_eq!(recon.kept_hosted, 1);
        assert_eq!(recon.released_unhosted, 0);

        // Drop local guard for run 0 -> reconnect reconciliation now releases run 0!
        drop(held_0);
        let recon2 = coord.reconcile_wake_ups_after_reconnect().await.unwrap();
        assert_eq!(recon2.kept_hosted, 0);
        assert_eq!(recon2.released_unhosted, 1);

        assert_eq!(coord.shutdown().await.batcher, CloseReport::FlushersDrained);
        main_pool.close();
        db.drop().await;
    }

    /// A coordinator on a database that is never reached, whose held ends
    /// reach their self-stop bound after `self_stop_after`.
    fn unreached_coordinator(self_stop_after: Duration) -> WorkerCoordinator {
        let pool = || {
            Arc::new(session_core_pool_for_test_url(
                "postgresql://horsies@127.0.0.1:1/horsies",
                1,
            ))
        };
        WorkerCoordinator::new(
            pool(),
            pool(),
            StatementLog::Off,
            None,
            None,
            AppOutboxRelays::none(),
            WorkerCoordinatorConfig {
                worker_id: 1,
                routes: Vec::new(),
                isolated_routes: HashMap::new(),
                registered_bodies: RegisteredTaskBodies::default(),
                wake_up_routes: Vec::new(),
                wake_up_isolated_routes: HashMap::new(),
                registered_workflow_versions: RegisteredWorkflowVersions::default(),
                wake_up_policy: None,
                claim_limit: 1,
                claim_lease: Duration::from_secs(60),
                end_batch_flushers: NonZeroUsize::new(1).unwrap(),
                end_batch_queue_capacity: 8,
                end_batch_options: EndBatchOptions::default(),
                held_ends: crate::worker::held_ends::test_held_ends_with(
                    crate::worker::reconnect_flush::LockRegains::new(),
                    self_stop_after,
                ),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
            },
        )
    }

    /// The graceful stop waits for an end in flight before the end batcher
    /// closes: the stop ends once the end's write ended.
    #[tokio::test]
    async fn the_graceful_stop_waits_for_the_ends_in_flight_before_the_batcher_closes() {
        let coordinator = unreached_coordinator(Duration::from_secs(60));
        let held = coordinator
            .held_ends()
            .hold(
                Uuid::from_u128(1),
                crate::core::config::ByteSize::from_bytes(16),
            )
            .expect("the end fits the store");
        let released = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(held);
        });

        let stopped = coordinator.shutdown().await;

        assert_eq!(stopped.ends, EndsAtStop::AllSettled);
        assert_eq!(stopped.batcher, CloseReport::FlushersDrained);
        assert!(
            released.is_finished(),
            "the stop ended after the write ended"
        );
        assert_eq!(coordinator.held_ends().ends_in_flight(), 0);
    }

    /// An end still in flight at `T_self` after the stop began does not hold
    /// the stop: the batcher closes and the stop names the ends left.
    #[tokio::test]
    async fn the_graceful_stop_closes_the_batcher_at_t_self_with_the_ends_still_in_flight() {
        let coordinator = unreached_coordinator(Duration::from_millis(200));
        let _held = coordinator
            .held_ends()
            .hold(
                Uuid::from_u128(2),
                crate::core::config::ByteSize::from_bytes(16),
            )
            .expect("the end fits the store");
        let began = std::time::Instant::now();

        let stopped = coordinator.shutdown().await;

        assert_eq!(stopped.ends, EndsAtStop::StillInFlight { count: 1 });
        assert_eq!(stopped.batcher, CloseReport::FlushersDrained);
        assert!(began.elapsed() >= Duration::from_millis(200));
    }
}
