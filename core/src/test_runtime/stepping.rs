//! One step of a test runtime: the due work that the in-process worker
//! takes next, through the production engine.
//!
//! A step runs, in this order, and ends at the first that did work:
//! 1. the recovery turn of the coordinator (the reaper, the lease, deadline
//!    and arrival passes, the relay of held commands, the purge);
//! 2. one sequencer pass of the feed (it did work when it moved a group);
//! 3. one scheduler tick, the tick of a worker's scheduler on the test clock
//!    (it did work when it fired or refused a due slot);
//! 4. the due wake-up of a workflow run (claim, begin, the durable or graph
//!    engine);
//! 5. the due attempt of a task (claim, begin, its run on a child in this
//!    process, the end: [`Stepper::run_attempt`]).
//!
//! A failure that an attempt or a wake-up owns is no error of the step: the
//! attempt or the wake-up ends as on a worker, or the next step gives it back
//! ([`super::recovery`]). A claim turn that failed gives back what it claimed
//! before the step answers its error.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

use uuid::Uuid;

use super::faults::RuntimeShared;
use super::Worker;
use crate::client::AttemptAppFacts;
use perennial_core_durable::durable::engine_failure::{
    end_failed_wake_up, FailedWakeUp, FailedWakeUpEnd,
};
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOptions};
use perennial_core_durable::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
    DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS,
};
use perennial_core_durable::durable::{
    database_step_app_database, run_hosted_wake_up, DurableRunOptions, DurableTurnOutcome,
    RunEndNote,
};
use perennial_core_durable::host::{AppCode, HostedCode, WorkflowCodeKey};
use perennial_core_model::core::crash_points::{until_the_child_dies, WakeUpChildDied};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_operations::client_calls::connect_stage::value_codec_of;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::feed::sequencer::{
    sequence_once, SequenceBatch, SequenceScope, SequencerOutcome,
};
use perennial_core_store::workflow_engine::graph_runtime::GraphBuilderRegistry;
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, StepsRecorded};
use perennial_core_worker::worker::claim_pass::{
    BeginRoom, BegunForChild, ClaimPassEnd, PreparedBegunWakeUp, UnbegunClaim,
};
use perennial_core_worker::worker::executor::slots::child_exit::{
    trigger_of_loss, WakeUpSlotOccupant,
};
use perennial_core_worker::worker::executor::slots::in_process::child_ended_by_signal;
use perennial_core_worker::worker::executor::slots::ChildExitReport;
use perennial_core_worker::worker::from_manifest::child_exits::{
    settle_wake_up_exit_share, Dispatched,
};
use perennial_core_worker::worker::scheduler::service::{
    SchedulerConfig, SchedulerService, SchedulerStop,
};
use perennial_core_worker::worker::worker::{
    ConfirmationBeginError, WorkerClaimTurn, WorkerCoordinatorError,
};

/// The wake-up time limit that the durable engine gets in a runtime.
const WAKE_UP_TIME_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The cancel grace of a wake-up in a runtime: the default of a worker.
const WAKE_UP_CANCEL_GRACE: std::time::Duration =
    std::time::Duration::from_micros(DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS);

/// The time after which a durable wake-up that gave no end is stuck: its time
/// limit, and the cancel grace that the host of a child process gives to a
/// stopped wake-up.
const WAKE_UP_STUCK_AFTER: std::time::Duration =
    WAKE_UP_TIME_LIMIT.saturating_add(WAKE_UP_CANCEL_GRACE);

/// Whether a step did work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepWork {
    /// A pass of recovery, a wake-up or an attempt ran.
    Ran,
    /// Nothing was due.
    NothingDue,
}

/// Why a step failed. The subject names what failed; the cause says why.
#[derive(Debug, thiserror::Error)]
pub enum StepError {
    /// A database step of the engine failed. `retryable` says that the
    /// condition may clear; whether a repeat is safe is the caller's
    /// decision (the step may have committed).
    #[error("the {stage} of the in-process worker failed: {cause}")]
    Engine {
        stage: &'static str,
        cause: String,
        retryable: bool,
    },
    /// A wake-up is of a durable function version that has no body.
    #[error("the durable function `{name}` version {version} has no body in this runtime")]
    NoWorkflowCode { name: String, version: i16 },
    /// The durable engine reached the wake-up time limit of the runtime.
    #[error("the wake-up of workflow run {workflow_run_id} reached the time limit of {limit:?}")]
    WakeUpOverranTimeLimit {
        workflow_run_id: Uuid,
        limit: std::time::Duration,
    },
    /// The run has its end, and code that its body started did not end. A worker
    /// replaces the child process of such code. This runtime has none: the code
    /// goes on in the process of the test.
    #[error(
        "workflow run {workflow_run_id} has its end, and code that its body started still runs \
         {waited:?} after the start of the wake-up: wait for that code in the body, or end it"
    )]
    CodeOutlivesItsRun {
        workflow_run_id: Uuid,
        waited: std::time::Duration,
    },
}

impl StepError {
    /// Whether the condition may clear on its own.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Engine { retryable, .. } => *retryable,
            Self::NoWorkflowCode { .. }
            | Self::WakeUpOverranTimeLimit { .. }
            | Self::CodeOutlivesItsRun { .. } => false,
        }
    }
}

pub(super) fn coordinator_error(stage: &'static str, error: &WorkerCoordinatorError) -> StepError {
    StepError::Engine {
        stage,
        cause: error.to_string(),
        retryable: matches!(error, WorkerCoordinatorError::Broker(broker) if broker.is_retryable()),
    }
}

fn confirmation_error(error: &ConfirmationBeginError) -> StepError {
    StepError::Engine {
        stage: "attempt confirmation",
        cause: error.to_string(),
        retryable: match error {
            ConfirmationBeginError::HeldPastSelfStop { .. } => true,
            ConfirmationBeginError::Refused { .. }
            | ConfirmationBeginError::NotHeld { .. }
            | ConfirmationBeginError::StoppedEndNotMade { .. } => false,
        },
    }
}

pub(super) fn broker_error(stage: &'static str, error: &BrokerError) -> StepError {
    StepError::Engine {
        stage,
        cause: error.to_string(),
        retryable: error.is_retryable(),
    }
}

fn overran_time_limit(workflow_run_id: Uuid) -> StepError {
    StepError::WakeUpOverranTimeLimit {
        workflow_run_id,
        limit: WAKE_UP_TIME_LIMIT,
    }
}

/// Runs the durable wake-up `run` of `workflow_run_id`, for at most
/// [`WAKE_UP_STUCK_AFTER`]. A body or a step whose code does not stop gives its
/// wake-up no end, and this runtime has no child process that ends with the
/// code. `run_end` is the note of the engine of `run`.
///
/// Errors: [`StepError::CodeOutlivesItsRun`] when the run has its end, else
/// [`StepError::WakeUpOverranTimeLimit`]; `run` is dropped then.
async fn run_until_stuck<T>(
    workflow_run_id: Uuid,
    run_end: &RunEndNote,
    run: impl std::future::Future<Output = T>,
) -> Result<T, StepError> {
    tokio::time::timeout(WAKE_UP_STUCK_AFTER, run)
        .await
        .map_err(|_elapsed| match run_end.run_has_its_end() {
            true => StepError::CodeOutlivesItsRun {
                workflow_run_id,
                waited: WAKE_UP_STUCK_AFTER,
            },
            false => overran_time_limit(workflow_run_id),
        })
}

/// What a step needs of its runtime.
pub(crate) struct Stepper<'a> {
    pub(crate) worker: &'a Worker,
    /// The code of the app that the runtime runs now.
    pub(crate) code: &'a Arc<AppCode>,
    pub(crate) shared: &'a Arc<RuntimeShared>,
    /// What the `attempt.app` calls of the bodies read of the app.
    pub(crate) app_facts: AttemptAppFacts,
}

impl Stepper<'_> {
    /// Runs one step.
    ///
    /// Errors: [`StepError`]; what the failed stage committed stays, and the
    /// next step gives back what it left claimed or begun.
    pub(crate) async fn step(&self) -> Result<StepWork, StepError> {
        if self.recovery_turn().await? == StepWork::Ran {
            return Ok(StepWork::Ran);
        }
        if self.sequencer_turn().await? == StepWork::Ran {
            return Ok(StepWork::Ran);
        }
        if self.schedule_turn().await? == StepWork::Ran {
            return Ok(StepWork::Ran);
        }
        if self.wake_up_turn().await? == StepWork::Ran {
            return Ok(StepWork::Ran);
        }
        self.attempt_turn().await
    }

    /// One tick of the scheduler of a worker ([`SchedulerService::tick`], the
    /// tick that the worker's scheduler loop runs): it fires each due slot of
    /// each due schedule by the fire rules of the worker, on the clock of the
    /// database, which is the test clock.
    ///
    /// A schedule that fails to fire is logged by the tick and stays due, as in
    /// a worker's scheduler loop: it does not fail the step.
    ///
    /// Errors: [`StepError::Engine`] when the due scan failed; what the tick
    /// committed stays.
    async fn schedule_turn(&self) -> Result<StepWork, StepError> {
        let scheduler = SchedulerService::new(
            Arc::clone(&self.worker.pool),
            StatementLog::Off,
            Arc::clone(&self.worker.pools),
            SchedulerConfig::default(),
            SchedulerStop::new(),
        )
        .map_err(|error| StepError::Engine {
            stage: "schedule fire pass",
            cause: error.to_string(),
            retryable: false,
        })?
        .with_codec(Some(value_codec_of(self.code.codec())));
        let report = scheduler
            .tick()
            .await
            .map_err(|error| broker_error("schedule fire pass", &error))?;
        Ok(
            match report.slots_fired.saturating_add(report.slots_refused) {
                0 => StepWork::NothingDue,
                _ => StepWork::Ran,
            },
        )
    }

    /// One sequencer pass: moves the pending groups of the feed, as the
    /// sequencer loop of a worker does.
    async fn sequencer_turn(&self) -> Result<StepWork, StepError> {
        let outcome = sequence_once(
            &self.worker.pool,
            StatementLog::Off,
            SequenceBatch::DESIGN,
            SequenceScope::FromTheLastPass,
            Some(&self.worker.pools),
        )
        .await
        .map_err(|error| StepError::Engine {
            stage: "feed sequencer pass",
            cause: error.to_string(),
            retryable: false,
        })?;
        Ok(match outcome {
            SequencerOutcome::Moved { .. } => StepWork::Ran,
            SequencerOutcome::NothingPending
            | SequencerOutcome::AnotherSequencerRuns
            | SequencerOutcome::CounterRowMissing => StepWork::NothingDue,
        })
    }

    /// One recovery turn of the worker, and the end of the attempts that a step
    /// left.
    async fn recovery_turn(&self) -> Result<StepWork, StepError> {
        let never_stopped = tokio_util::sync::CancellationToken::new();
        let report = super::recovery::recovery_turn_without_failed_step(
            self.worker,
            Instant::now(),
            &never_stopped,
        )
        .await
        .map_err(|error| coordinator_error("recovery turn", &error))?;
        let ended = super::recovery::end_left_attempts(self.worker)
            .await
            .map_err(|error| coordinator_error("end of the attempts that a step left", &error))?;
        Ok(
            match super::recovery::report_did_work(&report) || ended > 0 {
                true => StepWork::Ran,
                false => StepWork::NothingDue,
            },
        )
    }

    /// The release of the wake-ups that a step left, then the due wake-up of a
    /// workflow run.
    pub(super) async fn wake_up_turn(&self) -> Result<StepWork, StepError> {
        super::recovery::release_left_wake_ups(self.worker)
            .await
            .map_err(|error| {
                coordinator_error("release of the wake-ups that a step left", &error)
            })?;
        let coordinator = &self.worker.coordinator;
        let modes = [
            ExecutionMode::Isolated,
            ExecutionMode::SharedAsync,
            ExecutionMode::SharedThread,
        ];
        let mut begun = Vec::new();
        let turn = coordinator
            .run_wake_up_claim_turn(&modes, 1, Vec::new(), &self.worker.stop, |wake_up| {
                begun.push(wake_up);
            })
            .await
            .map_err(|error| coordinator_error("wake-up claim", &error))?;
        for claimed in &turn.confirmations {
            // The fresh child of a confirmation is ready at once in this process.
            let kept = coordinator
                .begin_claimed_confirmation(claimed)
                .await
                .map_err(|error| coordinator_error("wake-up confirmation", &error))?;
            if let perennial_core_worker::worker::worker::KeptWakeUpBegin::Begun(wake_up) = kept {
                begun.push(wake_up);
            }
        }
        let did_work = !begun.is_empty() || turn.reconciled_without_dispatch > 0;
        for wake_up in begun {
            self.run_wake_up(wake_up).await?;
        }
        match (turn.end, did_work) {
            (ClaimPassEnd::Failed(failure), _) => Err(StepError::Engine {
                stage: "wake-up claim",
                cause: failure.cause,
                retryable: failure.retryable,
            }),
            (ClaimPassEnd::Complete | ClaimPassEnd::CutAtStop, true) => Ok(StepWork::Ran),
            (ClaimPassEnd::Complete | ClaimPassEnd::CutAtStop, false) => Ok(StepWork::NothingDue),
        }
    }

    async fn run_wake_up(&self, wake_up: PreparedBegunWakeUp) -> Result<(), StepError> {
        let ran = until_the_child_dies(self.run_engine_of(&wake_up)).await;
        match ran {
            Ok(ended) => ended,
            Err(WakeUpChildDied) => {
                self.settle_dead_child_of(wake_up).await;
                Ok(())
            }
        }
    }

    async fn run_engine_of(&self, wake_up: &PreparedBegunWakeUp) -> Result<(), StepError> {
        let begun = begun_of(wake_up);
        match wake_up.form {
            WorkflowForm::Graph => {
                self.run_graph_wake_up(&begun).await;
                Ok(())
            }
            WorkflowForm::DurableFunction => self.run_durable_wake_up(wake_up, &begun).await,
        }
    }

    /// Settles the exit of the child process that died with `wake_up`, as a worker
    /// does: the wake-up was alone in a fresh child, so it counts as a crash of its
    /// run, and the run is quarantined at the crash limit. An end that is not
    /// written is logged by the settlement, and the next step releases the wake-up.
    async fn settle_dead_child_of(&self, wake_up: PreparedBegunWakeUp) {
        let run = wake_up.workflow_run_id;
        let generation = wake_up.claim_generation;
        let lost = child_ended_by_signal();
        let exit = ChildExitReport::new(
            wake_up.execution_mode,
            0,
            trigger_of_loss(&lost),
            Vec::new(),
            vec![WakeUpSlotOccupant {
                workflow_run_id: run,
                stuck: perennial_core_worker::worker::probation::WakeUpStuck::NotStuck,
                own_time_limit_passed: false,
            }],
            &lost,
        );
        let dispatched = Dispatched::default();
        dispatched.wake_ups.keep(wake_up);
        let share = ChildExitReport::wake_up_share_of(&exit, run);
        let settlement =
            settle_wake_up_exit_share(&self.worker.coordinator, &dispatched, &share).await;
        tracing::debug!(workflow_run_id = %run, wake_up_generation = generation, ?settlement, "the child of a wake-up died");
    }

    /// Runs the graph engine for the wake-up `begun`, which writes its end.
    async fn run_graph_wake_up(&self, begun: &BegunWakeUp) {
        let options = GraphWakeUpOptions::default();
        let graphs = graph_registry_of(self.code);
        // Boxed: the future of a wake-up is large, and a debug build keeps a stack slot for it.
        let ended = Box::pin(execute_graph_wake_up(
            &self.worker.pool,
            perennial_core_store::broker::core_rows::StatementLog::Off,
            Some(value_codec_of(self.code.codec()).as_ref()),
            begun,
            &graphs,
            options,
            Some(&self.worker.pools),
        ))
        .await;
        if let Err(error) = ended {
            Box::pin(self.end_failed_engine(begun, &error)).await;
        }
    }

    /// Runs the durable engine for the wake-up `begun`, which writes its end.
    ///
    /// Errors: [`StepError::NoWorkflowCode`] and
    /// [`StepError::WakeUpOverranTimeLimit`].
    async fn run_durable_wake_up(
        &self,
        wake_up: &PreparedBegunWakeUp,
        begun: &BegunWakeUp,
    ) -> Result<(), StepError> {
        let name = wake_up.workflow_name.clone();
        let version = wake_up.workflow_version;
        let Some(durable) =
            code_key_of(&name, version).and_then(|key| self.code.workflows().durable_code(&key))
        else {
            return Err(StepError::NoWorkflowCode { name, version });
        };
        let Some(segment_limit) = self
            .shared
            .boot
            .definitions
            .durable_segment_limit(&name, version)
        else {
            panic!(
                "the durable function '{name}' version {version} has no declared segment limit in \
                 this runtime"
            );
        };
        let options = self.durable_options(segment_limit.as_engine_limit());
        let hosted = HostedCode {
            code: Arc::clone(self.code),
            database_app: database_step_app_database(),
            app_facts: self.app_facts.clone(),
            faults: self.attempt_faults(),
        };
        let run = Box::pin(run_hosted_wake_up(
            Arc::clone(&self.worker.pool),
            perennial_core_store::broker::core_rows::StatementLog::Off,
            begun,
            &options,
            hosted,
            durable.body.as_ref(),
        ));
        let run = run_until_stuck(wake_up.workflow_run_id, &options.run_end, run);
        let report = match run.await? {
            Ok(report) => report,
            Err(error) => {
                Box::pin(self.end_failed_engine(begun, &error)).await;
                return Ok(());
            }
        };
        if let DurableTurnOutcome::WakeUpTimeLimit { .. } = report.outcome {
            return Err(overran_time_limit(wake_up.workflow_run_id));
        }
        Ok(())
    }

    /// Ends the wake-up `begun`, whose engine stopped with `error`, as the seat
    /// of a worker's child does ([`end_failed_wake_up`]): the run is due again,
    /// or it is quarantined. An end that is not written is logged, and the next
    /// step releases the wake-up.
    async fn end_failed_engine(&self, begun: &BegunWakeUp, error: &BrokerError) {
        let worker = self.worker;
        let crash_limit = self.shared.boot.wake_up_crash_limit;
        let failed = FailedWakeUp {
            pool: &worker.pool,
            log: StatementLog::Off,
            begun,
            crash_limit,
            notice_pump: &worker.pools,
        };
        let cause = match end_failed_wake_up(&failed, error).await {
            FailedWakeUpEnd::Settled => return,
            FailedWakeUpEnd::DueAgain(cause) => cause,
        };
        let release = WakeUpCrashRecordRequest {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
            crash_limit,
            failure: WakeUpFailureKind::EngineStopped {
                cause,
                steps_recorded: StepsRecorded::CountFromJournal,
            },
        };
        if let Err(unwritten) =
            record_wake_up_crash_or_quarantine(&worker.pool, StatementLog::Off, &release).await
        {
            tracing::warn!(
                workflow_run_id = %begun.workflow_run_id,
                wake_up_generation = begun.claim_generation,
                error = %unwritten,
                "the end of a failed wake-up was not written ({unwritten}); the next step releases it"
            );
        }
    }

    fn durable_options(&self, max_steps_per_segment: i32) -> DurableRunOptions {
        DurableRunOptions {
            max_steps_per_segment,
            codec: value_codec_of(self.code.codec()),
            wake_up_time_limit: WAKE_UP_TIME_LIMIT,
            phase: perennial_core_durable::host::running_body::wake_up_host::WakeUpPhaseTracker::default(),
            cancel: tokio_util::sync::CancellationToken::new(),
            work_came: perennial_core_durable::host::running_body::wake_up_host::WakeUpWorkBell::default(),
            cancel_grace: WAKE_UP_CANCEL_GRACE,
            notice_pump: Arc::clone(&self.worker.pools),
            registry_cache: Arc::new(perennial_core_durable::durable::registry_cache::DurableRegistryCache::new()),
            step_pool: perennial_core_durable::durable::StepPool::SameAsWakeUp,
            linger: perennial_core_durable::durable::LingerWindow::Closed,
            steps_recorded_before: 0,
            run_end: RunEndNote::default(),
            kept_front: perennial_core_durable::durable::KeptFront::default(),
        }
    }

    /// The claim turn of the worker. An attempt whose begin got no reply comes
    /// first, with the same begin: it may have committed.
    ///
    /// Errors: [`StepError::Engine`] when the claim itself failed.
    async fn claim_turn(&self) -> Result<WorkerClaimTurn, StepError> {
        let worker = self.worker;
        let unanswered = worker.take_unanswered_begins();
        if !unanswered.is_empty() {
            return Ok(worker
                .coordinator
                .begin_claimed_ahead(unanswered, &worker.stop)
                .await);
        }
        let room = BeginRoom::for_direct_modes(1, 1, 1);
        worker
            .coordinator
            .run_claim_turn(&worker.stop, NonZeroUsize::MIN, room)
            .await
            .map_err(|error| coordinator_error("attempt claim", &error))
    }

    /// The due attempt of a task: its claim, its begin, its run and its end.
    ///
    /// Errors: [`StepError::Engine`] of the claim turn, after the step ran what
    /// the turn began and gave back what it did not begin.
    pub(super) async fn attempt_turn(&self) -> Result<StepWork, StepError> {
        let coordinator = &self.worker.coordinator;
        let turn = self.claim_turn().await?;
        self.worker.keep_unanswered_begins(turn.begin_unanswered);
        for unbegun in &turn.unbegun {
            self.release_unbegun(unbegun).await;
        }
        for owed in &turn.ends_before_launch {
            self.end_before_launch(owed).await;
        }
        let mut begun: Vec<BegunForChild> = turn
            .ready_to_dispatch
            .into_iter()
            .map(|dispatchable| BegunForChild {
                attempt: dispatchable.attempt,
                input: dispatchable.input,
            })
            .collect();
        for confirmation in turn.confirmations {
            // The fresh child of a confirmation is ready at once in this process.
            let began = coordinator
                .begin_attempt_confirmation(&confirmation.read)
                .await
                .map_err(|error| confirmation_error(&error))?;
            if let perennial_core_worker::worker::worker::AttemptConfirmationBegin::Begun(attempt) =
                began
            {
                begun.push(BegunForChild {
                    attempt: *attempt,
                    input: confirmation.input.into_bytes(),
                });
            }
        }
        let did_work = !begun.is_empty()
            || !turn.ends_before_launch.is_empty()
            || turn.moved_to_isolated_route > 0
            || !turn.codec_refused_task_run_ids.is_empty()
            || !turn.unreadable_task_run_ids.is_empty()
            || turn.settled_without_dispatch > 0;
        for attempt in begun {
            Box::pin(self.run_attempt(attempt)).await?;
        }
        match (turn.end, did_work) {
            (ClaimPassEnd::Failed(failure), _) => Err(StepError::Engine {
                stage: "attempt claim",
                cause: failure.cause,
                retryable: failure.retryable,
            }),
            (ClaimPassEnd::Complete | ClaimPassEnd::CutAtStop, true) => Ok(StepWork::Ran),
            (ClaimPassEnd::Complete | ClaimPassEnd::CutAtStop, false) => Ok(StepWork::NothingDue),
        }
    }

    /// Releases the claim `unbegun`, which the claim turn did not begin. The
    /// writer logs a release that is not written.
    async fn release_unbegun(&self, unbegun: &UnbegunClaim) {
        let settlement = self
            .worker
            .writer
            .release_unreached(&unbegun.claimed, unbegun.due, unbegun.reason)
            .await;
        unbegun.hold.settled_as(settlement);
    }
}

/// The begun wake-up as the engines take it. Pure.
fn begun_of(wake_up: &PreparedBegunWakeUp) -> BegunWakeUp {
    BegunWakeUp {
        workflow_run_id: wake_up.workflow_run_id,
        retention_class_id: wake_up.retention_class_id,
        worker_id: wake_up.worker_id,
        claim_generation: wake_up.claim_generation,
        began_at: wake_up.began_at,
        run_state: wake_up.run_state,
        workflow_version_id: wake_up.workflow_version_id,
        pending_version_id: wake_up.pending_version_id,
        form: wake_up.form,
        wake_up_placement: wake_up.wake_up_placement,
        wake_up_crash_count: wake_up.wake_up_crash_count,
        wake_up_suspect_count: wake_up.wake_up_suspect_count,
        deadline: wake_up.deadline,
        end_window_ends_at: wake_up.end_window_ends_at,
        had_older_running_defect: wake_up.had_older_running_defect,
        run_trace_id: wake_up.run_trace_id,
        run_span_id: wake_up.run_span_id,
        wake_up_span_id: wake_up.wake_up_span_id,
    }
}

/// The key of a workflow version in the code registry, when its name and
/// version are valid. Pure.
fn code_key_of(name: &str, version: i16) -> Option<WorkflowCodeKey> {
    Some(WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).ok()?,
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(version).ok()?,
    })
}

/// The registry of the graph builders that `code` registers. Pure.
fn graph_registry_of(code: &AppCode) -> GraphBuilderRegistry {
    let mut registry = GraphBuilderRegistry::new();
    for (name, version) in code.workflows().registered_versions() {
        let Some(key) = code_key_of(name, version) else {
            continue;
        };
        if let Some(builder) = code.workflows().graph_builder(&key) {
            registry.register(name, version, builder);
        }
    }
    registry
}

#[cfg(test)]
mod stuck_wake_up_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_wake_up_that_gives_no_end_fails_its_step_as_an_overrun() {
        let run = Uuid::from_u128(7);
        let started = tokio::time::Instant::now();
        let no_end = RunEndNote::default();
        let ended = run_until_stuck(run, &no_end, std::future::pending::<()>()).await;
        assert!(
            matches!(
                ended,
                Err(StepError::WakeUpOverranTimeLimit { workflow_run_id, .. })
                    if workflow_run_id == run
            ),
            "{ended:?}"
        );
        assert!(started.elapsed() >= WAKE_UP_STUCK_AFTER);
    }

    /// The run has its end, and code that its body started never ends: the error
    /// says both.
    #[tokio::test(start_paused = true)]
    async fn code_that_outlives_its_run_fails_the_step_with_an_error_that_names_both() {
        let run = Uuid::from_u128(7);
        let run_end = RunEndNote::default();
        run_end.tell();
        let error = run_until_stuck(run, &run_end, std::future::pending::<()>())
            .await
            .expect_err("the code never ends");
        assert!(
            matches!(
                error,
                StepError::CodeOutlivesItsRun { workflow_run_id, .. } if workflow_run_id == run
            ),
            "{error:?}"
        );
        let text = error.to_string();
        assert!(
            text.contains("has its end") && text.contains("still runs"),
            "{text}"
        );
    }
}
