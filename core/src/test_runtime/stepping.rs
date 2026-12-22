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
//! 5. the due attempt of a task (claim, begin, the stand-in body, the end).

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

use super::bodies::{run_stand_in, AttemptView, StandInFailure, StandInResult, StandIns};
use super::crash::{crash_pending, crash_site};
use super::faults::{AttemptFaults, RuntimeShared};
use super::{CrashPoint, Worker};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::{ExecutionMode, WorkflowForm};
use crate::catalog::{CodeEnum, SeatEndCode};
use crate::client::connect_stage::value_codec_of;
use crate::client::connected::ConnectedScope;
use crate::client::{AttemptApp, AttemptAppFacts, AttemptHandle, Connected, FaultSeam};
use crate::core::lifecycle::AttemptFence;
use crate::core::task::result_blocks::result_over_bound_error;
use crate::core::task::{AttemptLineage, RawTaskResult, RefusedOutcome, RegisteredTask, TaskError};
use crate::core::OperationalCode;
use crate::events::MaxRetries;
use crate::feed::sequencer::{sequence_once, SequenceBatch, SequencerOutcome};
use crate::host::attempt_scope::{with_async_attempt, with_blocking_attempt};
use crate::host::{AppCode, HostedCode, WorkflowCodeKey};
use crate::operations::{CallOrigin, QueuedAttempt};
use crate::refusal::RegisteredName;
use crate::worker::claim_pass::{
    BeginRoom, ClaimPassEnd, PreparedBegunAttempt, PreparedBegunWakeUp, UnbegunClaim,
};
use crate::worker::executor::child_host::{
    with_test_blocking_run_scope, with_test_run_scope, TestRunFacts,
};
use crate::worker::executor::slots::dispatch::RetryPlacement;
use crate::worker::executor::slots::outcome::{compute_retry_delay, ReadEnd};
use crate::worker::executor::slots::{ClaimedTask, Settlement};
use crate::worker::from_manifest::claimed::claimed_task_of;
use crate::worker::probation::{ChildExitTrigger, ChildOccupantFacts};
use crate::worker::scheduler::service::{SchedulerConfig, SchedulerService, SchedulerStop};
use crate::worker::worker::{
    ChildExitInput, ConfirmationBeginError, ExitedOccupant, WorkerCoordinatorError,
};
use crate::workflow_engine::durable::{
    database_step_app_database, run_hosted_wake_up, DurableRunOptions, DurableTurnOutcome,
    RunEndNote,
};
use crate::workflow_engine::graph_runtime::GraphBuilderRegistry;
use crate::workflow_engine::hooks::HookTargetCache;
use crate::workflow_engine::steps::{execute_graph_wake_up, GraphWakeUpOptions};
use crate::workflow_engine::wake_up::{
    is_transient_wake_up_db_error, BegunWakeUp, DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS,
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

/// The text of the end of an attempt whose child died in its body.
const CHILD_DIED_TEXT: &str =
    "Worker child lost: the child process of the test runtime died in the body";

/// The exit signal that the dead child of a test runtime reports.
const CHILD_EXIT_SIGNAL: i32 = 9;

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
    /// A task was begun and the app registers no body for it.
    #[error(
        "the begun task `{task_name}` has no body: the app registers none and no stand-in is set"
    )]
    NoTaskBody { task_name: String },
    /// The fence of a begun attempt is not valid.
    #[error("the fence of the begun attempt of task run {task_run_id} is not valid: {cause}")]
    AttemptFence {
        task_run_id: Uuid,
        cause: crate::core::lifecycle::AttemptFenceError,
    },
    /// A wake-up is of a durable function version that has no body.
    #[error("the durable function `{name}` version {version} has no body in this runtime")]
    NoWorkflowCode { name: String, version: i16 },
    /// The end of an attempt was not written, and no later pass of this
    /// worker writes it: the attempt waits for the reaper. `settlement`
    /// says what the end path settled.
    #[error("the end of task run {task_run_id} was not written ({settlement})")]
    EndNotWritten {
        task_run_id: Uuid,
        settlement: &'static str,
    },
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
            Self::NoTaskBody { .. }
            | Self::AttemptFence { .. }
            | Self::NoWorkflowCode { .. }
            | Self::EndNotWritten { .. }
            | Self::WakeUpOverranTimeLimit { .. }
            | Self::CodeOutlivesItsRun { .. } => false,
        }
    }
}

fn coordinator_error(stage: &'static str, error: &WorkerCoordinatorError) -> StepError {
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

fn broker_error(stage: &'static str, error: &crate::broker::error::BrokerError) -> StepError {
    StepError::Engine {
        stage,
        cause: error.to_string(),
        retryable: is_transient_wake_up_db_error(error),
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
    pub(crate) stand_ins: &'a StandIns,
    /// The code of the app that the runtime runs now.
    pub(crate) code: &'a Arc<AppCode>,
    pub(crate) shared: &'a Arc<RuntimeShared>,
    /// What the `attempt.app` calls of the bodies read of the app.
    pub(crate) app_facts: AttemptAppFacts,
}

impl Stepper<'_> {
    /// Runs one step.
    ///
    /// Errors: [`StepError`]; what the failed stage committed stays.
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

    async fn recovery_turn(&self) -> Result<StepWork, StepError> {
        let never_stopped = tokio_util::sync::CancellationToken::new();
        let report = super::recovery::recovery_turn_without_failed_step(
            self.worker,
            Instant::now(),
            &never_stopped,
        )
        .await
        .map_err(|error| coordinator_error("recovery turn", &error))?;
        Ok(match super::recovery::report_did_work(&report) {
            true => StepWork::Ran,
            false => StepWork::NothingDue,
        })
    }

    async fn wake_up_turn(&self) -> Result<StepWork, StepError> {
        let coordinator = &self.worker.coordinator;
        let modes = [
            ExecutionMode::Isolated,
            ExecutionMode::SharedAsync,
            ExecutionMode::SharedThread,
        ];
        let turn = coordinator
            .run_wake_up_claim_turn(&modes, 1, Vec::new(), &self.worker.stop)
            .await
            .map_err(|error| coordinator_error("wake-up claim", &error))?;
        let mut begun = turn.ready_to_dispatch;
        for claimed in &turn.confirmations {
            // The fresh child of a confirmation is ready at once in this process.
            let kept = coordinator
                .begin_claimed_confirmation(claimed)
                .await
                .map_err(|error| coordinator_error("wake-up confirmation", &error))?;
            if let crate::worker::worker::KeptWakeUpBegin::Begun(wake_up) = kept {
                begun.push(wake_up);
            }
        }
        let did_work = !begun.is_empty() || turn.reconciled_without_dispatch > 0;
        for wake_up in begun {
            self.run_wake_up(wake_up).await?;
        }
        Ok(match did_work {
            true => StepWork::Ran,
            false => StepWork::NothingDue,
        })
    }

    async fn run_wake_up(&self, wake_up: PreparedBegunWakeUp) -> Result<(), StepError> {
        let begun = begun_of(&wake_up);
        match wake_up.form {
            WorkflowForm::Graph => self.run_graph_wake_up(&wake_up, &begun).await,
            WorkflowForm::DurableFunction => self.run_durable_wake_up(&wake_up, &begun).await,
        }
    }

    async fn run_graph_wake_up(
        &self,
        wake_up: &PreparedBegunWakeUp,
        begun: &BegunWakeUp,
    ) -> Result<(), StepError> {
        let options = GraphWakeUpOptions {
            hook_targets: Arc::new(HookTargetCache::new()),
            ..GraphWakeUpOptions::default()
        };
        let graphs = graph_registry_of(self.code);
        // Boxed: the future of a wake-up is large, and a debug build keeps a stack slot for it.
        let outcome = Box::pin(execute_graph_wake_up(
            &self.worker.pool,
            crate::broker::core_rows::StatementLog::Off,
            Some(value_codec_of(self.code.codec()).as_ref()),
            begun,
            &graphs,
            options,
            Some(&self.worker.pools),
        ))
        .await;
        outcome
            .map(|_outcome| ())
            .map_err(|error| broker_error("graph wake-up", &error))
            .inspect_err(|_| {
                tracing::debug!(
                    workflow_run_id = %wake_up.workflow_run_id,
                    wake_up_generation = wake_up.claim_generation,
                    "graph wake-up failed"
                );
            })
    }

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
            crate::broker::core_rows::StatementLog::Off,
            begun,
            &options,
            hosted,
            durable.body.as_ref(),
        ));
        let report = run_until_stuck(wake_up.workflow_run_id, &options.run_end, run)
            .await?
            .map_err(|error| broker_error("durable wake-up", &error))?;
        if let DurableTurnOutcome::WakeUpTimeLimit { .. } = report.outcome {
            return Err(overran_time_limit(wake_up.workflow_run_id));
        }
        Ok(())
    }

    fn durable_options(&self, max_steps_per_segment: i32) -> DurableRunOptions {
        DurableRunOptions {
            max_steps_per_segment,
            codec: value_codec_of(self.code.codec()),
            wake_up_time_limit: WAKE_UP_TIME_LIMIT,
            phase: crate::worker::executor::wake_up_host::WakeUpPhaseTracker::default(),
            cancel: tokio_util::sync::CancellationToken::new(),
            work_came: crate::worker::executor::wake_up_host::WakeUpWorkBell::default(),
            cancel_grace: WAKE_UP_CANCEL_GRACE,
            notice_pump: Arc::clone(&self.worker.pools),
            hook_targets: Arc::new(HookTargetCache::new()),
            registry_cache: Arc::new(
                crate::workflow_engine::durable::registry_cache::DurableRegistryCache::new(),
            ),
            linger: crate::workflow_engine::durable::LingerWindow::Closed,
            steps_recorded_before: 0,
            run_end: RunEndNote::default(),
        }
    }

    async fn attempt_turn(&self) -> Result<StepWork, StepError> {
        let coordinator = &self.worker.coordinator;
        let room = BeginRoom::for_direct_modes(1, 1, 1);
        let turn = coordinator
            .run_claim_turn(&self.worker.stop, NonZeroUsize::MIN, room)
            .await
            .map_err(|error| coordinator_error("attempt claim", &error))?;
        if let ClaimPassEnd::Failed(failure) = turn.end {
            return Err(StepError::Engine {
                stage: "attempt claim",
                cause: failure.cause,
                retryable: failure.retryable,
            });
        }
        for unbegun in &turn.unbegun {
            self.release_unbegun(unbegun).await?;
        }
        let mut begun: Vec<PreparedBegunAttempt> = turn
            .ready_to_dispatch
            .into_iter()
            .map(|dispatchable| dispatchable.attempt)
            .collect();
        for confirmation in &turn.confirmations {
            // The fresh child of a confirmation is ready at once in this process.
            let began = coordinator
                .begin_attempt_confirmation(confirmation)
                .await
                .map_err(|error| confirmation_error(&error))?;
            if let crate::worker::worker::AttemptConfirmationBegin::Begun(attempt) = began {
                begun.push(*attempt);
            }
        }
        let did_work = !begun.is_empty()
            || !turn.erased_input_settled.is_empty()
            || !turn.stopped_before_launch_settled.is_empty()
            || !turn.codec_refused_task_run_ids.is_empty();
        for attempt in begun {
            self.run_attempt(attempt).await?;
        }
        Ok(match did_work {
            true => StepWork::Ran,
            false => StepWork::NothingDue,
        })
    }

    /// Releases the claim `unbegun`, which the claim turn did not begin.
    async fn release_unbegun(&self, unbegun: &UnbegunClaim) -> Result<(), StepError> {
        let settlement = self
            .worker
            .writer
            .release_unreached(&unbegun.claimed, unbegun.due)
            .await;
        unbegun.hold.settled_as(settlement);
        match unwritten(settlement) {
            None => Ok(()),
            Some(settlement) => Err(StepError::EndNotWritten {
                task_run_id: unbegun.claimed.task_run_id,
                settlement,
            }),
        }
    }

    async fn run_attempt(&self, attempt: PreparedBegunAttempt) -> Result<(), StepError> {
        let task = claimed_task_of(&attempt, &self.worker.queue_names);
        if crash_pending(CrashPoint::ChildProcessDiesInBody) {
            return self.settle_dead_child(&attempt, &task).await;
        }
        let handle = self.attempt_handle(&attempt)?;
        let view = view_of(&attempt);
        let result = match self.stand_ins.task(&attempt.task_name) {
            Some(stand_in) => run_stand_in(stand_in, handle, view).await,
            None => self.run_registered_body(handle, &view).await?,
        };
        let read = read_end_of(&task, result);
        crash_site(CrashPoint::BeforeEndCommit);
        let settlement = self.worker.writer.write_end(&task, read).await;
        attempt.hold.settled_as(settlement);
        if let Some(settlement) = unwritten(settlement) {
            return Err(StepError::EndNotWritten {
                task_run_id: attempt.task_run_id,
                settlement,
            });
        }
        crash_site(CrashPoint::AfterEndCommit);
        Ok(())
    }

    /// The fault seam of the attempt of a body, queued or inline: the lost
    /// reply of the runtime.
    fn attempt_faults(&self) -> FaultSeam {
        FaultSeam::TestRuntime(Arc::new(AttemptFaults {
            shared: Arc::clone(self.shared),
        }))
    }

    /// The handle of the body of `attempt`: its fence, a direct path on the
    /// pools of the in-process worker, and the lost reply of the runtime.
    fn attempt_handle(&self, attempt: &PreparedBegunAttempt) -> Result<AttemptHandle, StepError> {
        let fence = AttemptFence::new(
            attempt.task_run_id,
            attempt.claim_generation,
            attempt.worker_id,
            attempt.attempt,
        )
        .map_err(|cause| StepError::AttemptFence {
            task_run_id: attempt.task_run_id,
            cause,
        })?;
        let connected = Arc::new(Connected::new(
            ConnectedScope::WakeUpChild {
                pools: Arc::clone(&self.worker.pools),
                log: StatementLog::Off,
            },
            value_codec_of(self.code.codec()),
            0,
        ));
        Ok(AttemptHandle::direct(
            CallOrigin::Attempt(QueuedAttempt {
                fence,
                tree_root: attempt.tree_root,
            }),
            connected,
            self.attempt_faults(),
        )
        .serving_app(AttemptApp::OfClient(self.app_facts.clone())))
    }

    /// Runs the body that the app registers for the task of `view`, with
    /// `handle` in the scope of the body.
    ///
    /// Errors: [`StepError::NoTaskBody`] when the app registers no body.
    async fn run_registered_body(
        &self,
        handle: AttemptHandle,
        view: &AttemptView,
    ) -> Result<StandInResult, StepError> {
        let Some(task) = self.code.tasks().get(&view.task_name) else {
            return Err(StepError::NoTaskBody {
                task_name: view.task_name.clone(),
            });
        };
        Ok(run_registered_task(task.clone(), handle, view).await)
    }

    /// Settles the exit of the child that died in the body of `attempt`, by
    /// the production settlement of a child exit.
    async fn settle_dead_child(
        &self,
        attempt: &PreparedBegunAttempt,
        task: &ClaimedTask,
    ) -> Result<(), StepError> {
        let exit_facts = crate::core::lifecycle::ExitFacts::new(
            crate::catalog::ChildProcessExitKind::OsSignal,
            Some(CHILD_EXIT_SIGNAL),
        )
        .map_err(|error| StepError::Engine {
            stage: "exit facts of the dead child",
            cause: error.to_string(),
            retryable: false,
        })?;
        let occupant = ExitedOccupant {
            facts: ChildOccupantFacts {
                task_run_id: attempt.task_run_id,
                task_name_id: attempt.task_name_id,
                task_name: attempt.task_name.clone(),
                attempt: attempt.attempt,
                max_attempts: attempt.max_attempts,
                current_suspect_count: u8::try_from(attempt.suspect_count).unwrap_or(0),
                is_stuck: false,
                is_stop_requested: false,
                own_timeout_passed: false,
            },
            attempt: attempt.clone(),
            task: task.clone(),
        };
        let occupants = [occupant];
        let _settlement = self
            .worker
            .coordinator
            .settle_child_exit(&ChildExitInput {
                execution_mode: attempt.execution_mode,
                occupants_done: 0,
                trigger: ChildExitTrigger::UnexpectedDeath { exit_facts },
                occupants: &occupants,
                wake_ups: &[],
                loss: CHILD_DIED_TEXT,
                blocked_loop: None,
            })
            .await;
        Ok(())
    }
}

/// The text of a settlement that left the end unwritten, or none when the end
/// is written or its row is no longer this worker's. Pure.
fn unwritten(settlement: Settlement) -> Option<&'static str> {
    match settlement {
        Settlement::Written(_) | Settlement::NotHeld | Settlement::RecordedByCancel => None,
        Settlement::LeftToRecovery => Some("left to recovery"),
        Settlement::EndWriteSpanEnded(_) => Some("the end was held past the self-stop bound"),
        Settlement::EndBatcherClosed(_) => Some("the end batcher is closed"),
        Settlement::HeldEndsAtBound => Some("the held end store is full"),
        Settlement::WriteFailed => Some("the database refused the end"),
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

/// What a stand-in body sees of `attempt`. Pure.
fn view_of(attempt: &PreparedBegunAttempt) -> AttemptView {
    AttemptView {
        task_run_id: attempt.task_run_id,
        task_name: attempt.task_name.clone(),
        attempt: attempt.attempt,
        max_attempts: attempt.max_attempts,
        workflow_run_id: attempt.workflow_run_id,
        retention_class_id: attempt.retention_class_id,
        input: attempt.decoded_input.clone().unwrap_or_default(),
        rerun_epoch: attempt.lineage.rerun_epoch(),
        origin: attempt.lineage.origin().clone(),
        root_origin: attempt.lineage.root_origin().clone(),
        operation_key: attempt
            .rerun_root_task_run_id
            .unwrap_or(attempt.task_run_id),
    }
}

/// Runs the registered body of a task as the child host runs it: the body
/// gets the attempt in its scope, and a panic of the body is an unhandled
/// exception of the attempt.
async fn run_registered_task(
    task: RegisteredTask,
    handle: AttemptHandle,
    view: &AttemptView,
) -> StandInResult {
    let input = view.input.clone();
    let facts = test_run_facts_of(view);
    let raw = match task {
        RegisteredTask::Async { task, .. } => {
            let run = with_test_run_scope(
                facts,
                with_async_attempt(handle, async move { task.execute(&input).await }),
            );
            crate::caught_future::caught(run).await
        }
        RegisteredTask::Blocking { task, .. } => {
            let joined = tokio::task::spawn_blocking(move || {
                with_test_blocking_run_scope(facts, || {
                    with_blocking_attempt(handle, || task.execute(&input))
                })
            })
            .await;
            joined.map_err(|failed| crate::caught_future::Panicked(failed.to_string()))
        }
    };
    match raw {
        Ok(result) => stand_in_result_of(&view.task_name, result),
        Err(panicked) => StandInResult::Failed(StandInFailure {
            error_code: OperationalCode::UnhandledException.wire_value().to_owned(),
            error_message: Some(panicked.0),
            error_data: None,
        }),
    }
}

/// The facts of the run of `view` that its body reads in the scope of the
/// test run: the attempt, the retry budget, the retention class and the
/// lineage (rerun epoch, origin, root origin and operation chain) of its
/// row. Pure.
///
/// A view that holds a number outside its bound is a defect of the claim
/// that built it: the claim checked the number when it read the row.
fn test_run_facts_of(view: &AttemptView) -> TestRunFacts {
    let attempt = view.attempt_number();
    let max_retries = u32::try_from(view.max_attempts.saturating_sub(1))
        .ok()
        .and_then(|retries| MaxRetries::try_from(retries).ok())
        .expect("the claimed retry budget is inside its bound");
    let lineage = AttemptLineage::new(
        view.rerun_epoch,
        view.origin.clone(),
        view.root_origin.clone(),
    );
    TestRunFacts::new(view.task_run_id, attempt, max_retries)
        .of_runtime_run(view.retention_class_id)
        .in_lineage(view.operation_key, lineage)
}

/// The result of the body of the task `task_name` in the terms of a stand-in
/// result. A result above the bound of a result value fails with the error that
/// the child host stores for it. Pure.
fn stand_in_result_of(task_name: &str, result: RawTaskResult) -> StandInResult {
    let above_the_bound =
        || failed_as_a_stand_in(result_over_bound_error(task_name, &RefusedOutcome::Value));
    match result {
        RawTaskResult::Ok(blocks) if blocks.is_above_the_result_bound() => above_the_bound(),
        RawTaskResult::Ok(blocks) => StandInResult::Completed(blocks.into_vec()),
        RawTaskResult::OverBound(_over) => above_the_bound(),
        RawTaskResult::StopRequested => StandInResult::StopRequested,
        RawTaskResult::Err(error) => failed_as_a_stand_in(error),
    }
}

/// The error of a body in the terms of a stand-in result. Pure.
fn failed_as_a_stand_in(error: TaskError) -> StandInResult {
    StandInResult::Failed(StandInFailure {
        error_code: error.error_code.to_string(),
        error_data: error
            .data
            .as_ref()
            .map(|data| data.get().as_bytes().to_vec()),
        error_message: error.message,
    })
}

/// The key of a workflow version in the code registry, when its name and
/// version are valid. Pure.
fn code_key_of(name: &str, version: i16) -> Option<WorkflowCodeKey> {
    Some(WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).ok()?,
        version: crate::core::workflow::WorkflowVersionNumber::new(version).ok()?,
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

/// The end that the production end path writes for a stand-in result,
/// with the retry that the stored retry policy of `task` admits. Pure but
/// for the jitter of the policy.
fn read_end_of(task: &ClaimedTask, result: StandInResult) -> ReadEnd {
    let StandInFailure {
        error_code,
        error_message,
        error_data,
    } = match result {
        StandInResult::Completed(result_bytes) => return ReadEnd::Completed { result_bytes },
        StandInResult::Failed(failure) => failure,
        // A test runtime stops no queued attempt.
        StandInResult::StopRequested => stopped_with_no_request(),
    };
    ReadEnd::Failed {
        seat_end: SeatEndCode::BodyEnded,
        exit_facts: None,
        retry_delay: compute_retry_delay(task, Some(&error_code)),
        error_code,
        error_message,
        error_data,
        retry_placement: RetryPlacement::SameClass,
    }
}

/// The failure of a body that returned a stop request, when none reached its
/// run. Pure.
fn stopped_with_no_request() -> StandInFailure {
    StandInFailure {
        error_code: OperationalCode::UnhandledException.wire_value().to_owned(),
        error_message: Some(
            "the body returned StopRequested, and no stop request reached its run".to_owned(),
        ),
        error_data: None,
    }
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

#[cfg(test)]
mod stand_in_result_tests {
    use super::*;
    use crate::core::task::{ResultBlocks, MAX_RESULT_VALUE_BYTES};

    /// The error of a result above the bound of a result value has its code,
    /// its message and its data, as the child host stores it.
    #[test]
    fn a_result_above_the_bound_fails_with_the_whole_error_of_the_child_host() {
        let refused = ResultBlocks::with_bound(4)
            .append(b"12345")
            .expect_err("the output is above the bound of its blocks");

        let ended = stand_in_result_of("work.print", RawTaskResult::OverBound(refused));

        let StandInResult::Failed(failure) = ended else {
            panic!("the body fails: {ended:?}")
        };
        assert_eq!(failure.error_code, "WORKER_SERIALIZATION_ERROR");
        assert_eq!(
            failure.error_message,
            Some(format!(
                "the result is above the {MAX_RESULT_VALUE_BYTES} byte bound"
            ))
        );
        let data: serde_json::Value =
            serde_json::from_slice(&failure.error_data.expect("the error names the bound"))
                .expect("the data is JSON");
        assert_eq!(
            data,
            serde_json::json!({
                "task_name": "work.print",
                "result_bytes_above": MAX_RESULT_VALUE_BYTES,
                "refused_outcome": "value",
            })
        );
    }
}
