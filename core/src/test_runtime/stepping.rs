//! One step of a test runtime: the due work that the in-process worker
//! takes next, through the production engine.
//!
//! A step runs, in this order, and ends at the first that did work:
//! 1. the recovery turn of the coordinator (the reaper, the lease, deadline
//!    and arrival passes, the relay of held commands);
//! 2. the due wake-up of a workflow run (claim, begin, the durable or graph
//!    engine);
//! 3. the due attempt of a task (claim, begin, the stand-in body, the end).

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

use super::bodies::{
    AttemptView, RuntimeEnvironment, StandInFailure, StandInResult, StandIns, TaskStandIn,
    WorkflowCode,
};
use super::crash::{crash_pending, crash_site};
use super::{CrashPoint, Worker};
use crate::broker::registries::{ExecutionMode, SegmentLimit, WorkflowForm};
use crate::catalog::SeatEndCode;
use crate::core::value_codec::NoValueCodec;
use crate::events::RunTrace;
use crate::telemetry::trace_carrier::StoredTraceId;
use crate::worker::claim_pass::{BeginRoom, PreparedBegunAttempt, PreparedBegunWakeUp};
use crate::worker::executor::slots::dispatch::RetryPlacement;
use crate::worker::executor::slots::outcome::{compute_retry_delay, ReadEnd};
use crate::worker::executor::slots::{
    ClaimedTask, ExecutionClass, RetryFacts, Settlement, TaskOrigin,
};
use crate::worker::from_manifest::AppDefinitions;
use crate::worker::probation::{ChildExitTrigger, ChildOccupantFacts};
use crate::worker::retry::read_stored_options;
use crate::worker::worker::{ChildExitInput, ExitedOccupant, WorkerCoordinatorError};
use crate::workflow_engine::durable::{run_durable_wake_up, DurableRunOptions, DurableTurnOutcome};
use crate::workflow_engine::hooks::HookTargetCache;
use crate::workflow_engine::steps::{execute_graph_wake_up, GraphWakeUpOptions};
use crate::workflow_engine::wake_up::{is_transient_wake_up_db_error, BegunWakeUp};

/// The wake-up time limit that the durable engine gets in a runtime.
const WAKE_UP_TIME_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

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
    /// A task was begun and has no stand-in body.
    #[error("the begun task `{task_name}` has no stand-in body in this runtime")]
    NoStandIn { task_name: String },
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
}

impl StepError {
    /// Whether the condition may clear on its own.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Engine { retryable, .. } => *retryable,
            Self::NoStandIn { .. }
            | Self::NoWorkflowCode { .. }
            | Self::EndNotWritten { .. }
            | Self::WakeUpOverranTimeLimit { .. } => false,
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

fn broker_error(stage: &'static str, error: &crate::broker::error::BrokerError) -> StepError {
    StepError::Engine {
        stage,
        cause: error.to_string(),
        retryable: is_transient_wake_up_db_error(error),
    }
}

/// What a step needs of its runtime.
pub(crate) struct Stepper<'a> {
    pub(crate) worker: &'a Worker,
    pub(crate) stand_ins: &'a StandIns,
    pub(crate) code: &'a WorkflowCode,
    pub(crate) environment: &'a RuntimeEnvironment,
    pub(crate) definitions: &'a AppDefinitions,
}

impl Stepper<'_> {
    /// Runs one step.
    ///
    /// Errors: [`StepError`]; what the failed stage committed stays.
    pub(crate) async fn step(&self) -> Result<StepWork, StepError> {
        if self.recovery_turn().await? == StepWork::Ran {
            return Ok(StepWork::Ran);
        }
        if self.wake_up_turn().await? == StepWork::Ran {
            return Ok(StepWork::Ran);
        }
        self.attempt_turn().await
    }

    async fn recovery_turn(&self) -> Result<StepWork, StepError> {
        let report = self
            .worker
            .coordinator
            .run_recovery_turn(Instant::now())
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
            .run_wake_up_claim_turn(&modes, 1, &self.worker.stop)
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
        // Boxed: the future of a wake-up is large, and a debug build keeps a stack slot for it.
        let outcome = Box::pin(execute_graph_wake_up(
            &self.worker.pool,
            crate::broker::core_rows::StatementLog::Off,
            Some(&NoValueCodec),
            begun,
            self.code.graphs(),
            options,
            Some(&self.worker.pools),
        ))
        .await;
        outcome
            .map(|_outcome| ())
            .map_err(|error| broker_error("graph wake-up", &error))
            .inspect_err(
                |_| tracing::debug!(run = %wake_up.workflow_run_id, "graph wake-up failed"),
            )
    }

    async fn run_durable_wake_up(
        &self,
        wake_up: &PreparedBegunWakeUp,
        begun: &BegunWakeUp,
    ) -> Result<(), StepError> {
        let name = wake_up.workflow_name.clone();
        let version = wake_up.workflow_version;
        let Some(body) = self.code.durable_body(&name, version) else {
            return Err(StepError::NoWorkflowCode { name, version });
        };
        let options = self.durable_options(&name, version);
        let environment = self.environment.clone();
        let report = run_durable_wake_up(
            Arc::clone(&self.worker.pool),
            crate::broker::core_rows::StatementLog::Off,
            begun,
            &options,
            move |ctx| body(ctx, environment),
        )
        .await
        .map_err(|error| broker_error("durable wake-up", &error))?;
        if let DurableTurnOutcome::WakeUpTimeLimit { .. } = report.outcome {
            return Err(StepError::WakeUpOverranTimeLimit {
                workflow_run_id: wake_up.workflow_run_id,
                limit: WAKE_UP_TIME_LIMIT,
            });
        }
        Ok(())
    }

    fn durable_options(&self, name: &str, version: i16) -> DurableRunOptions {
        DurableRunOptions {
            max_steps_per_segment: segment_limit_of(self.definitions, name, version),
            codec: Arc::new(NoValueCodec),
            wake_up_time_limit: WAKE_UP_TIME_LIMIT,
            phase: crate::worker::executor::wake_up_host::WakeUpPhaseTracker::default(),
            cancel: tokio_util::sync::CancellationToken::new(),
            notice_pump: Arc::clone(&self.worker.pools),
            hook_targets: Arc::new(HookTargetCache::new()),
            linger: crate::workflow_engine::durable::LingerWindow::Closed,
            steps_recorded_before: 0,
        }
    }

    async fn attempt_turn(&self) -> Result<StepWork, StepError> {
        let coordinator = &self.worker.coordinator;
        let room = BeginRoom {
            isolated: 1,
            shared_async: 1,
            shared_thread: 1,
        };
        let turn = coordinator
            .run_claim_turn(&self.worker.stop, NonZeroUsize::MIN, room)
            .await
            .map_err(|error| coordinator_error("attempt claim", &error))?;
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
                .map_err(|error| coordinator_error("attempt confirmation", &error))?;
            if let crate::worker::worker::AttemptConfirmationBegin::Begun(attempt) = began {
                begun.push(attempt);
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

    async fn run_attempt(&self, attempt: PreparedBegunAttempt) -> Result<(), StepError> {
        let task = claimed_task_of(&attempt, &self.worker.queue_names);
        if crash_pending(CrashPoint::ChildProcessDiesInBody) {
            return self.settle_dead_child(&attempt, &task).await;
        }
        let Some(stand_in) = self.stand_ins.task(&attempt.task_name) else {
            return Err(StepError::NoStandIn {
                task_name: attempt.task_name.clone(),
            });
        };
        let view = view_of(&attempt);
        let result = run_stand_in(stand_in, view).await;
        let read = read_end_of(&task, result);
        crash_site(CrashPoint::BeforeEndCommit);
        let settlement = self.worker.writer.write_end(&task, read).await;
        if let Some(settlement) = unwritten(settlement) {
            return Err(StepError::EndNotWritten {
                task_run_id: attempt.task_run_id,
                settlement,
            });
        }
        crash_site(CrashPoint::AfterEndCommit);
        Ok(())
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
        input: attempt.decoded_input.clone().unwrap_or_default(),
    }
}

/// Runs the stand-in body: an async body on this task, a blocking body on a
/// thread of the blocking pool.
async fn run_stand_in(stand_in: TaskStandIn, view: AttemptView) -> StandInResult {
    match stand_in {
        TaskStandIn::Async(body) => body(view).await,
        TaskStandIn::Blocking(body) => {
            match tokio::task::spawn_blocking(move || body(view)).await {
                Ok(result) => result,
                Err(joined) => std::panic::resume_unwind(joined.into_panic()),
            }
        }
    }
}

/// The end that the production end path writes for a stand-in result,
/// with the retry that the stored retry policy of `task` admits. Pure but
/// for the jitter of the policy.
fn read_end_of(task: &ClaimedTask, result: StandInResult) -> ReadEnd {
    match result {
        StandInResult::Completed(result_bytes) => ReadEnd::Completed { result_bytes },
        StandInResult::Failed(StandInFailure {
            error_code,
            error_message,
            error_data,
        }) => ReadEnd::Failed {
            seat_end: SeatEndCode::BodyEnded,
            exit_facts: None,
            retry_delay: compute_retry_delay(task, Some(&error_code)),
            error_code,
            error_message: error_message.unwrap_or_default(),
            error_data,
            retry_placement: RetryPlacement::SameClass,
        },
    }
}

/// The claimed task of `attempt`. Pure.
fn claimed_task_of(
    attempt: &PreparedBegunAttempt,
    queue_names: &std::collections::HashMap<i16, String>,
) -> ClaimedTask {
    let queue_name = match queue_names.get(&attempt.queue_id) {
        Some(name) => name.clone(),
        None => panic!(
            "the begun attempt of task run {} names queue id {}, which the runtime did not register",
            attempt.task_run_id, attempt.queue_id
        ),
    };
    ClaimedTask {
        task_id: attempt.task_run_id,
        task_name: attempt.task_name.clone(),
        queue_name,
        claimed_at: attempt.claimed_at,
        claim_generation: attempt.claim_generation,
        begun_at: attempt.begun_at,
        retention_class_id: attempt.retention_class_id,
        origin: attempt.origin,
        execution: match attempt.execution_mode {
            ExecutionMode::Isolated => ExecutionClass::Isolated,
            ExecutionMode::SharedAsync => ExecutionClass::SharedAsync,
            ExecutionMode::SharedThread => ExecutionClass::SharedThread,
        },
        task_origin: match attempt.workflow_run_id {
            Some(_) => TaskOrigin::GraphNode,
            None => TaskOrigin::Plain,
        },
        retry: RetryFacts {
            retry_count: i32::from(attempt.attempt) - 1,
            max_retries: i32::from(attempt.max_attempts) - 1,
        },
        options: match std::str::from_utf8(&attempt.options_encoded) {
            Ok(text) => read_stored_options(Some(text)),
            Err(refused) => crate::worker::retry::StoredOptions::Unreadable {
                reason: format!("stored task_options are not UTF-8 text: {refused}"),
            },
        },
        trace: RunTrace::NoCarrier,
        trace_id: match attempt.trace_id {
            Some(trace_id) => StoredTraceId::TraceId(*trace_id.as_bytes()),
            None => StoredTraceId::NoTraceId,
        },
    }
}

/// The step limit of one segment of the durable function version: the
/// declared limit, or the engine default for a version that declares none.
/// Pure.
pub(crate) fn segment_limit_of(definitions: &AppDefinitions, name: &str, version: i16) -> i32 {
    definitions
        .workflow_versions
        .iter()
        .find(|declared| declared.workflow_name == name && declared.version == version)
        .and_then(|declared| match declared.segment_limit {
            SegmentLimit::Steps(limit) => Some(limit.as_engine_limit()),
            SegmentLimit::NoSegments => None,
        })
        .unwrap_or(crate::core::defaults::DEFAULT_MAX_STEPS_PER_SEGMENT as i32)
}
