//! The run of one begun attempt of a test runtime, by the code of a worker:
//! its body runs on a child in this process ([`InProcessSlots`]), with the
//! route, the timeout, the stop request, the cancel grace, the end path and
//! the calls of a worker's child, and the end path of a worker writes its end.
//!
//! The runtime gives its own only to the calls of the body: the lost reply that
//! a test armed. A stand-in of a test is behind the registered body
//! ([`super::bodies::overridable_task`]).
//!
//! The ending of a workflow run stops the running steps of the run in a
//! wake-up. A worker runs that wake-up beside the body of the step, and this
//! runtime does it too ([`Stepper::beside_the_ending_of`]).
//!
//! An end that is not written is no error of the step: it is logged, and the
//! next step ends the attempt ([`super::recovery::end_left_attempts`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::crash::{crash_pending, crash_site};
use super::faults::AttemptFaults;
use super::stepping::{broker_error, StepError, Stepper};
use super::CrashPoint;
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::client::connect_stage::value_codec_of;
use crate::client::connected::ConnectedScope;
use crate::client::{AttemptApp, Connected, FaultSeam};
use crate::db::{CheckoutClass, ParameterType, TypedStatement};
use crate::worker::cancel_router::PoolAttemptStopPoller;
use crate::worker::claim_pass::PreparedBegunAttempt;
use crate::worker::executor::slots::child_exit::{trigger_of_loss, SlotOccupant};
use crate::worker::executor::slots::in_process::{
    child_ended_by_signal, ChildNotStarted, InProcessAttempt,
};
use crate::worker::executor::slots::{
    AttemptEnd, ChildExitReport, Claimed, ClaimedTask, NotRunCause, Settlement,
};
use crate::worker::executor::supervisor::{AttemptCalls, WorkerAttemptCalls};
use crate::worker::from_manifest::child_exits::{settle_exit_share, Dispatched, DispatchedAttempt};
use crate::worker::from_manifest::claimed::{child_run_of, ChildRun};
use crate::worker::from_manifest::log_settlement;
use crate::worker::worker::{EndBeforeLaunch, NoLaunchCause};

/// How often the runtime reads whether the workflow run of a running body is
/// ending. Engine tuning: a longer time only stops the body later.
const ENDING_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// One row when the workflow run is ending (`ENDING` is state 4).
static WORKFLOW_RUN_IS_ENDING: TypedStatement = TypedStatement::new(
    "test_runtime_workflow_run_is_ending",
    "SELECT 1 FROM horsies.horsies_workflow_runs WHERE id = $1 AND state = 4",
    &[ParameterType::Uuid],
);

impl Stepper<'_> {
    /// Runs the begun attempt `attempt` to its end, and writes the end.
    ///
    /// Errors: [`StepError::Engine`] when no child started.
    pub(super) async fn run_attempt(&self, attempt: PreparedBegunAttempt) -> Result<(), StepError> {
        let task_run_id = attempt.task_run_id;
        let claimed = match child_run_of(&attempt, input_of(&attempt), &self.worker.queue_names) {
            ChildRun::Ready(claimed) => *claimed,
            ChildRun::InputNotText => {
                self.end_before_launch(&EndBeforeLaunch {
                    attempt,
                    cause: NoLaunchCause::InputNotText,
                })
                .await;
                return Ok(());
            }
        };
        let task = claimed.task.clone();
        let dispatched = Dispatched::default();
        dispatched.attempts.keep(DispatchedAttempt {
            attempt: attempt.clone(),
            task: task.clone(),
        });
        let child_dies = crash_pending(CrashPoint::ChildProcessDiesInBody);
        let of_body = self.end_of_body(&attempt, claimed).await?;
        // The body ran to its end first: a child that dies takes back no effect of
        // its body, and the next attempt makes each one again.
        let end = match child_dies {
            true => end_of_dead_child(&task),
            false => of_body,
        };
        crash_site(CrashPoint::BeforeEndCommit);
        let settlement = match end {
            AttemptEnd::LostWithChild(share) => {
                let (settlement, _decision) =
                    settle_exit_share(&self.worker.coordinator, &dispatched, &share).await;
                settlement
            }
            own @ (AttemptEnd::NotDispatched(_)
            | AttemptEnd::Result { .. }
            | AttemptEnd::TimedOut { .. }
            | AttemptEnd::EndUnknown { .. }
            | AttemptEnd::ReleasedAtDrain { .. }
            | AttemptEnd::Cancelled(_)
            | AttemptEnd::ClaimLost(_)
            | AttemptEnd::NotBegun) => self.worker.writer.settle(&task, own).await,
        };
        dispatched.attempts.forget(task_run_id, settlement);
        log_settlement(&task, settlement);
        if has_ended(settlement) {
            crash_site(CrashPoint::AfterEndCommit);
        }
        Ok(())
    }

    /// Writes the end of `owed`, a begun attempt that no child runs.
    pub(super) async fn end_before_launch(&self, owed: &EndBeforeLaunch) {
        if let Err(error) = self.worker.coordinator.settle_before_launch(owed).await {
            let log = owed.attempt.log();
            tracing::error!(
                task_run_id = %owed.attempt.task_run_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                cause = ?owed.cause,
                %error,
                "the end of an attempt that no child runs was not written: {error}"
            );
        }
    }

    /// Runs the body of `attempt` on a child, and gives the end of the attempt.
    ///
    /// Errors: [`StepError::Engine`] when the child did not start: no body ran,
    /// and the attempt is released, as by a worker. As
    /// [`Self::beside_the_ending_of`] too.
    async fn end_of_body(
        &self,
        attempt: &PreparedBegunAttempt,
        claimed: Claimed,
    ) -> Result<AttemptEnd, StepError> {
        let task = claimed.task.clone();
        let run = InProcessAttempt {
            claimed,
            code: Arc::clone(self.code),
            worker_id: attempt.worker_id,
            calls: self.calls_of_bodies(),
        };
        let stops = PoolAttemptStopPoller {
            pool: Arc::clone(&self.worker.pool),
            log: StatementLog::Off,
            worker_id: attempt.worker_id,
        };
        let body = self.worker.slots.run(run, Arc::new(stops));
        let ended = match attempt.workflow_run_id {
            Some(run) => self.beside_the_ending_of(run, body).await?,
            None => body.await,
        };
        match ended {
            Ok(end) => Ok(end),
            Err(not_started) => Err(self
                .release_without_child(attempt, &task, &not_started)
                .await),
        }
    }

    /// Awaits `body`, the body of a step of the workflow run `run`. While the
    /// workflow run is ending, a due wake-up runs beside the body: the wake-up of
    /// the ending asks the running steps to stop, and the body can wait for that.
    ///
    /// Errors: [`StepError`] of the read of the workflow run or of the wake-up. The
    /// body is ended then, and the next step ends its attempt.
    async fn beside_the_ending_of<T>(
        &self,
        run: Uuid,
        body: impl Future<Output = T>,
    ) -> Result<T, StepError> {
        let mut body = std::pin::pin!(body);
        loop {
            tokio::select! {
                biased;
                ended = &mut body => return Ok(ended),
                () = tokio::time::sleep(ENDING_POLL_INTERVAL) => {}
            }
            if self.is_ending(run).await? {
                // Boxed: the future of a wake-up is large.
                let _work = Box::pin(self.wake_up_turn()).await?;
            }
        }
    }

    /// Whether the workflow run `run` is ending now.
    ///
    /// Errors: [`StepError::Engine`] when the read failed.
    async fn is_ending(&self, run: Uuid) -> Result<bool, StepError> {
        let pool = &self.worker.pool;
        let rows = pool
            .query(
                CheckoutClass::Reserved,
                &WORKFLOW_RUN_IS_ENDING.bind().value(&run).finish(),
                pool.worker_parent_work_deadline(),
            )
            .await
            .map_err(|failure| {
                broker_error("read of an ending", &BrokerError::Statement(failure))
            })?;
        Ok(!rows.is_empty())
    }

    /// Releases `attempt`, which got no child, as a worker does; answers the
    /// error of the step.
    async fn release_without_child(
        &self,
        attempt: &PreparedBegunAttempt,
        task: &ClaimedTask,
        not_started: &ChildNotStarted,
    ) -> StepError {
        let end = AttemptEnd::NotDispatched(NotRunCause::PoolFailed);
        let settlement = self.worker.writer.settle(task, end).await;
        attempt.hold.settled_as(settlement);
        StepError::Engine {
            stage: "start of the child of an attempt",
            cause: not_started.to_string(),
            retryable: false,
        }
    }

    /// The fault seam of the attempt of a body, queued or inline: the lost
    /// reply of the runtime.
    pub(super) fn attempt_faults(&self) -> FaultSeam {
        FaultSeam::TestRuntime(Arc::new(AttemptFaults {
            shared: Arc::clone(self.shared),
        }))
    }

    /// What runs the calls of a body: the runner of a worker parent on the
    /// pools of the in-process worker, with the lost reply of the runtime.
    fn calls_of_bodies(&self) -> Arc<dyn AttemptCalls> {
        let pools = &self.worker.pools;
        let connected = Connected::new(
            ConnectedScope::WorkerParent {
                pools: Arc::clone(pools),
                log: StatementLog::Off,
            },
            value_codec_of(self.code.codec()),
            0,
        );
        Arc::new(WorkerAttemptCalls::new(
            Arc::new(connected),
            pools.main().sizing().size(),
            self.shared.boot.family,
            self.attempt_faults(),
            AttemptApp::OfClient(self.app_facts.clone()),
        ))
    }
}

/// The plain input of `attempt`. Pure.
///
/// # Panics
///
/// When the attempt has none: the claim pass gives only attempts with an input
/// to dispatch.
fn input_of(attempt: &PreparedBegunAttempt) -> &[u8] {
    match attempt.decoded_input.as_deref() {
        Some(input) => input,
        None => panic!(
            "the begun attempt of task run {} has no decoded input",
            attempt.task_run_id
        ),
    }
}

/// The end of the attempt of `task` whose child process died: the attempt is
/// the one occupant of the exit of a child that a signal ended. Pure.
fn end_of_dead_child(task: &ClaimedTask) -> AttemptEnd {
    let lost = child_ended_by_signal();
    let exit = ChildExitReport::new(
        task.execution,
        0,
        trigger_of_loss(&lost),
        vec![SlotOccupant {
            task_run_id: task.task_id,
            stuck: crate::worker::probation::AttemptStuck::NotStuck,
            is_stop_requested: false,
            own_timeout_passed: false,
        }],
        Vec::new(),
        &lost,
    );
    AttemptEnd::LostWithChild(ChildExitReport::share_of(&exit, task.task_id))
}

/// Whether `settlement` says that nothing more is owed for the attempt. Pure.
fn has_ended(settlement: Settlement) -> bool {
    match settlement {
        Settlement::Written(_) | Settlement::NotHeld | Settlement::RecordedByCancel => true,
        Settlement::LeftToRecovery
        | Settlement::EndWriteSpanEnded(_)
        | Settlement::EndBatcherClosed(_)
        | Settlement::HeldEndsAtBound
        | Settlement::WriteFailed => false,
    }
}
