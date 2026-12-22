//! The run of one begun attempt of a test runtime, by the code of a worker:
//! its body runs on a child in this process ([`InProcessSlots`]), with the
//! route, the timeout, the stop request, the cancel grace, the end path and
//! the calls of a worker's child, and the end path of a worker writes its end.
//!
//! The runtime gives its own only to the calls of the body: the lost reply that
//! a test armed. A stand-in of a test is behind the registered body
//! ([`super::bodies::overridable_task`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use super::crash::{crash_pending, crash_site};
use super::faults::AttemptFaults;
use super::stepping::{coordinator_error, StepError, Stepper};
use super::CrashPoint;
use crate::broker::core_rows::StatementLog;
use crate::client::connect_stage::value_codec_of;
use crate::client::connected::ConnectedScope;
use crate::client::{AttemptApp, Connected, FaultSeam};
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
use crate::worker::worker::{EndBeforeLaunch, NoLaunchCause};

impl Stepper<'_> {
    /// Runs the begun attempt `attempt` to its end, and writes the end.
    ///
    /// Errors: [`StepError::Engine`] when no child started, and
    /// [`StepError::EndNotWritten`].
    pub(super) async fn run_attempt(&self, attempt: PreparedBegunAttempt) -> Result<(), StepError> {
        let task_run_id = attempt.task_run_id;
        let claimed = match child_run_of(&attempt, input_of(&attempt), &self.worker.queue_names) {
            ChildRun::Ready(claimed) => *claimed,
            ChildRun::InputNotText => return self.end_unreadable_input(attempt).await,
        };
        let task = claimed.task.clone();
        let dispatched = Dispatched::default();
        dispatched.attempts.keep(DispatchedAttempt {
            attempt: attempt.clone(),
            task: task.clone(),
        });
        let end = match crash_pending(CrashPoint::ChildProcessDiesInBody) {
            true => end_of_dead_child(&task),
            false => self.end_of_body(&attempt, claimed).await?,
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
        checked(task_run_id, settlement)?;
        crash_site(CrashPoint::AfterEndCommit);
        Ok(())
    }

    /// Writes the end of `attempt`, whose decoded input no child can take.
    async fn end_unreadable_input(&self, attempt: PreparedBegunAttempt) -> Result<(), StepError> {
        let owed = EndBeforeLaunch {
            attempt,
            cause: NoLaunchCause::InputNotText,
        };
        self.worker
            .coordinator
            .settle_before_launch(&owed)
            .await
            .map(|_written| ())
            .map_err(|error| coordinator_error("attempt end before launch", &error))
    }

    /// Runs the body of `attempt` on a child, and gives the end of the attempt.
    ///
    /// Errors: [`StepError::Engine`] when the child did not start. No body ran,
    /// and the attempt is released, as by a worker.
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
        match self.worker.slots.run(run, Arc::new(stops)).await {
            Ok(end) => Ok(end),
            Err(not_started) => Err(self
                .release_without_child(attempt, &task, &not_started)
                .await),
        }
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
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        }],
        Vec::new(),
        &lost,
    );
    AttemptEnd::LostWithChild(ChildExitReport::share_of(&exit, task.task_id))
}

/// Checks that `settlement` settled the end of `task_run_id`.
///
/// Errors: [`StepError::EndNotWritten`]: the end is not written, and no later
/// pass of this worker writes it.
pub(super) fn checked(task_run_id: Uuid, settlement: Settlement) -> Result<(), StepError> {
    let settlement = match settlement {
        Settlement::Written(_) | Settlement::NotHeld | Settlement::RecordedByCancel => {
            return Ok(())
        }
        Settlement::LeftToRecovery => "left to recovery",
        Settlement::EndWriteSpanEnded(_) => "the end was held past the self-stop bound",
        Settlement::EndBatcherClosed(_) => "the end batcher is closed",
        Settlement::HeldEndsAtBound => "the held end store is full",
        Settlement::WriteFailed => "the database refused the end",
    };
    Err(StepError::EndNotWritten {
        task_run_id,
        settlement,
    })
}
