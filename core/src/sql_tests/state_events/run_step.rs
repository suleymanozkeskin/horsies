//! The step of a run of the walk: its attempt on the worker of the walk, and the
//! loss of that worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::attempt_worker::ClaimsOfTheWorker;
use super::run_table::RunAnswer;
use super::run_world::{RunSubject, RunWorld};
use super::task_table::{EndOfBody, Stop, TaskAnswer};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_store::broker::claims::BeginAttemptItem;

/// The attempt of the step that the worker of the walk runs.
#[derive(Debug, Clone)]
pub(super) enum RunningStep {
    Nothing,
    Attempt(Box<BeginAttemptItem>),
}

impl RunningStep {
    pub(super) const fn runs(&self) -> bool {
        match self {
            Self::Nothing => false,
            Self::Attempt(_) => true,
        }
    }
}

impl RunWorld {
    /// A worker claims the task of the step and begins it.
    pub(super) async fn step_begins(&self, subject: &mut RunSubject) -> RunAnswer {
        let Some(claim) = self.worker.claim_next().await else {
            return RunAnswer::NoStepDue;
        };
        let answer = answer_of_step(self.worker.begins(&claim).await);
        if answer == RunAnswer::StepBegun {
            subject.step = RunningStep::Attempt(Box::new(claim));
        }
        answer
    }

    /// The body of the attempt gives `body`, and its worker writes that end. With no
    /// running attempt, a worker that never had a claim of the open step writes it.
    pub(super) async fn step_ends(&self, subject: &mut RunSubject, body: EndOfBody) -> RunAnswer {
        let claim = match std::mem::replace(&mut subject.step, RunningStep::Nothing) {
            RunningStep::Attempt(claim) => *claim,
            RunningStep::Nothing => match self.open_step_task(subject.run).await {
                None => return RunAnswer::StepLostClaim,
                Some(task) => {
                    // The task run of a step has the retention class of its workflow run.
                    let class = self.h.workflow_class_id;
                    let never = ClaimsOfTheWorker::none_of(task, Some(subject.run), class);
                    never.lost().clone()
                }
            },
        };
        let answer = answer_of_step(self.worker.ends(&claim, body, Stop::NotRequested).await);
        if answer == RunAnswer::StepEnded && self.was_cancelled(claim.task_run_id).await {
            return RunAnswer::StepCancelled;
        }
        answer
    }

    /// Whether the ended task run `task` ended cancelled: a stop request decides the
    /// end of its attempt, whatever the body gives.
    async fn was_cancelled(&self, task: Uuid) -> bool {
        let outcome: i16 = self
            .h
            .db
            .client()
            .query_one(
                "SELECT outcome FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
                &[&task],
            )
            .await
            .expect("read the end of the step")
            .get(0);
        outcome == RunEndKind::Cancelled.to_db_code()
    }

    /// The worker is lost with its claims, and the recovery takes its work back.
    pub(super) async fn lose_the_worker(&self) {
        let _took = self.worker.dies(self.h.db.client(), &self.releaser).await;
    }
}

/// The answer of a call of the worker, for the step of a run.
fn answer_of_step(answer: TaskAnswer) -> RunAnswer {
    match answer {
        TaskAnswer::Begun => RunAnswer::StepBegun,
        TaskAnswer::OwnerIsPaused | TaskAnswer::OwnerIsQuarantined => RunAnswer::StepParked,
        TaskAnswer::OwnerIsEnding => RunAnswer::StepCancelled,
        TaskAnswer::Applied => RunAnswer::StepEnded,
        TaskAnswer::AppliedWithRetry => RunAnswer::StepRetries,
        TaskAnswer::LostClaim => RunAnswer::StepLostClaim,
        other @ (TaskAnswer::Claimed
        | TaskAnswer::NothingDue
        | TaskAnswer::AlreadyBegun
        | TaskAnswer::AlreadyBegunAndStopping
        | TaskAnswer::LeaseExpired
        | TaskAnswer::DeadlinePassed
        | TaskAnswer::AlreadyApplied
        | TaskAnswer::AlreadyAppliedWithRetry
        | TaskAnswer::Released
        | TaskAnswer::StopIsRequested
        | TaskAnswer::TaskAbsent
        | TaskAnswer::StateConflict
        | TaskAnswer::Renewed
        | TaskAnswer::NotRenewed
        | TaskAnswer::ReapedAClaim
        | TaskAnswer::ReapedAnAttempt
        | TaskAnswer::ReapedNothing
        | TaskAnswer::Cancelled
        | TaskAnswer::StopRequested
        | TaskAnswer::AlreadyStopping
        | TaskAnswer::RefusedWhileRunning
        | TaskAnswer::StepOfAWorkflowRun
        | TaskAnswer::AlreadyEnded
        | TaskAnswer::PassTook
        | TaskAnswer::PassTookNothing
        | TaskAnswer::TimePassed
        | TaskAnswer::NoOtherRun) => panic!("the step of a run answers {other:?}"),
    }
}
