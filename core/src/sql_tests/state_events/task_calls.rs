//! The production call of each event of the task table, and what it answers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use super::task_table::{Canceller, EndOfBody, Release, Stop, TaskAnswer, TaskEvent};
use super::task_world::{TaskSubject, TaskWorld};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::config::bounded::PassBatchSize;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::expiry_and_orphans::{run_deadline_pass, run_lease_expiry_pass};
use perennial_core_store::broker::run_limits::run_arrival_pass;
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunCause, CancelTaskRunOutcome,
};

const TWO_MINUTES: Duration = Duration::from_secs(2 * 60);
pub(super) const TWENTY_MINUTES: Duration = Duration::from_secs(20 * 60);
const A_DAY: Duration = Duration::from_secs(24 * 3_600);
/// Test tuning: above the two open runs of a pair, so a pass that takes more
/// than the run of the pair shows.
const PASS_BATCH: PassBatchSize = PassBatchSize::from_constant(10);

impl TaskWorld {
    /// Sends `event` to the run of `subject` with its production function.
    pub(super) async fn send_event(
        &self,
        subject: &mut TaskSubject,
        event: TaskEvent,
    ) -> TaskAnswer {
        match event {
            TaskEvent::Claim => self.claim(subject).await,
            TaskEvent::Begin => self.begin(subject).await,
            TaskEvent::End(body) => self.end(subject, body).await,
            TaskEvent::Release(release) => self.release(subject, release).await,
            TaskEvent::RenewLease => self.worker.renews(subject.claims.held_or_lost()).await,
            TaskEvent::WorkerDies => {
                let answer = self
                    .worker
                    .dies(self.database.client(), &self.releaser)
                    .await;
                subject.claims.loses();
                answer
            }
            TaskEvent::LateBegin => self.worker.begins(subject.claims.lost()).await,
            TaskEvent::LateEnd => {
                self.worker
                    .ends(
                        subject.claims.lost(),
                        EndOfBody::Completes,
                        Stop::NotRequested,
                    )
                    .await
            }
            TaskEvent::LateRelease => {
                self.worker
                    .releases(subject.claims.lost(), Release::Unreached)
                    .await
            }
            TaskEvent::Cancel(by) => self.cancel(subject, by, CancelScope::StopIfRunning).await,
            TaskEvent::CancelIfNotRunning => {
                self.cancel(subject, Canceller::Operator, CancelScope::OnlyIfNotRunning)
                    .await
            }
            TaskEvent::TwoMinutesPass => self.time_passes(TWO_MINUTES).await,
            TaskEvent::TwentyMinutesPass => self.time_passes(TWENTY_MINUTES).await,
            TaskEvent::ADayPasses => self.time_passes(A_DAY).await,
            TaskEvent::LeasePass => self.lease_pass(subject).await,
            TaskEvent::DeadlinePass => self.deadline_pass().await,
            TaskEvent::ArrivalPass => self.arrival_pass().await,
            TaskEvent::OtherRunEnds => self.other_run_ends(subject).await,
        }
    }

    // --- the worker of the run -------------------------------------------------

    async fn claim(&self, subject: &mut TaskSubject) -> TaskAnswer {
        let Some(claim) = self.worker.claim_next().await else {
            return TaskAnswer::NothingDue;
        };
        assert_eq!(claim.task_run_id, subject.run, "the only run that is due");
        subject.claims.takes(claim);
        subject.told_to_stop = Stop::NotRequested;
        TaskAnswer::Claimed
    }

    async fn begin(&self, subject: &mut TaskSubject) -> TaskAnswer {
        let answer = self.worker.begins(subject.claims.held_or_lost()).await;
        if matches!(
            answer,
            TaskAnswer::LeaseExpired | TaskAnswer::DeadlinePassed
        ) {
            subject.claims.loses();
        }
        answer
    }

    async fn end(&self, subject: &mut TaskSubject, body: EndOfBody) -> TaskAnswer {
        let claim = subject.claims.held_or_ended();
        let answer = self.worker.ends(claim, body, subject.told_to_stop).await;
        if matches!(answer, TaskAnswer::Applied | TaskAnswer::AppliedWithRetry) {
            subject.claims.ends();
        }
        answer
    }

    async fn release(&self, subject: &mut TaskSubject, release: Release) -> TaskAnswer {
        let claim = subject.claims.held_or_lost();
        let answer = self.worker.releases(claim, release).await;
        if answer == TaskAnswer::Released {
            subject.claims.loses();
            if release == Release::ToIsolatedRoute {
                let route_id = self.route_of(subject.run).await;
                assert_eq!(route_id, self.isolated_route_id, "the route of the entry");
            }
        }
        answer
    }

    async fn route_of(&self, run: Uuid) -> i32 {
        self.database
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the route of the entry")
            .get(0)
    }

    // --- the other run of the limit ---------------------------------------------

    async fn other_run_ends(&self, subject: &TaskSubject) -> TaskAnswer {
        match &subject.other {
            Some(claim) => {
                self.other_worker
                    .ends(claim, EndOfBody::Completes, Stop::NotRequested)
                    .await
            }
            None => TaskAnswer::NoOtherRun,
        }
    }

    // --- the cancel ---------------------------------------------------------------

    async fn cancel(
        &self,
        subject: &mut TaskSubject,
        by: Canceller,
        scope: CancelScope,
    ) -> TaskAnswer {
        let answer =
            cancel_a_task_run(&self.pool, subject.run, self.retention_class_id, by, scope).await;
        if answer == TaskAnswer::Cancelled {
            subject.canceller = Some(by);
            subject.claims.loses();
        }
        if answer == TaskAnswer::StopRequested {
            subject.canceller = Some(by);
            subject.told_to_stop = Stop::Requested;
        }
        answer
    }

    // --- the clock and the passes ---------------------------------------------------

    async fn time_passes(&self, length: Duration) -> TaskAnswer {
        self.execute(&format!(
            "SELECT perennial.perennial_test_clock_advance(interval '{} seconds')",
            length.as_secs()
        ))
        .await;
        TaskAnswer::TimePassed
    }

    async fn lease_pass(&self, subject: &mut TaskSubject) -> TaskAnswer {
        let returned = Box::pin(run_lease_expiry_pass(
            &self.pool,
            StatementLog::Off,
            PASS_BATCH,
        ))
        .await
        .expect("the lease pass");
        let answer = answer_of_pass(returned);
        if answer == TaskAnswer::PassTook {
            subject.claims.loses();
        }
        answer
    }

    async fn deadline_pass(&self) -> TaskAnswer {
        let report = Box::pin(run_deadline_pass(&self.pool, StatementLog::Off, PASS_BATCH))
            .await
            .expect("the deadline pass");
        answer_of_pass(report.total_expired())
    }

    async fn arrival_pass(&self) -> TaskAnswer {
        let report = Box::pin(run_arrival_pass(
            &self.pool,
            StatementLog::Off,
            PASS_BATCH.as_i32(),
        ))
        .await
        .expect("the arrival pass");
        answer_of_pass(report.total_arrived())
    }
}

/// Cancels the task run `run`, as an operator or another run does.
pub(super) async fn cancel_a_task_run(
    pool: &CorePool,
    run: Uuid,
    retention_class_id: i16,
    by: Canceller,
    scope: CancelScope,
) -> TaskAnswer {
    let cancel = cancel_of(run, Some(retention_class_id), cause_of(by), scope);
    let outcome = Box::pin(cancel_task_run(pool, StatementLog::Off, &cancel, None))
        .await
        .expect("the cancel");
    match outcome {
        CancelTaskRunOutcome::Cancelled { .. } => TaskAnswer::Cancelled,
        CancelTaskRunOutcome::CancelRequested { .. } => TaskAnswer::StopRequested,
        CancelTaskRunOutcome::AlreadyCancelling { .. } => TaskAnswer::AlreadyStopping,
        CancelTaskRunOutcome::RefusedTaskRunning => TaskAnswer::RefusedWhileRunning,
        CancelTaskRunOutcome::AlreadyEnded { .. } => TaskAnswer::AlreadyEnded,
        CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { .. } => TaskAnswer::StepOfAWorkflowRun,
        other @ (CancelTaskRunOutcome::AlreadyApplied { .. }
        | CancelTaskRunOutcome::TaskAbsent { .. }
        | CancelTaskRunOutcome::CommandOnOwnRun
        | CancelTaskRunOutcome::CommandIdReused { .. }
        | CancelTaskRunOutcome::RequestRecordLostToRetention { .. }
        | CancelTaskRunOutcome::MissingLeaf { .. }
        | CancelTaskRunOutcome::EndLeafNotCovered { .. }) => panic!("the cancel gives {other:?}"),
    }
}

/// Who a cancel of the walk names as its cause.
pub(super) const fn cause_of(by: Canceller) -> CancelTaskRunCause {
    match by {
        Canceller::Operator => CancelTaskRunCause::Operator,
        Canceller::AnotherRun => CancelTaskRunCause::ByRun,
    }
}

fn answer_of_pass(took: usize) -> TaskAnswer {
    match took {
        0 => TaskAnswer::PassTookNothing,
        1 => TaskAnswer::PassTook,
        more => panic!("the pass takes {more} runs"),
    }
}
