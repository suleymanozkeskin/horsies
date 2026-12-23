//! A call of an inline step or a database step whose body does not run: its
//! task has no body in this process, or a replay test makes the call.
//!
//! The journal answers first: a step with a recorded outcome gives it again,
//! and needs no body.
//!
//! In a wake-up, the definitions answer before the missing body does:
//! - A task that the definitions of the version do not list quarantines the
//!   run with `STEP_NOT_IN_DEFINITIONS`.
//! - A listed task quarantines the run with the detail of the missing body. A
//!   process that has the body runs the step after an unblock.
//!
//! A replay test ends at a step that has to run (a new step, or the next
//! attempt of an open one):
//! - A build that has the body stops there clean.
//! - A build that has no body for the task would quarantine the run there: the
//!   missing body is the difference.
//!
//! The call writes no row of the step.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::checkout_batch;
use crate::worker::executor::protocol::WakeUpPhase;
use crate::workflow_engine::durable::frontier::{DurableContext, StopCheck};
use crate::workflow_engine::durable::replay::{
    compute_durable_input_digest, DurableReplayOp, ReplayDecision,
};
use crate::workflow_engine::durable::step_definitions::{listed_task_on, ListedTask, STEP_TASK};
use crate::workflow_engine::durable::{DurableBodyError, DurableStepKind, DurableStepOutcome};
use crate::workflow_engine::quarantine::QuarantineDetail;

/// A form of a step whose body runs in the process of the wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InProcessStep {
    /// An inline step: the body of a task.
    Inline,
    /// A database step: a body on the transaction of the step.
    Database,
}

impl InProcessStep {
    /// The call of a step of this form, as the replay compares it with the
    /// journal. Pure.
    fn replay_op(self, task_name: &str, plain_input: &[u8]) -> DurableReplayOp {
        let digest_of = |kind| compute_durable_input_digest(kind, task_name, plain_input);
        match self {
            Self::Inline => DurableReplayOp::InlineStep {
                task_name: task_name.to_owned(),
                input_digest: digest_of(DurableStepKind::InlineTask),
            },
            Self::Database => DurableReplayOp::DatabaseStep {
                task_name: task_name.to_owned(),
                input_digest: digest_of(DurableStepKind::DatabaseTask),
            },
        }
    }
}

/// Why the body of a step call does not run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BodyNotRun {
    /// No body is registered for the task. The detail is the quarantine of a
    /// run whose attempt must run.
    Missing(QuarantineDetail),
    /// A replay test makes the call. Its build has the body.
    InReplayTest,
}

/// The facts of a step call whose body does not run.
pub(crate) struct StepWithoutBody<'a> {
    pub(crate) form: InProcessStep,
    pub(crate) task_name: &'a str,
    pub(crate) plain_input: &'a [u8],
    pub(crate) not_run: BodyNotRun,
}

impl DurableContext {
    /// The answer of the call `step`: the recorded outcome of a step that
    /// ended.
    ///
    /// Errors in a wake-up: the quarantine `STEP_NOT_IN_DEFINITIONS` with the
    /// number of the step when the definitions of the version do not list the
    /// task; the quarantine of the missing body when they do; and, as every
    /// step call, a replay mismatch, a run that is not active, a lost claim and
    /// a failed statement. In a replay test:
    /// [`Self::answer_in_replay_test`].
    ///
    /// Panics for [`BodyNotRun::InReplayTest`] in a wake-up: only a replay test
    /// gives its context the code of [`CodeAccess::ReplayTest`].
    ///
    /// [`CodeAccess::ReplayTest`]: crate::host::hosted_steps::CodeAccess::ReplayTest
    pub(crate) async fn step_without_body(
        &mut self,
        step: StepWithoutBody<'_>,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let op = step.form.replay_op(step.task_name, step.plain_input);
        let advanced = self.advance_cursor(&op).await;
        if self.wake_up.is_dry_replay() {
            return self.answer_in_replay_test(advanced, step.not_run);
        }
        let step_seq = match advanced? {
            ReplayDecision::Replayed(row) if row.state.is_ended() => {
                return self.recorded_step_outcome(row.step_seq);
            }
            ReplayDecision::Replayed(row) => row.step_seq,
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        self.fence_new_work_before_side_effects(StopCheck::BeforeTheCall)
            .await?;
        let _listed = self.listed_task(step_seq, step.task_name).await?;
        match step.not_run {
            BodyNotRun::Missing(missing) => Err(DurableBodyError::Quarantine(missing)),
            BodyNotRun::InReplayTest => panic!(
                "step {step_seq} on the task {} is in a wake-up, and its code access is the one \
                 of a replay test",
                step.task_name
            ),
        }
    }

    /// The answer of a step call in a replay test, from the advance of the
    /// replay: the recorded outcome of a step that ended.
    ///
    /// Errors: at a step that has to run, the quarantine of the missing body,
    /// or the suspend that ends the test when the build has the body; else the
    /// error of the advance (a replay mismatch).
    fn answer_in_replay_test(
        &mut self,
        advanced: Result<ReplayDecision, DurableBodyError>,
        not_run: BodyNotRun,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let end_of_test = match advanced {
            Ok(ReplayDecision::Replayed(row)) if row.state.is_ended() => {
                return self.recorded_step_outcome(row.step_seq);
            }
            Ok(ReplayDecision::Replayed(row)) => self.stop_dry_replay_at(row.step_seq),
            Ok(ReplayDecision::NewStep { step_seq }) => self.stop_dry_replay_at(step_seq),
            Err(suspend @ DurableBodyError::Suspend(_)) => suspend,
            Err(refused) => return Err(refused),
        };
        match not_run {
            BodyNotRun::Missing(missing) => Err(DurableBodyError::Quarantine(missing)),
            BodyNotRun::InReplayTest => Err(end_of_test),
        }
    }

    /// The registry facts of the task `task_name` of the step `step_seq`, which
    /// the definitions of the version must list. The first call of a wake-up
    /// for a task reads them; the next ones make no statement.
    ///
    /// Errors: the quarantine `STEP_NOT_IN_DEFINITIONS`; a failed statement.
    pub(super) async fn listed_task(
        &mut self,
        step_seq: i32,
        task_name: &str,
    ) -> Result<ListedTask, DurableBodyError> {
        if let Some(listed) = self.listed_tasks.get(task_name) {
            return Ok(listed.clone());
        }
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &STEP_TASK, deadline).await?;
        let listed = listed_task_on(
            &mut conn,
            self.log,
            self.version_meta.workflow_version_id,
            step_seq,
            task_name,
            deadline,
        )
        .await?;
        drop(conn);
        self.listed_tasks
            .insert(task_name.to_owned(), listed.clone());
        Ok(listed)
    }
}
