//! A call of an inline step or a database step whose task has no body in this
//! process.
//!
//! The journal and the definitions answer before the missing body does:
//! - A step with a recorded outcome gives it again: a replay runs no body.
//! - A replay test runs no attempt: the body stops at a step that has not
//!   ended, as at its first call beyond the journal.
//! - A task that the definitions of the version do not list quarantines the
//!   run with `STEP_NOT_IN_DEFINITIONS`.
//! - A listed task quarantines the run with the detail of the missing body. A
//!   process that has the body runs the step after an unblock.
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
use crate::workflow_engine::durable::frontier::DurableContext;
use crate::workflow_engine::durable::replay::{
    compute_durable_input_digest, DurableReplayOp, ReplayDecision,
};
use crate::workflow_engine::durable::step_definitions::{listed_task_on, STEP_TASK};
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

/// The facts of a step call whose task has no body in this process.
pub(crate) struct StepWithoutBody<'a> {
    pub(crate) form: InProcessStep,
    pub(crate) task_name: &'a str,
    pub(crate) plain_input: &'a [u8],
    /// The quarantine of a listed task whose attempt must run.
    pub(crate) missing: QuarantineDetail,
}

impl DurableContext {
    /// The answer of the call `step`: the recorded outcome of a step that
    /// ended.
    ///
    /// Errors: the quarantine `STEP_NOT_IN_DEFINITIONS` with the number of the
    /// step when the definitions of the version do not list the task; the
    /// quarantine [`StepWithoutBody::missing`] when they do; the suspend of a
    /// replay test at a step that has not ended; and, as every step call, a
    /// replay mismatch, a run that is not active, a lost claim and a failed
    /// statement.
    pub(crate) async fn step_without_body(
        &mut self,
        step: StepWithoutBody<'_>,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let op = step.form.replay_op(step.task_name, step.plain_input);
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) if row.state.is_ended() => {
                return self.recorded_outcome(row.step_seq);
            }
            ReplayDecision::Replayed(row) if self.wake_up.is_dry_replay() => {
                return Err(self.stop_dry_replay_at(row.step_seq));
            }
            ReplayDecision::Replayed(row) => row.step_seq,
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        self.fence_new_work_before_side_effects().await?;
        self.require_listed_task(step_seq, step.task_name).await?;
        Err(DurableBodyError::Quarantine(step.missing))
    }

    /// Checks that the definitions of the version list the task `task_name` of
    /// the step `step_seq`.
    ///
    /// Errors: the quarantine `STEP_NOT_IN_DEFINITIONS`; a failed statement.
    async fn require_listed_task(
        &self,
        step_seq: i32,
        task_name: &str,
    ) -> Result<(), DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &STEP_TASK, deadline).await?;
        let _listed = listed_task_on(
            &mut conn,
            self.log,
            self.version_meta.workflow_version_id,
            step_seq,
            task_name,
            deadline,
        )
        .await?;
        Ok(())
    }
}
