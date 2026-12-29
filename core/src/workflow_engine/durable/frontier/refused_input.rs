//! The end of a step whose input has no stored form.
//!
//! An input above the stored value limit fails its step at the start, with the
//! code `STEP_INPUT_REFUSED`, as at a node of a graph. The failed step is a
//! record: a replay gives the same end, also after the limit changed. A failure
//! of the value codec writes no step: the run is due again. A target that the
//! version does not list comes first: it holds the run, as at a start with a small
//! input.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::core::defaults::STORED_VALUE_MAXIMUM;
use crate::workflow_engine::durable::invalid_call::{
    step_input_not_encoded, InputNotEncoded, StepInputNotStored, StepInputTooLarge,
};
use crate::workflow_engine::durable::step_without_body::InProcessStep;

/// What the refusal of an input still has to check: a step of a target that the
/// version does not list holds the run, also when its input is too large.
#[derive(Clone, Copy)]
pub(super) enum RefusedTarget<'a> {
    Task(&'a DurableTaskRequest),
    Child(&'a DurableChildRequest),
    /// The call looked at the registry before it encoded the input.
    CheckedBefore,
}

/// The call of an inline or a database step whose input is above the stored
/// maximum.
pub(crate) struct StepAboveStoredMaximum<'a> {
    pub(crate) task_name: &'a str,
    pub(crate) candidates: &'a CallCandidates,
    pub(crate) end_hooks: &'a [HookTargetSpec],
}

/// A new step whose input has no stored form.
pub(super) struct RefusedInput<'a> {
    pub(super) step_seq: i32,
    pub(super) kind: DurableStepKind,
    /// The call that starts the step, for its end hooks.
    pub(super) call: StepCallKind,
    pub(super) target: RefusedTarget<'a>,
    pub(super) input_digest: Uuid,
    pub(super) metadata: DurableStepMetadata,
    pub(super) end_hooks: &'a [HookTargetSpec],
}

impl DurableContext {
    /// The stored form of the input of an inline or a database step. A step that
    /// was open before this call passed the limit at its first attempt, so a limit
    /// that is lower now does not refuse its retry. Pure but for the codec.
    pub(super) fn stored_step_input(
        &self,
        plain_input: &[u8],
        step: StepAtCall,
        limit_of_a_new_step: usize,
    ) -> Result<Vec<u8>, InputNotEncoded> {
        let limit = match step {
            StepAtCall::New => limit_of_a_new_step,
            StepAtCall::OpenBefore => STORED_VALUE_MAXIMUM,
        };
        self.encoded_input(plain_input, limit)
    }

    /// The stored form of `input`, the input of a queued step or of a child, under
    /// the stored value limit. Pure but for the codec.
    pub(super) fn stored_call_input(&self, input: &CallInput) -> Result<Vec<u8>, InputNotEncoded> {
        match input {
            CallInput::Json(text) => self.encoded_input(text, self.stored_value_limit),
            CallInput::AboveStoredMaximum => Err(InputNotEncoded::AboveStoredMaximum),
        }
    }

    fn encoded_input(&self, plain: &[u8], limit: usize) -> Result<Vec<u8>, InputNotEncoded> {
        encode_stored_bytes(
            Some(self.codec.as_ref()),
            plain,
            &CodecContext {
                root: CodecRoot::workflow_run(self.root_workflow_run_id),
                role: CodecRole::Input,
            },
            Some(limit),
        )
        .map_err(InputNotEncoded::Codec)
    }

    /// The outcome of an inline or a database step whose input is above the stored
    /// maximum. No body runs: a new step ends failed with `STEP_INPUT_REFUSED`.
    ///
    /// Errors: as [`Self::inline_step`] before its body runs.
    pub(crate) async fn step_above_stored_maximum(
        &mut self,
        form: InProcessStep,
        step: StepAboveStoredMaximum<'_>,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let mark = CallInput::AboveStoredMaximum;
        let op = form.replay_op(step.task_name, mark.replay_bytes());
        let advanced = self.advance_start(&op, mark.replay_bytes()).await?;
        let step_seq = match advanced {
            // The start of such a step is its end: it has no other record.
            ReplayDecision::Replayed(row) => return self.recorded_step_outcome(row.step_seq),
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        match Box::pin(self.end_step_above_stored_maximum(form, step_seq, step)).await {
            Ok(()) => self.recorded_step_outcome(step_seq),
            Err(refused) => Err(self.end_of_call_not_begun(step_seq, refused).await),
        }
    }

    /// Writes the new step `step_seq` as failed, with the look for a stop in its
    /// transaction.
    ///
    /// Errors: as [`Self::end_step_without_stored_input`]; a task that the call or
    /// the version does not list. The caller gives them to
    /// [`Self::end_of_call_not_begun`].
    async fn end_step_above_stored_maximum(
        &mut self,
        form: InProcessStep,
        step_seq: i32,
        step: StepAboveStoredMaximum<'_>,
    ) -> Result<(), DurableBodyError> {
        let stop = StopCheck::WithTheLock { step_seq };
        self.fence_before_hook_targets(step.end_hooks, stop).await?;
        let target = DetailTarget::task(step.task_name);
        if let Err(refused) = require_candidate(step.candidates, step_seq, step.task_name, target) {
            return Err(self.refusal_on_an_active_run(refused, stop).await);
        }
        let _listed = self.listed_step_task(step_seq, step.task_name).await?;
        let (kind, call) = match form {
            InProcessStep::Inline => (DurableStepKind::InlineTask, StepCallKind::RunInlineStep),
            InProcessStep::Database => {
                (DurableStepKind::DatabaseTask, StepCallKind::RunDatabaseStep)
            }
        };
        let mark = CallInput::AboveStoredMaximum;
        let refused = RefusedInput {
            step_seq,
            kind,
            call,
            target: RefusedTarget::CheckedBefore,
            input_digest: compute_durable_input_digest(kind, step.task_name, mark.replay_bytes()),
            metadata: DurableStepMetadata::for_target(step.task_name),
            end_hooks: step.end_hooks,
        };
        let cause = InputNotEncoded::AboveStoredMaximum;
        self.end_step_without_stored_input(refused, &cause, stop)
            .await
    }

    /// Ends the call of the inline or database step `refused`, as
    /// [`Self::end_step_without_stored_input`]. A step that was open before this
    /// call has its row already: the codec gave its input a larger form than at the
    /// first attempt, so the call waits for a codec that does not.
    ///
    /// Errors: as [`Self::end_step_without_stored_input`]. The caller gives them to
    /// [`Self::end_of_call_not_begun`].
    pub(super) async fn end_wake_up_step_without_stored_input(
        &mut self,
        refused: RefusedInput<'_>,
        cause: &InputNotEncoded,
        step: StepAtCall,
    ) -> Result<(), DurableBodyError> {
        let stop = StopCheck::WithTheLock {
            step_seq: refused.step_seq,
        };
        match step {
            StepAtCall::New => {
                self.end_step_without_stored_input(refused, cause, stop)
                    .await
            }
            StepAtCall::OpenBefore => {
                let deferred = DurableBodyError::CallDeferred {
                    step_seq: refused.step_seq,
                    cause: DeferredCallCause::ValueCodecRefused,
                };
                Err(self.refusal_on_an_active_run(deferred, stop).await)
            }
        }
    }

    /// Ends the start of the new step `refused`, whose input was not encoded because of
    /// `cause`.
    ///
    /// Writes, for an input above the limit: the failed step with its outcome and
    /// its end hooks, in one transaction. Then `Ok`: the step is in the record.
    ///
    /// Errors: the codec failed (no step is written); the run is not active, or
    /// this wake-up lost it; an end hook that cannot be declared; a failed
    /// statement (nothing is written, or the result of the commit is unknown).
    pub(super) async fn end_step_without_stored_input(
        &mut self,
        refused: RefusedInput<'_>,
        cause: &InputNotEncoded,
        stop: StopCheck,
    ) -> Result<(), DurableBodyError> {
        let too_large = match step_input_not_encoded(refused.step_seq, cause) {
            StepInputNotStored::TooLarge(too_large) => too_large,
            StepInputNotStored::CallEnds(end) => {
                let end = self.refusal_on_an_active_run(end, stop).await;
                return Err(self.with_its_suspend_armed(end));
            }
        };
        let hooks = self
            .step_end_hooks(refused.step_seq, refused.call, refused.end_hooks)
            .await?;
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&LOCK_WORKFLOW_RUN_EXCL, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );
        let written = self
            .write_refused_input_in(&mut tx, refused, too_large, &hooks, (stop, deadline))
            .await;
        match written {
            Ok((step, outcome)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                crash_site(CrashPoint::AfterFrontierCommit);
                if hooks != DeclaredEndHooks::NoHooks {
                    self.note_owed_notices();
                }
                self.failed_steps += 1;
                self.next_ended_rank += 1;
                self.cursor.register_persisted_step(step, Some(outcome));
                Ok(())
            }
            Err(err) => {
                let _rolled_back = tx.roll_back(deadline).await;
                Err(self.with_its_suspend_armed(err))
            }
        }
    }

    /// Checks that the version lists the target of the new step `step_seq`, with
    /// the read of a normal start. It takes no lock and writes nothing.
    ///
    /// Errors: as [`Self::registered_step_task_in`] and
    /// [`Self::child_version_row_in`].
    async fn check_target_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        target: RefusedTarget<'_>,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        match target {
            RefusedTarget::Task(req) => {
                let _registered = self
                    .registered_step_task_in(tx, step_seq, req, deadline)
                    .await?;
            }
            RefusedTarget::Child(req) => {
                let _version = self
                    .child_version_row_in(tx, step_seq, req, deadline)
                    .await?;
            }
            RefusedTarget::CheckedBefore => {}
        }
        Ok(())
    }

    /// The writes of [`Self::end_step_without_stored_input`] in `tx`.
    async fn write_refused_input_in(
        &self,
        tx: &mut Transaction<'_>,
        refused: RefusedInput<'_>,
        too_large: StepInputTooLarge,
        hooks: &DeclaredEndHooks,
        (stop, deadline): (StopCheck, WorkDeadline),
    ) -> Result<(RecordedStepRow, RecordedStepOutcomeRow), DurableBodyError> {
        // As at a normal start: the registry is read before the lock of the run, and
        // its refusal waits for the fence.
        let listed = match self
            .check_target_in(tx, refused.step_seq, refused.target, deadline)
            .await
        {
            Ok(()) => Ok(()),
            Err(DurableBodyError::Quarantine(refusal)) => Err(refusal),
            Err(failed) => return Err(failed),
        };
        let run = self
            .lock_and_fence_new_step_in_tx(tx, stop, deadline)
            .await?;
        let (now, _) = read_clock_and_stored_value_limit_in(tx, self.log, deadline).await?;
        listed.map_err(DurableBodyError::Quarantine)?;
        let ended = StepEndedAtStart {
            step_seq: refused.step_seq,
            kind: refused.kind,
            input_digest: refused.input_digest,
            input: RefusedStepInput::NotStored,
            ended_at: now,
            ended_rank: run.next_ended_rank,
            code: BuiltInCode::StepInputRefused.as_str(),
            message: too_large.message(),
        };
        self.fail_step_at_start_in(tx, ended, refused.metadata, hooks, deadline)
            .await
            .map_err(Into::into)
    }
}
