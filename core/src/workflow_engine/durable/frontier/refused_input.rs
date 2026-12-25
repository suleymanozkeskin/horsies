//! The end of a step whose input has no stored form.
//!
//! An input above the stored value limit fails its step at the start, with the
//! code `STEP_INPUT_REFUSED`, as at a node of a graph. The failed step is a
//! record: a replay gives the same end, also after the limit changed. A failure
//! of the value codec writes no step: the run is due again.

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
    step_input_not_encoded, StepInputNotStored, StepInputTooLarge,
};

/// A new step whose input has no stored form.
pub(super) struct RefusedInput<'a> {
    pub(super) step_seq: i32,
    pub(super) kind: DurableStepKind,
    /// The call that starts the step, for its end hooks.
    pub(super) call: StepCallKind,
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
        config: &InlineStepConfig,
    ) -> Result<Vec<u8>, ValueCodecError> {
        let limit = match step {
            StepAtCall::New => config.stored_value_limit,
            StepAtCall::OpenBefore => STORED_VALUE_MAXIMUM,
        };
        encode_stored_bytes(
            Some(self.codec.as_ref()),
            plain_input,
            &CodecContext {
                root: CodecRoot::workflow_run(self.root_workflow_run_id),
                role: CodecRole::Input,
            },
            Some(limit),
        )
    }

    /// Ends the call of the inline or database step `refused`, as
    /// [`Self::end_step_without_stored_input`]. A step that was open before this
    /// call has its row already: the codec gave its input a larger form than at the
    /// first attempt, so the call waits for a codec that does not.
    pub(super) async fn end_wake_up_step_without_stored_input(
        &mut self,
        refused: RefusedInput<'_>,
        error: &ValueCodecError,
        step: StepAtCall,
    ) -> Result<(), DurableBodyError> {
        let stop = StopCheck::BeforeTheCall;
        match step {
            StepAtCall::New => {
                self.end_step_without_stored_input(refused, error, stop)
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

    /// Ends the start of the new step `refused`, whose encode gave `error`.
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
        error: &ValueCodecError,
        stop: StopCheck,
    ) -> Result<(), DurableBodyError> {
        let too_large = match step_input_not_encoded(refused.step_seq, error) {
            StepInputNotStored::TooLarge(too_large) => too_large,
            StepInputNotStored::CallEnds(end) => {
                let end = self.refusal_on_an_active_run(end, stop).await;
                return Err(self.with_its_suspend_armed(end));
            }
        };
        let hooks = self
            .step_end_hooks(refused.step_seq, refused.call, refused.end_hooks)
            .await?;
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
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

    /// The writes of [`Self::end_step_without_stored_input`] in `tx`.
    async fn write_refused_input_in(
        &self,
        tx: &mut Transaction<'_>,
        refused: RefusedInput<'_>,
        too_large: StepInputTooLarge,
        hooks: &DeclaredEndHooks,
        (stop, deadline): (StopCheck, WorkDeadline),
    ) -> Result<(RecordedStepRow, RecordedStepOutcomeRow), DurableBodyError> {
        let run = self
            .lock_and_fence_new_step_in_tx(tx, stop, deadline)
            .await?;
        let (now, _) = read_clock_and_stored_value_limit_in(tx, self.log, deadline).await?;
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
