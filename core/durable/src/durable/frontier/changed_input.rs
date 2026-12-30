//! The names of the changed fields in the detail of a changed input.
//!
//! The journal holds the digest of the input of a step, so the cursor knows
//! that an input changed, and not where. The recorded input itself stands with
//! the run of the step, or with the outcome of a published value. This part
//! reads it once, when a difference was found, and compares the two.
//!
//! The difference stands whether this read works or not: a read that fails
//! leaves the detail without names, and the run is quarantined as before.
//! Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::DurableContext;
use crate::durable::context_database::PoolUse;
use crate::durable::input_change::{InputChange, NamedPlaces};
use crate::durable::replay::ReplayMismatch;
use crate::durable::DurableStepOutcome;
use perennial_core_model::core::value_codec::CodecRole;
use perennial_core_store::broker::history_reads::read_task_run_input;
use perennial_core_store::broker::workflow_reads::{read_workflow_run_input, WorkflowReadOutcome};
use perennial_core_store::history::reads::detail::{DecodedValue, TaskReadOutcome};
use perennial_core_store::workflow_engine::quarantine::QuarantineDetail;
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;

/// The recorded input of a step, read when the live input differs.
enum RecordedInput {
    Read(Vec<u8>),
    /// The key of the run tree was destroyed.
    Erased,
    /// It has no row, or it did not read.
    NotRead {
        cause: String,
    },
}

impl RecordedInput {
    fn of_decoded(value: DecodedValue) -> Self {
        match value {
            DecodedValue::Decoded(plain) => Self::Read(plain),
            DecodedValue::Erased(_) => Self::Erased,
        }
    }

    fn not_read(cause: impl std::fmt::Display) -> Self {
        Self::NotRead {
            cause: cause.to_string(),
        }
    }
}

impl DurableContext {
    /// `mismatch`, and when it is a changed input, with the names of the
    /// fields where `live` differs from the record.
    pub(super) async fn with_changed_fields(
        &self,
        mismatch: ReplayMismatch,
        live: &[u8],
    ) -> ReplayMismatch {
        let QuarantineDetail::StepInputChanged {
            step_seq,
            cause,
            code_now,
        } = &mismatch.detail
        else {
            return mismatch;
        };
        let change = match self.recorded_input(*step_seq).await {
            RecordedInput::Read(recorded) => {
                InputChange::between(&recorded, live, self.named_places())
            }
            RecordedInput::Erased => InputChange::RecordErased,
            RecordedInput::NotRead { cause } => {
                tracing::warn!(
                    workflow_run_id = %self.wake_up.location().workflow_run_id,
                    wake_up_generation = self.wake_up.generation(),
                    step_seq = *step_seq,
                    "the recorded input of a changed step did not read ({cause}); the detail of \
                     the difference names no field"
                );
                InputChange::RecordNotRead
            }
        };
        let words = format!("{} {}", cause.as_str(), change.words());
        ReplayMismatch::of(
            *step_seq,
            QuarantineDetail::step_input_changed(*step_seq, &words, code_now.clone()),
        )
    }

    /// The detail of a quarantine is plain text in the database. An app with a
    /// value codec seals its inputs there, so the detail then names only the
    /// fields at the top.
    fn named_places(&self) -> NamedPlaces {
        match self.codec.is_plain_noop() {
            true => NamedPlaces::EveryPlace,
            false => NamedPlaces::TopFields,
        }
    }

    async fn recorded_input(&self, step_seq: i32) -> RecordedInput {
        let Some(step) = self.cursor.step(step_seq) else {
            return RecordedInput::not_read("the step is not in the active segment");
        };
        match step.kind {
            DurableStepKind::QueuedTask
            | DurableStepKind::InlineTask
            | DurableStepKind::DatabaseTask => match step.task_run_id {
                Some(run) => self.task_run_input(run).await,
                None => RecordedInput::not_read("the step names no task run"),
            },
            DurableStepKind::ChildWorkflow => match step.child_workflow_run_id {
                Some(run) => self.child_run_input(run).await,
                None => RecordedInput::not_read("the step names no child run"),
            },
            DurableStepKind::PublishedValue => self.published_value(step_seq),
            DurableStepKind::Sleep
            | DurableStepKind::SignalWait
            | DurableStepKind::RecordedCommand
            | DurableStepKind::RecordedValue
            | DurableStepKind::SignalReply
            | DurableStepKind::RecordedRead
            | DurableStepKind::SignalOrStart
            | DurableStepKind::WaitFirst
            | DurableStepKind::WaitAll
            | DurableStepKind::StopSteps
            | DurableStepKind::Signal
            | DurableStepKind::JoinNode
            | DurableStepKind::Send
            | DurableStepKind::Start => RecordedInput::not_read("the step stores no input"),
        }
    }

    async fn task_run_input(&self, run: Uuid) -> RecordedInput {
        let class = self.wake_up.location().retention_class_id;
        let codec = Some(self.codec.as_ref());
        match read_task_run_input(
            self.database.pool_for(PoolUse::RecordRead),
            self.log,
            run,
            Some(class),
            codec,
            None,
        )
        .await
        {
            Ok(TaskReadOutcome::Found(read)) => RecordedInput::of_decoded(read.input),
            Ok(TaskReadOutcome::Absent { reason, .. }) => {
                RecordedInput::not_read(format!("the task run is absent: {reason:?}"))
            }
            Err(error) => RecordedInput::not_read(error),
        }
    }

    async fn child_run_input(&self, run: Uuid) -> RecordedInput {
        let codec = Some(self.codec.as_ref());
        match read_workflow_run_input(
            self.database.pool_for(PoolUse::RecordRead),
            self.log,
            run,
            None,
            codec,
        )
        .await
        {
            Ok(WorkflowReadOutcome::Found(read)) => RecordedInput::of_decoded(read.input),
            Ok(WorkflowReadOutcome::Absent(reason)) => {
                RecordedInput::not_read(format!("the child run is absent: {reason:?}"))
            }
            Err(error) => RecordedInput::not_read(error),
        }
    }

    fn published_value(&self, step_seq: i32) -> RecordedInput {
        let decoded = self.cursor.decode_outcome(
            step_seq,
            self.codec.as_ref(),
            self.root_workflow_run_id,
            CodecRole::PublishedValue,
        );
        match decoded {
            Ok(DurableStepOutcome::Succeeded(plain)) => RecordedInput::Read(plain),
            Ok(
                DurableStepOutcome::Failed { .. }
                | DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. },
            ) => RecordedInput::not_read("the record has no value: it was too large"),
            Err(mismatch) => RecordedInput::not_read(mismatch),
        }
    }
}
