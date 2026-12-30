//! The operation `attempt.output.write`: one live output chunk of a running
//! attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::attempts::convert::{acknowledged, output_answer};
use crate::operations::attempts::facts::{AttemptRun, OutputChunk};
use crate::operations::attempts::refusals::WRITE_OUTPUT_REFUSALS;
use crate::operations::attempts::scope::{queued_attempt, QueuedOnly};
use crate::operations::{
    AttemptOwnOperation, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair,
    NoWaitOperation, OperationFuture, RelayedCall, StatementAccess,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget};
use perennial_core_store::broker::attempt_writes::write_attempt_output_chunk;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::output_chunks::{AppendOutputChunkRequest, AppendOutputOutcome};

/// One output chunk of the attempt that holds `run`.
///
/// The database gives the chunk the number after the last chunk of the attempt.
/// The call is not idempotent: a repeat writes the chunk a second time. Nothing
/// repeats it, because a lost reply is recorded and the call answers success.
/// Runs only for a queued attempt: an inline step has no output stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOutput {
    pub run: AttemptRun,
    pub chunk: OutputChunk,
}

/// What a conversion knows of this call.
const SITE: CallSite = CallSite {
    call: CallName::WriteOutput,
    access: StatementAccess::Writes,
    lost_reply: LostReplyRepair::CallAgain,
};

impl perennial_core_model::core::operation_form::sealed::Sealed for WriteOutput {}

impl CoreOperation for WriteOutput {
    const CALL: CallName = CallName::WriteOutput;
    const REFUSALS: &'static [RefusalCode] = WRITE_OUTPUT_REFUSALS;
    type Answer = ();
    const PROGRESS_WRITE_ANSWER: Option<fn() -> ()> = Some(acknowledged);

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::CallAgain
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, ()> {
        Box::pin(write_chunk(self, on, mode))
    }
}

impl NoWaitOperation for WriteOutput {}

impl AttemptOwnOperation for WriteOutput {
    fn relayed_call(&self) -> RelayedCall<()> {
        crate::operations::wire::families::attempts::relayed::relayed_call_of(
            self,
            crate::operations::wire::families::attempts::relayed::read_nothing,
        )
    }
}

/// Appends the chunk under the fence of the attempt of `mode`.
///
/// Writes one row to the output table of the run and commits it: the chunk, or the
/// end marker when the chunk would pass the output limit of the task. After that a write
/// of the attempt does nothing: no statement, and no record of its own. A failure before the commit leaves no row; a lost
/// reply may hide a committed row.
async fn write_chunk(
    operation: WriteOutput,
    on: &Connected,
    mode: CallMode,
) -> Result<(), Failure> {
    let attempt = queued_attempt(
        CallName::WriteOutput,
        mode.origin,
        QueuedOnly::Output,
        operation.run.run,
    )?;
    if on.cut_outputs().holds(&attempt.fence) {
        // The write that met the cut was recorded; a body that goes on writing records no more.
        return Ok(());
    }
    let pools = on.open_pools().map_err(|error| error.failure(&SITE))?;
    let request = AppendOutputChunkRequest {
        fence: attempt.fence,
        retention_class_id: operation.run.retention_class.get(),
        data: operation.chunk.into_bytes(),
        codec_root: attempt.tree_root,
        limit: attempt.output_limit,
    };
    let outcome = write_attempt_output_chunk(
        pools.main(),
        on.statement_log(),
        &request,
        Some(on.codec().as_ref()),
    )
    .await
    .map_err(|error| error.failure(&SITE))?;
    match &outcome {
        AppendOutputOutcome::CutHere { .. } | AppendOutputOutcome::OutputEnded => {
            on.cut_outputs().remember(attempt.fence);
        }
        AppendOutputOutcome::TableFull { leaf_name } => {
            on.cut_outputs().remember(attempt.fence);
            tracing::error!(
                task_run_id = %attempt.fence.task_run_id,
                attempt = attempt.fence.attempt,
                workflow_run_id = attempt.step.run_field(),
                step_seq = attempt.step.seq_field(),
                table = leaf_name.as_str(),
                cause = "54000",
                "the table {leaf_name} of the live output is full: PostgreSQL adds no block to it. \
                 The output of this attempt ends here with no end marker, and the body goes on",
            );
        }
        AppendOutputOutcome::Appended { .. }
        | AppendOutputOutcome::AttemptNotRunning
        | AppendOutputOutcome::MissingLeaf { .. } => {}
    }
    output_answer(outcome)
}
