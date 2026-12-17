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

use crate::broker::attempt_writes::write_attempt_output_chunk;
use crate::broker::output_chunks::AppendOutputChunkRequest;
use crate::client::Connected;
use crate::operations::attempts::convert::{acknowledged, output_answer};
use crate::operations::attempts::facts::{AttemptRun, OutputChunk, OutputSeq};
use crate::operations::attempts::refusals::WRITE_OUTPUT_REFUSALS;
use crate::operations::attempts::scope::{queued_attempt, QueuedOnly};
use crate::operations::{
    sealed, AttemptOwnOperation, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair,
    NoWaitOperation, OperationFuture, RelayedCall, StatementAccess,
};
use crate::refusal::{Failure, RefusalCode, RefusalOf, RunId, SubjectTarget};

/// One output chunk of the attempt that holds `run`.
///
/// The writer of the attempt numbers its chunks 1, 2, 3 with no gap. The call
/// writes the chunk `seq` once: the same call again after a lost reply
/// (`OutcomeUnknownCallAgain`) finds the chunk and answers success. Runs only
/// for a queued attempt: an inline step has no output stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOutput {
    pub run: AttemptRun,
    pub seq: OutputSeq,
    pub chunk: OutputChunk,
}

/// What a conversion knows of this call.
const SITE: CallSite = CallSite {
    call: CallName::WriteOutput,
    access: StatementAccess::Writes,
    lost_reply: LostReplyRepair::CallAgain,
};

impl sealed::Sealed for WriteOutput {}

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
/// Writes one row to the output table of the run and commits it. It never
/// writes the end marker. A failure before the commit leaves no row; a lost
/// reply may hide a committed row, which the same call again finds.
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
    let pools = on.open_pools().map_err(|error| error.failure(&SITE))?;
    let request = AppendOutputChunkRequest {
        fence: attempt.fence,
        retention_class_id: operation.run.retention_class.get(),
        seq: operation.seq.get(),
        data: operation.chunk.into_bytes(),
        codec_root: attempt.tree_root,
    };
    let outcome = write_attempt_output_chunk(
        pools.main(),
        on.statement_log(),
        &request,
        Some(on.codec().as_ref()),
    )
    .await
    .map_err(|error| error.failure(&SITE))?;
    output_answer(outcome, CallName::WriteOutput)
}
