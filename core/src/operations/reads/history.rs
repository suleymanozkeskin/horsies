//! `history`: the events of a workflow run in order, one page at a time.
//!
//! The core reads the stored events of the run in one snapshot, and the page
//! cuts that list.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::workflow_reads::{read_workflow_run_events, WorkflowReadOutcome};
use crate::client::Connected;
use crate::operations::reads::answers::HistoryPage;
use crate::operations::reads::context::{read_failure, until_closed, ReadContext};
use crate::operations::reads::convert::workflow_absent_failure;
use crate::operations::reads::paging::{page_within, window_of, ListKind, PageAsked};
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{check_workflow_definition, ExpectedDefinition};
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::{Failure, RefusalCode, RunId, SubjectTarget, WorkflowRunId};

/// `history`: one page of the events of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadHistory {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub page: PageAsked,
}

/// The refusals of `history`: the read refusals and the refusals of a page.
const HISTORY_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::CountOutOfRange,
        RefusalCode::CursorOfAnotherList,
        RefusalCode::TextFormMalformed,
        RefusalCode::TextFromNewerFormat,
    ]
];

async fn read_history(on: &Connected, op: ReadHistory) -> Result<HistoryPage, Failure> {
    let call = CallName::History;
    let window = window_of(ListKind::Events, &op.page)?;
    let ctx = ReadContext::open(on, call)?;
    check_workflow_definition(on, &ctx, call, op.run, &op.expected).await?;
    let read = read_workflow_run_events(ctx.pool(), ctx.log(), op.run.uuid(), None)
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowReadOutcome::Found(events) => Ok(page_within(
            ListKind::Events,
            events,
            |event| event.seq,
            window,
        )),
        WorkflowReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

impl sealed::Sealed for ReadHistory {}

impl CoreOperation for ReadHistory {
    const CALL: CallName = CallName::History;
    const REFUSALS: &'static [RefusalCode] = HISTORY_REFUSALS;
    type Answer = HistoryPage;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, HistoryPage> {
        Box::pin(until_closed(on, Self::CALL, read_history(on, self)))
    }
}
