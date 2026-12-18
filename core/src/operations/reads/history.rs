//! `history`: the events of a workflow run in order, one page at a time.
//!
//! The events of a run live in four tables (`broker::workflow_history`). The
//! core reads each table after the cursor of the page, at most one page and
//! one row per table, merges them by time, and gives each event as the event
//! contract states it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::workflow_history::{read_history_sources, HistorySourceRows};
use crate::broker::workflow_reads::{
    read_workflow_run, WorkflowReadOutcome, WorkflowRunDetail, WorkflowRunLocation,
};
use crate::catalog::DeployCode;
use crate::client::Connected;
use crate::events::notice_of;
use crate::feed::decode::{decode_event, needs_of, read_facts, FactsReadError, NameCache};
use crate::feed::event::FeedEvent;
use crate::operations::reads::answers::{HistoryEventRead, HistoryPage, Page};
use crate::operations::reads::context::{
    codec_of, read_contract_broken, read_failure, read_site, until_closed, ReadContext,
};
use crate::operations::reads::convert::workflow_absent_failure;
use crate::operations::reads::history_events::{
    place_events, HistoryBuildError, PlacedEvent, UndecodedEvent,
};
use crate::operations::reads::paging::{history_cursor_at, history_window, PageAsked};
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{check_workflow_definition, ExpectedDefinition};
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::convert::RefusalOf;
use crate::refusal::{Failure, RefusalCode, RefusalKind, RunId, SubjectTarget, WorkflowRunId};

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
        RefusalCode::ValueErased,
    ]
];

/// The failure of a history that could not be built.
fn build_failure(error: &HistoryBuildError) -> Failure {
    match error {
        HistoryBuildError::EndRequestErased(erased) => {
            Failure::refused(RefusalKind::ValueErased, &erased.to_string())
        }
        HistoryBuildError::EndRequestCodecRefused(detail) => {
            Failure::refused(RefusalKind::Deploy(DeployCode::ValueCodecRefused), detail)
        }
        HistoryBuildError::StateReplay { .. }
        | HistoryBuildError::Shape(_)
        | HistoryBuildError::EndRequestPayload(_) => read_contract_broken(),
    }
}

/// Decodes the events of a page: the registry names that the stored events
/// hold ids of are read in one batch, and each event becomes its notice.
async fn decode_page(
    on: &Connected,
    ctx: &ReadContext,
    placed: Vec<PlacedEvent>,
) -> Result<Vec<HistoryEventRead>, Failure> {
    let site = read_site(CallName::History);
    let packed = placed.iter().filter_map(|item| match &item.event {
        UndecodedEvent::Packed(event) => Some(event),
        UndecodedEvent::Typed(_) => None,
    });
    let needs = needs_of(packed);
    let facts = read_facts(
        ctx.pool(),
        on.statement_log(),
        &NameCache::default(),
        &needs,
    )
    .await
    .map_err(|error| match error {
        FactsReadError::Statement(failure) => {
            crate::refusal::convert::database::database_failure(&failure, &site)
        }
        FactsReadError::Unreadable(row) => RefusalOf::failure(row, &site),
        FactsReadError::IncidentSuspects(_) => read_contract_broken(),
    })?;
    let mut items = Vec::with_capacity(placed.len());
    for item in placed {
        let event = match item.event {
            UndecodedEvent::Typed(event) => event,
            UndecodedEvent::Packed(packed) => match decode_event(&packed, &facts) {
                Ok(FeedEvent::WorkflowRun(event)) => event,
                Ok(_) | Err(_) => return Err(read_contract_broken()),
            },
        };
        let notice =
            notice_of(&FeedEvent::WorkflowRun(event)).map_err(|_| read_contract_broken())?;
        items.push(HistoryEventRead {
            at: item.at,
            notice,
        });
    }
    Ok(items)
}

/// The run that the call names, found; or the failure of its absence.
async fn found_run(
    on: &Connected,
    ctx: &ReadContext,
    op: &ReadHistory,
) -> Result<WorkflowRunDetail, Failure> {
    let call = CallName::History;
    let read = read_workflow_run(ctx.pool(), ctx.log(), op.run.uuid(), None, codec_of(on))
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowReadOutcome::Found(detail) => Ok(detail),
        WorkflowReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

/// The rows of the history after the window, or the failure of an absence.
async fn history_rows(
    ctx: &ReadContext,
    op: &ReadHistory,
    location: WorkflowRunLocation,
    window: crate::operations::reads::paging::HistoryWindow,
) -> Result<HistorySourceRows, Failure> {
    let call = CallName::History;
    let read = read_history_sources(ctx.pool(), ctx.log(), location, window.after, window.size)
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowReadOutcome::Found(rows) => Ok(rows),
        WorkflowReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

async fn read_history(on: &Connected, op: ReadHistory) -> Result<HistoryPage, Failure> {
    let call = CallName::History;
    let window = history_window(&op.page)?;
    let ctx = ReadContext::open(on, call)?;
    check_workflow_definition(&ctx, call, op.run, &op.expected).await?;
    let detail = found_run(on, &ctx, &op).await?;
    let location = WorkflowRunLocation {
        workflow_run_id: op.run.uuid(),
        retention_class_id: detail.run.retention_class_id,
    };
    let rows = history_rows(&ctx, &op, location, window).await?;
    let mut placed = place_events(&detail, &rows, window.after, codec_of(on))
        .map_err(|error| build_failure(&error))?;
    let next = match placed.len() > window.size {
        true => {
            placed.truncate(window.size);
            placed.last().map(|last| history_cursor_at(last.position))
        }
        false => None,
    };
    let items = decode_page(on, &ctx, placed).await?;
    Ok(Page { items, next })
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
