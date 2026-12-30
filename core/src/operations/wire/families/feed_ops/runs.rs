//! The run list on the wire (v9 `ops.list_runs`): the closed filter, the page
//! request and its cursor, and the page of run summaries.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::wire::forms::feed_ops_kit::bounded_text;
use perennial_core_store::broker::ops::list_runs::{
    RunFilter, RunListCursor, RunListRequest, RunSubject,
};
use perennial_core_store::broker::wire_forms::feed_ops_kit::cut_text;

use crate::client_calls::refusal_of::database::defect;
use crate::operations::commands::support::invalid_call;
use crate::operations::ops::public_runs::{PublicRunPage, PublicRunSummary};
use perennial_core_model::catalog::{InvalidCallCode, TaskRunStateCode, WorkflowRunStateCode};
use perennial_core_model::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, PAGE_MAXIMUM, QUARANTINE_DETAIL_MAXIMUM,
};

use perennial_core_model::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, TaskRunId,
};

use perennial_core_model::wire::scalars::{Decimal, Int, Items};

use perennial_core_model::{catalog_choice, wire_answer_rw, wire_request, wire_union};
use perennial_core_store::workflow_engine::quarantine::list::ListedQuarantine;
use perennial_core_store::workflow_engine::quarantine::render_quarantine_detail;

/// The most bytes of the text of a quarantine detail on the wire
/// (`Quarantine.detail`, the first difference of a replay). The rendered
/// text of the largest stored detail fits it; a longer text is cut with the
/// truncation mark.
pub const QUARANTINE_TEXT_WIRE_MAXIMUM: usize = QUARANTINE_DETAIL_MAXIMUM;

/// The largest page of a run list on the wire.
const PAGE_SIZE_MAXIMUM: i64 = PAGE_MAXIMUM as i64;

catalog_choice!(
    /// A task run state on the wire.
    TaskStateWire(TaskRunStateCode)
);

/// The members of a `list_runs` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListRunsRequest {
    pub filter: RunFilter,
    pub page_size: Int<1, PAGE_SIZE_MAXIMUM>,
    pub after: Option<RunListCursor>,
}

wire_request!(ListRunsRequest {
    filter: RunFilter => CallField::Filter,
    page_size: Int<1, PAGE_SIZE_MAXIMUM> => CallField::PageSize,
    after: Option<RunListCursor> => CallField::After,
});

impl ListRunsRequest {
    /// The page request of the call.
    ///
    /// Errors: the `InvalidCall` refusal of a page size below zero. The read
    /// of the request checks the page size, the names, the version and the
    /// cursor as the request of the list does, so a refusal of the list
    /// request is the defect `TypedValueRefusedByBroker`.
    pub fn page_request(self) -> Result<RunListRequest, Failure> {
        let size = usize::try_from(self.page_size.0).map_err(|_| {
            invalid_call(
                InvalidCallCode::CountOutOfRange,
                CallField::PageSize,
                "the page size is below zero",
            )
        })?;
        RunListRequest::new(self.filter, size, self.after).map_err(|_| {
            defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::TypedValueRefusedByBroker,
                },
                CoreComponent::Conversion,
            )
        })
    }
}

wire_answer_rw!(PublicRunPage {
    items: Items<PublicRunSummary, PAGE_MAXIMUM> = |page| Items(page.items.clone()),
    next_page: Option<RunListCursor> = |page| page.next_after,
    position: perennial_core_model::core::id_texts::FeedPositionText = |page| page.position,
} reads PublicRunPage {
    items: items.0,
    next_after: next_page,
    position,
});
