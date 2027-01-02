//! `GET /api/workflows/{workflow_run_id}/history`: the events of a workflow
//! run in the order of their time, one page at a time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::extract::{Path, RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Serialize;

use super::app::WebState;
use super::common::{parse_run_id, ApiError, QueryValues};
use super::event_json::event_json;
use super::routes::cursor_text;
use super::time_text::utc;
use super::view::PageView;
use perennial_core_model::core::id_texts::PageCursorText;
use perennial_core_model::events::FeedEventNotice;
use perennial_core_model::refusal::WorkflowRunId;
use perennial_core_operations::operations::reads::answers::HistoryEventRead;
use perennial_core_operations::operations::reads::history::ReadHistory;
use perennial_core_operations::operations::reads::paging::PageAsked;
use perennial_core_operations::operations::reads::target::{ExpectedDefinition, ExpectedForm};
use perennial_core_operations::operations::wire::families::reads::PageSize;

/// One event of a workflow run.
#[derive(Debug, Serialize)]
pub(crate) struct HistoryEventView {
    #[serde(serialize_with = "utc")]
    pub at: DateTime<Utc>,
    /// The event of the event contract, with its variant under `type` and its
    /// fields under their names. The page types of it are written from the
    /// schema of the contract.
    pub event: serde_json::Value,
}

impl HistoryEventView {
    /// The view of `read`.
    ///
    /// Errors: `STORED_ROW_REFUSED` for an event that is not of a workflow run
    /// or that its schema does not write.
    pub(super) fn of(read: &HistoryEventRead) -> Result<Self, ApiError> {
        let refused = |error: &dyn std::fmt::Display| ApiError::stored_row("history event", error);
        let event = match &read.notice.event {
            FeedEventNotice::WorkflowRun { event } => {
                event_json(event).map_err(|error| refused(&error))?
            }
            FeedEventNotice::TaskRun { .. }
            | FeedEventNotice::ChildProcessIncident { .. }
            | FeedEventNotice::TaskPlacementChanged { .. }
            | FeedEventNotice::ScheduleFireRefused { .. }
            | FeedEventNotice::HeldCallRefused { .. } => {
                return Err(refused(&"the event is not of a workflow run"))
            }
        };
        Ok(Self { at: read.at, event })
    }
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/workflows/{workflow_run_id}/history", get(run_history))
}

fn page_of(query: &QueryValues) -> Result<PageAsked, ApiError> {
    query.refuse_unknown(&["size", "after"])?;
    let size =
        PageSize::new(query.page_size()?).map_err(|error| ApiError::invalid(error.to_string()))?;
    let after = query
        .last("after")
        .map(PageCursorText::parse)
        .transpose()
        .map_err(|error| ApiError::invalid(error.to_string()))?;
    Ok(PageAsked { size, after })
}

async fn run_history(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<PageView<HistoryEventView>>, ApiError> {
    let run = WorkflowRunId::new(parse_run_id(&raw_id)?);
    let page = page_of(&QueryValues::parse(raw.as_deref()))?;
    let history = state
        .run(ReadHistory {
            run,
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            page,
        })
        .await?;
    let next_cursor = history
        .next
        .map(|cursor| cursor_text(cursor.to_text()))
        .transpose()?;
    Ok(Json(PageView {
        entries: history
            .items
            .iter()
            .map(HistoryEventView::of)
            .collect::<Result<_, _>>()?,
        has_more: next_cursor.is_some(),
        next_cursor,
    }))
}
