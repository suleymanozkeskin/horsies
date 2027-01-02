//! `GET /api/workers/incidents`: the child processes that died, by worker and
//! exit kind.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::extract::{RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Serialize;

use super::app::WebState;
use super::common::{ApiCode, ApiError, QueryValues};
use super::time_text::utc;
use super::StatusCode;
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::child_exits::{
    read_child_exits, ChildExitsError, WorkerChildExits,
};

/// The deaths of the child processes of one worker with one exit kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ChildExitGroupView {
    pub worker_id: i32,
    pub exit_kind: ChildProcessExitKind,
    /// The signal number or the exit code of the latest death. `None`: the
    /// exit kind has no value.
    pub latest_exit_value: Option<i32>,
    pub incidents: u64,
    #[serde(serialize_with = "utc")]
    pub latest_at: DateTime<Utc>,
}

/// The groups of every worker that the reaper has not finished, by worker and
/// exit kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ChildExitsView {
    pub groups: Vec<ChildExitGroupView>,
}

impl From<&WorkerChildExits> for ChildExitGroupView {
    fn from(group: &WorkerChildExits) -> Self {
        Self {
            worker_id: group.worker_id,
            exit_kind: group.latest_exit.kind,
            latest_exit_value: group.latest_exit.value,
            incidents: group.incidents,
            latest_at: group.latest_at,
        }
    }
}

fn read_error(error: &ChildExitsError) -> ApiError {
    match error {
        ChildExitsError::TooManyGroups { .. } => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::ReadFailed,
            error.to_string(),
        ),
        ChildExitsError::StoredExit { .. } => ApiError::stored_row("child process exits", error),
        ChildExitsError::Broker(broker) => ApiError::from_broker("child process exits", broker),
    }
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/workers/incidents", get(incidents))
}

async fn incidents(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<ChildExitsView>, ApiError> {
    QueryValues::parse(raw.as_deref()).refuse_unknown(&[])?;
    let pools = state.open().await?;
    let groups = read_child_exits(pools.main(), StatementLog::Off)
        .await
        .map_err(|error| read_error(&error))?;
    Ok(Json(ChildExitsView {
        groups: groups.iter().map(ChildExitGroupView::from).collect(),
    }))
}
