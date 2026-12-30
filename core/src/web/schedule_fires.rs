//! `GET /api/schedules/{schedule_name}/fires`: the past fires of a schedule,
//! newest first, and the coming fire times that the schedule list shows.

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
use super::common::{ApiError, QueryValues};
use super::ops_routes::StateView;
use super::routes::{cursor_text, page_error};
use super::time_text::{utc, RunIdView};
use super::view::PageView;
use perennial_core_model::catalog::{RunEndKind, TaskRunStateCode, WorkflowRunStateCode};
use perennial_core_model::core::schedule_times::next_fire_time_after;
use perennial_core_operations::operations::commands::ListScheduleFires;
use perennial_core_store::broker::schedules::{
    FireIssuer, FiredRunState, ScheduleFireEntry, ScheduleFireEntryKind, ScheduleFiresCursor,
    ScheduleFiresPageRequest, ScheduleFiringState, ScheduleRecord,
};

const FIRE_LIST_PARAMETERS: &[&str] = &["since", "size", "after"];

/// The most coming fire times of one schedule in one answer. Engine tuning:
/// a higher value makes a longer row on the page and a larger answer. Each
/// time is computed alone, so the first times do not depend on it.
pub(super) const NEXT_FIRES_MAXIMUM: usize = 50;

/// Who fired the fire time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum FiredByView {
    Scheduler,
    /// A command of an operator.
    Command,
}

/// Where the run of a fire stands.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum FiredRunView {
    Open {
        state: StateView,
    },
    Ended {
        end_kind: RunEndKind,
        #[serde(serialize_with = "utc")]
        ended_at: DateTime<Utc>,
    },
}

/// One fire time of a schedule. `skipped_before`: the fire times that the
/// schedule passed over since its fire before this one.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ScheduleFireView {
    Fired {
        #[serde(serialize_with = "utc")]
        fire_time: DateTime<Utc>,
        run_id: RunIdView,
        target_name: String,
        fired_by: FiredByView,
        run: FiredRunView,
        skipped_before: i32,
    },
    Refused {
        #[serde(serialize_with = "utc")]
        fire_time: DateTime<Utc>,
        /// Why the fire time made no run: [`perennial_core_store::broker::schedules::ScheduleRefusalCause`].
        cause: &'static str,
        skipped_before: i32,
    },
}

impl From<FireIssuer> for FiredByView {
    fn from(issuer: FireIssuer) -> Self {
        match issuer {
            FireIssuer::Scheduler => Self::Scheduler,
            FireIssuer::Command { command_id: _ } => Self::Command,
        }
    }
}

fn run_view<Code>(state: FiredRunState<Code>, open: impl Fn(Code) -> StateView) -> FiredRunView {
    match state {
        FiredRunState::Open { state_code } => FiredRunView::Open {
            state: open(state_code),
        },
        FiredRunState::Ended { end_kind, ended_at } => FiredRunView::Ended { end_kind, ended_at },
    }
}

fn task_run_view(state: FiredRunState<TaskRunStateCode>) -> FiredRunView {
    run_view(state, StateView::Task)
}

fn workflow_run_view(state: FiredRunState<WorkflowRunStateCode>) -> FiredRunView {
    run_view(state, StateView::Workflow)
}

impl From<&ScheduleFireEntry> for ScheduleFireView {
    fn from(entry: &ScheduleFireEntry) -> Self {
        let fire_time = entry.fire_time;
        match &entry.kind {
            ScheduleFireEntryKind::FiredTaskRun {
                task_run_id,
                task_name,
                fired_by,
                skipped_before,
                state,
                ..
            } => Self::Fired {
                fire_time,
                run_id: RunIdView::Task(*task_run_id),
                target_name: task_name.clone(),
                fired_by: (*fired_by).into(),
                run: task_run_view(*state),
                skipped_before: *skipped_before,
            },
            ScheduleFireEntryKind::FiredWorkflowRun {
                workflow_run_id,
                workflow_name,
                fired_by,
                skipped_before,
                state,
                ..
            } => Self::Fired {
                fire_time,
                run_id: RunIdView::Workflow(*workflow_run_id),
                target_name: workflow_name.clone(),
                fired_by: (*fired_by).into(),
                run: workflow_run_view(*state),
                skipped_before: *skipped_before,
            },
            ScheduleFireEntryKind::Refused {
                cause,
                refused_at: _,
                skipped_before,
            } => Self::Refused {
                fire_time,
                cause: cause.as_str(),
                skipped_before: *skipped_before,
            },
        }
    }
}

/// The first `count` coming fire times of the schedule: none for a paused
/// schedule, and fewer when its pattern gives no more. Pure.
///
/// Errors: `STORED_ROW_REFUSED` for a stored time zone that is not known.
pub(super) fn next_fires(
    record: &ScheduleRecord,
    count: usize,
) -> Result<Vec<DateTime<Utc>>, ApiError> {
    match record.firing_state {
        ScheduleFiringState::Paused => return Ok(Vec::new()),
        ScheduleFiringState::Firing => {}
    }
    let mut times = Vec::with_capacity(count);
    let mut coming = Some(record.next_fire_at);
    while let Some(time) = coming.filter(|_| times.len() < count) {
        times.push(time);
        coming = next_fire_time_after(&record.pattern, &record.timezone, time)
            .map_err(|error| ApiError::stored_row("time zone of a schedule", &error))?;
    }
    Ok(times)
}

/// The number of coming fire times that the query asks for: none by default.
pub(super) fn next_fires_asked(query: &QueryValues) -> Result<usize, ApiError> {
    match query.last("next_fires") {
        None => Ok(0),
        Some(raw) => match raw.parse::<usize>() {
            Ok(count) if count <= NEXT_FIRES_MAXIMUM => Ok(count),
            Ok(_) | Err(_) => Err(ApiError::invalid(format!(
                "next_fires must be a whole number from 0 to {NEXT_FIRES_MAXIMUM}, got {raw:?}"
            ))),
        },
    }
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/schedules/{schedule_name}/fires", get(schedule_fires))
}

/// The start of the window. It is required: a read with no start looks into
/// each partition that the runs of the schedule can be in.
fn since_of(query: &QueryValues) -> Result<DateTime<Utc>, ApiError> {
    let text = query
        .last("since")
        .ok_or_else(|| ApiError::invalid("since is required: an RFC 3339 time"))?;
    DateTime::parse_from_rfc3339(text)
        .map(|time| time.with_timezone(&Utc))
        .map_err(|error| {
            ApiError::invalid(format!(
                "since must be an RFC 3339 time, got {text:?}: {error}"
            ))
        })
}

fn request_of(name: &str, query: &QueryValues) -> Result<ScheduleFiresPageRequest, ApiError> {
    query.refuse_unknown(FIRE_LIST_PARAMETERS)?;
    let since = since_of(query)?;
    let size = query.page_size()?;
    match query.last("after") {
        None => ScheduleFiresPageRequest::first(name, size),
        Some(text) => ScheduleFiresCursor::parse(text)
            .and_then(|cursor| ScheduleFiresPageRequest::after(name, cursor, size)),
    }
    .map(|request| request.with_window(Some(since), None))
    .map_err(|error| page_error(&error))
}

async fn schedule_fires(
    State(state): State<WebState>,
    Path(name): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<PageView<ScheduleFireView>>, ApiError> {
    let request = request_of(&name, &QueryValues::parse(raw.as_deref()))?;
    let page = state.run(ListScheduleFires { request }).await?;
    let next_cursor = page
        .next_cursor
        .map(|cursor| cursor_text(cursor.to_text()))
        .transpose()?;
    Ok(Json(PageView {
        entries: page.entries.iter().map(ScheduleFireView::from).collect(),
        next_cursor,
        has_more: page.has_more,
    }))
}
