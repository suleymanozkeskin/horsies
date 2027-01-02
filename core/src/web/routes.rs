//! The read routes of the web handler. Each route runs one v9 read and
//! answers its view. A read answers a status and a code for every expected
//! outcome: absence by its reason (404), a page request that the read
//! refuses (400), a failed database (503 or 500). A route writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use axum::extract::{Path, RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use uuid::Uuid;

use perennial_core_model::catalog::{QuarantineReason, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::core::value_codec::CodecRoot;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::history_reads::{
    list_task_runs, read_task_run_attempts, read_task_run_detail, TaskReadError,
};
use perennial_core_store::broker::ops::limit_list::list_limits;
use perennial_core_store::broker::ops::workflow_view::{
    read_workflow_view, StepFacts, WorkflowViewBounds,
};
use perennial_core_store::broker::output_chunks::cut_outputs::list_cut_outputs;
use perennial_core_store::broker::published_values::{
    list_task_published_values, TaskPublishedValueList,
};
use perennial_core_store::broker::queue_pauses::{
    list_paused_queues, PausedQueueInfo, QueuePauseError,
};
use perennial_core_store::broker::schedules::{
    list_schedules, ScheduleError, ScheduleFiringState, ScheduleListCursor,
    ScheduleListPageRequest, ScheduleOwner,
};
use perennial_core_store::broker::workflow_reads::{
    absence_without_leaf, list_workflow_runs, read_graph_shape, read_workflow_run,
    GraphShapeReadOutcome, WorkflowAbsenceReason, WorkflowListCursor, WorkflowListPageRequest,
    WorkflowReadError, WorkflowReadOutcome, WorkflowRunLocation,
};
use perennial_core_store::history::reads::{
    PageRequestError, TaskAbsenceReason, TaskListCursor, TaskListPageRequest, TaskReadOutcome,
};
use perennial_core_store::workflow_engine::quarantine::list::{
    first_quarantined_of, list_quarantined_runs, QuarantinedRunCursor, QuarantinedRunListRequest,
    ReasonFilter, VersionFilter,
};

use super::app::{open_pools_of, WebState};
use super::closed_values::{value_by_name, value_in};
use super::codec::RunDetailCodec;
use super::common::{parse_run_id, ApiCode, ApiError, QueryValues};
use super::run_parts::{published_value_views, SHOWN_VALUE_STORED_BYTES};
use super::schedule_fires::next_fires_asked;
use super::view::{
    graph_nodes, quarantine_page, quarantined_child_wait, segment_fill_warning, step_views,
    task_page, workflow_page, AttemptView, PageView, QuarantineEntryView, RunLimitView,
    ScheduleView, TaskDetailView, TaskOutputView, TaskRunView, WorkflowDetailView, WorkflowRunView,
    NEWEST_ROWS_MAXIMUM,
};

const LOG: StatementLog = StatementLog::Off;

/// How much of a workflow run one detail holds, when the ended segments of the
/// run have steps up to the position `ended_steps` (0: they have none).
const fn detail_bounds(ended_steps: i32) -> WorkflowViewBounds {
    WorkflowViewBounds {
        steps_after: ended_steps,
        newest_rows: NEWEST_ROWS_MAXIMUM,
        published_value_bytes: SHOWN_VALUE_STORED_BYTES,
    }
}

/// The query parameters of each list route, in declaration order.
const TASK_LIST_PARAMETERS: &[&str] = &["size", "after", "task_name", "origin", "live_only"];
const WORKFLOW_LIST_PARAMETERS: &[&str] = &[
    "size",
    "after",
    "workflow_name",
    "version",
    "form",
    "state",
    "origin",
    "open_only",
];
const QUARANTINE_LIST_PARAMETERS: &[&str] =
    &["size", "after", "reason", "workflow_name", "version"];
const LIMIT_LIST_PARAMETERS: &[&str] = &["size", "after"];
const SCHEDULE_LIST_PARAMETERS: &[&str] = &["size", "after", "owner", "firing_state", "next_fires"];
const NO_PARAMETERS: &[&str] = &[];

pub(crate) fn read_router() -> Router<WebState> {
    Router::new()
        .route("/tasks", get(list_tasks))
        .route("/tasks/{task_run_id}", get(task_detail))
        .route("/workflows", get(list_workflows))
        .route("/workflows/{workflow_run_id}", get(workflow_detail))
        .route("/quarantines", get(list_quarantines))
        .route("/run-limits", get(list_run_limits))
        .route("/schedules", get(list_data_schedules))
        .route("/queues", get(paused_queues))
}

pub(crate) fn page_error(error: &PageRequestError) -> ApiError {
    ApiError::invalid(error.to_string())
}

/// The answer for a task run that is absent, by the reason of the read.
fn task_absence(task_run_id: Uuid, reason: TaskAbsenceReason) -> ApiError {
    match reason {
        TaskAbsenceReason::RunNotFound => ApiError::not_found(
            ApiCode::RunNotFound,
            format!("no task run {task_run_id} was ever recorded"),
        ),
        TaskAbsenceReason::RunDroppedByRetention => ApiError::not_found(
            ApiCode::RunDroppedByRetention,
            format!("task run {task_run_id} was dropped by its retention class"),
        ),
        TaskAbsenceReason::RunDroppedOutsideRetention => ApiError::not_found(
            ApiCode::RunDroppedOutsideRetention,
            format!("the partition of task run {task_run_id} was dropped outside retention"),
        ),
        TaskAbsenceReason::RunNotFoundMayStillCommit => ApiError::not_found(
            ApiCode::RunNotFoundMayStillCommit,
            format!("task run {task_run_id} is not visible yet and may still commit"),
        ),
    }
}

pub(crate) fn workflow_absence(run_id: Uuid, reason: WorkflowAbsenceReason) -> ApiError {
    task_absence(
        run_id,
        match reason {
            WorkflowAbsenceReason::RunNotFound => TaskAbsenceReason::RunNotFound,
            WorkflowAbsenceReason::RunDroppedByRetention => {
                TaskAbsenceReason::RunDroppedByRetention
            }
            WorkflowAbsenceReason::RunDroppedOutsideRetention => {
                TaskAbsenceReason::RunDroppedOutsideRetention
            }
            WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                TaskAbsenceReason::RunNotFoundMayStillCommit
            }
        },
    )
}

fn task_read_error(error: &TaskReadError) -> ApiError {
    match error {
        TaskReadError::Page(page) => page_error(page),
        TaskReadError::InvalidTaskName { .. } | TaskReadError::InvalidKey { .. } => {
            ApiError::invalid(error.to_string())
        }
        TaskReadError::Codec(_)
        | TaskReadError::OutputChunk(_)
        | TaskReadError::PublishedValue(_) => ApiError::stored_row("task read", error),
        TaskReadError::Broker(broker) => ApiError::from_broker("task read", broker),
    }
}

pub(crate) fn workflow_read_error(error: &WorkflowReadError) -> ApiError {
    match error {
        WorkflowReadError::Page(page) => page_error(page),
        WorkflowReadError::InvalidWorkflowName { .. } | WorkflowReadError::InvalidKey { .. } => {
            ApiError::invalid(error.to_string())
        }
        WorkflowReadError::Codec(_) => ApiError::stored_row("workflow read", error),
        WorkflowReadError::Broker(broker) => ApiError::from_broker("workflow read", broker),
    }
}

/// What a read of the workflow run `run_id` found, or the answer for a read
/// that failed and for a run that is absent.
pub(super) fn found_run<T>(
    run_id: Uuid,
    read: Result<WorkflowReadOutcome<T>, WorkflowReadError>,
) -> Result<T, ApiError> {
    match read.map_err(|error| workflow_read_error(&error))? {
        WorkflowReadOutcome::Found(found) => Ok(found),
        WorkflowReadOutcome::Absent(reason) => Err(workflow_absence(run_id, reason)),
    }
}

pub(super) fn cursor_text<E: std::fmt::Display>(
    cursor: Result<String, E>,
) -> Result<String, ApiError> {
    cursor.map_err(|error| ApiError::stored_row("page cursor", &error))
}

// ---- task runs ----

async fn list_tasks(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<PageView<super::view::TaskEntryView>>, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(TASK_LIST_PARAMETERS)?;
    let size = query.page_size()?;
    let mut request = match query.last("after") {
        None => TaskListPageRequest::first(size),
        Some(text) => {
            TaskListCursor::parse(text).and_then(|cursor| TaskListPageRequest::after(cursor, size))
        }
    }
    .map_err(|error| page_error(&error))?;
    if let Some(name) = query.last("task_name") {
        request = request.with_task_name(name);
    }
    if let Some(origin) = query.last("origin") {
        request = request.with_origin(value_by_name::<TaskRunOrigin>("origin", origin)?);
    }
    request = request.with_live_only(query.flag("live_only")?);
    let pools = state.open().await?;
    let page = list_task_runs(pools.main(), LOG, &request)
        .await
        .map_err(|error| task_read_error(&error))?;
    let cursor = page
        .next_cursor
        .map(|c| cursor_text(c.to_text()))
        .transpose()?;
    Ok(Json(task_page(&page, cursor)))
}

/// The attempts of the task run `task_run_id`, and what the database holds of its live output.
async fn attempts_and_output(
    pool: &perennial_core_db::db::CorePool,
    task_run_id: Uuid,
    class: i16,
    codec: &RunDetailCodec,
) -> Result<(Vec<AttemptView>, TaskOutputView), ApiError> {
    let attempts =
        match read_task_run_attempts(pool, LOG, task_run_id, Some(class), Some(codec), None)
            .await
            .map_err(|error| task_read_error(&error))?
        {
            TaskReadOutcome::Found(read) => read.attempts,
            TaskReadOutcome::Absent { reason, .. } => {
                return Err(task_absence(task_run_id, reason))
            }
        };
    let last_attempt = attempts
        .iter()
        .map(|entry| entry.attempt)
        .max()
        .unwrap_or(0);
    let output = list_cut_outputs(pool, LOG, task_run_id, class, last_attempt)
        .await
        .map_err(|error| ApiError::from_broker("cut outputs", &error))?;
    Ok((attempts.iter().map(Into::into).collect(), output.into()))
}

async fn task_detail(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
) -> Result<Json<TaskDetailView>, ApiError> {
    let task_run_id = parse_run_id(&raw_id)?;
    let connected = state.connect().await?;
    let pools = open_pools_of(&connected)?;
    let pool = pools.main();
    let codec = RunDetailCodec::new(Arc::clone(connected.codec()));
    let detail = match read_task_run_detail(pool, LOG, task_run_id, None, Some(&codec), None)
        .await
        .map_err(|error| task_read_error(&error))?
    {
        TaskReadOutcome::Found(detail) => detail,
        TaskReadOutcome::Absent { reason, .. } => return Err(task_absence(task_run_id, reason)),
    };
    let class = detail.run.retention_class_id;
    let (attempts, output) = attempts_and_output(pool, task_run_id, class, &codec).await?;
    let published =
        list_task_published_values(pool, LOG, task_run_id, class, SHOWN_VALUE_STORED_BYTES)
            .await
            .map_err(|error| ApiError::from_broker("published values", &error))?;
    let published_values = match published {
        TaskPublishedValueList::Listed(values) => {
            published_value_views(&values, connected.codec().as_ref())
        }
        // The run had its leaf in the reads above.
        TaskPublishedValueList::MissingLeaf { .. } => {
            let reason = absence_without_leaf(pool, LOG, (task_run_id, class))
                .await
                .map_err(|error| ApiError::from_broker("absent task run", &error))?;
            return Err(task_absence(task_run_id, reason));
        }
    };
    Ok(Json(TaskDetailView {
        run: TaskRunView::of(&detail)?,
        attempts,
        output,
        published_values,
    }))
}

// ---- workflow runs ----

fn workflow_request(query: &QueryValues) -> Result<WorkflowListPageRequest, ApiError> {
    query.refuse_unknown(WORKFLOW_LIST_PARAMETERS)?;
    let size = query.page_size()?;
    let mut request = match query.last("after") {
        None => WorkflowListPageRequest::first(size),
        Some(text) => WorkflowListCursor::parse(text)
            .and_then(|cursor| WorkflowListPageRequest::after(cursor, size)),
    }
    .map_err(|error| page_error(&error))?;
    if let Some(name) = query.last("workflow_name") {
        request = request.with_workflow_name(name);
    }
    if let Some(version) = query.last("version") {
        let version = super::common::parse_whole("version", version, 1)?;
        let version = i16::try_from(version)
            .map_err(|_| ApiError::invalid(format!("version {version} is out of range")))?;
        request = request.with_version(version);
    }
    if let Some(form) = query.last("form") {
        request = request.with_form(value_in("form", form, WORKFLOW_FORMS)?);
    }
    if let Some(state) = query.last("state") {
        request = request.with_state(value_by_name::<WorkflowRunState>("state", state)?);
    }
    if let Some(origin) = query.last("origin") {
        request = request.with_origin(value_by_name("origin", origin)?);
    }
    Ok(request.with_open_only(query.flag("open_only")?))
}

/// Each owner of a schedule with its name in the query.
const SCHEDULE_OWNERS: &[(&str, ScheduleOwner)] =
    &[("CODE", ScheduleOwner::Code), ("DATA", ScheduleOwner::Data)];

/// Each firing state of a schedule with its name in the query.
const FIRING_STATES: &[(&str, ScheduleFiringState)] = &[
    ("FIRING", ScheduleFiringState::Firing),
    ("PAUSED", ScheduleFiringState::Paused),
];

/// The names of the forms in the query.
const WORKFLOW_FORMS: &[(&str, WorkflowForm)] = &[
    ("GRAPH", WorkflowForm::Graph),
    ("DURABLE_FUNCTION", WorkflowForm::DurableFunction),
];

async fn list_workflows(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<PageView<super::view::WorkflowEntryView>>, ApiError> {
    let request = workflow_request(&QueryValues::parse(raw.as_deref()))?;
    let pools = state.open().await?;
    let page = list_workflow_runs(pools.main(), LOG, &request)
        .await
        .map_err(|error| workflow_read_error(&error))?;
    let cursor = page
        .next_cursor
        .map(|c| cursor_text(c.to_text()))
        .transpose()?;
    Ok(Json(workflow_page(&page, cursor)))
}

/// The child run of the first open child step of `steps` whose child run is
/// quarantined: one read for all of them.
async fn quarantined_child(
    pool: &perennial_core_db::db::CorePool,
    steps: &[StepFacts],
) -> Result<Option<Uuid>, ApiError> {
    let open_children: Vec<Uuid> = steps
        .iter()
        .filter(|step| !step.state.is_terminal())
        .filter_map(|step| step.child_workflow_run_id)
        .collect();
    first_quarantined_of(pool, LOG, &open_children)
        .await
        .map_err(|error| ApiError::from_broker("quarantined child read", &error))
}

async fn workflow_detail(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
) -> Result<Json<WorkflowDetailView>, ApiError> {
    let run_id = parse_run_id(&raw_id)?;
    let connected = state.connect().await?;
    let pools = open_pools_of(&connected)?;
    let pool = pools.main();
    let codec = RunDetailCodec::new(Arc::clone(connected.codec()));
    let detail = found_run(
        run_id,
        read_workflow_run(pool, LOG, run_id, None, Some(&codec)).await,
    )?;
    let location = WorkflowRunLocation {
        workflow_run_id: run_id,
        retention_class_id: detail.run.retention_class_id,
    };
    let root = CodecRoot::workflow_run(detail.run.root_workflow_run_id);
    // A graph has no segments: the detail holds all its nodes.
    let ended_steps = detail.run.segment_first_seq.unwrap_or(0);
    let bounds = detail_bounds(ended_steps);
    let parts = found_run(
        run_id,
        read_workflow_view(pool, LOG, location, root, bounds).await,
    )?;
    let shape = match detail.run.form {
        WorkflowForm::Graph => {
            match read_graph_shape(pool, LOG, run_id, Some(location.retention_class_id))
                .await
                .map_err(|error| workflow_read_error(&error))?
            {
                GraphShapeReadOutcome::Found(shape) => Some(shape),
                GraphShapeReadOutcome::GraphNotBuiltYet
                | GraphShapeReadOutcome::NotAGraphWorkflow => None,
                GraphShapeReadOutcome::Absent(reason) => {
                    return Err(workflow_absence(run_id, reason))
                }
            }
        }
        WorkflowForm::DurableFunction => None,
    };
    let child = quarantined_child(pool, &parts.steps).await?;
    let mut run = WorkflowRunView::of(&detail)?;
    run.wait_summary = child
        .map(quarantined_child_wait)
        .transpose()
        .map_err(|error| ApiError::stored_row("child run id", &error))?;
    run.segment_fill_warning = segment_fill_warning(&detail, &parts.steps, &state.segment_limits);
    Ok(Json(WorkflowDetailView {
        run,
        steps: step_views(&parts.steps, shape.as_ref(), &parts.wake_ups.rows),
        steps_truncated: ended_steps > 0,
        graph: shape.as_ref().map(graph_nodes),
        open_waits: parts.open_waits.iter().map(Into::into).collect(),
        signals: parts.signals.rows.iter().map(Into::into).collect(),
        signals_truncated: parts.signals.older_left_out,
        published_values: published_value_views(
            &parts.published_values,
            connected.codec().as_ref(),
        ),
        end_hooks: parts.run_hooks.iter().map(Into::into).collect(),
        wake_ups: parts.wake_ups.rows.iter().map(Into::into).collect(),
        wake_ups_truncated: parts.wake_ups.older_left_out,
    }))
}

// ---- quarantines ----

fn quarantine_request(query: &QueryValues) -> Result<QuarantinedRunListRequest, ApiError> {
    query.refuse_unknown(QUARANTINE_LIST_PARAMETERS)?;
    let size = query.page_size()?;
    let mut request = QuarantinedRunListRequest::first(size).map_err(|e| page_error(&e))?;
    if let Some(text) = query.last("after") {
        let cursor = QuarantinedRunCursor::parse(text).map_err(|e| page_error(&e))?;
        request = request.next(cursor, size).map_err(|e| page_error(&e))?;
    }
    if let Some(reason) = query.last("reason") {
        request.reasons =
            ReasonFilter::Only(vec![value_by_name::<QuarantineReason>("reason", reason)?]);
    }
    request.versions = match (query.last("workflow_name"), query.last("version")) {
        (None, None) => VersionFilter::Every,
        (Some(name), None) => VersionFilter::OfName(name.to_owned()),
        (Some(name), Some(version)) => {
            let version = super::common::parse_whole("version", version, 1)?;
            VersionFilter::One {
                workflow_name: name.to_owned(),
                version: i16::try_from(version)
                    .map_err(|_| ApiError::invalid(format!("version {version} is out of range")))?,
            }
        }
        (None, Some(_)) => {
            return Err(ApiError::invalid("version needs workflow_name"));
        }
    };
    Ok(request)
}

async fn list_quarantines(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<PageView<QuarantineEntryView>>, ApiError> {
    let request = quarantine_request(&QueryValues::parse(raw.as_deref()))?;
    let pools = state.open().await?;
    let page = list_quarantined_runs(pools.main(), LOG, &request)
        .await
        .map_err(|error| ApiError::from_broker("quarantine list", &error))?;
    let cursor = page.next.map(|c| cursor_text(c.to_text())).transpose()?;
    Ok(Json(quarantine_page(&page, cursor)))
}

// ---- run limits ----

async fn list_run_limits(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<PageView<RunLimitView>>, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(LIMIT_LIST_PARAMETERS)?;
    let size = query.page_size()?;
    let after = query.last("after").unwrap_or_default();
    let pools = state.open().await?;
    let pool = pools.main();
    let asked = u32::try_from(size).map_err(|error| ApiError::invalid(error.to_string()))?;
    let mut limits = list_limits(pool, LOG, after, asked)
        .await
        .map_err(|error| ApiError::from_broker("run limit list", &error))?;
    let has_more = limits.len() > size;
    limits.truncate(size);
    Ok(Json(PageView {
        next_cursor: match has_more {
            true => limits.last().map(|limit| limit.name.clone()),
            false => None,
        },
        entries: limits.iter().map(RunLimitView::from).collect(),
        has_more,
    }))
}

// ---- data schedules ----

/// The answer for a failed schedule read or command. The variants that a
/// list, a pause or a resume cannot produce are `UNEXPECTED_REFUSAL`.
pub(crate) fn schedule_error(what: &str, error: &ScheduleError) -> ApiError {
    let detail = format!("{what}: {error}");
    match error {
        ScheduleError::InvalidScheduleName { .. }
        | ScheduleError::InvalidOperatorReason { .. }
        | ScheduleError::InvalidCommandId { .. } => ApiError::invalid(detail),
        ScheduleError::Page(page) => page_error(page),
        ScheduleError::ScheduleNotRegistered { .. } => {
            ApiError::not_found(ApiCode::ScheduleNotRegistered, detail)
        }
        ScheduleError::ScheduleWasRemoved { .. } => {
            ApiError::conflict(ApiCode::ScheduleWasRemoved, detail)
        }
        ScheduleError::CommandIdReused { .. } => {
            ApiError::conflict(ApiCode::CommandIdReused, detail)
        }
        ScheduleError::RequestRecordLostToRetention { .. } => {
            ApiError::conflict(ApiCode::OutcomeUnknowable, detail)
        }
        ScheduleError::OutcomeUnknown { .. } => ApiError::lost_reply(what),
        ScheduleError::Codec(_) => ApiError::stored_row(what, error),
        ScheduleError::Broker(broker) => ApiError::from_broker(what, broker),
        ScheduleError::InvalidPattern { .. }
        | ScheduleError::InvalidTimezone { .. }
        | ScheduleError::InvalidCatchUp { .. }
        | ScheduleError::InvalidPriority { .. }
        | ScheduleError::InvalidRetentionClassId { .. }
        | ScheduleError::NoComputableNextFire { .. }
        | ScheduleError::ScheduleOwnedByCode { .. }
        | ScheduleError::ScheduleNameTaken { .. }
        | ScheduleError::ScheduleTargetNotRegistered { .. }
        | ScheduleError::ScheduleTargetNotQueued { .. }
        | ScheduleError::RetentionClassNotRegistered { .. }
        | ScheduleError::ClusterSettingsNotRegistered
        | ScheduleError::ValueOverRegisteredLimit { .. }
        | ScheduleError::NotAFireTimeOfPattern { .. }
        | ScheduleError::FireTimeTakenByAnotherRun { .. }
        | ScheduleError::IdRangeClosed { .. }
        | ScheduleError::IdRangeNotOpen { .. }
        | ScheduleError::RunLimitFull { .. }
        | ScheduleError::QueueNotServedForTaskMode { .. }
        | ScheduleError::InvalidInput { .. }
        | ScheduleError::InputFieldRunLimitNotSupported { .. }
        | ScheduleError::InputFieldRunLimitKeyMissing { .. }
        | ScheduleError::InputFieldRunLimitKeyNotCanonical { .. } => ApiError::new(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::UnexpectedRefusal,
            detail,
        ),
    }
}

async fn list_data_schedules(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<PageView<ScheduleView>>, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(SCHEDULE_LIST_PARAMETERS)?;
    let next_fires = next_fires_asked(&query)?;
    let size = query.page_size()?;
    let mut request = ScheduleListPageRequest::first(size).map_err(|e| page_error(&e))?;
    if let Some(text) = query.last("after") {
        request.after = Some(ScheduleListCursor::parse(text).map_err(|e| page_error(&e))?);
    }
    request.owner = query
        .last("owner")
        .map(|owner| value_in("owner", owner, SCHEDULE_OWNERS))
        .transpose()?;
    request.firing_state = query
        .last("firing_state")
        .map(|state| value_in("firing_state", state, FIRING_STATES))
        .transpose()?;
    let pools = state.open().await?;
    let page = list_schedules(pools.main(), LOG, &request)
        .await
        .map_err(|error| schedule_error("schedule list", &error))?;
    let cursor = page
        .next_cursor
        .map(|c| cursor_text(c.to_text()))
        .transpose()?;
    Ok(Json(PageView {
        entries: page
            .entries
            .iter()
            .map(|record| ScheduleView::of(record, next_fires))
            .collect::<Result<_, _>>()?,
        next_cursor: cursor,
        has_more: page.has_more,
    }))
}

// ---- paused queues and workers ----

#[derive(Debug, serde::Serialize)]
pub(crate) struct PausedQueueView {
    pub(super) queue_name: String,
    #[serde(serialize_with = "super::time_text::utc")]
    pub(super) paused_at: chrono::DateTime<chrono::Utc>,
}

impl From<&PausedQueueInfo> for PausedQueueView {
    fn from(info: &PausedQueueInfo) -> Self {
        Self {
            queue_name: info.queue_name.clone(),
            paused_at: info.paused_at,
        }
    }
}

pub(crate) fn queue_error(error: &QueuePauseError) -> ApiError {
    match error {
        QueuePauseError::InvalidQueueName { .. }
        | QueuePauseError::InvalidOperatorReason { .. }
        | QueuePauseError::InvalidCommandId { .. } => ApiError::invalid(error.to_string()),
        QueuePauseError::QueueNotRegistered { .. } => {
            ApiError::not_found(ApiCode::QueueNotRegistered, error.to_string())
        }
        QueuePauseError::CommandIdReused { .. } => {
            ApiError::conflict(ApiCode::CommandIdReused, error.to_string())
        }
        QueuePauseError::RequestRecordLostToRetention { .. } => {
            ApiError::conflict(ApiCode::OutcomeUnknowable, error.to_string())
        }
        QueuePauseError::OutcomeUnknown { .. } => ApiError::lost_reply("queue command"),
        QueuePauseError::Broker(broker) => ApiError::from_broker("queue command", broker),
    }
}

async fn paused_queues(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<Vec<PausedQueueView>>, ApiError> {
    QueryValues::parse(raw.as_deref()).refuse_unknown(NO_PARAMETERS)?;
    let pools = state.open().await?;
    let queues = list_paused_queues(pools.main(), LOG)
        .await
        .map_err(|error| queue_error(&error))?;
    Ok(Json(queues.iter().map(PausedQueueView::from).collect()))
}

#[cfg(test)]
mod query_name_tests {
    use super::*;
    use crate::web::closed_values::assert_names_fit;

    #[test]
    fn each_name_of_the_query_stands_for_the_value_of_that_name() {
        assert_names_fit(WORKFLOW_FORMS);
        assert_names_fit(SCHEDULE_OWNERS);
        assert_names_fit(FIRING_STATES);
    }
}
