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

use axum::extract::{Path, RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::history_reads::{
    list_task_runs, read_task_run_attempts, read_task_run_detail, read_task_run_published_values,
    TaskReadError,
};
use crate::broker::queue_pauses::{list_paused_queues, PausedQueueInfo, QueuePauseError};
use crate::broker::run_limits::read_run_limit_facts;
use crate::broker::schedules::{
    list_schedules, ScheduleError, ScheduleFiringState, ScheduleListCursor,
    ScheduleListPageRequest, ScheduleOwner,
};
use crate::broker::workflow_history::read_history_sources;
use crate::broker::workflow_reads::{
    list_workflow_runs, read_graph_shape, read_workflow_run, read_workflow_steps,
    GraphShapeReadOutcome, WorkflowAbsenceReason, WorkflowListCursor, WorkflowListPageRequest,
    WorkflowReadError, WorkflowReadOutcome, WorkflowRunLocation, WorkflowStepRecord,
    WorkflowStepsReadOutcome,
};
use crate::catalog::{QuarantineReason, WorkflowRunState};
use crate::core::history::reads::{
    PageRequestError, TaskAbsenceReason, TaskListCursor, TaskListPageRequest, TaskReadOutcome,
};
use crate::core::task::TaskRunOrigin;
use crate::workflow_engine::quarantine::list::{
    list_quarantined_runs, QuarantinedRunCursor, QuarantinedRunListRequest, ReasonFilter,
    VersionFilter,
};

use super::app::WebState;
use super::codec::WebPresenceCodec;
use super::common::{parse_run_id, ApiCode, ApiError, QueryValues};
use super::view::{
    graph_nodes, quarantine_page, segment_fill_warning, task_page, workflow_page, PageView,
    PublishedValueView, QuarantineEntryView, RunLimitView, ScheduleView, TaskDetailView,
    TaskRunView, WakeUpTurnView, WorkflowDetailView, WorkflowRunView, WAKE_UP_TURNS_MAXIMUM,
};
use super::worker_facts::list_run_limit_names;

const LOG: StatementLog = StatementLog::Off;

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
const SCHEDULE_LIST_PARAMETERS: &[&str] = &["size", "after", "owner", "firing_state"];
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

pub(crate) fn parse_enum<T: serde::de::DeserializeOwned>(
    name: &str,
    raw: &str,
) -> Result<T, ApiError> {
    serde_plain::from_str::<T>(raw)
        .map_err(|_| ApiError::invalid(format!("{name} {raw:?} is not a known value")))
}

fn cursor_text<E: std::fmt::Display>(cursor: Result<String, E>) -> Result<String, ApiError> {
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
        request = request.with_origin(parse_enum::<TaskRunOrigin>("origin", origin)?);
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

async fn task_detail(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
) -> Result<Json<TaskDetailView>, ApiError> {
    let task_run_id = parse_run_id(&raw_id)?;
    let pools = state.open().await?;
    let pool = pools.main();
    let codec = WebPresenceCodec;
    let detail = match read_task_run_detail(pool, LOG, task_run_id, None, Some(&codec), None)
        .await
        .map_err(|error| task_read_error(&error))?
    {
        TaskReadOutcome::Found(detail) => detail,
        TaskReadOutcome::Absent { reason, .. } => return Err(task_absence(task_run_id, reason)),
    };
    let class = detail.run.retention_class_id;
    let attempts =
        match read_task_run_attempts(pool, LOG, task_run_id, Some(class), Some(&codec), None)
            .await
            .map_err(|error| task_read_error(&error))?
        {
            TaskReadOutcome::Found(read) => read.attempts.iter().map(Into::into).collect(),
            TaskReadOutcome::Absent { reason, .. } => {
                return Err(task_absence(task_run_id, reason))
            }
        };
    let published_values =
        match read_task_run_published_values(pool, LOG, task_run_id, class, Some(&codec), None)
            .await
            .map_err(|error| task_read_error(&error))?
        {
            TaskReadOutcome::Found(read) => {
                read.values.iter().map(PublishedValueView::from).collect()
            }
            TaskReadOutcome::Absent { reason, .. } => {
                return Err(task_absence(task_run_id, reason))
            }
        };
    Ok(Json(TaskDetailView {
        run: TaskRunView::from(&detail),
        attempts,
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
        request = request.with_form(parse_form(form)?);
    }
    if let Some(state) = query.last("state") {
        request = request.with_state(parse_enum::<WorkflowRunState>("state", state)?);
    }
    if let Some(origin) = query.last("origin") {
        request = request.with_origin(parse_enum("origin", origin)?);
    }
    Ok(request.with_open_only(query.flag("open_only")?))
}

fn parse_form(raw: &str) -> Result<crate::broker::registries::WorkflowForm, ApiError> {
    use crate::broker::registries::WorkflowForm;
    match raw {
        "GRAPH" => Ok(WorkflowForm::Graph),
        "DURABLE_FUNCTION" => Ok(WorkflowForm::DurableFunction),
        other => Err(ApiError::invalid(format!(
            "form {other:?} is not GRAPH or DURABLE_FUNCTION"
        ))),
    }
}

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

/// The first open child step of `steps` whose child run is quarantined.
async fn quarantined_child(
    pool: &crate::db::CorePool,
    steps: &[WorkflowStepRecord],
    codec: &WebPresenceCodec,
) -> Result<Option<Uuid>, ApiError> {
    for step in steps {
        if step.state.is_terminal() {
            continue;
        }
        let Some(child_id) = step.child_workflow_run_id else {
            continue;
        };
        let read = read_workflow_run(pool, LOG, child_id, None, Some(codec))
            .await
            .map_err(|error| workflow_read_error(&error))?;
        if let WorkflowReadOutcome::Found(child) = read {
            if child.run.state.is_quarantined() {
                return Ok(Some(child_id));
            }
        }
    }
    Ok(None)
}

/// The wake-up turns of a run, at most one page, and whether the page cut.
async fn wake_up_turns(
    pool: &crate::db::CorePool,
    location: WorkflowRunLocation,
) -> Result<(Vec<WakeUpTurnView>, bool), ApiError> {
    let rows = read_history_sources(pool, LOG, location, None, WAKE_UP_TURNS_MAXIMUM)
        .await
        .map_err(|error| workflow_read_error(&error))?;
    let rows = match rows {
        WorkflowReadOutcome::Found(rows) => rows,
        WorkflowReadOutcome::Absent(reason) => {
            return Err(workflow_absence(location.workflow_run_id, reason))
        }
    };
    let truncated = rows.wake_ups.len() > WAKE_UP_TURNS_MAXIMUM;
    let wake_ups = rows
        .wake_ups
        .iter()
        .take(WAKE_UP_TURNS_MAXIMUM)
        .map(WakeUpTurnView::from)
        .collect();
    Ok((wake_ups, truncated))
}

async fn workflow_detail(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
) -> Result<Json<WorkflowDetailView>, ApiError> {
    let run_id = parse_run_id(&raw_id)?;
    let pools = state.open().await?;
    let pool = pools.main();
    let codec = WebPresenceCodec;
    let detail = match read_workflow_run(pool, LOG, run_id, None, Some(&codec))
        .await
        .map_err(|error| workflow_read_error(&error))?
    {
        WorkflowReadOutcome::Found(detail) => detail,
        WorkflowReadOutcome::Absent(reason) => return Err(workflow_absence(run_id, reason)),
    };
    let class = Some(detail.run.retention_class_id);
    let step_records = match read_workflow_steps(pool, LOG, run_id, class, Some(&codec))
        .await
        .map_err(|error| workflow_read_error(&error))?
    {
        WorkflowStepsReadOutcome::Found(steps) => steps,
        WorkflowStepsReadOutcome::GraphNotBuiltYet => Vec::new(),
        WorkflowStepsReadOutcome::Absent(reason) => return Err(workflow_absence(run_id, reason)),
    };
    let graph = match read_graph_shape(pool, LOG, run_id, class)
        .await
        .map_err(|error| workflow_read_error(&error))?
    {
        GraphShapeReadOutcome::Found(shape) => Some(graph_nodes(&shape)),
        GraphShapeReadOutcome::GraphNotBuiltYet | GraphShapeReadOutcome::NotAGraphWorkflow => None,
        GraphShapeReadOutcome::Absent(reason) => return Err(workflow_absence(run_id, reason)),
    };
    let (wake_ups, wake_ups_truncated) = wake_up_turns(
        pool,
        WorkflowRunLocation {
            workflow_run_id: run_id,
            retention_class_id: detail.run.retention_class_id,
        },
    )
    .await?;
    let child = quarantined_child(pool, &step_records, &codec).await?;
    let mut run = WorkflowRunView::from(&detail);
    run.wait_summary = child.map(|id| format!("waiting on a quarantined child run {id}"));
    run.segment_fill_warning = segment_fill_warning(&detail, &step_records, &state.segment_limits);
    Ok(Json(WorkflowDetailView {
        run,
        steps: step_records.iter().map(Into::into).collect(),
        graph,
        wake_ups,
        wake_ups_truncated,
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
            ReasonFilter::Only(vec![parse_enum::<QuarantineReason>("reason", reason)?]);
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
    let mut names = list_run_limit_names(pool, LOG, after, size)
        .await
        .map_err(|error| ApiError::from_broker("run limit list", &error))?;
    let has_more = names.len() > size;
    names.truncate(size);
    let mut entries = Vec::with_capacity(names.len());
    for name in &names {
        let facts = read_run_limit_facts(pool, LOG, name)
            .await
            .map_err(|error| ApiError::from_broker("run limit facts", &error))?;
        // A limit removed between the two reads is not listed.
        if let Some(facts) = facts {
            entries.push(RunLimitView::from(&facts));
        }
    }
    let next_cursor = match (has_more, names.last()) {
        (true, Some(last)) => Some(last.clone()),
        (true, None) | (false, _) => None,
    };
    Ok(Json(PageView {
        entries,
        next_cursor,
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
            ApiError::not_found(ApiCode::ObjectNotFound, detail)
        }
        ScheduleError::ScheduleWasRemoved { .. } => {
            ApiError::conflict(ApiCode::ScheduleWasRemoved, detail)
        }
        ScheduleError::CommandIdReused { .. } => {
            ApiError::conflict(ApiCode::CommandIdReused, detail)
        }
        ScheduleError::RequestRecordLostToRetention { .. } => {
            ApiError::conflict(ApiCode::RequestRecordLostToRetention, detail)
        }
        ScheduleError::OutcomeUnknown { .. } => ApiError::outcome_unknown(what),
        ScheduleError::Codec(_) => ApiError::stored_row(what, error),
        ScheduleError::Broker(broker) => ApiError::from_broker(what, broker),
        ScheduleError::DuplicateScheduleName { .. }
        | ScheduleError::InvalidPattern { .. }
        | ScheduleError::InvalidTimezone { .. }
        | ScheduleError::InvalidCatchUp { .. }
        | ScheduleError::InvalidPriority { .. }
        | ScheduleError::InvalidRetentionClassId { .. }
        | ScheduleError::NoComputableNextFire { .. }
        | ScheduleError::ScheduleOwnedByCode { .. }
        | ScheduleError::ScheduleNameOwnedByData { .. }
        | ScheduleError::ScheduleNameTaken { .. }
        | ScheduleError::ScheduleTargetNotRegistered { .. }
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
    let size = query.page_size()?;
    let mut request = ScheduleListPageRequest::first(size).map_err(|e| page_error(&e))?;
    if let Some(text) = query.last("after") {
        request.after = Some(ScheduleListCursor::parse(text).map_err(|e| page_error(&e))?);
    }
    request.owner = query
        .last("owner")
        .map(|owner| match owner {
            "CODE" => Ok(ScheduleOwner::Code),
            "DATA" => Ok(ScheduleOwner::Data),
            other => Err(ApiError::invalid(format!(
                "owner {other:?} is not CODE or DATA"
            ))),
        })
        .transpose()?;
    request.firing_state = query
        .last("firing_state")
        .map(|state| match state {
            "FIRING" => Ok(ScheduleFiringState::Firing),
            "PAUSED" => Ok(ScheduleFiringState::Paused),
            other => Err(ApiError::invalid(format!(
                "firing_state {other:?} is not FIRING or PAUSED"
            ))),
        })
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
        entries: page.entries.iter().map(ScheduleView::from).collect(),
        next_cursor: cursor,
        has_more: page.has_more,
    }))
}

// ---- paused queues and workers ----

#[derive(Debug, serde::Serialize)]
pub(crate) struct PausedQueueView {
    queue_name: String,
    #[serde(serialize_with = "super::time_text::utc")]
    paused_at: chrono::DateTime<chrono::Utc>,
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
            ApiError::not_found(ApiCode::ObjectNotFound, error.to_string())
        }
        QueuePauseError::CommandIdReused { .. } => {
            ApiError::conflict(ApiCode::CommandIdReused, error.to_string())
        }
        QueuePauseError::RequestRecordLostToRetention { .. } => {
            ApiError::conflict(ApiCode::RequestRecordLostToRetention, error.to_string())
        }
        QueuePauseError::OutcomeUnknown { .. } => ApiError::outcome_unknown("queue command"),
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
