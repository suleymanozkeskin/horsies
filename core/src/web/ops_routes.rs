//! The operations reads of the web handler: the health report, the lists of
//! runs (`list_runs`) with their closed filters, and the holders and waiters
//! of a run limit. A route runs one read of `broker::ops` and answers its
//! view. It writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::ops::health::{
    read_health, HealthCheck, HealthCheckName, HealthReadError, HealthReadSettings, HealthStatus,
};
use crate::broker::ops::health_facts::HealthInputsError;
use crate::broker::ops::limits::{
    list_limit_runs, LimitKeyFilter, LimitRole, LimitRunsCursor, LimitRunsError, LimitRunsRead,
    LimitRunsRequest, LimitStanding, LimitedRun,
};
use crate::broker::ops::list_runs::{
    list_runs, ListRunsError, RunFilter, RunListCursor, RunListRequest, RunPage, RunPageScan,
    RunState, RunSubject, RunSummary,
};
use crate::broker::ops::worker_facts::read_worker_facts;
use crate::broker::ops::worker_facts::WorkerFactsError;
use crate::catalog::RunEndKind;
use crate::core::defaults::LEAF_LEAD_TIME_LEAVES;

use super::app::WebState;
use super::common::{ApiCode, ApiError, QueryValues};
use super::routes::page_error;
use super::run_filters::{limit_runs_parameters, run_filter, RUN_LIST_PARAMETERS};
use super::time_text::utc;
use super::worker_facts::{worker_facts_view, DeadWorkers, WorkerFactsRead};

const LOG: StatementLog = StatementLog::Off;

const WORKER_LIST_PARAMETERS: &[&str] = &["dead"];
const HEALTH_PARAMETERS: &[&str] = &[];

pub(crate) fn ops_router() -> Router<WebState> {
    Router::new()
        .route("/health", get(health))
        .route("/runs", get(runs))
        .route("/run-limits/{limit_name}/runs", get(limit_runs))
        .route("/workers", get(workers))
}

// ---- health ----

/// The name of a health check.
const fn check_name_text(name: HealthCheckName) -> &'static str {
    match name {
        HealthCheckName::Schema => "SCHEMA",
        HealthCheckName::FutureIdRanges => "FUTURE_ID_RANGES",
        HealthCheckName::FeedReaderLag => "FEED_READER_LAG",
        HealthCheckName::TaskBodyMissing => "TASK_BODY_MISSING",
        HealthCheckName::FeedSequencerLag => "FEED_SEQUENCER_LAG",
        HealthCheckName::PinnedRanges => "PINNED_RANGES",
        HealthCheckName::EndingRuns => "ENDING_RUNS",
    }
}

const fn check_status_text(status: HealthStatus) -> &'static str {
    match status {
        HealthStatus::Passing => "PASSING",
        HealthStatus::Failing => "FAILING",
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct CheckView {
    name: &'static str,
    status: &'static str,
    /// What the check saw, in words: the numbers and the names it decided on.
    detail: String,
}

impl From<&HealthCheck> for CheckView {
    fn from(check: &HealthCheck) -> Self {
        Self {
            name: check_name_text(check.name),
            status: check_status_text(check.status),
            detail: check.detail.clone(),
        }
    }
}

/// The seven checks, in the order of the report.
#[derive(Debug, Serialize)]
pub(crate) struct HealthView {
    checks: Vec<CheckView>,
}

fn health_error(error: &HealthReadError) -> ApiError {
    match error {
        HealthReadError::Workers(workers) => worker_facts_error(workers),
        HealthReadError::ChildExits(child_exits) => {
            ApiError::stored_row("child process exits", child_exits)
        }
        HealthReadError::Inputs(inputs) => inputs_error(inputs),
        HealthReadError::Broker(broker) => ApiError::from_broker("health read", broker),
    }
}

fn inputs_error(error: &HealthInputsError) -> ApiError {
    match error {
        HealthInputsError::DatabaseTime(broker) => ApiError::from_broker("health inputs", broker),
        HealthInputsError::Retention(history) => match history.is_retryable() {
            true => ApiError::unavailable(format!("health inputs: {history}")),
            false => ApiError::stored_row("health inputs", history),
        },
        HealthInputsError::Feed { .. } => ApiError::stored_row("health inputs", error),
    }
}

fn worker_facts_error(error: &WorkerFactsError) -> ApiError {
    match error {
        WorkerFactsError::TooManyWorkers { .. } => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::ReadFailed,
            error.to_string(),
        ),
        WorkerFactsError::StoredFact { .. } => ApiError::stored_row("worker facts", error),
        WorkerFactsError::Broker(broker) => ApiError::from_broker("worker facts", broker),
    }
}

async fn health(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<HealthView>, ApiError> {
    QueryValues::parse(raw.as_deref()).refuse_unknown(HEALTH_PARAMETERS)?;
    let pools = state.open().await?;
    let pool = pools.main();
    let settings = HealthReadSettings {
        sequencer_watch: &state.sequencer_watch,
        ranges_required: u32::from(LEAF_LEAD_TIME_LEAVES),
    };
    let report = read_health(pool, LOG, settings)
        .await
        .map_err(|error| health_error(&error))?;
    Ok(Json(HealthView {
        checks: report.checks.iter().map(CheckView::from).collect(),
    }))
}

// ---- workers ----

async fn workers(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<WorkerFactsRead>, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(WORKER_LIST_PARAMETERS)?;
    let dead = match query.flag("dead")? {
        true => DeadWorkers::Included,
        false => DeadWorkers::Left,
    };
    let pools = state.open().await?;
    let pool = pools.main();
    let read = read_worker_facts(pool, LOG)
        .await
        .map_err(|error| worker_facts_error(&error))?;
    let time = crate::broker::ops::database_time(pool, LOG)
        .await
        .map_err(|error| ApiError::from_broker("database time", &error))?;
    Ok(Json(worker_facts_view(&read, dead, time)))
}

// ---- run lists ----

/// What a listed run is.
#[derive(Debug, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum RunKindView {
    TaskRun,
    WorkflowRun,
}

#[derive(Debug, Serialize)]
pub(crate) struct QuarantineMarkView {
    quarantine_id: i64,
    reason: crate::catalog::QuarantineReason,
    #[serde(serialize_with = "utc")]
    since: DateTime<Utc>,
}

/// One listed run.
#[derive(Debug, Serialize)]
pub(crate) struct RunSummaryView {
    kind: RunKindView,
    run_id: Uuid,
    retention_class_id: i16,
    name: String,
    /// The workflow version; `None` for a task run.
    workflow_version: Option<i16>,
    state: StateView,
    #[serde(serialize_with = "utc")]
    sent_at: DateTime<Utc>,
    end: Option<RunEndKind>,
    quarantine: Option<QuarantineMarkView>,
}

/// The public state of a run, by the kind of the run.
#[derive(Debug, Serialize)]
#[serde(untagged)]
enum StateView {
    Task(crate::catalog::TaskRunStateCode),
    Workflow(crate::catalog::WorkflowRunStateCode),
}

impl From<&RunSummary> for RunSummaryView {
    fn from(run: &RunSummary) -> Self {
        let (kind, run_id) = match run.subject {
            RunSubject::TaskRun(id) => (RunKindView::TaskRun, id),
            RunSubject::WorkflowRun(id) => (RunKindView::WorkflowRun, id),
        };
        Self {
            kind,
            run_id,
            retention_class_id: run.retention_class_id,
            name: run.name.clone(),
            workflow_version: run.workflow_version,
            state: match run.state {
                RunState::Task(code) => StateView::Task(code),
                RunState::Workflow(code) => StateView::Workflow(code),
            },
            sent_at: run.sent_at,
            end: run.end,
            quarantine: run
                .quarantine
                .as_ref()
                .map(|quarantine| QuarantineMarkView {
                    quarantine_id: quarantine.id.event_seq(),
                    reason: quarantine.detail.reason(),
                    since: quarantine.since,
                }),
        }
    }
}

/// One page of a run list: the runs, the cursor of the next page, the feed
/// position of the snapshot that read it, and whether the bounded scan of a
/// live list stopped early.
#[derive(Debug, Serialize)]
pub(crate) struct RunPageView {
    entries: Vec<RunSummaryView>,
    next_cursor: Option<String>,
    has_more: bool,
    position: String,
    scan_limit_reached: bool,
}

fn list_runs_error(error: &ListRunsError) -> ApiError {
    match error {
        ListRunsError::Page(page) => page_error(page),
        ListRunsError::Broker(broker) => ApiError::from_broker("run list", broker),
    }
}

fn text_of<E: std::fmt::Display>(what: &str, text: Result<String, E>) -> Result<String, ApiError> {
    text.map_err(|error| ApiError::stored_row(what, &error))
}

fn run_page_view(page: &RunPage) -> Result<RunPageView, ApiError> {
    let next_cursor = page
        .next_after
        .map(|cursor| text_of("page cursor", cursor.to_text()))
        .transpose()?;
    Ok(RunPageView {
        entries: page.items.iter().map(RunSummaryView::from).collect(),
        has_more: next_cursor.is_some(),
        next_cursor,
        position: text_of("feed position", page.position.to_text())?,
        scan_limit_reached: match page.scan {
            RunPageScan::Complete => false,
            RunPageScan::ScanLimitReached => true,
        },
    })
}

async fn runs(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<RunPageView>, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(RUN_LIST_PARAMETERS)?;
    let filter: RunFilter = run_filter(&query)?;
    let size = query.page_size()?;
    let after = query
        .last("after")
        .map(RunListCursor::parse)
        .transpose()
        .map_err(|error| page_error(&error))?;
    let request = RunListRequest::new(filter, size, after)
        .map_err(|error| ApiError::invalid(error.to_string()))?;
    let pools = state.open().await?;
    let page = list_runs(pools.main(), LOG, &request)
        .await
        .map_err(|error| list_runs_error(&error))?;
    Ok(Json(run_page_view(&page)?))
}

// ---- the holders and waiters of a run limit ----

/// How a listed run stands at its key.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum StandingView {
    HoldsPlace { place: i64 },
    WaitsForPlace { arrival_seq: i64 },
}

#[derive(Debug, Serialize)]
pub(crate) struct LimitedRunView {
    run: RunSummaryView,
    key_digest: Uuid,
    standing: StandingView,
}

impl From<&LimitedRun> for LimitedRunView {
    fn from(limited: &LimitedRun) -> Self {
        Self {
            run: RunSummaryView::from(&limited.summary),
            key_digest: limited.key_digest,
            standing: match limited.standing {
                LimitStanding::HoldsPlace { place } => StandingView::HoldsPlace { place },
                LimitStanding::WaitsForPlace { arrival_seq } => {
                    StandingView::WaitsForPlace { arrival_seq }
                }
            },
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct LimitRunsView {
    entries: Vec<LimitedRunView>,
    next_cursor: Option<String>,
    has_more: bool,
    position: String,
}

/// The role and the key of a holders-and-waiters request.
pub(crate) struct LimitRunsQuery {
    pub role: Option<LimitRole>,
    pub key: LimitKeyFilter,
}

fn limit_runs_error(error: &LimitRunsError) -> ApiError {
    match error {
        LimitRunsError::Broker(broker) => ApiError::from_broker("run limit holders", broker),
        LimitRunsError::KeyValue(key) => ApiError::invalid(key.to_string()),
    }
}

async fn limit_runs(
    State(state): State<WebState>,
    Path(limit_name): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<LimitRunsView>, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    let wanted = limit_runs_parameters(&query)?;
    let size = query.page_size()?;
    let after = query
        .last("after")
        .map(LimitRunsCursor::parse)
        .transpose()
        .map_err(|error| page_error(&error))?;
    let request = LimitRunsRequest::new(&limit_name, wanted.key, wanted.role, size, after)
        .map_err(|error| ApiError::invalid(error.to_string()))?;
    let pools = state.open().await?;
    let read = list_limit_runs(pools.main(), LOG, &request)
        .await
        .map_err(|error| limit_runs_error(&error))?;
    match read {
        LimitRunsRead::NoSuchLimit { name } => Err(ApiError::not_found(
            ApiCode::ObjectNotFound,
            format!("no run limit is named {name:?}"),
        )),
        LimitRunsRead::LimitHasNoKeyField { name } => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            ApiCode::RunLimitHasNoKeyField,
            format!(
                "the scope of the run limit {name:?} is not the input field, so a key value names no key of it"
            ),
        )),
        LimitRunsRead::LimitNotKeyedByCreatingRun { name } => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            ApiCode::RunLimitNotKeyedByCreatingRun,
            format!(
                "the scope of the run limit {name:?} is not the creating run, so a creating-run key names no key of it"
            ),
        )),
        LimitRunsRead::LimitNotKeyedByWholeLimit { name } => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            ApiCode::RunLimitNotKeyedByWholeLimit,
            format!(
                "the scope of the run limit {name:?} is not the whole limit, so the whole-limit key names no key of it"
            ),
        )),
        LimitRunsRead::Page(page) => {
            let next_cursor = page
                .next
                .map(|cursor| text_of("page cursor", cursor.to_text()))
                .transpose()?;
            Ok(Json(LimitRunsView {
                entries: page.runs.iter().map(LimitedRunView::from).collect(),
                has_more: next_cursor.is_some(),
                next_cursor,
                position: text_of("feed position", page.position.to_text())?,
            }))
        }
    }
}
