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

use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::events::held_call_codes::{code_text, HeldCallRefusalKind};
use perennial_core_operations::operations::commands::ListLimitMembers;
use perennial_core_operations::operations::ops::public_runs::{PublicRunPage, PublicRunSummary};
use perennial_core_operations::operations::ops::{ListRuns, ReadHealth};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::health::{HealthCheck, HealthCheckName, HealthStatus};
use perennial_core_store::broker::ops::limits::{
    LimitKeyFilter, LimitRole, LimitRunsCursor, LimitRunsRequest, LimitedRun, MemberStanding,
};
use perennial_core_store::broker::ops::list_runs::{
    RunFilter, RunListCursor, RunListRequest, RunState, RunSubject,
};
use perennial_core_store::broker::ops::refused_calls::RefusedHeldCalls;
use perennial_core_store::broker::ops::worker_facts::read_listed_workers;
use perennial_core_store::broker::ops::worker_facts::WorkerFactsError;

use super::app::WebState;
use super::common::{ApiCode, ApiError, QueryValues};
use super::routes::page_error;
use super::run_filters::{limit_runs_parameters, run_filter, RUN_LIST_PARAMETERS};
use super::time_text::utc;
use super::worker_configuration::worker_configuration;
use super::worker_facts::{worker_facts_view, DeadWorkers, WorkerFactsRead};
use super::worker_load::worker_history;

const LOG: StatementLog = StatementLog::Off;

const WORKER_LIST_PARAMETERS: &[&str] = &["dead"];
const HEALTH_PARAMETERS: &[&str] = &[];

pub(crate) fn ops_router() -> Router<WebState> {
    Router::new()
        .route("/health", get(health))
        .route("/runs", get(runs))
        .route("/run-limits/{limit_name}/runs", get(limit_runs))
        .route("/workers", get(workers))
        .route("/workers/{worker_id}/history", get(worker_history))
        .route(
            "/workers/{worker_id}/configuration",
            get(worker_configuration),
        )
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
        HealthCheckName::UnservedRoutes => "UNSERVED_ROUTES",
        HealthCheckName::AppDatabaseRelays => "APP_DATABASE_RELAYS",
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
    pub(super) name: &'static str,
    pub(super) status: &'static str,
    /// What the check saw, in words: the numbers and the names it decided on.
    pub(super) detail: String,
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

/// The refused held calls of one code.
#[derive(Debug, Serialize)]
pub(crate) struct RefusedCallCountView {
    /// What the code says about its cause: `REASON`, `DEPLOY` or
    /// `INVALID_CALL`.
    pub(super) kind: &'static str,
    pub(super) code: &'static str,
    pub(super) calls: u64,
}

/// The held calls that were refused at their apply. A fact, never a check.
#[derive(Debug, Serialize)]
pub(crate) struct RefusedHeldCallsView {
    /// How far back the counts go.
    pub(super) window_seconds: f64,
    /// Each code that refused a call, the most frequent first.
    pub(super) by_code: Vec<RefusedCallCountView>,
}

impl From<&RefusedHeldCalls> for RefusedHeldCallsView {
    fn from(refused: &RefusedHeldCalls) -> Self {
        let by_code = refused.by_code.iter().map(|count| RefusedCallCountView {
            kind: HeldCallRefusalKind::of(count.refusal).as_str(),
            code: code_text(count.refusal),
            calls: count.calls,
        });
        Self {
            window_seconds: refused.window.as_secs_f64(),
            by_code: by_code.collect(),
        }
    }
}

/// The checks, in the order of the report, and the refused held calls.
#[derive(Debug, Serialize)]
pub(crate) struct HealthView {
    pub(super) checks: Vec<CheckView>,
    pub(super) refused_held_calls: RefusedHeldCallsView,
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
) -> Result<(StatusCode, Json<HealthView>), ApiError> {
    QueryValues::parse(raw.as_deref()).refuse_unknown(HEALTH_PARAMETERS)?;
    let report = state
        .run(ReadHealth {
            sequencer_watch: Arc::clone(&state.sequencer_watch),
        })
        .await?;
    let view = HealthView {
        checks: report.checks.iter().map(CheckView::from).collect(),
        refused_held_calls: RefusedHeldCallsView::from(&report.refused_held_calls),
    };
    Ok((status_of(&report.checks), Json(view)))
}

/// The status of the health answer: 503 when a check fails, so a checker that reads
/// only the status sees it. The body has the checks with both statuses. Pure.
fn status_of(checks: &[HealthCheck]) -> StatusCode {
    let fails = |check: &HealthCheck| match check.status {
        HealthStatus::Failing => true,
        HealthStatus::Passing => false,
    };
    match checks.iter().any(fails) {
        true => StatusCode::SERVICE_UNAVAILABLE,
        false => StatusCode::OK,
    }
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
    let listed = read_listed_workers(pool, LOG)
        .await
        .map_err(|error| worker_facts_error(&error))?;
    let asked = Instant::now();
    let time = perennial_core_store::broker::ops::database_time(pool, LOG)
        .await
        .map_err(|error| ApiError::from_broker("database time", &error))?;
    let round_trip = asked.elapsed();
    Ok(Json(worker_facts_view(listed, dead, time, round_trip)))
}

// ---- run lists ----

/// What a listed run is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum RunKindView {
    TaskRun,
    WorkflowRun,
}

#[derive(Debug, Serialize)]
pub(crate) struct QuarantineMarkView {
    pub(super) quarantine_id: i64,
    pub(super) reason: perennial_core_model::catalog::QuarantineReason,
    #[serde(serialize_with = "utc")]
    pub(super) since: DateTime<Utc>,
}

/// One listed run.
#[derive(Debug, Serialize)]
pub(crate) struct RunSummaryView {
    pub(super) kind: RunKindView,
    pub(super) run_id: String,
    pub(super) retention_class_id: i16,
    pub(super) name: String,
    /// The workflow version; `None` for a task run.
    pub(super) workflow_version: Option<i16>,
    pub(super) state: StateView,
    #[serde(serialize_with = "utc")]
    pub(super) sent_at: DateTime<Utc>,
    pub(super) end: Option<RunEndKind>,
    pub(super) quarantine: Option<QuarantineMarkView>,
}

/// The public state of a run, by the kind of the run.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum StateView {
    Task(perennial_core_model::catalog::TaskRunStateCode),
    Workflow(perennial_core_model::catalog::WorkflowRunStateCode),
}

impl From<&PublicRunSummary> for RunSummaryView {
    fn from(run: &PublicRunSummary) -> Self {
        let (kind, run_id) = match run.subject {
            RunSubject::TaskRun(id) => (
                RunKindView::TaskRun,
                super::time_text::task_run_text(id).unwrap_or_else(|_| id.to_string()),
            ),
            RunSubject::WorkflowRun(id) => (
                RunKindView::WorkflowRun,
                super::time_text::workflow_run_text(id).unwrap_or_else(|_| id.to_string()),
            ),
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
                    reason: quarantine.reason,
                    since: quarantine.since,
                }),
        }
    }
}

/// One page of a run list: the runs, the cursor of the next page and the feed
/// position of the snapshot that read it.
#[derive(Debug, Serialize)]
pub(crate) struct RunPageView {
    pub(super) entries: Vec<RunSummaryView>,
    pub(super) next_cursor: Option<String>,
    pub(super) has_more: bool,
    pub(super) position: String,
}

fn text_of<E: std::fmt::Display>(what: &str, text: Result<String, E>) -> Result<String, ApiError> {
    text.map_err(|error| ApiError::stored_row(what, &error))
}

fn run_page_view(page: &PublicRunPage) -> Result<RunPageView, ApiError> {
    let next_cursor = page
        .next_after
        .map(|cursor| text_of("page cursor", cursor.to_text()))
        .transpose()?;
    Ok(RunPageView {
        entries: page.items.iter().map(RunSummaryView::from).collect(),
        has_more: next_cursor.is_some(),
        next_cursor,
        position: text_of("feed position", page.position.to_text())?,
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
    let page = state.run(ListRuns { request }).await?;
    Ok(Json(run_page_view(&page)?))
}

// ---- the holders and waiters of a run limit ----

/// How a listed run stands at its key.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum StandingView {
    HoldsPlace {
        place: i64,
        /// The time from which the run may run in this place.
        #[serde(serialize_with = "utc")]
        taken_at: DateTime<Utc>,
    },
    WaitsForPlace {
        arrival_seq: i64,
    },
}

#[derive(Debug, Serialize)]
pub(crate) struct LimitedRunView {
    pub(super) run: RunSummaryView,
    pub(super) key_digest: Uuid,
    pub(super) standing: StandingView,
    /// The warning line of a limit place that a quarantined run still holds.
    pub(super) line: Option<&'static str>,
}

impl From<&LimitedRun> for LimitedRunView {
    fn from(limited: &LimitedRun) -> Self {
        let holds = matches!(limited.standing, MemberStanding::HoldsPlace { .. });
        let line = match holds && limited.summary.quarantine.is_some() {
            true => Some("limit place held by a quarantined run"),
            false => None,
        };
        Self {
            run: RunSummaryView::from(&PublicRunSummary::from(&limited.summary)),
            key_digest: limited.key_digest,
            standing: match limited.standing {
                MemberStanding::HoldsPlace { place, taken_at } => {
                    StandingView::HoldsPlace { place, taken_at }
                }
                MemberStanding::WaitsForPlace { arrival_seq } => {
                    StandingView::WaitsForPlace { arrival_seq }
                }
            },
            line,
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct LimitRunsView {
    pub(super) entries: Vec<LimitedRunView>,
    pub(super) next_cursor: Option<String>,
    pub(super) has_more: bool,
    pub(super) position: String,
}

/// The role and the key of a holders-and-waiters request.
pub(crate) struct LimitRunsQuery {
    pub role: Option<LimitRole>,
    pub key: LimitKeyFilter,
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
    let page = state.run(ListLimitMembers { request }).await?;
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
