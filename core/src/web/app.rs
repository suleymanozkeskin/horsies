//! The router of the monitoring handler and its state: the routes, the
//! access guards, `/api/meta`, `/metrics` and the page.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{NestedPath, OriginalUri, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::broker::PostgresBroker;
use crate::telemetry::endpoint::metrics_response;
use crate::workflow_engine::child_spec::ChildSpecSource;

use super::auth::{
    MonitoringAuthorizationPolicy, MonitoringRequest, INTENT_HEADER, INTENT_VALUE, NOT_AUTHORIZED,
};
use super::common::{ApiError, CodeBody, DetailBody, InvalidInputRefused, INVALID_INPUT};
use super::events::EventBroadcaster;
use super::fleet_metrics::WebFleetMetrics;
use super::handler::Actions;
use super::line::{WebLineVerdict, RELEASE_LINE_INCOMPATIBLE};
use super::routes;
use super::schema::{
    SchemaIncompatible, SchemaProbe, SchemaState, SCHEMA_INCOMPATIBLE, SCHEMA_UNKNOWN,
};
use super::spa::{
    inject, normalize_base_path, safe_asset_path, AssetStore, MonitoringUiConfig,
    ASSETS_MISSING_DETAIL,
};
use super::task_stats_cache::{ReadCache, TaskStatsCache};

/// The body of `/api/meta`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MetaResponse {
    pub horsies_version: String,
    pub base_path: String,
    /// The deployment's own switch with schema compatibility: `Enabled`
    /// only when both allow the actions.
    pub actions: Actions,
    pub can_act: bool,
    pub schema_version: Option<i64>,
    pub expected_schema_version: i64,
    pub schema_compatible: bool,
    /// The probe's verdict itself, so a client never derives it from the
    /// version numbers (Python `clients/python/horsies/web/app.py:64-99`).
    pub schema_state: SchemaState,
    pub actions_disabled_reason: Option<String>,
    /// The template of the trace link of a task detail, with one
    /// `{trace_id}`; `None` when the page shows the trace id as text.
    pub trace_link_template: Option<String>,
}

#[derive(Clone)]
pub(crate) struct WebState {
    pub broker: Arc<PostgresBroker>,
    pub authorization_policy: Arc<dyn MonitoringAuthorizationPolicy>,
    /// The cached schema and release line verdict: an action of a build
    /// whose line the database does not admit is refused with 503.
    pub schema_probe: Arc<SchemaProbe>,
    pub task_stats_cache: Arc<TaskStatsCache>,
    pub task_facets_cache: Arc<ReadCache<crate::monitoring::Facets>>,
    pub task_breakdown_cache: Arc<ReadCache<crate::monitoring::Breakdown>>,
    pub events: Arc<EventBroadcaster>,
    pub actions: Actions,
    pub ui_config: MonitoringUiConfig,
    pub assets: Arc<dyn AssetStore>,
    /// Where the resume route gets the children that a resume owes.
    pub children: Arc<dyn ChildSpecSource>,
    pub heartbeat: std::time::Duration,
    /// The version that `/api/meta` reports: the package version of the
    /// client that serves the app.
    pub client_version: String,
    /// The fleet collector of `/metrics`.
    pub fleet_metrics: Arc<WebFleetMetrics>,
}

/// The mount path of a request that the framework-neutral handler serves:
/// the base path that its host framework gave. When present, it is the base
/// path of the page and of `/api/meta` in place of axum's nested path.
#[derive(Debug, Clone)]
pub(crate) struct MountPath(pub(crate) String);

pub(crate) fn build_router(state: WebState) -> Router {
    let read_routes = routes::read_router()
        .route("/meta", get(read_meta))
        .route_layer(middleware::from_fn_with_state(state.clone(), view_guard));
    let action_routes = routes::action_router()
        .route_layer(middleware::from_fn_with_state(state.clone(), action_guard));

    let api = read_routes
        .merge(action_routes)
        .fallback(api_not_found)
        .layer(middleware::from_fn(log_invalid_input));
    // The guard wraps the GET route only (`MethodRouter::route_layer`):
    // another method answers 405 without a view verdict, as `route_access`
    // marks it public. `Router::route_layer` would wrap the 405 too.
    let metrics = Router::new().route(
        "/metrics",
        get(read_fleet_metrics)
            .route_layer(middleware::from_fn_with_state(state.clone(), view_guard)),
    );
    Router::new()
        .nest("/api", api)
        .merge(metrics)
        .route("/", get(serve_spa))
        .fallback(serve_spa)
        .with_state(state)
}

async fn api_not_found() -> Response {
    ApiError::detail(StatusCode::NOT_FOUND, "Not found.").into_response()
}

/// The path of a request as the client sent it: the mount path of the
/// framework-neutral handler, then the path that the router got; or the
/// path before any nesting. For the log lines.
fn request_path(request: &Request<Body>) -> String {
    let path = request
        .extensions()
        .get::<OriginalUri>()
        .map_or_else(|| request.uri().path(), |original| original.0.path())
        .to_owned();
    match request.extensions().get::<MountPath>() {
        Some(MountPath(mount)) => format!("{}{path}", mount.trim_end_matches('/')),
        None => path,
    }
}

/// Log each request that a route refused as `INVALID_INPUT` (Python's
/// `monitoring request refused path=... http=400 result=INVALID_INPUT`, at
/// INFO on `horsies.web`).
async fn log_invalid_input(request: Request, next: Next) -> Response {
    let path = request_path(&request);
    let response = next.run(request).await;
    if response.extensions().get::<InvalidInputRefused>().is_some() {
        tracing::info!(
            "monitoring request refused path={path} http={} result={INVALID_INPUT}",
            response.status().as_u16(),
        );
    }
    response
}

async fn view_guard(State(state): State<WebState>, request: Request, next: Next) -> Response {
    if !state
        .authorization_policy
        .can_view(MonitoringRequest::from_request(&request))
        .await
    {
        return (
            StatusCode::FORBIDDEN,
            Json(DetailBody {
                detail: NOT_AUTHORIZED.to_owned(),
            }),
        )
            .into_response();
    }
    next.run(request).await
}

async fn action_guard(State(state): State<WebState>, request: Request, next: Next) -> Response {
    let facts = MonitoringRequest::from_request(&request);
    if !state.authorization_policy.can_view(facts).await {
        return forbidden(NOT_AUTHORIZED);
    }
    let facts = MonitoringRequest::from_request(&request);
    let acts = match state.actions {
        Actions::Enabled => state.authorization_policy.can_act(facts).await,
        Actions::Disabled => false,
    };
    if !acts {
        return forbidden(NOT_AUTHORIZED);
    }
    if request
        .headers()
        .get(INTENT_HEADER)
        .and_then(|value| value.to_str().ok())
        != Some(INTENT_VALUE)
    {
        return forbidden(&format!("Missing {INTENT_HEADER}: {INTENT_VALUE} header."));
    }

    // One probe read at most: the schema and the release line.
    let reading = state.schema_probe.reading().await;
    let status = reading.status;
    if !status.compatible() {
        let incompatible = SchemaIncompatible::from_status(status);
        tracing::warn!(
            "monitoring action refused path={} http=409 result={}",
            request_path(&request),
            incompatible.code,
        );
        return (
            StatusCode::CONFLICT,
            Json(CodeBody {
                code: incompatible.code,
                detail: incompatible.detail,
            }),
        )
            .into_response();
    }
    match reading.line {
        WebLineVerdict::Admitted | WebLineVerdict::Unread => {}
        WebLineVerdict::Incompatible(refusal) => {
            tracing::warn!(
                "monitoring action refused path={} http=503 result={RELEASE_LINE_INCOMPATIBLE}: \
                 {refusal}",
                request_path(&request),
            );
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(CodeBody {
                    code: RELEASE_LINE_INCOMPATIBLE,
                    detail: refusal.to_string(),
                }),
            )
                .into_response();
        }
    }
    next.run(request).await
}

fn forbidden(detail: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(DetailBody {
            detail: detail.to_owned(),
        }),
    )
        .into_response()
}

fn base_path(request: &Request<Body>, api_route: bool) -> String {
    if let Some(MountPath(mount)) = request.extensions().get::<MountPath>() {
        return normalize_base_path(mount);
    }
    let nested = request
        .extensions()
        .get::<NestedPath>()
        .map(NestedPath::as_str)
        .unwrap_or_default();
    let mount = if api_route {
        nested.strip_suffix("/api").unwrap_or(nested)
    } else {
        nested
    };
    normalize_base_path(mount)
}

async fn read_meta(State(state): State<WebState>, request: Request) -> Response {
    let can_act = state
        .authorization_policy
        .can_act(MonitoringRequest::from_request(&request))
        .await;
    let base_path = base_path(&request, true);
    let reading = state.schema_probe.reading().await;
    let schema = reading.status;
    let line_admits = match reading.line {
        WebLineVerdict::Admitted | WebLineVerdict::Unread => true,
        WebLineVerdict::Incompatible(_) => false,
    };
    let disabled_reason = match (schema.state, line_admits) {
        (SchemaState::Match, true) => None,
        (SchemaState::Match, false) => Some(RELEASE_LINE_INCOMPATIBLE.to_owned()),
        (SchemaState::Unknown, _) => Some(SCHEMA_UNKNOWN.to_owned()),
        (SchemaState::Mismatch | SchemaState::Absent | SchemaState::ZeroX, _) => {
            Some(SCHEMA_INCOMPATIBLE.to_owned())
        }
    };
    Json(MetaResponse {
        horsies_version: state.client_version.clone(),
        base_path,
        actions: match (state.actions, schema.compatible(), line_admits) {
            (Actions::Enabled, true, true) => Actions::Enabled,
            (Actions::Enabled, false, _)
            | (Actions::Enabled, true, false)
            | (Actions::Disabled, _, _) => Actions::Disabled,
        },
        can_act,
        schema_version: schema.version,
        expected_schema_version: schema.expected_version,
        schema_compatible: schema.compatible(),
        schema_state: schema.state,
        actions_disabled_reason: disabled_reason,
        trace_link_template: state
            .ui_config
            .trace_link
            .template_text()
            .map(str::to_owned),
    })
    .into_response()
}

/// `GET /metrics`: the Prometheus text of the fleet collector, after a read
/// of the fleet state when one is due ([`WebFleetMetrics::render`]).
async fn read_fleet_metrics(State(state): State<WebState>) -> Response {
    metrics_response(state.fleet_metrics.render().await)
}

async fn serve_spa(State(state): State<WebState>, request: Request) -> Response {
    let path = request.uri().path();
    let inner_path = path.trim_start_matches('/');
    if inner_path == "api" || inner_path.starts_with("api/") {
        return ApiError::detail(StatusCode::NOT_FOUND, "Not found.").into_response();
    }

    if let Some(asset_path) = safe_asset_path(path) {
        if let Some(asset) = state.assets.get(&asset_path) {
            return (
                [(header::CONTENT_TYPE, asset.content_type)],
                Body::from(asset.bytes.into_owned()),
            )
                .into_response();
        }
    }

    let Some(index) = state.assets.get("index.html") else {
        return ApiError::unavailable(ASSETS_MISSING_DETAIL).into_response();
    };
    let Ok(index_html) = std::str::from_utf8(index.bytes.as_ref()) else {
        return ApiError::unavailable("horsies web UI index is not valid UTF-8").into_response();
    };
    let page = inject(
        index_html,
        &base_path(&request, false),
        state.ui_config.custom_css_url.as_deref(),
    );
    ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], page).into_response()
}
