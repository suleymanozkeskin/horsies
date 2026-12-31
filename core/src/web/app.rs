//! The router of the web handler and its state: the read routes, the access
//! guards, `/api/meta`, the schema gate and the page.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{NestedPath, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;

use crate::client::{CallForm, ClientCore, ConnectWait, Connected};
use perennial_core_model::refusal::{Refusal, SubjectTarget};
use perennial_core_operations::operations::commands::refusal_sets::SERVICE_CODES;
use perennial_core_operations::operations::{CallCopy, CallName, CoreOperation};
use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;
use perennial_core_store::broker::pools::OpenPools;

use super::auth::{
    WebAuthorizationPolicy, WebRequest, INTENT_HEADER, INTENT_VALUE, NOT_AUTHORIZED,
};
use super::child_exits;
use super::commands;
use super::common::{ApiCode, ApiError};
use super::due_history::DueHistory;
use super::feed_stream;
use super::fleet_now;
use super::fleet_route::{fleet_metrics, FleetReads};
use super::handler::Actions;
use super::limit_keys;
use super::limit_load;
use super::name_list;
use super::ops_routes;
use super::page_policy::{content_policy, StyleElements, StyleNonce, BUILT_FILE_CACHE};
use super::recent_tasks;
use super::refusal_answer::{answer_of_panic, api_error_of_refusal, DefectSite};
use super::routes;
use super::run_history;
use super::schedule_fires;
use super::schema::{SchemaState, SchemaStatus};
use super::spa::{
    inject, normalize_base_path, safe_asset_path, AssetStore, WebUiConfig, ASSETS_MISSING_DETAIL,
};
use super::step_timing;

/// The body of `/api/meta`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct MetaResponse {
    pub perennial_version: String,
    pub base_path: String,
    /// The deployment's switch together with the schema verdict: `ENABLED`
    /// only when both allow the actions.
    pub actions: Actions,
    pub can_act: bool,
    pub schema: SchemaStatus,
    /// Why the actions are `DISABLED`; `None` when they are enabled.
    pub actions_disabled_reason: Option<ActionsDisabledReason>,
    /// The template of the trace link of a run detail, with one
    /// `{trace_id}`; `None` when the page shows the trace id as text.
    pub trace_link_template: Option<String>,
    /// The commands that the handler serves.
    pub commands: &'static [&'static str],
}

/// Why `/api/meta` reports the actions as disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ActionsDisabledReason {
    /// The deployment turned the actions off.
    DeploymentSwitch,
    /// The schema of the database is not the one of this build; the
    /// schema state of `/api/meta` names the cause.
    SchemaIncompatible,
}

#[derive(Clone)]
pub(crate) struct WebState {
    /// The connected client that every read and command of the app goes
    /// through. It connects at the first request.
    pub client: Arc<ClientCore>,
    pub authorization_policy: Arc<dyn WebAuthorizationPolicy>,
    pub actions: Actions,
    pub ui_config: WebUiConfig,
    pub assets: Arc<dyn AssetStore>,
    /// The version that `/api/meta` reports: the package version of the
    /// client that serves the app.
    pub client_version: String,
    /// The seats of the event windows that wait (one seat per request).
    pub stream_windows: Arc<tokio::sync::Semaphore>,
    pub stream_limits: feed_stream::StreamLimits,
    /// The declared step limit of each durable function version: the web route
    /// has no app code, so the client that mounts it supplies the limits.
    pub segment_limits: Arc<BTreeMap<(String, i16), u32>>,
    /// The first-seen times of the pending feed groups, kept across health reads.
    pub sequencer_watch: Arc<FeedSequencerWatch>,
    /// The kept reads of the fleet, for `/metrics` and `/api/fleet`.
    pub fleet: Arc<FleetReads>,
    /// The due work of the last 15 minutes. It counts from the first request on.
    pub due_history: Arc<DueHistory>,
    /// Weak cache of the connected handle after the first successful connect,
    /// avoiding a `tokio::spawn` per HTTP request while never extending the
    /// lifetime of `Connected` across `client.close()`.
    pub connected_cache: Arc<std::sync::OnceLock<std::sync::Weak<Connected>>>,
}

/// The call whose refusals are the refusals of a connect (`DeployError |
/// TransientError`): the gate of a web read that no v9 call serves names it.
const GATE_CALL: CallName = CallName::Health;

impl WebState {
    /// The connected client, or the refusal of its connect. The first request
    /// connects; a refused connect is not kept, so the next request asks
    /// again. This is the schema gate: the connect admits the schema chain
    /// of this build or refuses it with one deploy code per cause.
    ///
    /// A defect of the connect unwinds, except a ledger row that does not
    /// read back, which is [`Err`] with the answer for it.
    pub(crate) async fn connect_refusal(&self) -> Result<Arc<Connected>, GateRefusal> {
        if !self.client.is_closed() {
            if let Some(connected) = self
                .connected_cache
                .get()
                .and_then(std::sync::Weak::upgrade)
            {
                return Ok(connected);
            }
        }
        let client = Arc::clone(&self.client);
        let joined = tokio::spawn(async move {
            client
                .calls()
                .connected_for_wire(
                    GATE_CALL,
                    SubjectTarget::NoTarget,
                    SERVICE_CODES,
                    CallForm::Async,
                    ConnectWait::ForConnectBound,
                )
                .await
        })
        .await;
        match joined {
            Ok(Ok(connected)) => {
                let _ = self.connected_cache.set(Arc::downgrade(&connected));
                Ok(connected)
            }
            Ok(Err(refusal)) => Err(GateRefusal::Refused(refusal)),
            Err(failed) => Err(GateRefusal::Defect(gate_failure(failed))),
        }
    }

    /// The connected client, or the answer for the refusal of its connect.
    pub(crate) async fn connect(&self) -> Result<Arc<Connected>, ApiError> {
        self.connect_refusal().await.map_err(GateRefusal::answer)
    }

    /// The open pools of a read or a command, after the schema gate. It starts
    /// the counts of the due work, unless they run.
    ///
    /// Errors, one code per cause (see [`api_error_of_refusal`]): 409 for a
    /// schema that is not of this build, 503 `DATABASE_UNAVAILABLE` when the
    /// connect failed in a way that may clear or the pools cannot open, 500
    /// `READ_FAILED` when it stays. No answer is kept: the next request asks
    /// again.
    pub(crate) async fn open(&self) -> Result<Arc<OpenPools>, ApiError> {
        let connected = self.connect().await?;
        let pools = open_pools_of(&connected)?;
        self.due_history.start(&pools);
        Ok(pools)
    }

    /// Runs the operation `op` through the client and answers its refusal
    /// with one status and one code. The call runs to its end when the host
    /// leaves.
    pub(crate) async fn run<O>(&self, op: O) -> Result<O::Answer, ApiError>
    where
        O: CoreOperation + Send + 'static,
        O::Answer: Send + 'static,
    {
        self.run_copy(op, CallCopy::First).await
    }

    /// [`WebState::run`] for the copy `copy` of a call: a command whose
    /// request gave its id runs as a repeat ([`ClientCore::run_copy`]).
    pub(crate) async fn run_copy<O>(&self, op: O, copy: CallCopy) -> Result<O::Answer, ApiError>
    where
        O: CoreOperation + Send + 'static,
        O::Answer: Send + 'static,
    {
        let client = Arc::clone(&self.client);
        let joined =
            tokio::spawn(async move { client.run_copy(op, CallForm::Async, copy).await }).await;
        match joined {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(refusal)) => Err(api_error_of_refusal(&refusal)),
            Err(failed) => Err(panic_answer(failed, DefectSite::Call)),
        }
    }
}

/// The open pools of `connected`, or 503 `DATABASE_UNAVAILABLE` when they
/// cannot open.
pub(crate) fn open_pools_of(connected: &Connected) -> Result<Arc<OpenPools>, ApiError> {
    connected
        .open_pools()
        .map_err(|error| ApiError::unavailable(format!("the pools cannot open: {error}")))
}

/// Why the connect gate gave no connected client.
pub(crate) enum GateRefusal {
    /// The connect was refused: the refusal says why.
    Refused(Refusal),
    /// The connect met a defect that the web answers.
    Defect(ApiError),
}

impl GateRefusal {
    /// The answer for the refusal.
    pub(crate) fn answer(self) -> ApiError {
        match self {
            GateRefusal::Refused(refusal) => api_error_of_refusal(&refusal),
            GateRefusal::Defect(answer) => answer,
        }
    }
}

/// The answer for a spawned call that did not finish: a panic that the web
/// answers, or a call that the runtime cancelled. Any other panic unwinds.
fn panic_answer(failed: tokio::task::JoinError, site: DefectSite) -> ApiError {
    match failed.try_into_panic() {
        Ok(payload) => answer_of_panic(payload, site),
        Err(_cancelled) => ApiError::unavailable("the call was cancelled: the runtime is stopping"),
    }
}

fn gate_failure(failed: tokio::task::JoinError) -> ApiError {
    panic_answer(failed, DefectSite::Gate)
}

/// The mount path of a request that the framework-neutral handler serves:
/// the base path that its host framework gave. When present, it is the base
/// path of the page and of `/api/meta` in place of axum's nested path.
/// Only [`Self::parse`] makes one.
#[derive(Debug, Clone)]
pub(crate) struct MountPath(String);

impl MountPath {
    /// The mount path `text` of a host: empty or `/` at the root, else a path that begins
    /// with exactly one `/`. A host can take it from a request header, and the page loads
    /// its script relative to it, so a text that a browser can read as another origin is
    /// refused: no `//` and no `\` (a browser reads it as `/`), no control character (a
    /// browser drops it), no query, no fragment, and no `.` or `..` segment. Pure.
    ///
    /// Errors: 400 `INVALID_INPUT`, with the rule.
    pub(crate) fn parse(text: String) -> Result<Self, ApiError> {
        let path = text.strip_suffix('/').unwrap_or(&text);
        let is_path = path.is_empty() || path.starts_with('/');
        let has_a_refused_character = |c: char| c.is_control() || matches!(c, '\\' | '?' | '#');
        let has_a_refused_segment = path
            .split('/')
            .skip(1)
            .any(|segment| matches!(segment, "" | "." | ".."));
        match is_path && !path.contains(has_a_refused_character) && !has_a_refused_segment {
            true => Ok(Self(text)),
            false => Err(ApiError::invalid(format!(
                "the base path {text:?} is not a path of this site: it begins with one `/`, and \
                 it has no `//`, no `\\`, no `?`, no `#`, no control character and no `.` or \
                 `..` segment"
            ))),
        }
    }
}

pub(crate) fn build_router(state: WebState) -> Router {
    let read_routes = routes::read_router()
        .merge(ops_routes::ops_router())
        .merge(name_list::router())
        .merge(child_exits::router())
        .merge(schedule_fires::router())
        .merge(step_timing::router())
        .merge(run_history::router())
        .merge(fleet_now::router())
        .merge(recent_tasks::router())
        .merge(limit_keys::router())
        .merge(limit_load::router())
        .route("/meta", get(read_meta))
        .route("/events", get(feed_stream::events))
        .route_layer(middleware::from_fn_with_state(state.clone(), view_guard));
    let action_routes = commands::action_router()
        .route_layer(middleware::from_fn_with_state(state.clone(), action_guard));
    let api = read_routes.merge(action_routes).fallback(api_not_found);
    let metrics = Router::new()
        .route("/metrics", get(fleet_metrics))
        .route_layer(middleware::from_fn_with_state(state.clone(), view_guard));
    Router::new()
        .nest("/api", api)
        .merge(metrics)
        .route("/", get(serve_spa))
        .fallback(serve_spa)
        .with_state(state)
}

async fn api_not_found() -> Response {
    ApiError::not_found(ApiCode::RouteNotFound, "no API route serves this path").into_response()
}

async fn view_guard(State(state): State<WebState>, request: Request, next: Next) -> Response {
    let allowed = state
        .authorization_policy
        .can_view(WebRequest::from_request(&request))
        .await;
    match allowed {
        true => next.run(request).await,
        false => ApiError::forbidden(ApiCode::NotAuthorized, NOT_AUTHORIZED).into_response(),
    }
}

/// The guard of an action route, in order: the view verdict, the act verdict
/// (refused while the deployment turned actions off), the intent header. The
/// schema gate follows in the route (the connect of the client).
async fn action_guard(State(state): State<WebState>, request: Request, next: Next) -> Response {
    let policy = &state.authorization_policy;
    if !policy.can_view(WebRequest::from_request(&request)).await {
        return ApiError::forbidden(ApiCode::NotAuthorized, NOT_AUTHORIZED).into_response();
    }
    let acts = match state.actions {
        Actions::Enabled => policy.can_act(WebRequest::from_request(&request)).await,
        Actions::Disabled => false,
    };
    if !acts {
        return ApiError::forbidden(ApiCode::NotAuthorized, NOT_AUTHORIZED).into_response();
    }
    let intent = request
        .headers()
        .get(INTENT_HEADER)
        .and_then(|value| value.to_str().ok());
    if intent != Some(INTENT_VALUE) {
        return ApiError::forbidden(
            ApiCode::IntentHeaderMissing,
            format!("missing the header {INTENT_HEADER}: {INTENT_VALUE}"),
        )
        .into_response();
    }
    next.run(request).await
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
    let mount = match api_route {
        true => nested.strip_suffix("/api").unwrap_or(nested),
        false => nested,
    };
    normalize_base_path(mount)
}

fn disabled_reason(actions: Actions, schema: SchemaStatus) -> Option<ActionsDisabledReason> {
    match (actions, schema.state) {
        (Actions::Disabled, _) => Some(ActionsDisabledReason::DeploymentSwitch),
        (Actions::Enabled, SchemaState::Match) => None,
        (
            Actions::Enabled,
            SchemaState::Absent
            | SchemaState::LedgerEmpty
            | SchemaState::Newer
            | SchemaState::Older,
        ) => Some(ActionsDisabledReason::SchemaIncompatible),
    }
}

async fn read_meta(State(state): State<WebState>, request: Request) -> Response {
    let can_act = state
        .authorization_policy
        .can_act(WebRequest::from_request(&request))
        .await;
    let schema = match state.connect_refusal().await {
        Ok(_connected) => SchemaStatus::matching(),
        Err(GateRefusal::Refused(refusal)) => match SchemaStatus::of_refusal(&refusal) {
            Some(schema) => schema,
            None => return api_error_of_refusal(&refusal).into_response(),
        },
        Err(GateRefusal::Defect(answer)) => return answer.into_response(),
    };
    let reason = disabled_reason(state.actions, schema);
    Json(MetaResponse {
        perennial_version: state.client_version.clone(),
        base_path: base_path(&request, true),
        actions: match reason {
            None => Actions::Enabled,
            Some(_) => Actions::Disabled,
        },
        can_act,
        schema,
        actions_disabled_reason: reason,
        trace_link_template: state
            .ui_config
            .trace_link
            .template_text()
            .map(str::to_owned),
        commands: match state.actions {
            Actions::Enabled => commands::SERVED_COMMANDS,
            Actions::Disabled => &[],
        },
    })
    .into_response()
}

fn body_of_asset(bytes: Cow<'static, [u8]>) -> Body {
    match bytes {
        Cow::Borrowed(slice) => Body::from(Bytes::from_static(slice)),
        Cow::Owned(owned) => Body::from(owned),
    }
}

async fn serve_spa(State(state): State<WebState>, request: Request) -> Response {
    let path = request.uri().path();
    let inner_path = path.trim_start_matches('/');
    if inner_path == "api" || inner_path.starts_with("api/") {
        return api_not_found().await;
    }
    if let Some(asset_path) = safe_asset_path(path) {
        if let Some(asset) = state.assets.get(&asset_path) {
            return (
                [
                    (header::CONTENT_TYPE, asset.content_type.as_ref()),
                    (header::CACHE_CONTROL, BUILT_FILE_CACHE),
                ],
                body_of_asset(asset.bytes),
            )
                .into_response();
        }
    }
    let Some(index) = state.assets.get("index.html") else {
        return assets_missing(ASSETS_MISSING_DETAIL);
    };
    let Ok(index_html) = std::str::from_utf8(index.bytes.as_ref()) else {
        return assets_missing("the page index is not valid UTF-8");
    };
    let style_sheet = state.ui_config.custom_css_url.as_ref();
    let nonce = StyleNonce::new();
    let page = inject(index_html, &base_path(&request, false), &nonce, style_sheet);
    let policy = content_policy(style_sheet, StyleElements::With(&nonce));
    let html = HeaderValue::from_static("text/html; charset=utf-8");
    (
        [
            (header::CONTENT_TYPE, html),
            (header::CONTENT_SECURITY_POLICY, policy),
        ],
        page,
    )
        .into_response()
}

fn assets_missing(detail: &str) -> Response {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        ApiCode::AssetsMissing,
        detail,
    )
    .into_response()
}

#[cfg(test)]
mod allocation_tests {
    use super::*;

    #[test]
    fn borrowed_spa_asset_body_makes_zero_payload_copies() {
        static LARGE_JS: [u8; 256 * 1024] = [b'a'; 256 * 1024];
        perennial_core_model::model_test_support::allocator::start_peak_of_this_thread();
        let base = perennial_core_model::model_test_support::allocator::held_bytes_of_this_thread();
        let body = body_of_asset(Cow::Borrowed(&LARGE_JS));
        let peak_delta =
            perennial_core_model::model_test_support::allocator::peak_bytes_of_this_thread() - base;
        drop(body);
        assert!(
            peak_delta < 4096,
            "body_of_asset copied borrowed 256 KiB asset ({peak_delta} B peak)"
        );
    }
}
