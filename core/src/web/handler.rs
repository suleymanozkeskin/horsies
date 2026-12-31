//! The framework-neutral web handler: one request in, one response
//! out, for a host framework that runs the user's authorization policy
//! itself (the Python client mounts it in FastAPI).
//!
//! The host asks [`WebHandler::route_access`] which policy verdicts a
//! request needs, runs the user's policy for those and no other, and passes
//! the verdicts as an [`AccessGrant`] with the request to
//! [`WebHandler::handle`]. The handler serves the request with the
//! routes, guards, caches and page of its internal router. Its guards read
//! the verdicts of the grant.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::Request;
use axum::response::{IntoResponse, Response};
use axum::Router;
use bytes::Bytes;
use http::{HeaderName, HeaderValue, Method, StatusCode};
use serde::{Deserialize, Serialize};
use tower::ServiceExt;

use crate::client::ClientCore;
use perennial_core_model::own_frame::EntryFuture;

use super::app::{build_router, MountPath, WebState};
use super::auth::{WebAuthorizationPolicy, WebRequest, INTENT_HEADER, NOT_AUTHORIZED};
use super::common::{ApiCode, ApiError};
use super::feed_stream::StreamLimits;
use super::page_policy::AnswerHeaders;
use super::served_hosts::ServedHosts;
use super::spa::{EmbeddedAssets, WebUiConfig};

/// The largest response body that [`WebHandler::handle`] collects:
/// 64 MiB. The read routes are bounded by their row limits and the page by
/// the embedded assets, so a response over it is refused with 500.
pub const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// The largest request body that [`WebHandler::handle`] takes: 1 MiB.
/// The action routes read a JSON object. A host
/// reads at most one byte more than this bound and passes what it read; a
/// body over the bound is refused with 413 before any route reads it, so
/// before a route refuses an unknown key.
pub const MAX_REQUEST_BODY_BYTES: usize = 1024 * 1024;

/// Which verdicts of the user's policy a request needs, in the order that
/// the host asks them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessNeed {
    /// No verdict: the page, its assets, and every path that no API route
    /// serves (a 404 or a 405 that reveals nothing).
    Public,
    /// `can_view`.
    View,
    /// `can_view`, then, when it allows, `can_act`, whose verdict the
    /// response reports (`/api/meta`).
    ViewReportAct,
    /// `can_view`, then, when it allows, `can_act` (the action routes while
    /// actions are enabled).
    ViewAndAct,
}

/// The access that a request needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteAccess {
    pub need: AccessNeed,
}

/// One verdict of the user's policy for one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Allowed,
    Refused,
    /// The host did not ask: the route needs no such verdict, or an earlier
    /// verdict refused the request.
    NotAsked,
}

/// The verdicts that the host's run of the user's policy gave for one
/// request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccessGrant {
    pub view: Verdict,
    pub act: Verdict,
}

impl AccessGrant {
    /// Whether this grant answers exactly the verdicts that `need` asks, in
    /// order: a verdict after a refusal is not asked.
    fn fits(self, need: AccessNeed) -> bool {
        matches!(
            (need, self.view, self.act),
            (AccessNeed::Public, Verdict::NotAsked, Verdict::NotAsked)
                | (
                    AccessNeed::View,
                    Verdict::Allowed | Verdict::Refused,
                    Verdict::NotAsked
                )
                | (
                    AccessNeed::ViewReportAct | AccessNeed::ViewAndAct,
                    Verdict::Allowed,
                    Verdict::Allowed | Verdict::Refused,
                )
                | (
                    AccessNeed::ViewReportAct | AccessNeed::ViewAndAct,
                    Verdict::Refused,
                    Verdict::NotAsked,
                )
        )
    }
}

/// The policy of the handler's router: the verdicts of the request's grant.
/// A request without a grant is refused.
pub(crate) struct GrantedAccess;

#[async_trait]
impl WebAuthorizationPolicy for GrantedAccess {
    async fn can_view(&self, request: WebRequest<'_>) -> bool {
        request
            .extensions
            .get::<AccessGrant>()
            .is_some_and(|grant| grant.view == Verdict::Allowed)
    }

    async fn can_act(&self, request: WebRequest<'_>) -> bool {
        request
            .extensions
            .get::<AccessGrant>()
            .is_some_and(|grant| grant.act == Verdict::Allowed)
    }
}

/// One request, as the host framework read it.
#[derive(Debug, Clone)]
pub struct RequestParts {
    pub method: Method,
    /// The path inside the mount, from its leading `/`, as it came on the
    /// wire (percent-encoded).
    pub path: String,
    /// The query text after `?`, as it came on the wire; `None` when the
    /// request has none.
    pub raw_query: Option<String>,
    /// The value of `X-Perennial-Intent`; `None` when the request has none.
    pub intent_header: Option<String>,
    /// The value of `Content-Type`; `None` when the request has none.
    pub content_type: Option<String>,
    /// The value of `Host` (or `:authority`); `None` when the request has none.
    pub host: Option<String>,
    pub body: Bytes,
    /// The mount path of the app (the host's root path); `""` or `"/"` at
    /// the root. It begins with exactly one `/`, and it names no other origin:
    /// any other text is answered with 400.
    pub base_path: String,
}

/// One response for the host framework to send.
#[derive(Debug, Clone)]
pub struct ResponseParts {
    pub status: StatusCode,
    pub headers: Vec<(HeaderName, HeaderValue)>,
    pub body: Bytes,
}

/// Whether the action routes (task cancel, workflow pause, resume and
/// cancel) run. Disabled actions answer 403 without asking the policy's
/// `can_act`. `/api/meta` reports the value as `"ENABLED"` or
/// `"DISABLED"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Actions {
    Enabled,
    Disabled,
}

/// The settings of a web handler.
#[derive(Debug, Clone)]
pub struct WebHandlerConfig {
    pub hosts: ServedHosts,
    pub actions: Actions,
    pub ui: WebUiConfig,
    /// The version that `/api/meta` reports: the package version of the
    /// client that mounts the handler.
    pub client_version: String,
}

/// The path of a request below the mount `base_path`: `/ops/api/meta` under
/// `/ops` is `/api/meta`, and the mount itself is `/`. A path that is not under
/// the mount stays whole: `/ops2` is not under `/ops`, and a host that removes
/// the mount before the call gives the path below it already. Pure.
pub fn path_below_mount<'a>(path: &'a str, base_path: &str) -> &'a str {
    let mount = base_path.trim_end_matches('/');
    match path.strip_prefix(mount) {
        Some("") => "/",
        Some(below) if below.starts_with('/') => below,
        Some(_) | None => path,
    }
}

/// The web app of one client as a framework-neutral handler.
pub struct WebHandler {
    router: Router,
    actions: Actions,
    hosts: ServedHosts,
    answer_headers: AnswerHeaders,
}

/// The version that `/api/meta` reports for a handler of a client.
const CORE_VERSION: &str = env!("CARGO_PKG_VERSION");

impl WebHandler {
    /// The web UI of `client` under the names `hosts`: the read routes of its database and, when
    /// `allow_commands`, the command routes. Every read and command runs
    /// through `client`: the first request connects it (and the connect is
    /// the schema gate, as for every other call of the client), and the
    /// handler opens no pool of its own. The page, the access guards and the
    /// answers are as in [`WebHandler::handle`].
    ///
    /// A client that was closed is a defect when a request reaches it, as for
    /// any call of a closed client.
    pub fn from_client(client: Arc<ClientCore>, hosts: ServedHosts, allow_commands: bool) -> Self {
        Self::from_client_with_options(
            client,
            hosts,
            allow_commands,
            WebUiConfig::default(),
            BTreeMap::new(),
        )
    }

    /// The web UI of `client` with the options `ui` of its page and the declared
    /// step limit of each durable function version. A version without a limit
    /// uses the API default.
    pub fn from_client_with_options(
        client: Arc<ClientCore>,
        hosts: ServedHosts,
        allow_commands: bool,
        ui: WebUiConfig,
        segment_limits: BTreeMap<(String, i16), u32>,
    ) -> Self {
        let actions = match allow_commands {
            true => Actions::Enabled,
            false => Actions::Disabled,
        };
        Self::with_stream_limits_and_segment_limits(
            client,
            WebHandlerConfig {
                hosts,
                actions,
                ui,
                client_version: CORE_VERSION.to_owned(),
            },
            StreamLimits::DESIGN,
            segment_limits,
        )
    }

    /// The handler of `client`. Opens no connection: the first request does.
    pub(crate) fn new(client: Arc<ClientCore>, config: WebHandlerConfig) -> Self {
        Self::with_stream_limits(client, config, StreamLimits::DESIGN)
    }

    /// The handler of `client` with the bounds of its event windows.
    pub(crate) fn with_stream_limits(
        client: Arc<ClientCore>,
        config: WebHandlerConfig,
        stream_limits: StreamLimits,
    ) -> Self {
        Self::with_stream_limits_and_segment_limits(client, config, stream_limits, BTreeMap::new())
    }

    pub(crate) fn with_stream_limits_and_segment_limits(
        client: Arc<ClientCore>,
        config: WebHandlerConfig,
        stream_limits: StreamLimits,
        segment_limits: BTreeMap<(String, i16), u32>,
    ) -> Self {
        let hosts = config.hosts.clone();
        let state = Self::state_of(client, config, stream_limits, segment_limits);
        Self::from_state(state, hosts)
    }

    fn state_of(
        client: Arc<ClientCore>,
        config: WebHandlerConfig,
        stream_limits: StreamLimits,
        segment_limits: BTreeMap<(String, i16), u32>,
    ) -> WebState {
        WebState {
            client,
            authorization_policy: Arc::new(GrantedAccess),
            actions: config.actions,
            ui_config: config.ui,
            assets: Arc::new(EmbeddedAssets),
            client_version: config.client_version,
            stream_windows: Arc::new(tokio::sync::Semaphore::new(stream_limits.windows_maximum)),
            stream_limits,
            segment_limits: Arc::new(segment_limits),
            sequencer_watch: Arc::default(),
            fleet: Arc::default(),
            due_history: Arc::default(),
            connected_cache: Arc::default(),
        }
    }

    /// This handler with no count of the due work between the requests.
    #[cfg(test)]
    pub(crate) fn without_due_counts(client: Arc<ClientCore>, config: WebHandlerConfig) -> Self {
        let hosts = config.hosts.clone();
        let mut state = Self::state_of(client, config, StreamLimits::DESIGN, BTreeMap::new());
        state.due_history = Arc::new(super::due_history::DueHistory::not_sampled());
        Self::from_state(state, hosts)
    }

    /// The handler of a built state, whose authorization policy must be
    /// [`GrantedAccess`]-like: it reads the grant of each request.
    pub(crate) fn from_state(state: WebState, hosts: ServedHosts) -> Self {
        Self {
            hosts,
            answer_headers: AnswerHeaders::new(state.ui_config.custom_css_url.as_ref()),
            actions: state.actions,
            router: build_router(state),
        }
    }

    /// The answer to a request whose access rule could not decide, in the place of
    /// [`Self::handle`]: 503 `ACCESS_RULE_FAILED`. It holds no fact of a run, and nothing runs.
    /// The log gets `cause` once, and the answer never.
    pub fn answer_to_a_failed_rule(&self, cause: String) -> EntryFuture<'_, ResponseParts> {
        Box::pin(async move {
            let refused = ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                ApiCode::AccessRuleFailed,
                format!("the access rule of the web UI could not decide: {cause}"),
            );
            let mut answer = response_parts(refused.into_response()).await;
            self.answer_headers.add_to(&mut answer.headers);
            answer
        })
    }

    /// The headers of an answer that the host gives itself, without [`Self::handle`]: of a body
    /// that it does not read to its end, or of a method that is no HTTP token.
    pub fn headers_of_own_answers(&self) -> Vec<(HeaderName, HeaderValue)> {
        let mut headers = Vec::new();
        self.answer_headers.add_to(&mut headers);
        headers
    }

    /// The access that a request needs: [`route_access`] with the actions
    /// switch of this handler. Pure.
    pub fn route_access(&self, method: &Method, path: &str) -> RouteAccess {
        route_access(self.actions, method, path)
    }

    /// Serve one request with the verdicts of `grant`.
    ///
    /// Every expected outcome is a status and a body: a host that the web UI
    /// does not serve (421, before all others; a page in place of JSON for a
    /// path of the page), the refusals of the
    /// guards (403), a path that is not a valid request path (400), the
    /// schema gate (409, one code per cause, for example
    /// `DATABASE_SCHEMA_OBJECT_MISSING`), a request body over
    /// [`MAX_REQUEST_BODY_BYTES`] when no verdict refused (413), validation
    /// (400), a response body
    /// over [`MAX_RESPONSE_BYTES`] (500) and the missing page (503). An
    /// action writes, and runs to its end when the host leaves.
    ///
    /// Panics on a defect of the host: a grant that does not answer the
    /// verdicts of [`route_access`](Self::route_access). A defect that a
    /// call of the client meets unwinds to the host with its
    /// `PerennialDefect` payload, as it does from any call of the client; two
    /// causes that a request can make are answers instead: a stored row that
    /// does not read back (500) and a command id used for another command
    /// (409).
    pub fn handle(
        &self,
        request: RequestParts,
        grant: AccessGrant,
    ) -> EntryFuture<'_, ResponseParts> {
        Box::pin(async move {
            let mut answer = self.answer(request, grant).await;
            self.answer_headers.add_to(&mut answer.headers);
            answer
        })
    }

    /// The answer of [`Self::handle`] with no header that every answer has.
    async fn answer(&self, request: RequestParts, grant: AccessGrant) -> ResponseParts {
        let access = self.route_access(&request.method, &request.path);
        assert!(
            grant.fits(access.need),
            "web handler: the grant {grant:?} does not answer the need {:?} of {} {}",
            access.need,
            request.method,
            request.path,
        );
        if !self.hosts.serves(request.host.as_deref()) {
            if asks_for_page(&request.method, &request.path) {
                return response_parts(page_of_a_refused_host()).await;
            }
            let refused = ApiError::new(
                StatusCode::MISDIRECTED_REQUEST,
                ApiCode::HostNotServed,
                "this web UI does not serve the host that the request names",
            );
            return response_parts(refused.into_response()).await;
        }
        // A refused verdict is answered by the guards, which read no body.
        let refused_by_policy = grant.view == Verdict::Refused || grant.act == Verdict::Refused;
        if request.body.len() > MAX_REQUEST_BODY_BYTES && !refused_by_policy {
            let refused = ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                ApiCode::RequestBodyTooLarge,
                format!("the request body is over {MAX_REQUEST_BODY_BYTES} bytes"),
            );
            return response_parts(refused.into_response()).await;
        }
        let routed = match http_request(request, grant) {
            Ok(routed) => routed,
            Err(refused) => return response_parts(refused.into_response()).await,
        };
        let response = match self.router.clone().oneshot(routed).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        response_parts(response).await
    }
}

/// Whether a person asks for the page: a GET outside the API and the metrics. Pure.
fn asks_for_page(method: &Method, path: &str) -> bool {
    let inner = path.trim_start_matches('/');
    let first = inner.split('/').next().unwrap_or(inner);
    matches!(*method, Method::GET | Method::HEAD) && first != "api" && first != "metrics"
}

/// The 421 for a person: what is wrong and which setting names the hosts. It repeats no text of
/// the request, and it does not list the hosts that the web UI serves.
fn page_of_a_refused_host() -> Response {
    let html = HeaderValue::from_static("text/html; charset=utf-8");
    (
        StatusCode::MISDIRECTED_REQUEST,
        [(http::header::CONTENT_TYPE, html)],
        include_str!("refused_host.html"),
    )
        .into_response()
}

/// The answer to a request that the user's policy refused: 403
/// `Not authorized.`, the answer of the router's guards. `None` when the
/// policy did not refuse the request.
///
/// `need` is the access of the request ([`route_access`]). A refused view
/// refuses every request that asks it. A refused act refuses an action
/// route ([`AccessNeed::ViewAndAct`]); `/api/meta`
/// ([`AccessNeed::ViewReportAct`]) reports the act verdict and answers 200.
///
/// A host that builds its [`WebHandler`] on demand (a broker that
/// connects at the first request) calls it before the build: a refused
/// caller gets this answer and learns nothing about the database. Pure: it
/// reads no request body and no broker.
pub async fn refusal_by_policy(need: AccessNeed, grant: AccessGrant) -> Option<ResponseParts> {
    let refused = match (need, grant.view, grant.act) {
        (AccessNeed::Public, _, _) => false,
        (_, Verdict::Refused, _) => true,
        (AccessNeed::ViewAndAct, _, Verdict::Refused) => true,
        (
            AccessNeed::View | AccessNeed::ViewReportAct | AccessNeed::ViewAndAct,
            Verdict::Allowed | Verdict::NotAsked,
            Verdict::Allowed | Verdict::NotAsked | Verdict::Refused,
        ) => false,
    };
    match refused {
        false => None,
        true => {
            let refusal = ApiError::forbidden(ApiCode::NotAuthorized, NOT_AUTHORIZED);
            let mut answer = response_parts(refusal.into_response()).await;
            // The router's answer carries its length; so does this one.
            answer.headers.push((
                http::header::CONTENT_LENGTH,
                HeaderValue::from(answer.body.len()),
            ));
            Some(answer)
        }
    }
}

/// The access that a request needs, from its method and its path inside the
/// mount, as the routes of the Python app guard them: every read route,
/// the list and detail routes need `can_view`; `/api/meta` asks
/// `can_act` to report it; an action route needs `can_view` and `can_act`,
/// or only `can_view` while actions are disabled ([`Actions::Disabled`]:
/// the act guard refuses without asking). Every other path is public. Pure.
pub fn route_access(actions: Actions, method: &Method, path: &str) -> RouteAccess {
    let trimmed = path.strip_prefix('/').unwrap_or(path);
    let mut segments = [""; 5];
    let mut count = 0usize;
    for segment in trimmed.split('/') {
        if count >= segments.len() {
            return RouteAccess {
                need: AccessNeed::Public,
            };
        }
        segments[count] = segment;
        count += 1;
    }
    let action = match actions {
        Actions::Enabled => AccessNeed::ViewAndAct,
        Actions::Disabled => AccessNeed::View,
    };
    // A HEAD request is served by the GET route, with its guards.
    let verb = match method.as_str() {
        "HEAD" => "GET",
        other => other,
    };
    let need = match (verb, &segments[..count]) {
        ("GET", ["api", "meta"]) => AccessNeed::ViewReportAct,
        ("GET", ["metrics"]) => AccessNeed::View,
        (
            "GET",
            ["api", "tasks" | "workflows" | "quarantines" | "run-limits" | "schedules" | "queues"
            | "workers" | "health" | "runs" | "events" | "names" | "fleet"],
        ) => AccessNeed::View,
        ("GET", ["api", "workers", "incidents"] | ["api", "run-limits", "load"]) => {
            AccessNeed::View
        }
        ("GET", ["api", "workflows", id, "timing" | "history"]) if named(id) => AccessNeed::View,
        (
            "GET",
            ["api", "run-limits", name, "runs" | "keys"] | ["api", "schedules", name, "fires"],
        ) if named(name) => AccessNeed::View,
        ("GET", ["api", "tasks" | "workflows", id]) if named(id) => AccessNeed::View,
        ("GET", ["api", "workers", id, "configuration" | "history"]) if named(id) => {
            AccessNeed::View
        }
        ("POST", ["api", "tasks", id, "cancel"]) if named(id) => action,
        ("POST", ["api", "workflows", id, "commands", name]) if named(id) && named(name) => action,
        ("POST", ["api", "queues" | "schedules", id, name]) if named(id) && named(name) => action,
        ("POST", ["api", "workers", id, "drain"]) if named(id) => action,
        _ => AccessNeed::Public,
    };
    RouteAccess { need }
}

/// Whether a path segment can fill a route parameter: axum matches a
/// parameter to one segment that is not empty.
fn named(segment: &str) -> bool {
    !segment.is_empty()
}

/// The routed request of `parts`, with the grant and the mount path in its
/// extensions. A path, a base path or a header value that is not valid is
/// refused with 400.
fn http_request(parts: RequestParts, grant: AccessGrant) -> Result<Request<Body>, ApiError> {
    let mount = MountPath::parse(parts.base_path)?;
    let uri = match &parts.raw_query {
        Some(query) => format!("{}?{query}", parts.path),
        None => parts.path.clone(),
    };
    let mut builder = Request::builder().method(parts.method).uri(uri);
    if let Some(intent) = &parts.intent_header {
        builder = builder.header(INTENT_HEADER, intent.as_str());
    }
    if let Some(content_type) = &parts.content_type {
        builder = builder.header(axum::http::header::CONTENT_TYPE, content_type.as_str());
    }
    let mut request = builder
        .body(Body::from(parts.body))
        .map_err(|error| ApiError::invalid(format!("the request is not valid: {error}")))?;
    let _ = request.extensions_mut().insert(grant);
    let _ = request.extensions_mut().insert(mount);
    Ok(request)
}

/// The parts of a router response, with its body read up to
/// [`MAX_RESPONSE_BYTES`].
async fn response_parts(response: axum::response::Response) -> ResponseParts {
    let (head, body) = response.into_parts();
    match to_bytes(body, MAX_RESPONSE_BYTES).await {
        Ok(bytes) => ResponseParts {
            status: head.status,
            headers: head
                .headers
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
            body: bytes,
        },
        Err(error) => {
            tracing::error!(
                "web handler: the response of status {} was not read: {error}",
                head.status
            );
            let refused = ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
                format!("the response is over {MAX_RESPONSE_BYTES} bytes or failed: {error}"),
            )
            .into_response();
            let (head, body) = refused.into_parts();
            ResponseParts {
                status: head.status,
                headers: head
                    .headers
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect(),
                body: to_bytes(body, MAX_RESPONSE_BYTES)
                    .await
                    .expect("a refusal body is a short JSON text"),
            }
        }
    }
}

#[cfg(test)]
mod allocation_tests {
    use super::*;

    #[test]
    fn route_access_allocates_zero_heap_blocks() {
        let cases = [
            (Method::GET, "/api/meta", AccessNeed::ViewReportAct),
            (Method::GET, "/metrics", AccessNeed::View),
            (Method::GET, "/api/workflows/wr_abc", AccessNeed::View),
            (
                Method::POST,
                "/api/workflows/wr_abc/commands/cancel",
                AccessNeed::ViewAndAct,
            ),
            (Method::GET, "/assets/app.js", AccessNeed::Public),
            (Method::GET, "/a/b/c/d/e/f", AccessNeed::Public),
        ];
        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        for (method, path, expected) in &cases {
            let access = route_access(Actions::Enabled, method, path);
            assert_eq!(access.need, *expected, "{method} {path}");
        }
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(
            after - before,
            0,
            "route_access allocated {} heap blocks across {} routes (expected 0)",
            after - before,
            cases.len()
        );
    }
}
