//! Tests of the web handler: the access guards and the answers that need no
//! database (an unreachable one included), then the routes on a database.

use std::sync::Arc;

use super::app::WebState;
use super::db_tests::{get_as, ACTION_ROUTES, BOTH};
use super::handler::GrantedAccess;
use super::spa::{AssetStore, MemoryAssets};
use super::{
    refusal_by_policy, route_access, AccessGrant, AccessNeed, Actions, Bytes, Method, RequestParts,
    ServedHosts, StatusCode, Verdict, WebHandler, WebHandlerConfig, WebUiConfig,
    ASSETS_MISSING_DETAIL, MAX_REQUEST_BODY_BYTES,
};
use crate::client::operation_tests::wire_sends_test_support::{client_giving_up_after, client_on};
use crate::client::{FaultSeam, GiveUpAfter};
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_model::core::config::app_databases::AppDatabasesManifest;
use perennial_core_store::test_support::{LogCapture, TestDatabase};

/// The module runs in a process of its own: a client call is refused in a process that an in-process child host
/// test marked as one that runs task bodies.
const OWN_PROCESS: OwnProcess = OwnProcess::of_module("web::tests", "wt_");

/// A URL whose server never answers: nothing listens on port 1.
const UNREACHABLE_URL: &str = "postgresql://perennial@127.0.0.1:1/perennial";

const ALLOWED: AccessGrant = AccessGrant {
    view: Verdict::Allowed,
    act: Verdict::NotAsked,
};

fn config(actions: Actions) -> WebHandlerConfig {
    WebHandlerConfig {
        hosts: ServedHosts::Every,
        actions,
        ui: WebUiConfig::default(),
        client_version: "test".to_owned(),
    }
}

fn handler_on(url: &str, actions: Actions) -> WebHandler {
    WebHandler::new(Arc::new(client_on(url)), config(actions))
}

/// A handler whose client makes one try for each call: a database that does
/// not answer is refused at once, with no retry.
fn handler_with_one_try(url: &str, actions: Actions) -> WebHandler {
    let client = client_giving_up_after(
        url,
        AppDatabasesManifest::try_from(std::collections::BTreeMap::new())
            .expect("no app database is a valid set"),
        FaultSeam::Production,
        GiveUpAfter::from_micros(0),
    );
    WebHandler::new(Arc::new(client), config(actions))
}

fn get_request(path: &str) -> RequestParts {
    RequestParts {
        method: Method::GET,
        path: path.to_owned(),
        raw_query: None,
        intent_header: None,
        content_type: None,
        host: None,
        body: Bytes::new(),
        base_path: String::new(),
    }
}

async fn answer(
    handler: &WebHandler,
    request: RequestParts,
    grant: AccessGrant,
) -> (StatusCode, serde_json::Value) {
    let parts = handler.handle(request, grant).await;
    let body = serde_json::from_slice(&parts.body).unwrap_or(serde_json::Value::Null);
    (parts.status, body)
}

#[test]
fn a_read_route_needs_the_view_verdict_and_the_page_needs_none() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    for path in [
        "/api/tasks",
        "/api/tasks/0190a3c0-0000-7000-8000-000000000001",
        "/api/workflows",
        "/api/quarantines",
        "/api/run-limits",
        "/api/run-limits/load",
        "/api/run-limits/limit/keys",
        "/api/schedules",
        "/api/queues",
        "/api/workers",
        "/api/workers/7/configuration",
        "/api/workers/7/history",
        "/api/names",
        "/api/fleet",
        "/api/tasks/recent-summary",
        "/api/workers/incidents",
        "/api/schedules/nightly/fires",
        "/api/workflows/0190a3c0-0000-7000-8000-000000000001/timing",
        "/api/workflows/0190a3c0-0000-7000-8000-000000000001/history",
    ] {
        let access = route_access(Actions::Enabled, &Method::GET, path);
        assert_eq!(access.need, AccessNeed::View, "{path}");
    }
    assert_eq!(
        route_access(Actions::Enabled, &Method::GET, "/api/meta").need,
        AccessNeed::ViewReportAct
    );
    for path in ["/", "/assets/app.js", "/tasks/abc", "/api/unknown"] {
        let access = route_access(Actions::Enabled, &Method::GET, path);
        assert_eq!(access.need, AccessNeed::Public, "{path}");
    }
}

#[test]
fn an_action_route_needs_the_act_verdict_only_while_actions_are_enabled() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let path = "/api/tasks/0190a3c0-0000-7000-8000-000000000001/cancel";
    assert_eq!(
        route_access(Actions::Enabled, &Method::POST, path).need,
        AccessNeed::ViewAndAct
    );
    assert_eq!(
        route_access(Actions::Disabled, &Method::POST, path).need,
        AccessNeed::View
    );
}

#[tokio::test]
async fn a_refused_view_answers_403_before_any_database_read() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let refused = AccessGrant {
        view: Verdict::Refused,
        act: Verdict::NotAsked,
    };

    let (status, body) = answer(&handler, get_request("/api/tasks"), refused).await;

    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["code"], "NOT_AUTHORIZED");
}

#[tokio::test]
async fn the_policy_refusal_answers_without_a_handler() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let refused = AccessGrant {
        view: Verdict::Refused,
        act: Verdict::NotAsked,
    };

    let answer = refusal_by_policy(AccessNeed::View, refused)
        .await
        .expect("a refused view is answered");

    assert_eq!(answer.status, StatusCode::FORBIDDEN);
    assert!(refusal_by_policy(AccessNeed::Public, refused)
        .await
        .is_none());
    assert!(refusal_by_policy(AccessNeed::View, ALLOWED).await.is_none());
}

#[tokio::test]
async fn a_read_on_an_unreachable_database_answers_503_and_each_request_asks_again() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);

    let (first, first_body) = answer(&handler, get_request("/api/tasks"), ALLOWED).await;
    let (second, second_body) = answer(&handler, get_request("/api/tasks"), ALLOWED).await;

    assert_eq!(first, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(first_body["code"], "DATABASE_UNAVAILABLE");
    assert_eq!(second, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(second_body["code"], "DATABASE_UNAVAILABLE");
    // The connect of the client answers: the database is unreachable, which
    // may clear, so the next request connects again.
    for body in [&first_body, &second_body] {
        let detail = body["detail"].as_str().expect("a detail text");
        assert!(!detail.is_empty(), "the answer of the schema gate: {body}");
    }
}

/// The URL of the server of `database` for the database `private_db`, which it does not have.
fn url_of_a_missing_database(database: &TestDatabase) -> String {
    let (server, name_and_query) = database.url().rsplit_once('/').expect("a URL with a path");
    match name_and_query.split_once('?') {
        Some((_name, query)) => format!("{server}/private_db?{query}"),
        None => format!("{server}/private_db"),
    }
}

/// A database that cannot be reached, and a server that refuses with a text of its own: no
/// answer shows a piece of the URL or that text. The log has the cause, with the password masked.
#[tokio::test]
async fn no_answer_on_a_failing_database_shows_its_url_or_the_text_of_the_server() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let database = TestDatabase::create_empty().await;
    let out_of_reach =
        "postgresql://private_user:p@PASSWORD_PIECE@127.0.0.1:1/private_db?application_name=private_app";
    for (url, code) in [
        (out_of_reach.to_owned(), "DATABASE_UNAVAILABLE"),
        (url_of_a_missing_database(&database), "READ_FAILED"),
    ] {
        let handler = handler_with_one_try(&url, Actions::Enabled);
        let capture = LogCapture::new();
        let logging = capture.set_default();
        let mut answers = Vec::new();
        for path in ["/api/tasks", "/api/health", "/api/run-limits/load"] {
            answers.push((path, answer(&handler, get_request(path), ALLOWED).await));
        }
        let meta = "/api/meta";
        answers.push((meta, answer(&handler, get_request(meta), BOTH).await));
        for (path, body) in ACTION_ROUTES {
            answers.push((path, super::db_tests::post(&handler, path, body).await));
        }
        drop(logging);

        for (path, (status, body)) in &answers {
            assert!(status.is_server_error(), "{path}: {status} {body}");
            assert_eq!(body["code"], code, "{path}: {body}");
            let text = body.to_string();
            for hidden in [
                "PASSWORD_PIECE",
                "private_",
                "127.0.0.1",
                "://",
                "does not exist",
            ] {
                assert!(!text.contains(hidden), "{path} shows {hidden}: {text}");
            }
        }
        let logged = capture.lines_starting(tracing::Level::WARN, "a web request was answered");
        assert_eq!(
            logged.len(),
            answers.len(),
            "one cause for each answer: {logged:?}"
        );
        for line in &logged {
            assert!(line.message.contains("private_db"), "{line:?}");
            assert!(!format!("{line:?}").contains("PASSWORD_PIECE"), "{line:?}");
        }
    }
    database.drop().await;
}

#[tokio::test]
async fn the_meta_route_answers_a_failed_connect_with_its_own_code() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let grant = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::Allowed,
    };

    let (status, body) = answer(&handler, get_request("/api/meta"), grant).await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "DATABASE_UNAVAILABLE");
}

/// Every route kind that reads or writes the database: a database that does not answer is a failure that may clear,
/// so the answer is 503 `DATABASE_UNAVAILABLE` on a list, a detail, a health, a run listing, a worker listing, the
/// meta route, the fleet metrics and each action. A route kind that answered 500 here would tell a caller that the
/// failure stays.
const DATABASE_READ_ROUTES: [&str; 24] = [
    "/api/tasks",
    "/api/tasks/0190a3c0-0000-7000-8000-000000000001",
    "/api/workflows",
    "/api/workflows/0190a3c0-0000-7000-8000-000000000001",
    "/api/quarantines",
    "/api/run-limits",
    "/api/run-limits/load",
    "/api/run-limits/limit/keys",
    "/api/run-limits/limit/runs",
    "/api/schedules",
    "/api/queues",
    "/api/health",
    "/api/runs?list=OPEN_TASK_RUNS",
    "/api/workers",
    "/api/workers/7/configuration",
    "/api/workers/7/history",
    "/api/names?kind=TASK",
    "/api/fleet",
    "/api/tasks/recent-summary",
    "/api/workers/incidents",
    "/api/workflows/0190a3c0-0000-7000-8000-000000000001/timing",
    "/api/workflows/0190a3c0-0000-7000-8000-000000000001/history",
    "/api/schedules/nightly/fires?since=2026-01-01T00:00:00Z",
    "/api/meta",
];

#[tokio::test]
async fn a_database_failure_that_may_clear_is_503_on_every_route_kind() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_with_one_try(UNREACHABLE_URL, Actions::Enabled);

    let mut answers = Vec::new();
    for path in DATABASE_READ_ROUTES {
        let grant = match path {
            "/api/meta" => BOTH,
            _ => ALLOWED,
        };
        answers.push((path, get_as(&handler, path, grant).await));
    }
    for (path, body) in ACTION_ROUTES {
        answers.push((
            path,
            answer(&handler, post_request(path, true, body), BOTH).await,
        ));
    }

    for (path, (status, body)) in &answers {
        assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {body}");
        assert_eq!(body["code"], "DATABASE_UNAVAILABLE", "{path}: {body}");
    }
    assert_eq!(
        answers.len(),
        DATABASE_READ_ROUTES.len() + ACTION_ROUTES.len()
    );
}

#[tokio::test]
async fn an_unknown_api_path_answers_404_with_its_own_code() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let public = AccessGrant {
        view: Verdict::NotAsked,
        act: Verdict::NotAsked,
    };

    let (status, body) = answer(&handler, get_request("/api/nothing-here"), public).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["code"], "ROUTE_NOT_FOUND");
}

#[tokio::test]
async fn the_page_is_served_with_no_verdict_and_names_its_mount() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let public = AccessGrant {
        view: Verdict::NotAsked,
        act: Verdict::NotAsked,
    };
    let mut request = get_request("/");
    request.base_path = "/ops".to_owned();

    let parts = handler.handle(request, public).await;

    assert_eq!(parts.status, StatusCode::OK);
    let page = String::from_utf8(parts.body.to_vec()).expect("the page is text");
    assert!(page.contains("<base href=\"/ops/\">"), "{page}");
}

/// A host can take the base path from a request header. A text that a browser reads as
/// another origin makes no page.
#[tokio::test]
async fn a_base_path_that_is_no_path_of_the_site_answers_400_and_no_page() {
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let public = AccessGrant {
        view: Verdict::NotAsked,
        act: Verdict::NotAsked,
    };
    let answer = |base_path: &str| {
        let mut request = get_request("/");
        request.base_path = base_path.to_owned();
        handler.handle(request, public)
    };
    for refused in [
        "//attacker.example",
        "https://attacker.example",
        "attacker.example",
        "/\\attacker.example",
        "/\t/attacker.example",
        "/ops//x",
        "//",
        "/../x",
        "/ops/.",
        "/ops?x",
        "/ops#x",
    ] {
        let parts = answer(refused).await;
        assert_eq!(parts.status, StatusCode::BAD_REQUEST, "{refused:?}");
        let body = String::from_utf8(parts.body.to_vec()).expect("the answer is text");
        assert!(!body.contains("<base"), "{refused:?}: {body}");
    }
    for taken in [
        "",
        "/",
        "/ops",
        "/ops/",
        "/a/b-c_d.e/~f",
        "/betrieb/%C3%BC",
        "/ü",
    ] {
        let status = answer(taken).await.status;
        assert_ne!(status, StatusCode::BAD_REQUEST, "{taken:?}");
    }
}

fn post_request(path: &str, intent: bool, body: &str) -> RequestParts {
    RequestParts {
        method: Method::POST,
        path: path.to_owned(),
        raw_query: None,
        intent_header: intent.then(|| super::INTENT_VALUE.to_owned()),
        content_type: Some("application/json".to_owned()),
        host: None,
        body: Bytes::from(body.to_owned()),
        base_path: String::new(),
    }
}

const CANCEL_PATH: &str = "/api/tasks/0190a3c0-0000-7000-8000-000000000001/cancel";
const CANCEL_BODY: &str = r#"{"reason":"stop","scope":"STOP_IF_RUNNING"}"#;

#[tokio::test]
async fn action_guard_order_and_intent_check() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_with_one_try(UNREACHABLE_URL, Actions::Enabled);
    let both = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::Allowed,
    };
    let no_act = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::Refused,
    };
    let no_view = AccessGrant {
        view: Verdict::Refused,
        act: Verdict::NotAsked,
    };

    let (act_status, act_body) = answer(
        &handler,
        post_request(CANCEL_PATH, true, CANCEL_BODY),
        no_act,
    )
    .await;
    let (view_status, view_body) = answer(
        &handler,
        post_request(CANCEL_PATH, true, CANCEL_BODY),
        no_view,
    )
    .await;
    let (intent_status, intent_body) = answer(
        &handler,
        post_request(CANCEL_PATH, false, CANCEL_BODY),
        both,
    )
    .await;
    let (gate_status, gate_body) =
        answer(&handler, post_request(CANCEL_PATH, true, CANCEL_BODY), both).await;

    assert_eq!(
        (act_status, act_body["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("NOT_AUTHORIZED"))
    );
    assert_eq!(
        (view_status, view_body["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("NOT_AUTHORIZED"))
    );
    assert_eq!(
        (intent_status, intent_body["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("INTENT_HEADER_MISSING"))
    );
    // Past the three guards, the schema gate answers: the database is down.
    assert_eq!(
        (gate_status, gate_body["code"].as_str()),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Some("DATABASE_UNAVAILABLE")
        )
    );
}

#[tokio::test]
async fn an_action_is_refused_while_actions_are_disabled() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Disabled);
    let view_only = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::NotAsked,
    };

    let (status, body) = answer(
        &handler,
        post_request(CANCEL_PATH, true, CANCEL_BODY),
        view_only,
    )
    .await;

    assert_eq!(
        (status, body["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("NOT_AUTHORIZED"))
    );
}

// ---- the grant of the host ----

#[tokio::test]
#[should_panic(expected = "does not answer the need")]
async fn a_grant_that_skips_a_needed_verdict_is_a_defect() {
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let skipped = AccessGrant {
        view: Verdict::NotAsked,
        act: Verdict::NotAsked,
    };

    let _answer = handler.handle(get_request("/api/tasks"), skipped).await;
}

#[tokio::test]
async fn a_refused_act_on_the_meta_route_is_not_a_refusal() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let refused_act = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::Refused,
    };
    let database = perennial_core_store::test_support::installed_database().await;
    let handler = handler_on(database.url(), Actions::Enabled);

    let refusal = refusal_by_policy(AccessNeed::ViewReportAct, refused_act).await;
    let (status, meta) = answer(&handler, get_request("/api/meta"), refused_act).await;

    assert!(
        refusal.is_none(),
        "the act verdict is reported, not enforced"
    );
    assert_eq!(status, StatusCode::OK, "{meta}");
    assert_eq!(meta["can_act"], false);
    assert_eq!(meta["schema"]["state"], "MATCH");
}

// ---- the bound of the request body ----

fn body_of_length(length: usize) -> String {
    let head = r#"{"reason":"stop","bogus":""#;
    let tail = r#""}"#;
    format!(
        "{head}{}{tail}",
        "x".repeat(length - head.len() - tail.len())
    )
}

#[tokio::test]
async fn a_body_over_the_bound_is_refused_after_the_verdicts() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let (path, _body) = ACTION_ROUTES[2];
    let over = body_of_length(MAX_REQUEST_BODY_BYTES + 1);
    let no_act = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::Refused,
    };
    let no_view = AccessGrant {
        view: Verdict::Refused,
        act: Verdict::NotAsked,
    };

    let (allowed_status, allowed_body) =
        answer(&handler, post_request(path, true, &over), BOTH).await;
    let (act_status, act_body) = answer(&handler, post_request(path, true, &over), no_act).await;
    let (view_status, view_body) = answer(&handler, post_request(path, true, &over), no_view).await;

    assert_eq!(
        allowed_status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{allowed_body}"
    );
    assert_eq!(allowed_body["code"], "REQUEST_BODY_TOO_LARGE");
    assert_eq!(act_status, StatusCode::FORBIDDEN, "{act_body}");
    assert_eq!(act_body["code"], "NOT_AUTHORIZED");
    assert_eq!(view_status, StatusCode::FORBIDDEN, "{view_body}");
    assert_eq!(view_body["code"], "NOT_AUTHORIZED");
}

#[tokio::test]
async fn a_body_over_the_bound_with_an_unknown_key_is_413_on_every_action_route() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let over = body_of_length(MAX_REQUEST_BODY_BYTES + 1);

    for (path, _body) in ACTION_ROUTES {
        let (status, body) = answer(&handler, post_request(path, true, &over), BOTH).await;

        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{path}: {body}");
        assert_eq!(body["code"], "REQUEST_BODY_TOO_LARGE", "{path}");
    }
}

// ---- the page and its assets ----

fn handler_with_assets(url: &str, assets: Arc<dyn AssetStore>) -> WebHandler {
    let state = WebState {
        client: Arc::new(client_on(url)),
        authorization_policy: Arc::new(GrantedAccess),
        actions: Actions::Enabled,
        ui_config: WebUiConfig::default(),
        assets,
        client_version: "test".to_owned(),
        stream_windows: Arc::new(tokio::sync::Semaphore::new(1)),
        stream_limits: super::feed_stream::StreamLimits::DESIGN,
        segment_limits: Arc::default(),
        sequencer_watch: Arc::default(),
        fleet: Arc::default(),
        due_history: Arc::new(super::due_history::DueHistory::not_sampled()),
        connected_cache: Arc::default(),
    };
    WebHandler::from_state(state, ServedHosts::Every)
}

const PUBLIC: AccessGrant = AccessGrant {
    view: Verdict::NotAsked,
    act: Verdict::NotAsked,
};

#[tokio::test]
async fn a_built_asset_is_served_with_its_bytes() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_with_assets(UNREACHABLE_URL, MemoryAssets::standard());

    let parts = handler.handle(get_request("/assets/app.js"), PUBLIC).await;

    assert_eq!(parts.status, StatusCode::OK);
    assert_eq!(parts.body.as_ref(), b"console.log('perennial')");
    let content_type = parts
        .headers
        .iter()
        .find(|(name, _)| name == http::header::CONTENT_TYPE)
        .map(|(_, value)| value.to_str().expect("text").to_owned());
    assert_eq!(content_type.as_deref(), Some("text/javascript"));
}

#[tokio::test]
async fn a_path_that_leaves_the_asset_folder_gets_the_page_and_never_a_file() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_with_assets(UNREACHABLE_URL, MemoryAssets::standard());

    for path in [
        "/assets/../index.html",
        "/assets/%2e%2e/app.js",
        "/assets/..%2fapp.js",
        "/assets/%5capp.js",
        "/assets//app.js",
        "/assets/missing.js",
    ] {
        let parts = handler.handle(get_request(path), PUBLIC).await;

        let page = String::from_utf8(parts.body.to_vec()).expect("text");
        assert_eq!(parts.status, StatusCode::OK, "{path}");
        assert!(page.contains("__PERENNIAL_UI__"), "{path} gave {page}");
        assert!(!page.contains("console.log"), "{path} gave a file: {page}");
    }
}

#[tokio::test]
async fn a_missing_embedded_index_is_a_factual_503_while_the_api_still_answers() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let database = perennial_core_store::test_support::installed_database().await;
    let handler = handler_with_assets(database.url(), MemoryAssets::empty());

    let (page_status, page_body) = answer(&handler, get_request("/"), PUBLIC).await;
    let (api_status, api_body) = answer(&handler, get_request("/api/queues"), ALLOWED).await;

    assert_eq!(page_status, StatusCode::SERVICE_UNAVAILABLE, "{page_body}");
    assert_eq!(page_body["code"], "ASSETS_MISSING");
    assert_eq!(page_body["detail"], ASSETS_MISSING_DETAIL);
    assert_eq!(api_status, StatusCode::OK, "{api_body}");
}

#[test]
fn the_handler_tests_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

#[test]
fn a_path_below_its_mount_loses_the_mount_and_another_path_stays_whole() {
    for (path, base_path, below) in [
        ("/ops/api/meta", "/ops", "/api/meta"),
        ("/ops/api/meta", "/ops/", "/api/meta"),
        ("/ops", "/ops", "/"),
        ("/ops/", "/ops", "/"),
        ("/ops2/api", "/ops", "/ops2/api"),
        ("/api/meta", "/ops", "/api/meta"),
        ("/api/meta", "", "/api/meta"),
        ("/", "/", "/"),
        ("", "", "/"),
    ] {
        assert_eq!(
            super::path_below_mount(path, base_path),
            below,
            "{path:?} below {base_path:?}"
        );
    }
}

// ---- the hosts that the web UI serves ----

/// A handler with one try for each call that serves `localhost` only.
fn handler_of_localhost() -> WebHandler {
    let client = client_giving_up_after(
        UNREACHABLE_URL,
        AppDatabasesManifest::try_from(std::collections::BTreeMap::new())
            .expect("no app database is a valid set"),
        FaultSeam::Production,
        GiveUpAfter::from_micros(0),
    );
    let config = WebHandlerConfig {
        hosts: ServedHosts::only(&["localhost"]).expect("a host name"),
        ..config(Actions::Enabled)
    };
    WebHandler::new(Arc::new(client), config)
}

/// A read, the metrics and a command: a foreign host gets none of them.
#[tokio::test]
async fn a_request_with_a_foreign_host_or_with_none_is_421_on_every_route() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_of_localhost();
    let (command, _body) = ACTION_ROUTES[0];

    for host in [Some("rebind.attacker.example:8000"), None] {
        for (request, grant) in [
            (get_request("/api/nothing"), PUBLIC),
            (get_request("/api/tasks"), ALLOWED),
            (get_request("/metrics"), ALLOWED),
            (post_request(command, true, "{}"), BOTH),
        ] {
            let path = request.path.clone();
            let request = RequestParts {
                host: host.map(str::to_owned),
                ..request
            };
            let (status, body) = answer(&handler, request, grant).await;

            assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{path} {host:?}");
            assert_eq!(body["code"], "HOST_NOT_SERVED", "{path} {host:?}");
        }
    }
}

/// The page itself: a person reads why, and the answer repeats nothing of the request.
#[tokio::test]
async fn the_page_under_a_foreign_host_is_a_421_that_a_person_can_read() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_of_localhost();
    for path in ["/", "/tasks", "/assets/index.js"] {
        let request = RequestParts {
            host: Some("rebind.attacker.example:8000".to_owned()),
            ..get_request(path)
        };
        let parts = handler.handle(request, PUBLIC).await;

        assert_eq!(parts.status, StatusCode::MISDIRECTED_REQUEST, "{path}");
        assert_eq!(
            header_texts(&parts, &http::header::CONTENT_TYPE),
            ["text/html; charset=utf-8"]
        );
        let page = std::str::from_utf8(&parts.body).expect("text");
        for word in [
            "HOST_NOT_SERVED",
            "open_to_every_caller",
            "openToEveryCaller",
        ] {
            assert!(page.contains(word), "{word}");
        }
        assert!(!page.contains("attacker") && !page.contains("localhost"));
        let policy = header_texts(&parts, &http::header::CONTENT_SECURITY_POLICY);
        assert_eq!(policy.len(), 1, "{policy:?}");
    }
}

#[tokio::test]
async fn a_request_with_a_served_host_reaches_its_route() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_of_localhost();
    let request = RequestParts {
        host: Some("localhost:8000".to_owned()),
        ..get_request("/api/nothing")
    };

    let (status, body) = answer(&handler, request, PUBLIC).await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["code"], "ROUTE_NOT_FOUND");
}

// ---- the headers of every answer ----

fn header_texts<'parts>(
    parts: &'parts super::ResponseParts,
    name: &http::HeaderName,
) -> Vec<&'parts str> {
    let found = parts.headers.iter().filter(|(known, _value)| known == name);
    found
        .map(|(_name, value)| value.to_str().expect("text"))
        .collect()
}

/// The page, a file of the page, a missing file, a refusal and a foreign host.
#[tokio::test]
async fn every_answer_has_the_headers_and_a_cache_keeps_the_built_files_only() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let every_host = handler_with_assets(UNREACHABLE_URL, MemoryAssets::standard());
    let localhost = handler_of_localhost();
    let refused = AccessGrant {
        view: Verdict::Refused,
        act: Verdict::NotAsked,
    };
    const KEPT: &str = "private, max-age=31536000, immutable";
    for (handler, path, grant, status, cache) in [
        (&every_host, "/", PUBLIC, 200, "no-store"),
        (&every_host, "/assets/app.js", PUBLIC, 200, KEPT),
        (&every_host, "/assets/missing.js", PUBLIC, 200, "no-store"),
        (&every_host, "/index%2ehtml", PUBLIC, 200, "no-store"),
        (&every_host, "/api/tasks", refused, 403, "no-store"),
        (&every_host, "/api/nothing", PUBLIC, 404, "no-store"),
        (&localhost, "/", PUBLIC, 421, "no-store"),
    ] {
        let parts = handler.handle(get_request(path), grant).await;

        assert_eq!(parts.status.as_u16(), status, "{path}");
        assert_eq!(
            header_texts(&parts, &http::header::CACHE_CONTROL),
            [cache],
            "{path}"
        );
        assert_eq!(
            header_texts(&parts, &http::header::X_CONTENT_TYPE_OPTIONS),
            ["nosniff"]
        );
        assert_eq!(
            header_texts(&parts, &http::header::X_FRAME_OPTIONS),
            ["SAMEORIGIN"]
        );
        assert_eq!(
            header_texts(&parts, &http::header::REFERRER_POLICY),
            ["same-origin"]
        );
        let policy = header_texts(&parts, &http::header::CONTENT_SECURITY_POLICY);
        let [policy] = policy.as_slice() else {
            panic!("{path} has the policies {policy:?}");
        };
        assert!(policy.contains("script-src 'self';"), "{policy}");
        assert!(policy.ends_with("frame-ancestors 'self'"), "{policy}");
    }
}

/// The content policy refuses a script in the page text, so the page has none.
#[tokio::test]
async fn the_page_names_its_scripts_and_holds_none() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);

    let parts = handler.handle(get_request("/"), PUBLIC).await;

    let page = String::from_utf8(parts.body.to_vec()).expect("text");
    let scripts: Vec<&str> = page.split("<script").skip(1).collect();
    assert!(!scripts.is_empty(), "{page}");
    for script in scripts {
        let (tag, after) = script.split_once('>').expect("a whole tag");
        assert!(tag.contains(" src=\"./assets/"), "{tag}");
        assert!(after.starts_with("</script>"), "{after}");
    }
    for inline in ["<style", " style=", "javascript:"] {
        assert!(!page.contains(inline), "{inline} in {page}");
    }
    let policy = header_texts(&parts, &http::header::CONTENT_SECURITY_POLICY)[0];
    let (_before, nonce) = policy.split_once("'nonce-").expect("a nonce");
    let (nonce, _after) = nonce.split_once('\'').expect("the end of the nonce");
    let config = format!("&quot;styleNonce&quot;: &quot;{nonce}&quot;");
    assert!(page.contains(&config), "{page}");
}

/// The access rule of the app could not decide: the log has the cause once, and the answer has
/// the headers of every answer and not the cause.
#[tokio::test]
async fn a_failed_rule_is_logged_once_and_its_cause_is_not_in_the_answer() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    const CAUSE: &str = "the session store is down";
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let capture = perennial_core_store::test_support::LogCapture::new();
    let parts = {
        let _capturing = capture.set_default();
        handler.answer_to_a_failed_rule(CAUSE.to_owned()).await
    };

    assert_eq!(parts.status, StatusCode::SERVICE_UNAVAILABLE);
    let body: serde_json::Value = serde_json::from_slice(&parts.body).expect("JSON");
    assert_eq!(body["code"], "ACCESS_RULE_FAILED");
    assert!(!body.to_string().contains(CAUSE), "{body}");
    let no_store = header_texts(&parts, &http::header::CACHE_CONTROL);
    assert_eq!(no_store, ["no-store"]);
    let events = capture.events();
    let causes = events.iter().filter_map(|event| event.field("cause"));
    let logged = causes.filter(|cause| cause.contains(CAUSE)).count();
    assert_eq!(logged, 1);
}
