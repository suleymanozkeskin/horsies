//! Tests of the web handler: the access guards and the answers that need no
//! database (an unreachable one included), then the routes on a database.

use std::sync::Arc;

use super::{
    refusal_by_policy, route_access, AccessGrant, AccessNeed, Actions, Bytes, Method, RequestParts,
    StatusCode, Verdict, WebHandler, WebHandlerConfig, WebUiConfig,
};
use crate::broker::pools::handle_for_test_url;

/// A URL whose server never answers: nothing listens on port 1.
const UNREACHABLE_URL: &str = "postgresql://horsies@127.0.0.1:1/horsies";

const ALLOWED: AccessGrant = AccessGrant {
    view: Verdict::Allowed,
    act: Verdict::NotAsked,
};

fn config(actions: Actions) -> WebHandlerConfig {
    WebHandlerConfig {
        actions,
        ui: WebUiConfig::default(),
        client_version: "test".to_owned(),
    }
}

fn handler_on(url: &str, actions: Actions) -> WebHandler {
    WebHandler::new(Arc::new(handle_for_test_url(url)), config(actions))
}

fn get_request(path: &str) -> RequestParts {
    RequestParts {
        method: Method::GET,
        path: path.to_owned(),
        raw_query: None,
        intent_header: None,
        content_type: None,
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
    for path in [
        "/api/tasks",
        "/api/tasks/0190a3c0-0000-7000-8000-000000000001",
        "/api/workflows",
        "/api/quarantines",
        "/api/run-limits",
        "/api/schedules",
        "/api/queues",
        "/api/workers",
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
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);

    let (first, first_body) = answer(&handler, get_request("/api/tasks"), ALLOWED).await;
    let (second, second_body) = answer(&handler, get_request("/api/tasks"), ALLOWED).await;

    assert_eq!(first, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(first_body["code"], "DATABASE_UNAVAILABLE");
    assert_eq!(second, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(second_body["code"], "DATABASE_UNAVAILABLE");
    // The schema gate answers: the probe of the schema could not read. The
    // answer of the pools that cannot open has the same code and another
    // detail text.
    for body in [&first_body, &second_body] {
        let detail = body["detail"].as_str().expect("a detail text");
        assert!(
            detail.contains("did not answer the schema probe"),
            "the answer of the schema gate: {detail}"
        );
    }
}

#[tokio::test]
async fn the_meta_route_reports_an_unknown_schema_and_disabled_actions() {
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
    let grant = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::Allowed,
    };

    let (status, body) = answer(&handler, get_request("/api/meta"), grant).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["actions"], "DISABLED");
    assert_eq!(body["actions_disabled_reason"], "DATABASE_UNKNOWN");
    assert_eq!(body["schema"]["state"], "UNKNOWN");
    assert_eq!(body["can_act"], true);
}

#[tokio::test]
async fn an_unknown_api_path_answers_404_with_its_own_code() {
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

fn post_request(path: &str, intent: bool, body: &str) -> RequestParts {
    RequestParts {
        method: Method::POST,
        path: path.to_owned(),
        raw_query: None,
        intent_header: intent.then(|| super::INTENT_VALUE.to_owned()),
        content_type: Some("application/json".to_owned()),
        body: Bytes::from(body.to_owned()),
        base_path: String::new(),
    }
}

const CANCEL_PATH: &str = "/api/tasks/0190a3c0-0000-7000-8000-000000000001/cancel";
const CANCEL_BODY: &str = r#"{"reason":"stop","scope":"STOP_IF_RUNNING"}"#;

#[tokio::test]
async fn action_guard_order_and_intent_check() {
    let handler = handler_on(UNREACHABLE_URL, Actions::Enabled);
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
