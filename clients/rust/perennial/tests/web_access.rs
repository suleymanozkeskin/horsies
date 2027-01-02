//! Who reaches the web UI: each `WebAccess`, each level of a rule, and each refused mount. No database: the page needs
//! none, and a command that may run answers `INTENT_HEADER_MISSING` before it connects.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use perennial::{
    AccessRuleFailed, Client, Config, Database, Definitions, PerennialDefect, WebAccess,
    WebAccessLevel, WebAccessRequest, WebUi, WebUiRequest,
};

const COMMAND: &str = "/api/queues/reports/pause";
const LOCALHOST: (&str, &str) = ("Host", "localhost:8000");

fn mount(access: WebAccess, allow_commands: bool) -> WebUi {
    let database = Database::new("postgresql://u@127.0.0.1:1/never_reached");
    let app = Client::create(Definitions::new(), Config::new(database)).expect("a client");
    app.ops().web_ui(access, allow_commands)
}

/// The text of an answer that a person reads, in the place of a code.
const PAGE: &str = "a page";

/// The status and the code of the answer: no text for a 200, and [`PAGE`] for a refusal that is no JSON.
async fn call(web: &WebUi, method: &str, path: &str, headers: &[(&str, &str)]) -> (u16, String) {
    let pair = |(name, value): &(&str, &str)| ((*name).to_owned(), (*value).to_owned());
    let request = WebUiRequest {
        method: method.to_owned(),
        headers: headers.iter().map(pair).collect(),
        ..WebUiRequest::get(path)
    };
    let answer = web.handle(request).await;
    let code = match answer.status {
        200 => String::new(),
        _ => match serde_json::from_slice::<serde_json::Value>(&answer.body) {
            Ok(body) => body["code"].as_str().expect("a code").to_owned(),
            Err(_no_json) => PAGE.to_owned(),
        },
    };
    (answer.status, code)
}

fn refused(status: u16, code: &str) -> (u16, String) {
    (status, code.to_owned())
}

#[tokio::test]
async fn an_open_mount_serves_its_hosts_and_refuses_another_host_and_none() {
    let web = mount(WebAccess::open_to_every_caller(["localhost"]), true);
    assert_eq!(call(&web, "GET", "/", &[LOCALHOST]).await.0, 200);
    assert_eq!(
        call(&web, "GET", "/", &[(":authority", "localhost")])
            .await
            .0,
        200
    );
    let command = call(&web, "POST", COMMAND, &[LOCALHOST]).await;
    assert_eq!(command, refused(403, "INTENT_HEADER_MISSING"));

    let rebound = ("host", "rebind.attacker.example:8000");
    let foreign: [&[(&str, &str)]; 3] = [&[rebound], &[LOCALHOST, rebound], &[]];
    for headers in foreign {
        for (method, path, code) in [
            ("GET", "/", PAGE),
            ("GET", "/api/tasks", "HOST_NOT_SERVED"),
            ("POST", COMMAND, "HOST_NOT_SERVED"),
        ] {
            let answer = call(&web, method, path, headers).await;
            assert_eq!(answer, refused(421, code), "{path} {headers:?}");
        }
    }
}

#[tokio::test]
async fn a_command_runs_only_with_its_level_and_with_the_commands_on() {
    for (level, allow_commands, code) in [
        (WebAccessLevel::NoAccess, true, "NOT_AUTHORIZED"),
        (WebAccessLevel::View, true, "NOT_AUTHORIZED"),
        (WebAccessLevel::ViewAndCommand, false, "NOT_AUTHORIZED"),
        (
            WebAccessLevel::ViewAndCommand,
            true,
            "INTENT_HEADER_MISSING",
        ),
    ] {
        let web = mount(
            WebAccess::checked_by(move |_| async move { Ok(level) }),
            allow_commands,
        );
        let answer = call(&web, "POST", COMMAND, &[]).await;
        assert_eq!(answer, refused(403, code), "{level:?} {allow_commands}");
    }
}

#[tokio::test]
async fn a_rule_sees_each_read_and_command_and_not_the_page() {
    let asked: Arc<Mutex<Vec<WebAccessRequest>>> = Arc::default();
    let seen = Arc::clone(&asked);
    let access = WebAccess::checked_by(move |request| {
        seen.lock().expect("no panic").push(request);
        async { Ok(WebAccessLevel::NoAccess) }
    });
    let web = mount(access, true);

    assert_eq!(call(&web, "GET", "/", &[]).await.0, 200);
    assert!(asked.lock().expect("no panic").is_empty());
    let answer = call(
        &web,
        "GET",
        "/api/tasks?size=1",
        &[("Authorization", "Bearer a")],
    )
    .await;
    assert_eq!(answer, refused(403, "NOT_AUTHORIZED"));
    let expected = WebAccessRequest {
        method: "GET".to_owned(),
        path: "/api/tasks".to_owned(),
        headers: BTreeMap::from([("authorization".to_owned(), "Bearer a".to_owned())]),
    };
    assert_eq!(*asked.lock().expect("no panic"), [expected]);
}

#[tokio::test]
async fn an_open_mount_with_no_host_or_with_a_text_that_is_none_is_a_defect() {
    let none: &[&str] = &[];
    for (hosts, text) in [
        (none, "the list of hosts is empty"),
        (&["localhost:8000"], "is no host name"),
        (&["*"], "is no host name"),
    ] {
        let access = WebAccess::open_to_every_caller(hosts.iter().copied());
        let made = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mount(access, false)));
        let panic = made.expect_err("a defect");
        let defect = panic
            .downcast_ref::<PerennialDefect>()
            .expect("the payload");
        assert!(defect.cause.contains(text), "{hosts:?}: {}", defect.cause);
    }
}

#[tokio::test]
async fn the_answer_to_a_method_that_is_no_token_has_the_headers_of_every_answer() {
    let web = mount(WebAccess::open_to_every_caller(["localhost"]), true);
    let request = WebUiRequest {
        method: "GE T".to_owned(),
        ..WebUiRequest::get("/")
    };
    let answer = web.handle(request).await;
    assert_eq!(answer.status, 400);
    for name in [
        "content-security-policy",
        "x-frame-options",
        "x-content-type-options",
        "referrer-policy",
        "cache-control",
    ] {
        let found = answer
            .headers
            .iter()
            .filter(|(known, _value)| known == name);
        assert_eq!(found.count(), 1, "{name}");
    }
}

#[test]
fn a_style_sheet_that_the_policy_of_the_page_cannot_allow_is_a_defect() {
    for url in [
        "http://[::1]/x.css",
        "http://user@cdn.example/x.css",
        " /x.css",
        "/\\cdn.example",
    ] {
        let web = mount(WebAccess::open_to_every_caller(["localhost"]), false);
        let made =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| web.style_sheet_url(url)));
        let panic = made.expect_err("a defect");
        let defect = panic
            .downcast_ref::<PerennialDefect>()
            .expect("the payload");
        assert!(
            defect.cause.contains("the style sheet URL"),
            "{url}: {}",
            defect.cause
        );
    }
}

/// The rule could not decide: nobody gets in, and the caller does not read the cause.
#[tokio::test]
async fn a_rule_that_fails_answers_503_on_each_guarded_route_and_keeps_its_cause_from_the_caller() {
    let access = WebAccess::checked_by(|_| async {
        let cause = "the session store is down".to_owned();
        Err(AccessRuleFailed { cause })
    });
    let web = mount(access, true);

    assert_eq!(
        call(&web, "GET", "/", &[]).await.0,
        200,
        "the page asks no rule"
    );
    for (method, path) in [
        ("GET", "/api/meta"),
        ("GET", "/api/tasks"),
        ("GET", "/metrics"),
        ("POST", COMMAND),
    ] {
        let answer = call(&web, method, path, &[]).await;
        assert_eq!(answer, refused(503, "ACCESS_RULE_FAILED"), "{path}");
    }
    let answer = web.handle(WebUiRequest::get("/api/tasks")).await;
    let body = String::from_utf8_lossy(&answer.body).into_owned();
    assert!(!body.contains("session store"), "{body}");
}
