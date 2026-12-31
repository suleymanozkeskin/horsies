---
title: Web UI Mount
summary: Serve the monitoring web UI from a Rust process - make one WebUi with ops().web_ui, give each HTTP request to handle as a WebUiRequest, send its WebUiResponse, and name who reaches it.
related: [health-reads, monitoring-queries, ../configuration/app-config, ../../monitoring/web-ui-overview]
tags: [rust, monitoring, web ui, WebUi, WebUiRequest, allow_commands, base_path, trace_link, axum]
---

# Web UI Mount

`app.ops().web_ui(access, allow_commands)` gives a `WebUi` of the client. It is not a server: `web.handle(request).await` takes one HTTP request as a `WebUiRequest` and gives one `WebUiResponse`. Call it from a route of your HTTP server.

## Who Reaches the Web UI

The mount needs `access`. It has two forms:

| `access` | Who gets in |
|----------|-------------|
| `WebAccess::checked_by(rule)` | Your async rule answers for each read and each command with `Ok(level)`: `WebAccessLevel::NoAccess` (the answer is 403), `View`, or `ViewAndCommand`. It gets the method, the path below the mount, and the headers with lower-case names. When the rule cannot decide, for example because a session store is down, it gives `Err(AccessRuleFailed { cause })`: the answer is 503 `ACCESS_RULE_FAILED`, the log gets the cause once, and the caller does not. A panic of the rule is a defect of the rule: the panic goes to your server and the caller gets nothing. |
| `WebAccess::open_to_every_caller(hosts)` | Each caller that reaches the server. Use it for a server that checks its callers before the mount, or that only trusted callers reach. |

- **`hosts` is the list of names under which the page is served**, such as `["ops.example.com"]` or `["localhost"]`, with no port. A request with another `Host`, or with none, gets 421 `HOST_NOT_SERVED`. A browser that opens the page gets a short page with the cause. Without this check, a page of another site in the browser of a person near the server can point its own name at the address of the server and read the web UI (DNS rebinding). A server that listens on `localhost` only needs the check too. Behind a proxy, list the name that the proxy puts in `Host`. `X-Forwarded-Host` is not read.
- **A rule that gives `View` without a credential is an open door.** A credential is something that another site cannot send: a session cookie, a token. A rule that reads none, for example one that gives every caller `View`, must check the host itself: `request.headers.get("host").is_some_and(|host| host == "ops.example.com")`. That example compares the whole text, so it also refuses the name with a port. The second form ignores a port, upper case and a final dot.
- **A rule has no time limit of its own.** A rule that never answers keeps its request open. Set a request timeout in your server, because many servers have none by default, or a timeout on the call that the rule makes.
- The page and its files hold no fact of a run, so the rule is not asked for them. A browser sends the cookies of the site with each call of the page, so a rule for people reads the session cookie of your site.
- With `allow_commands` false no caller gives a command, whatever `access` grants.

## Read the Meta Endpoint

```rust
use perennial::{WebUi, WebUiRequest, WebUiResponse};

pub async fn read_web_meta(web: &WebUi) -> WebUiResponse {
    web.handle(WebUiRequest::get("/api/meta")).await
}
```

- Make one `WebUi` at the start of the process and keep it. It keeps its last readings of the cluster and the counts of the Workers page: a new `WebUi` for each request starts with none.
- `WebUiRequest` has the public fields `method`, `path` (with its query), `headers`, `body` and `base_path`. `WebUiRequest::get(path)` fills them for a `GET` at the root.
- `WebUiResponse` has `status`, `headers` and `body`. The body is bytes: send it as it is.
- Reads are under `/api` (`/api/meta`, `/api/tasks`, `/api/workflows`, `/api/queues`, `/api/schedules`, `/api/quarantines`, ...). Pages and lists take `size=` and `after=`. A query value outside its closed set, such as `owner=LOST`, is refused with status 400 and the code `QUERY_VALUE_NOT_ACCEPTED`; the body has the fields `parameter`, `value` and `accepted` beside `code` and `detail`.
- With `allow_commands` false a command route answers 403 `NOT_AUTHORIZED`. With true it runs for a caller of the level `ViewAndCommand` when the request has the header `X-Perennial-Intent: action`: give the headers and the body of the request to `handle`.
- Give the headers of the request to `handle`: the rule reads its credential there, and an open mount reads the `host`. `WebUiRequest::get(path)` has no header, so an open mount answers it with 421.
- One request of the page waits up to 20 s for events. Set the idle limit of your server and your proxy above that.
- `handle` runs no schema step. A process that only monitors builds a normal `Client`; it installs nothing and reads a schema that a worker installed. On a database with no schema its reads give `DeployError` `DATABASE_SCHEMA_OBJECT_MISSING`. A data route of the web UI answers 409 with that code, and `/api/meta` answers 200 with the schema state `ABSENT`. See [App Config](/perennial/rust/configuration/app-config/#install-at-startup).

## A First Look on Your Machine

This program serves the web UI of the app of [Getting Started](/perennial/rust/quick-start/getting-started/) under `/ops`, open to each caller on your machine and with no command. Add axum 0.8 and the `net` feature of tokio:

```bash
cargo add axum@0.8
cargo add tokio --features rt-multi-thread,macros,net
```

```rust
use std::sync::Arc;

use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use perennial::{Client, WebAccess, WebUi, WebUiRequest};

const MOUNT: &str = "/ops";

pub async fn serve_web(
    State(web): State<Arc<WebUi>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let text_header = |(name, value): (&axum::http::HeaderName, &axum::http::HeaderValue)| {
        Some((name.to_string(), value.to_str().ok()?.to_owned()))
    };
    let answer = web
        .handle(WebUiRequest {
            method: method.to_string(),
            path: uri.path_and_query().map_or("/", |text| text.as_str()).to_owned(),
            headers: headers.iter().filter_map(text_header).collect(),
            body: body.to_vec(),
            base_path: MOUNT.to_owned(),
        })
        .await;
    let mut response = Response::builder().status(answer.status);
    for (name, value) in answer.headers {
        response = response.header(name, value);
    }
    response
        .body(Body::from(answer.body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// The web UI of `app` under `/ops`, open to each caller of this machine, read only.
pub fn local_router(app: &Client) -> Router {
    let access = WebAccess::open_to_every_caller(["localhost", "127.0.0.1"]);
    Router::new()
        .route(MOUNT, any(serve_web))
        .route("/ops/{*rest}", any(serve_web))
        .with_state(Arc::new(app.ops().web_ui(access, false)))
}

/// Serves the web UI of `app` on 127.0.0.1:8000 until the process ends.
pub async fn serve_local_web_ui(app: &Client) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    println!("web UI on http://localhost:8000/ops/");
    axum::serve(listener, local_router(app)).await
}
```

Serve it in its own process, never in the process of a worker: each child process of a worker runs `main` again. In the `main` of Getting Started, call it for the argument `web`, as for `send`:

<!-- rust-check: skip partial -- lines of the main of Getting Started -->
```rust
    if std::env::args().nth(1).as_deref() == Some("web") {
        let served = serve_local_web_ui(&app).await;
        app.close().await;
        return match served {
            Ok(()) => ExitCode::SUCCESS,
            Err(cause) => {
                eprintln!("web UI: {cause}");
                ExitCode::FAILURE
            }
        };
    }
```

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
cargo run -- web
```

Open `http://localhost:8000/ops/`. With the worker of Getting Started running, send the task again, and the page shows the run.

- The listener binds `127.0.0.1`, so no other machine reaches it.
- `hosts` lists the names under which the browser opens the page. The check ignores the port. Another name gets 421 `HOST_NOT_SERVED`.
- `open_to_every_caller` gives each caller the level `ViewAndCommand`. With `allow_commands` false no caller gives a command.
- Do not use this form on a server that other people reach. For that, use a rule: see the next section.

## Mount in an HTTP Server for Scripts

This router serves the web UI under `/ops` to the callers with a token. A browser sends no `Authorization` header, so this rule serves scripts. A rule for people reads the session cookie of your site. It uses `serve_web` and `MOUNT` of the block above. The page and its API calls use the path of `base_path`.

```rust
use std::sync::Arc;

use axum::{routing::any, Router};
use perennial::{Client, WebAccess, WebAccessLevel};

/// Whether `given` is `expected`. The time does not tell where they differ.
fn is_same_secret(given: &str, expected: &str) -> bool {
    let differing = given.bytes().zip(expected.bytes()).fold(0, |bits, (a, b)| bits | (a ^ b));
    given.len() == expected.len() && differing == 0
}

/// A caller with the bearer token `token` reads. Another caller gets nothing.
fn readers_with(token: &str) -> WebAccess {
    let expected = format!("Bearer {token}");
    WebAccess::checked_by(move |request| {
        let given = request.headers.get("authorization");
        let level = match given.is_some_and(|given| is_same_secret(given, &expected)) {
            true => WebAccessLevel::View,
            false => WebAccessLevel::NoAccess,
        };
        async move { Ok(level) }
    })
}

/// The web UI of `app` under `/ops`, read only, for the callers with `token`, which is not empty.
pub fn router(app: &Client, token: &str) -> Router {
    Router::new()
        .route(MOUNT, any(serve_web))
        .route("/ops/{*rest}", any(serve_web))
        .with_state(Arc::new(app.ops().web_ui(readers_with(token), false)))
}
```

`path` may have the mount path or not. A server that removes it before your route gives the path below it, and `base_path` stays `/ops`.

## Options of the Page

```rust
use perennial::{Client, InvalidCall, TraceLink, WebAccess, WebUi, sets::ParseInvalid};

pub fn branded_web_ui(
    app: &Client,
    access: WebAccess,
    template: &str,
) -> Result<WebUi, InvalidCall<ParseInvalid>> {
    let link: TraceLink = template.parse()?;
    Ok(app.ops().web_ui(access, false).trace_link(&link).style_sheet_url("/brand.css"))
}
```

- `trace_link` links the trace id in a task detail. The template is an `http` or `https` URL with one `{trace_id}`, such as `https://traces.example.com/trace/{trace_id}`. Another text refuses `InvalidCall` with the code `TextFormMalformed` and the rule that does not hold. With no link the page shows the trace id as text.
- `style_sheet_url` adds a style sheet to the page, after its own. The URL is a path of your site, or an `http` or `https` URL whose host has only letters, digits, `.` and `-` (a name or an IPv4 address), with a port or none and no user name. A text that is empty, has a space at its start or end, a control character or a `\`, and every other URL, is a `PerennialDefect` (a panic) where the mount is made, because the browser would block it.

The shared [Web UI Overview](/perennial/monitoring/web-ui-overview/) describes the pages. The commands of the client and
the states that allow them are on [Monitoring and Operations](/perennial/rust/monitoring/monitoring-queries/).

## Next Steps

- [Web UI Deployment](/perennial/monitoring/web-ui-deployment/): what the UI exposes, its headers and limits.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
