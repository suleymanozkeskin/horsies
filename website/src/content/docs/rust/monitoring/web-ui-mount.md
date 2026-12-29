---
title: Web UI Mount
summary: Serve the monitoring web UI from a Rust process - make one WebUi with ops().web_ui, give each HTTP request to handle as a WebUiRequest, send its WebUiResponse, and put the authentication in your own server.
related: [health-reads, monitoring-queries, ../configuration/app-config, ../../monitoring/web-ui-overview]
tags: [rust, monitoring, web ui, WebUi, WebUiRequest, allow_commands, base_path, trace_link, axum]
---

# Web UI Mount

`app.ops().web_ui(allow_commands)` gives a `WebUi` of the client. It is not a server: `web.handle(request).await` takes one HTTP request as a `WebUiRequest` and gives one `WebUiResponse`. Call it from a route of your HTTP server, and put authentication in front of that route.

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
- With `web_ui(false)` a command route answers 403 `NOT_AUTHORIZED`. With `web_ui(true)` it runs for every request that has the header `X-Perennial-Intent: action`: give the headers and the body of the request to `handle`.
- The handler has no authentication. Every request that reaches it may read.
- One request of the page waits up to 20 s for events. Set the idle limit of your server and your proxy above that.
- `handle` runs no schema step. A process that only monitors builds a normal `Client`; it installs nothing and reads a schema that a worker installed. On a database with no schema its reads give `DeployError` `DATABASE_SCHEMA_OBJECT_MISSING`. See [App Config](/perennial/rust/configuration/app-config/#install-at-startup).

## Mount in an HTTP Server

This router serves the web UI under `/ops`. The page and its API calls use the path of `base_path`.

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
use perennial::{Client, WebUi, WebUiRequest};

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

/// The web UI of `app` under `/ops`, read only.
pub fn router(app: &Client) -> Router {
    Router::new()
        .route(MOUNT, any(serve_web))
        .route("/ops/{*rest}", any(serve_web))
        .with_state(Arc::new(app.ops().web_ui(false)))
}
```

`path` may have the mount path or not. A server that removes it before your route gives the path below it, and `base_path` stays `/ops`.

## Options of the Page

```rust
use perennial::{Client, InvalidCall, TraceLink, WebUi, sets::ParseInvalid};

pub fn branded_web_ui(app: &Client, template: &str) -> Result<WebUi, InvalidCall<ParseInvalid>> {
    let link: TraceLink = template.parse()?;
    Ok(app.ops().web_ui(false).trace_link(&link).style_sheet_url("/brand.css"))
}
```

- `trace_link` links the trace id in a task detail. The template is an `http` or `https` URL with one `{trace_id}`, such as `https://traces.example.com/trace/{trace_id}`. Another text refuses `InvalidCall` with the code `TextFormMalformed` and the rule that does not hold. With no link the page shows the trace id as text.
- `style_sheet_url` adds a style sheet to the page, after its own.

The shared [Web UI Overview](/perennial/monitoring/web-ui-overview/) describes the pages. The commands of the client and
the states that allow them are on [Monitoring and Operations](/perennial/rust/monitoring/monitoring-queries/).
