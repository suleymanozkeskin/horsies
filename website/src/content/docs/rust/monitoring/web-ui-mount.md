---
title: Web UI Mount
summary: Serve the read-only web UI from a Rust process - get a WebUi with ops().web_ui(false), answer a method and a path with ui.handle, and put the routing, the content types and the authentication in your own HTTP server.
related: [health-reads, monitoring-queries, ../configuration/app-config, ../../monitoring/web-ui-overview]
tags: [rust, monitoring, web ui, WebUi, allow_commands, axum]
---

# Web UI Mount

`app.ops().web_ui(allow_commands)` gives a `WebUi` of the client. `ui.handle(method, path).await` takes a method and
a path with its query, and answers `(status, body)` as `(u16, String)`. The Rust client has no router of its own: call
`handle` from a route of your HTTP server, and put authentication in front of that route.

## Read the Meta Endpoint

```rust
use horsies::Client;

pub async fn read_web_meta(app: &Client) -> (u16, String) {
    let ui = app.ops().web_ui(false);
    ui.handle("GET", "/api/meta").await
}
```

- Reads are under `/api` (`/api/meta`, `/api/tasks`, `/api/workflows`, `/api/queues`, `/api/schedules`, `/api/quarantines`, ...). Pages and lists take `size=` and `after=`.
- Call `web_ui(false)`. `handle` takes no request header and no request body, so it serves no command route: with `web_ui(true)` a command route answers 403 `INTENT_HEADER_MISSING`, and the page shows buttons that do not work.
- For an action, write a route of your server that calls the matching client command, such as `app.cancel`, `app.pause`, `app.resume` or `app.unblock`, after your own authorization.
- `handle` gives no response header. Name the content type in your route, as the example below does.
- `handle` takes no mount path. The page calls its API at `/api`, so serve the handler at the root of a host or a port.
- Put authentication in front of your route: the handler has none.
- `handle` only reads and renders; it runs no schema step. A process that only monitors builds a normal `Client`; it installs nothing and reads a schema that a worker installed. On a database with no schema its reads give `DeployError` `DATABASE_SCHEMA_OBJECT_MISSING`. See [App Config](/horsies/rust/configuration/app-config/#install-at-startup).

## Mount in an HTTP Server

```rust
use std::sync::Arc;

use axum::{
    extract::State,
    http::{header, HeaderName, StatusCode, Uri},
    routing::get,
    Router,
};
use horsies::Client;

fn content_type_of(path: &str) -> &'static str {
    match path {
        "/api/events" => "text/event-stream; charset=utf-8",
        "/metrics" => "text/plain; charset=utf-8",
        path if path.starts_with("/api/") => "application/json",
        path if path.ends_with(".js") => "text/javascript",
        path if path.ends_with(".css") => "text/css",
        path if path.ends_with(".svg") => "image/svg+xml",
        _ => "text/html; charset=utf-8",
    }
}

pub async fn read_web(
    State(app): State<Arc<Client>>,
    uri: Uri,
) -> (StatusCode, [(HeaderName, &'static str); 1], String) {
    let ui = app.ops().web_ui(false);
    let path = uri.path_and_query().map_or("/", |text| text.as_str());
    let (status, body) = ui.handle("GET", path).await;
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        [(header::CONTENT_TYPE, content_type_of(uri.path()))],
        body,
    )
}

/// The routes of a host or a port that serves only the web UI.
pub fn router(app: Arc<Client>) -> Router {
    Router::new()
        .route("/", get(read_web))
        .route("/{*rest}", get(read_web))
        .with_state(app)
}
```

The shared [Web UI Overview](/horsies/monitoring/web-ui-overview/) describes the pages. The commands of the client and
the states that allow them are on [Monitoring and Operations](/horsies/rust/monitoring/monitoring-queries/).
