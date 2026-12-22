---
title: Web UI Mount
summary: Call ops().web_ui(allow_commands) to get a WebUi, handle a method and path with ui.handle, and put authentication and routing in your own HTTP server.
related: [health-reads, monitoring-queries, ../configuration/app-config, ../../monitoring/web-ui-overview]
tags: [rust, monitoring, web ui, WebUi, allow_commands, axum]
---

# Web UI Mount

`app.ops().web_ui(allow_commands)` gives a `WebUi` of the client. `ui.handle(method, path).await` takes a method and
a path only and answers `(status, body)` as `(u16, String)`. The Rust client has no router of its own: call `handle`
from a route of your HTTP server, and put authentication in front of that route.

## Read the Meta Endpoint

```rust
use horsies::Client;

pub async fn read_web_meta(app: &Client) -> (u16, String) {
    let ui = app.ops().web_ui(false);
    ui.handle("GET", "/api/meta").await
}
```

- Reads are under `/api` (`/api/meta`, `/api/tasks`, `/api/workflows`, `/api/queues`, `/api/schedules`, `/api/quarantines`, ...). Pages and lists take `size=` and `after=`.
- `allow_commands: false` is read only: an action route answers 403.
- The handler takes no request body and no `x-horsies-intent` header. An action from your UI is a route of your server that calls the matching client command, such as `app.cancel`, `app.pause`, `app.resume` or `app.unblock`, after your own authorization.
- Put authentication and authorization in front of your route: the handler has none. A route that serves commands with `allow_commands: true` must check the permission of the caller itself.
- `handle` only reads and renders; it runs no schema step. A process that only monitors builds a normal `Client`; it installs nothing and reads a schema that a worker installed. On a database with no schema its reads give `DeployError` `DATABASE_SCHEMA_OBJECT_MISSING`. See [App Config](/horsies/rust/configuration/app-config/#install-at-startup).

## Mount in an HTTP Server

```rust
use std::sync::Arc;

use axum::{extract::{Path, State}, http::StatusCode, routing::get, Router};
use horsies::Client;

pub async fn web_path(
    State(app): State<Arc<Client>>,
    Path(rest): Path<String>,
    method: axum::http::Method,
) -> (StatusCode, String) {
    let ui = app.ops().web_ui(false);
    let path = format!("/{rest}");
    let (status, body) = ui.handle(method.as_str(), path.as_str()).await;
    (StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR), body)
}

pub fn router(app: Arc<Client>) -> Router {
    Router::new().route("/ui/{*rest}", get(web_path)).with_state(app)
}
```

The shared [Web UI Overview](/horsies/monitoring/web-ui-overview/) describes the pages and the actions. The command
semantics and allowed states are on [Action Semantics](/horsies/monitoring/action-semantics/) and
[Monitoring and Operations](/horsies/rust/monitoring/monitoring-queries/).
