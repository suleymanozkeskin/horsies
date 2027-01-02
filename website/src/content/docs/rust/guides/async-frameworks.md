---
title: Async Frameworks
summary: Use the async Client from an axum or tokio service, share one client across handlers, match SendOutcome, and keep blocking calls off runtime threads.
related: [../tasks/sending-tasks, ../tasks/blocking-api, ../tasks/retrieving-results, ../configuration/app-config]
tags: [rust, guide, async, axum, tokio, Client, SendOutcome]
---

# Async Frameworks

Every call of `perennial::Client` that does I/O is `async`. A service that already runs on tokio, such as an axum router, holds one
`Client` in its shared state and awaits its calls in handlers. `Client::create` does no I/O, so the startup of the
service builds the client without a database connection.

## Share One Client

<!-- rust-check: skip partial -- SendReceipt is defined in the sending tasks page -->
```rust
use std::sync::Arc;
use std::time::Duration;

use axum::{extract::State, routing::post, Json, Router};
use perennial::{Client, Reason, SendOutcome};
use serde::Deserialize;

#[derive(Deserialize)]
struct SendBody {
    order_id: String,
}

async fn send_receipt(
    State(app): State<Arc<Client>>,
    Json(body): Json<SendBody>,
) -> (axum::http::StatusCode, String) {
    let call = SendReceipt::call(body.order_id);
    match app.send(call).await {
        SendOutcome::Sent(sent) => (axum::http::StatusCode::ACCEPTED, sent.run.id().to_string()),
        SendOutcome::NotSent(reason) => {
            (axum::http::StatusCode::SERVICE_UNAVAILABLE, format!("not sent: {}", reason.code()))
        }
        SendOutcome::MaybeSent(maybe) => {
            (axum::http::StatusCode::ACCEPTED, format!("not confirmed: {}", maybe.reason))
        }
    }
}

pub fn router(app: Arc<Client>) -> Router {
    Router::new().route("/orders", post(send_receipt)).with_state(app)
}

pub async fn wait_for_order(app: &Client, run: &perennial::TaskRunRef<String, (), perennial::NoError>) -> String {
    match app.wait(run, Duration::from_secs(30)).await {
        Ok(answer) => format!("{answer:?}"),
        Err(error) => error.to_string(),
    }
}
```

- `SendOutcome` is a flat `#[must_use]` outcome enum: `Sent(sent)`, `NotSent(reason)` or `MaybeSent(maybe)`. Match all three arms. `?` does not compile on it on purpose; a lost reply must not become a retry that writes a second run.
- A keyed send with `app.send_keyed(call, Once::keep(key, keep))` gives `KeyedSendOutcome`: `Sent(sent)`, `AlreadySent(already)`, `KeyConflict(conflict)`, `NotSent(reason)` or `MaybeKeyedSent(maybe)`. A `KeyConflict` is an answer about another request that holds the key, not a failure to retry blindly.
- A `MaybeSent` is repaired with `app.repeat(maybe)`. A `MaybeKeyedSent` is repaired by the same call again, or with `app.repeat(maybe)`. See [Sending Tasks](/perennial/rust/tasks/sending-tasks/).
- `app.start(call)` for a workflow gives `StartOutcome` with the same shape: `Started(started)`, `NotStarted(reason)` or `MaybeStarted(maybe)`. See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/).

## State Over the Service

- Build the client once in `main` with `Client::create(definitions, config)` and share it in the router state as an `Arc<Client>`. Run the worker in a binary of its own, which calls `app.serve().await`. Each child process of a worker runs `main` again, so in one binary with the HTTP service each child also runs the code that starts the service.
- `app.serve().await` requires a config with a `Worker`; a sender-only client has no worker and calls only `send`, `start`, reads and commands.
- Close the client when the service stops: take it out of its `Arc` (`Arc::try_unwrap` after the router has stopped), then call `app.close().await`. `close` takes the client by value. There is no close on drop.
- A handler may wait for a run with `app.wait(&run, max_wait)`; `Duration::ZERO` reads the current answer once. Do not wait for another run inside a task body: `attempt.app()` has no waits; compose tasks with a workflow instead.

## Do Not Use Blocking Calls on a Runtime Thread

The blocking forms of `perennial::blocking` block the calling thread until their answer is ready. On a thread that a
tokio runtime drives (an async task, or code inside `block_on`) the call is a defect: it panics with `PerennialDefect` (subject `blocking <call>`) and runs
nothing, instead of stalling the runtime. A thread of `spawn_blocking` can make the call. Use the async `Client` in a tokio or axum service. See [Blocking API](/perennial/rust/tasks/blocking-api/).

The send outcomes and their reasons are on [Sending Tasks](/perennial/rust/tasks/sending-tasks/) and the shared
[Errors Reference](/perennial/tasks/errors/). The client settings are on [App Config](/perennial/rust/configuration/app-config/).
