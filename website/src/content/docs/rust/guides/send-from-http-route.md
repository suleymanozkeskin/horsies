---
title: Send from an HTTP Route
summary: Send a task once per request key from an axum route, match KeyedSendOutcome, and return the right HTTP status for a conflict, a refusal and a lost reply.
related: [async-frameworks, ../tasks/sending-tasks, ../configuration/app-config, ../tasks/retrieving-results]
tags: [rust, guide, axum, send_keyed, Once, KeyedSendOutcome, KeyConflict, idempotency]
---

# Send from an HTTP Route

A route handler sends a task with `Client::send_keyed(call, Once::keep(key, keep))`. The key makes a repeated
request safe: while the run is open, and for `keep` after it ends, the same request gives the existing run and
`KeyConflict` names another request that holds the key and nothing was written.

<!-- rust-check: skip partial -- SendReceipt is defined in the sending tasks page -->
```rust
use std::sync::Arc;
use std::time::Duration;

use axum::{extract::State, http::StatusCode, routing::post, Json, Router};
use perennial::{Client, KeyedSendOutcome, Once, Reason};
use serde::Deserialize;

#[derive(Deserialize)]
pub struct ReceiptBody {
    pub order_id: String,
}

pub async fn send_receipt(
    State(app): State<Arc<Client>>,
    Json(body): Json<ReceiptBody>,
) -> (StatusCode, String) {
    let key = Once::keep(format!("receipt-{}", body.order_id), Duration::from_secs(24 * 3_600));
    let call = SendReceipt::call(body.order_id);
    match app.send_keyed(call, key).await {
        KeyedSendOutcome::Sent(sent) => (StatusCode::ACCEPTED, sent.run.id().to_string()),
        KeyedSendOutcome::AlreadySent(already) => (StatusCode::OK, already.run.id().to_string()),
        KeyedSendOutcome::KeyConflict(conflict) => (
            StatusCode::CONFLICT,
            format!("another request holds the key: {}", conflict.run.id()),
        ),
        KeyedSendOutcome::NotSent(reason) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not sent: {} (retry: {})", reason.code(), reason.retry()),
        ),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => (
            StatusCode::ACCEPTED,
            format!("call send_keyed again with the same call: {}", maybe.reason),
        ),
    }
}

pub fn router(app: Arc<Client>) -> Router {
    Router::new().route("/orders", post(send_receipt)).with_state(app)
}
```

- `KeyedSendOutcome::Sent(sent)` holds the typed run that this call made, in `sent.run`.
- `KeyedSendOutcome::AlreadySent(already)` holds the run that an earlier, equal send made. This call wrote nothing.
- `KeyedSendOutcome::KeyConflict(conflict)` is another request with the same key. Nothing was written. The route
  answers 409 and names the run that holds the key.
- `KeyedSendOutcome::NotSent(reason)` wrote nothing. `reason.retry()` says what must change before a second call can
  work; `RetryCondition::AfterCallChange` is a client mistake, `AfterTargetStateChange` means the state of the target refuses the call now, and `Later` is transient.
- `KeyedSendOutcome::MaybeKeyedSent(maybe)` means the reply was lost. Call the same `send_keyed` again with the same call
  and key, or call `app.repeat(maybe)`: both are safe for a send with a key.
- A request with no key uses `app.send(call)` and gives `SendOutcome`; a lost reply there is repaired with
  `app.repeat(maybe)`. See [Sending Tasks](/perennial/rust/tasks/sending-tasks/).

The route holds the async `Client` in its state. Do not call the blocking client on the runtime thread of the service.
The client settings and the database pool are on [App Config](/perennial/rust/configuration/app-config/); the first graph
of an axum service is on [Async Frameworks](/perennial/rust/guides/async-frameworks/). The meaning of each refusal code
is on [Errors Reference](/perennial/tasks/errors/).
