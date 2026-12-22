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
use horsies::{Client, KeyedSendOutcome, Once, Reason};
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
        KeyedSendOutcome::Sent(sent) => {
            if sent.already_sent {
                (StatusCode::OK, sent.run.id().to_string())
            } else {
                (StatusCode::ACCEPTED, sent.run.id().to_string())
            }
        }
        KeyedSendOutcome::KeyConflict(conflict) => (
            StatusCode::CONFLICT,
            format!("another request holds the key: {}", conflict.run.id()),
        ),
        KeyedSendOutcome::NotSent(reason) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not sent: {} (retry: {})", reason.code(), reason.retry()),
        ),
        KeyedSendOutcome::MaybeSent(maybe) => (
            StatusCode::ACCEPTED,
            format!("call send_keyed again with the same call: {}", maybe.reason),
        ),
    }
}

pub fn router(app: Arc<Client>) -> Router {
    Router::new().route("/orders", post(send_receipt)).with_state(app)
}
```

- `KeyedSendOutcome::Sent(sent)` holds the typed run in `sent.run` and `sent.already_sent`: `false` for the first
  commit of the call, `true` when the same request found the existing run.
- `KeyedSendOutcome::KeyConflict(conflict)` is another request with the same key. Nothing was written. The route
  answers 409 and names the run that holds the key.
- `KeyedSendOutcome::NotSent(reason)` wrote nothing. `reason.retry()` says what must change before a second call can
  work; `RetryCondition::AfterCallChange` is a client mistake, `AfterTargetStateChange` means the state of the target refuses the call now, and `Later` is transient.
- `KeyedSendOutcome::MaybeSent(maybe)` means the reply was lost. Call the same `send_keyed` again with the same call
  and key: a keyed send is repaired by the same call, never with `app.repeat`.
- A request with no key uses `app.send(call)` and gives `SendOutcome`; a lost reply there is repaired with
  `app.repeat(maybe)`. See [Sending Tasks](/horsies/rust/tasks/sending-tasks/).

The route holds the async `Client` in its state. Do not call the blocking client on the runtime thread of the service.
The client settings and the database pool are on [App Config](/horsies/rust/configuration/app-config/); the first graph
of an axum service is on [Async Frameworks](/horsies/rust/guides/async-frameworks/). The meaning of each refusal code
is on [Errors Reference](/horsies/tasks/errors/).
