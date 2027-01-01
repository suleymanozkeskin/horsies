---
title: Event Handlers
summary: Register local best-effort notice handlers before serve with ops().on_notice, and use the durable event feed for events that must not be missed.
related: [health-reads, monitoring-queries, ../workers/worker-setup, ../../workers/event-handlers]
tags: [rust, monitoring, events, on_notice, FeedEvent, Feed]
---

# Event Handlers

The Rust client delivers the events of a run in two ways. `app.ops().on_notice(handler)` registers a best-effort handler
for the events that this worker writes. `app.feed()` is the sequenced, durable stream: register a reader and
read its unread events with a position.

## Local Notice Handler

```rust
use perennial::{Client, FeedEvent, Telemetry};

pub fn install_notice_handler(app: &Client) {
    app.ops().on_notice(|event: &FeedEvent| {
        println!("{event:?}");
        // This runs in a child process of the worker. Send the result out of the process. Do not block.
    });
}
```

- Register the handler before `app.serve().await`. A call with no worker, after `serve` started, or as the 33rd
  handler is a defect (a panic with `PerennialDefect`).
- The handler runs in a child process of the worker, not in the program that called `serve`: a counter or another variable of that program does not change. Send the result out of the process, for example as a log line or to a metrics service.
- A handler gets the events that its own worker writes. It is best effort:
  an event missed while no handler was registered, or while the process was down, is not replayed. Use the feed for
  durable delivery.
- The handler never blocks the worker: keep it short. For slow work, write the event to your
  own store.
- `FeedEvent` is the same event union that `app.feed().acknowledge_and_read(..)` returns: task run events, workflow run events,
  schedule fire refusals, refused held calls, child process incidents and task placement changes. The signals and the step records of a run
  are workflow run events. The shared
  [Event Handlers](/perennial/workers/event-handlers/) page states the meaning of each event.

## Durable Feed

```rust
use perennial::Reason;
use std::time::Duration;

use perennial::{Client, FeedEvent, FeedPosition, FeedReadOutcome, FeedStart, FeedRegisterOutcome, TaskRunEvent};

pub async fn drain_feed(app: &Client, after: Option<FeedPosition>) -> Result<FeedPosition, String> {
    let registered = app.feed().register("audit", FeedStart::Oldest, Duration::from_secs(6 * 3_600)).await;
    let start = match registered {
        FeedRegisterOutcome::ReaderRegistered { position } | FeedRegisterOutcome::ReaderAlreadyRegistered { position } => position,
        FeedRegisterOutcome::ReaderNotRegistered(reason) => return Err(format!("not registered: {}", reason.code())),
        FeedRegisterOutcome::MaybeReaderRegistered(maybe) => return Err(format!("not confirmed, register again: {}", maybe.reason)),
    };
    let current = after.unwrap_or(start);
    match app.feed().acknowledge_and_read("audit", &current, Duration::from_secs(1)).await {
        FeedReadOutcome::FeedWindow { events, last_position } => {
            for item in &events {
                if let FeedEvent::TaskRun(TaskRunEvent::Ended { run_id, end, .. }) = &item.event {
                    println!("{} {} {:?}", item.at.to_rfc3339(), run_id, end);
                }
            }
            Ok(last_position)
        }
        FeedReadOutcome::FeedEmpty { position } => Ok(position),
        FeedReadOutcome::NotRead(reason) => Err(format!("feed read failed: {}", reason.code())),
        FeedReadOutcome::MaybeAcknowledged(maybe) => Err(format!("feed read not confirmed, read again: {}", maybe.reason)),
    }
}
```

- A registered reader keeps its unread events for `max_lag` (at least 1 minute). The position that you pass as
  `acknowledge_to` acknowledges every event up to it. Retention may drop those events: pass only the position of the
  last event that you processed.
- `acknowledge_and_read` gives at most 1,000 events. Every event has its own `position`: save one, and a restart resumes at the next
  event.
- `NotRead(FeedGap)`: the reader lagged past `max_lag` and events were lost. `NotRead(FeedReaderNotRegistered)`:
  register first.
- A feed write (`register`, `unregister`, `acknowledge_and_read`) has a `Maybe` outcome that the same call again repairs.
- `app.ops().registered_workflow(name, None)` lists every registered version of a workflow; `Some(version)` reads one.

The checks and health reads are on [Health Reads](/perennial/rust/monitoring/health-reads/). Run lists, queues, limits
and quarantine commands are on [Monitoring and Operations](/perennial/rust/monitoring/monitoring-queries/).
