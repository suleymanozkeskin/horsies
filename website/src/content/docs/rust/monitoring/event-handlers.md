---
title: Event Handlers
summary: Register local notice callbacks with ops().on_notice(&handler) before calling serve(). Delivery is best effort and local to one worker process; use client.feed() for durable event reads.
related: [monitoring-queries, health-reads, ../workers/worker-setup, ../cli, ../../workers/worker-architecture]
tags: [rust, events, on_notice, FeedEvent, TaskRunEvent, WorkflowRunEvent, feed]
---

# Event Handlers

In the Rust client, `ops().on_notice` registers a blocking callback that receives `FeedEvent` notices recorded by that worker process.

- Both the async client (`client.ops().on_notice(handler)`) and the blocking client (`client.ops().on_notice(handler)`) expose the same method.
- Delivery is **local and best effort**: a callback receives only events written by its own worker process, and events can be dropped if a queue fills or the worker stops or crashes.
- For durable, ordered, at-least-once event reads across the whole deployment, register a reader on `client.feed()` (`register`, `read`, `unregister`).

## Register a Notice Handler

```rust
use horsies::{Client, FeedEvent, TaskRunEvent};

fn add_notice_handler(client: &Client) {
    client.ops().on_notice(|event: &FeedEvent| match event {
        FeedEvent::TaskRun(TaskRunEvent::Ended { run, end, .. }) => {
            eprintln!("task run {run} ended: {end:?}");
        }
        _ => {}
    });
}
```

Signature:

```rust
pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static)
```

Registration rules enforced by the core:

| Rule | Behaviour |
|------|-----------|
| Worker required | Calling `on_notice` on a client with no `Worker` panics with `HorsiesDefect`. |
| Before `serve()` | Calling `on_notice` after `serve()` has started panics with `HorsiesDefect`. |
| Handler limit | At most `32` handlers per client (`MAX_EVENT_HANDLERS`). Registering a 33rd panics with `HorsiesDefect`. |
| Child processes | The handler is also registered for the worker's handler child process. Put notice registration in `main` before `serve()` or `horsies::cli::run(client)` so child processes run the same registration. |

## Delivery and Limits

Notice handlers run in the worker's handler child process (never in a task execution slot). A handler that blocks, returns an error, or panics does not alter any task or workflow outcome and does not stop the worker.

The core enforces these bounds:

| Constant | Value | Meaning |
|----------|-------|---------|
| `MAX_EVENT_HANDLERS` | `32` | Maximum notice handlers per client. |
| `HANDLER_QUEUE_EVENTS` | `10,000` | Bounded queue per handler; when full, new events drop for that handler. |
| `HANDLER_ERROR_LOG_EVERY` | `1,000` | Logs the first failure of a handler, then one line per `1,000` failures. |
| `HANDLER_STATISTICS_INTERVAL` | `5 s` | Interval between handler statistics reports sent to the worker. |
| `HANDLER_DRAIN` | `2 s` | Time allowed for handlers to drain queued events during shutdown. |

Delivery is at most once. Do not rely on `on_notice` for billing, audit logs, or cross-worker fan-out.

## Durable Alternative: `client.feed()`

When events must not be lost, use the durable feed on the client:

- `client.feed().register(name, start, max_lag).await -> RegisterOutcome`
- `client.feed().read(name, after, max_wait).await -> FeedReadOutcome` (`FeedWindow`, `FeedEmpty`, `NotRead`, `MaybeRead`)
- `client.feed().unregister(name).await -> UnregisterOutcome`

Each event returned in a `FeedWindow` carries a `FeedPosition`. Pass `last_position` (or an event's `position`) as `after` on the next `read` to acknowledge events and resume without loss. `max_lag` must be at least 1 minute.

## `FeedEvent` Variants

`on_notice` and `feed().read(...)` deliver the same `horsies::FeedEvent` enum:

| Variant | Contents |
|---------|----------|
| `FeedEvent::TaskRun(TaskRunEvent)` | Task run lifecycle event. |
| `FeedEvent::WorkflowRun(WorkflowRunEvent)` | Workflow run lifecycle event. |
| `FeedEvent::ChildProcessIncident { incident_id, worker, execution_mode, exit_kind, exit_value, suspect_count, suspects }` | A shared child process died unexpectedly; each suspect attempt is isolated to find the cause. |
| `FeedEvent::ScheduleFireRefused { schedule, fire }` | A schedule fire time produced no run (`FireRefused`). |

### `TaskRunEvent`

| Variant | Written when |
|---------|--------------|
| `Sent { run, task_name, origin }` | A task run is sent. |
| `Ended { run, end, cause }` | A task run ends (`RunEndKind`, optional `TaskRunEndCause`). |
| `AttemptSuperseded { run, attempt, code }` | An attempt failed with a retryable code and another attempt follows (`AttemptFailureCode`). |

### `WorkflowRunEvent`

| Variant | Written when |
|---------|--------------|
| `Started { run, workflow_name, workflow_version, origin }` | A workflow run starts. |
| `Ended { run, end, cause }` | A workflow run ends (`RunEndKind`, optional `WorkflowRunEndCause`). |
| `SignalAccepted { run, signal, delivery }` | A signal was accepted (`SignalDelivery`). |
| `SignalConsumed { run, signal, step }` | A signal was taken by a wait. |
| `SignalNotConsumedAtEnd { run, signal }` | A signal was still unread when the run ended. |
| `WakeUpEnded { run, began_at, ended_at, steps_recorded, ended_how, exit_kind, exit_value, generation, worker }` | A wake-up of a durable run ended (`WakeUpEndCode`). |
| `StateChanged { run, state, cause }` | A workflow run changed state (`WorkflowRunStateCode`, `StateChangeCause`). |
| `Quarantined { quarantine_id, run, reason, since }` | A workflow run was quarantined. |
| `CommandApplied { run, command, reason, issued_by }` | An operator or run command was applied. |
| `EndRequested { run, window_ends_at, reason }` | An end request was recorded. |
| `EndHookNotStarted { run, step, hook, code }` | An end hook did not start (`EndHookNotStartedCause`). |
| `ChildStepReleased { run, step, child }` | A parent ended and released a running child step. |
| `StepRecorded { run, step, kind, state }` | A workflow step was recorded (`StepKind`, `StepStateCode`). |
| `DuplicateInboxItemDropped { run, item_kind }` | A duplicate workflow inbox item was dropped (`InboxItemKind`). |
| `VersionMoved { run, version }` | A workflow run moved to another version. |
| `VersionMoveRefused { run, version, detail }` | A version move was refused. |
