---
title: Lifecycle Events
section: shared
summary: The events of the feed - the event types and their fields - and the two ways to read them - the durable feed reader and the best-effort on_notice handler, with the handler child, its bounds and its drops.
related: [overview, metrics, tracing, ../monitoring/broker-methods, ../workers/event-handlers]
tags: [observability, events, feed, on_notice, handler child]
---

# Lifecycle Events

The feed is the ordered list of events of the cluster. Each event is a fact that a transaction committed: a run sent, a run ended, an attempt superseded, a wake-up ended, a signal, a quarantine, a command, a child process incident, a refused schedule fire.

Two surfaces give the same events:

| Surface | Delivery | Use |
|---------|----------|-----|
| `app.feed` | Durable. A named reader resumes after a crash. See [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/) | Audit, billing, anything that must not miss an event |
| `app.ops.on_notice(handler)` | Best effort. A handler gets the events that this worker committed. It is not durable | Your own metrics, alerts, logs |

The form of the handler registration:

| Client | Form |
|--------|------|
| Python | `app.ops.on_notice(handler)` |
| TypeScript | `app.ops.onNotice(handler)` |
| Rust | `app.ops().on_notice(handler)` |

## Why and When

Use `on_notice` to send what a worker does to another system. Delivery is best effort, so a handler is for telemetry. The task tables, the history tables and the feed stay the record of each run.

## How To

In Python, `app.ops.on_notice(handler)` registers a `def` function that takes one `FeedEvent`. An `async def` function or a generator function is refused with a `PerennialDefect`, because nothing awaits it. Register it on the app of the worker, at module level in `app.py`, before the worker serves. The handler takes every event type: match on the ones that it uses.

`app.py` uses `tasks.py` and `producer.py` of the [Overview](/perennial/observability/overview/):

`app.py`:

<!-- check: skip partial -- uses tasks.py of the Overview -->
```python title="app.py"
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    FeedEvent,
    Ok,
    SharedAsyncProcesses,
    TaskRunEndedEvent,
    TaskRunSentEvent,
    Worker,
)

from tasks import DEFINITIONS

WORKER = Worker(
    "event-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
)


def print_notice(event: FeedEvent) -> None:
    match event:
        case TaskRunSentEvent(run_id=run_id, task_name=task_name):
            print(f"sent {task_name}: {run_id.to_text()}", flush=True)
        case TaskRunEndedEvent(run_id=run_id, end=end, cause=cause):
            print(f"ended {run_id.to_text()}: {end.value}, cause {cause}", flush=True)
        case _:
            print(f"other event: {type(event).__name__}", flush=True)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
app.ops.on_notice(print_notice)
```

Run the worker, then `producer.py`. The worker prints:

```text
ended tr_AQEBoomNEqBwAK2fGeGRhYy9r1k59g: COMPLETED, cause None
ended tr_AQEBoomNEuJwAJ9Ml9Kb5f4pRH2Ngw: COMPLETED, cause None
ended tr_AQEBoomNEvZwAInjavMdZKak9nJOPw: FAILED, cause UNHANDLED_EXCEPTION
```

The worker prints no `sent` line here. The process of `producer.py` committed the sends, not the worker. A handler gets the events that the transactions of its own worker committed: the end of a run, and the runs that a graph or a task of this worker sends.

## The Rules of on_notice

- An app with no `Worker`, a call after the worker started to serve, and a 33rd handler are each a `PerennialDefect`. At most 32 handlers.
- The handler runs in the handler child, a process apart from the worker and from its task children. A handler that raises is counted in `perennial.telemetry.handler.errors`, and takes its next event. The other handlers get the event too. A handler that blocks delays only its own queue.
- A handler does not change a task outcome and does not stop the worker.
- Events of other processes (a producer, another worker) are not here. Read them from the feed.

## The Event Types

An event holds ids, names, codes, numbers and times. It never holds task input, a task result or an error value: a declared error is its code text only.

### Task runs

| Event | When | Fields |
|-------|------|--------|
| `TaskRunSentEvent` | A task run was sent | `run_id`, `task_name`, `origin` |
| `TaskRunEndedEvent` | A task run ended | `run_id`, `end` (`RunEndKind`), `cause` (`None` when the run completed) |
| `AttemptSupersededEvent` | An attempt failed and a retry replaced it | `run_id`, `attempt` (from 1), `code` |

### Workflow runs

| Event | When | Fields |
|-------|------|--------|
| `WorkflowRunStartedEvent` | A graph or a durable function started | `run_id`, `workflow_name`, `workflow_version`, `origin` |
| `WorkflowRunEndedEvent` | A workflow run ended | `run_id`, `end`, `cause` (`None` when the run completed) |
| `WorkflowRunStateChangedEvent` | The state of a run changed | `run_id`, `state`, `cause` (`StateChangeCause`: 25 causes) |
| `WorkflowRunQuarantinedEvent` | A run was quarantined | `run_id`, `quarantine_id`, `reason`, `since` |
| `WakeUpEndedEvent` | One wake-up of a run ended on a worker | `run_id`, `worker`, `generation`, `began_at`, `ended_at`, `steps_recorded`, `ended_how`, `exit_kind`, `exit_value` |
| `StepRecordedEvent` | A step was recorded | `run_id`, `step`, `kind`, `state` |
| `SignalAcceptedEvent` | A signal reached a run | `run_id`, `signal`, `delivery` |
| `SignalConsumedEvent` | A run took a signal | `run_id`, `signal`, `step` |
| `SignalNotConsumedAtEndEvent` | A run ended with a signal not taken | `run_id`, `signal` |
| `CommandAppliedEvent` | A command that changed no state was applied | `run_id`, `command`, `reason`, `issued_by` |
| `EndRequestedEvent` | An end was requested | `run_id`, `window_ends_at`, `reason` (`EndRequestReasonErased` in `app.history` when the value codec of the app erased it) |
| `EndHookNotStartedEvent` | An end hook started no run | `run_id`, `step`, `hook`, `code`: `DEPTH_LIMIT_REACHED`, `RUN_LIMIT_FULL` or `TARGET_IS_NOT_A_QUEUED_TASK` |
| `ChildStepKeptRunningEvent` | A parent run ended and a child run kept running | `run_id`, `step`, `child` |
| `DuplicateInboxItemDroppedEvent` | A duplicate inbox item was dropped when applied | `run_id`, `item_kind` |
| `VersionMovedEvent` | A run moved to another version | `run_id`, `version` |
| `VersionMoveRefusedEvent` | A move to another version was refused | `run_id`, `version`, `detail` |

### Cluster

| Event | When | Fields |
|-------|------|--------|
| `ChildProcessIncidentEvent` | A shared child process died with no known culprit | `incident_id` (`ChildProcessIncidentId`), `worker`, `execution`, `exit_kind`, `exit_value`, `suspect_count`, `suspects` (groups of runs, or `DroppedByRetention`) |
| `ScheduleFireRefusedEvent` | The scheduler refused a fire time | `schedule`, `fire` |
| `TaskPlacementChangedEvent` | The attempts of a task began to run alone, or share a process again. A test alone gives no event | `task`, `placement` (`RUNS_ALONE`, `SHARES_PROCESS`), `cause` (`CrashedAlone`, `BlockedEventLoop`, `Stuck`, `PassedMemoryLimitAlone` (no client of 0.10.0 gives it), `SetByOperator`, `RanWithoutCrash`) |

### Held calls

| Event | When | Fields |
|-------|------|--------|
| `HeldCallRefusedEvent` | The apply of a call of `tx.after_commit` refused it | `call_id`, `verb` (`CallName`), `run`, `definition`, `item`, `code`, `refused_at` |

- Perennial writes the event in the transaction that writes the answer: one event for each refused call. A held call that rolled back gives no event.
- `call_id` is the `id` of the held call (`held.call.id`). Compare the two to find the call of the event, also for a batch and a signal.
- `run` is the run that the call would have made, or the run that a signal was sent to. For a batch it is `HeldCallRunsOfBatch`: the runs are in the outcome that held the batch.
- `definition` is `HeldCallTask`, `HeldCallWorkflow`, `HeldCallWorkflowOfAnyVersion` (a signal), `HeldCallDefinitionNotRegistered`, `HeldCallDefinitionNotNamed` (a rerun or a signal by a ref made from an id) or `HeldCallNotReadable`.
- `item` is the refused item of a batch, from 0. It is `None` when the refusal is of the whole call.
- `code` is the code of the reason that `app.held_answer(call)` gives, for example `KEY_CONFLICT` or `ID_RANGE_CLOSED`. For `ApplyRefused` it is the code of its cause, a `DeployCode` or an `InvalidCallCode`. `RUN_ID_TAKEN` and `CALL_NOT_READABLE` are defects of the stored call.

See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/).

## The Handler Child

The worker starts one handler child when the app has an `on_notice` handler, or when the OTLP trace endpoint of `Telemetry` is set. With neither, it starts no child and builds no event.

| Step | Behaviour |
|------|-----------|
| Start | After the task children start, before the first claim. The worker waits at most 30 seconds for the ready frame, then claims in every case |
| Boot failure that repeats | For example: the app does not load, a start hook fails or hangs, no ready frame in time, another protocol version. The child stays down until the worker restarts |
| Boot failure that can clear, or loss after a good start | The child boots again after a backoff of 1 second, doubled after each failure, at most 60 seconds |
| Stop | After the writes of the worker drain, the worker gets 2 seconds to send the events of its queue. The handlers get 2 seconds together for the events of their queues |

The handler child is not a slot. Its failure never stops the worker and never touches a task child.

## Delivery and Drops

| Where | What happens |
|-------|--------------|
| The notice batches of the worker | 1,024 batches wait for the decoder. A batch over it is dropped: cause `forwarder_queue_full` |
| A group that does not decode, or a name read that fails | Dropped: causes `undecodable_group` and `name_read_failed` |
| The event queue of the worker | 8,192 events or 64 MiB of wire form. A full queue drops the event: cause `queue_full`. While the handler child is down, each event drops: cause `child_down` |
| The queue of a handler | 10,000 events. A full queue drops the event for that handler only |
| A handler that raises | Counted. The handler takes its next event. The failure is logged at the first failure, then once for each 1,000 failures |

- The metric `perennial.telemetry.events.dropped{cause}` counts the drops before the handler child. Its causes are `queue_full`, `child_down`, `forwarder_queue_full`, `undecodable_group` and `name_read_failed`.
- The metrics `perennial.telemetry.handler.dropped` and `perennial.telemetry.handler.errors` count the drops of full handler queues and the failures of handlers.
- The worker writes events to the handler child in frames of at most 256 events, or of what arrived within 25 milliseconds after the first one.
- The handler child sends the totals of its handlers to the worker every 5 seconds.
- Delivery is at most once. An event that drops is never sent again. The feed holds every event.

## Things to Avoid

**Don't use `on_notice` as the record of a run.** An event can drop. Read the outcome of a run from a result read, the history, or the feed.

**Don't block in a handler with no timeout.** Its queue fills, and its events drop once 10,000 wait. Give each call to another system a timeout.
