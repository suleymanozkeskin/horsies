---
title: Event Handlers
summary: React to the lifecycle events of runs, workflows, child processes and schedules with a feed reader - register a durable reader, read events in order, save the position, and match each event kind.
related: [monitoring-queries, health-reads, ../workers/worker-setup, ../observability/tracing-setup, ../../observability/events, ../../workers/worker-architecture]
tags: [typescript, events, feed, feed.acknowledgeAndRead, feed.register, FeedEvent, TASK_RUN_ENDED_EVENT, reader]
---

# Event Handlers

Every change of a run writes an event in the same transaction as the change. The events form the feed, in the order of the transactions. An event handler is a process that reads the feed and acts on the events that it knows.

A feed reader has a name and a saved position. The feed keeps the unread events of a registered reader for up to its `maxLag`. A handler that stops and starts again reads on from its position. It loses no event. A crash delivers the events after the last saved position again. The feed is the way for events that must not be lost. See [At Least Once](#at-least-once).

## The Program

`tasks.ts` has one task. It fails with a declared error when its input says so, and the retry policy repeats it once:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, err, h, implement, ok, Retention, Retry, defineError, type TaskResult } from "perennial-engine";

export const OutOfPaper = defineError("OUT_OF_PAPER", h.object({ printer: h.string() }));
export type OutOfPaper = h.infer<typeof OutOfPaper>;

export const printLabel = defineTask({
  name: "print_label",
  input: h.object({ text: h.string(), fail: h.bool() }),
  output: h.string(),
  errors: [OutOfPaper],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: [OutOfPaper] }),
});

export const printLabelBody = implement(
  printLabel,
  async (_attempt, input): Promise<TaskResult<string, OutOfPaper>> => {
    if (input.fail) return err(OutOfPaper({ printer: "lab-1" }));
    return ok(`printed ${input.text}`);
  },
);

export const definitions = Definitions({ tasks: [printLabelBody] });
```

`app.ts` is the module that `perennial worker` loads:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "event-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(30) },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export { definitions };
export const app = created.value;
```

`reader.ts` is the handler. It registers a reader, reads for 12 seconds, and prints one line for the three event kinds that it acts on:

```ts title="reader.ts"
import { Duration, Perennial, type FeedEvent, type FeedPosition } from "perennial-engine";

import { definitions } from "./tasks.ts";

const READER = "label-events";
const RUN_FOR = Duration.seconds(12);

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

/** One line for the events that this reader acts on. The other events are skipped. */
function lineOf(event: FeedEvent): string | undefined {
  switch (event.kind) {
    case "TASK_RUN_SENT_EVENT":
      return `sent ${event.taskName}`;
    case "ATTEMPT_SUPERSEDED_EVENT":
      return `attempt ${event.attempt} superseded: ${typeof event.code === "string" ? event.code : event.code.code}`;
    case "TASK_RUN_ENDED_EVENT":
      return `ended ${event.ended.end}`;
    default:
      return undefined;
  }
}

try {
  const registered = await app.feed.register(READER, { start: "NOW", maxLag: Duration.hours(1) });
  if (registered.kind !== "READER_REGISTERED" && registered.kind !== "READER_ALREADY_REGISTERED") {
    throw new Error(`register: ${registered.kind}`);
  }
  console.log("reader ready");

  let position: FeedPosition = registered.position;
  const stopAt = Date.now() + RUN_FOR.microseconds / 1000;
  while (Date.now() < stopAt) {
    const read = await app.feed.acknowledgeAndRead(READER, { acknowledgeTo: position, maxWait: Duration.seconds(1) });
    switch (read.kind) {
      case "FEED_WINDOW":
        for (const item of read.events) {
          const line = lineOf(item.event);
          if (line !== undefined) console.log(`event: ${line}`);
        }
        // Save the position of the last event. The next read acknowledges everything up to it.
        position = read.lastPosition;
        break;
      case "FEED_EMPTY":
        position = read.position;
        break;
      case "MAYBE_ACKNOWLEDGED":
        break;
      case "NOT_READ":
        throw new Error(`feed read refused: ${read.reason.code}`);
      default:
        read satisfies never;
    }
  }
  await app.feed.unregister(READER);
} finally {
  await app.close();
}
```

`producer.ts` sends one run that completes and one run that fails:

```ts title="producer.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions, printLabel } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  for (const fail of [false, true]) {
    const sent = await app.send(printLabel, { text: "box 7", fail });
    if (sent.kind !== "SENT") throw new Error(`send did not commit: ${sent.kind}`);
    const waited = await app.wait(sent.run, { maxWait: Duration.seconds(20) });
    console.log(`producer: ${waited.kind}`);
  }
} finally {
  await app.close();
}
```

Start the worker and the reader in two terminals, then run the producer:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial worker app.ts
```

```bash
bun reader.ts
```

```bash
bun producer.ts
```

The producer prints:

```text
producer: COMPLETED
producer: OUT_OF_PAPER
```

The reader prints:

```text
reader ready
event: sent print_label
event: ended COMPLETED
event: sent print_label
event: attempt 1 superseded: OUT_OF_PAPER
event: ended FAILED
```

## How the Reader Works

- `feed.register(name, { start, maxLag })` creates the reader. `start: "NOW"` reads the events after the call. `start: "OLDEST"` reads from the oldest kept event. `maxLag` is at least 1 minute. A reader of the same name that exists keeps its position and the call answers `READER_ALREADY_REGISTERED`.
- `feed.acknowledgeAndRead(name, { acknowledgeTo, maxWait })` acknowledges every event up to `acknowledgeTo`. Then it returns up to 1,000 events after it, or waits up to `maxWait` for the first one. `maxWait` can be zero: the read then gives what is there now. Retention may drop every event up to `acknowledgeTo`: pass only the position of the last event that you processed.
- A `FEED_WINDOW` holds `events` and `lastPosition`. Each item has `event`, `position` and `at`. Save `lastPosition` or the `position` of an item, and pass it as `acknowledgeTo` in the next read.
- A `FEED_EMPTY` holds the `position` to pass in the next read.
- A `MAYBE_ACKNOWLEDGED` means that the acknowledgment may have happened and no events came back. The same call again is safe.
- A `NOT_READ` has a `reason`. The reason `FEED_GAP` means that the reader was behind by more than its `maxLag` and the feed dropped events. The reason `FEED_READER_NOT_REGISTERED` means that the reader was removed.
- `feed.unregister(name)` removes the reader. Remove a reader that is not in use: the feed keeps the events of every registered reader up to its `maxLag`.

The health check `FEED_READER_LAG` of `app.ops.health()` fails before a reader reaches its `maxLag`. See [Health Reads](/perennial/typescript/monitoring/health-reads/).

## Event Kinds

`FeedEvent` is a closed union. Switch on `kind` and keep a default arm for the kinds that the handler does not use.

| Kind | Written when |
|------|--------------|
| `TASK_RUN_SENT_EVENT` | A task run is sent. Has `runId`, `taskName`, `origin`. |
| `ATTEMPT_SUPERSEDED_EVENT` | An attempt failed with a retryable code and a retry attempt follows. Has `attempt` (from 1) and `code`. |
| `TASK_RUN_ENDED_EVENT` | A task run ends. `ended.end` is `COMPLETED`, `FAILED`, `CANCELLED` or `DEADLINE_PASSED`; the last three have a `cause`. The event holds the code of a declared error, not its data. |
| `WORKFLOW_RUN_STARTED_EVENT` | A graph run or a durable run starts. |
| `WORKFLOW_RUN_ENDED_EVENT` | A workflow run ends. |
| `WORKFLOW_RUN_STATE_CHANGED_EVENT` | A workflow run changes state, with the `cause`: for example `PAUSED_BY_OPERATOR`, `ENDING_BY_END_WINDOW`. |
| `WORKFLOW_RUN_QUARANTINED_EVENT` | A workflow run is quarantined. Has `quarantineId` and `reason`. Read the state of the run for the detail. |
| `WAKE_UP_ENDED_EVENT` | A wake-up of a durable run ends, with `endedHow`. |
| `STEP_RECORDED_EVENT` | A step of a workflow run is recorded, with `stepKind` and `state`. |
| `CHILD_STEP_KEPT_RUNNING_EVENT` | A parent run ended and a child step kept running. |
| `SIGNAL_ACCEPTED_EVENT`, `SIGNAL_CONSUMED_EVENT`, `SIGNAL_NOT_CONSUMED_AT_END_EVENT` | A signal was accepted (`delivery`: `DELIVERED`, `BUFFERED`, `DUPLICATE`), taken by a wait, or still unread when the run ended. |
| `COMMAND_APPLIED_EVENT`, `END_REQUESTED_EVENT` | A command of an operator or of a run (`issuedBy`) changed no state, or an end request was recorded. The `reason` of an end request in `app.history` is `{ kind: "END_REQUEST_REASON_ERASED" }` when the value codec of the app erased it. See [Monitoring Queries](/perennial/typescript/monitoring/monitoring-queries/). |
| `END_HOOK_NOT_STARTED_EVENT` | An end hook did not start: `DEPTH_LIMIT_REACHED`, `RUN_LIMIT_FULL` or `TARGET_IS_NOT_A_QUEUED_TASK`. |
| `VERSION_MOVED_EVENT`, `VERSION_MOVE_REFUSED_EVENT` | A version move was applied or refused. |
| `DUPLICATE_INBOX_ITEM_DROPPED_EVENT` | A duplicate delivery to a workflow run was dropped. |
| `CHILD_PROCESS_INCIDENT_EVENT` | A shared child process died with no known culprit. Has the exit facts and the suspects. |
| `SCHEDULE_FIRE_REFUSED_EVENT` | A schedule fire was refused. |
| `HELD_CALL_REFUSED_EVENT` | The apply of a call of `tx.afterCommit` refused it. Has `callId` (the `id` of the held call), `verb`, `run`, `definition`, `item` (the refused item of a batch, from 0), `code` and `refusedAt`. `code` is the code of the reason that `app.heldAnswer` gives, and for `APPLY_REFUSED` the code of its cause. |

## Local Notices

`app.ops.onNotice(handler)` registers a callback for each event that this worker writes. The handlers of a worker run in one child process of their own. It is best effort and not durable: an event that comes while no handler is registered, or while that child process or the worker is down, is not replayed. The events of a workflow wake-up come when the wake-up is over. Timers that its body left can delay them up to the time limit of the wake-up; the feed has them before that.

<!-- ts-check: skip partial -- uses app -->
```ts
app.ops.onNotice((event) => {
  console.log(event.kind);
});
```

- Register the handler before `app.serve()`. A call with no `Worker`, after `serve()` starts, or past the 32nd handler is a defect (`PerennialDefect`).
- Keep the handler short. It does not block the worker and shares no variable with it, but all handlers share one event loop: a handler that blocks it delays the others.
- A handler that throws, and an `async` handler whose promise rejects, has failed for that event. The failure is counted in `perennial.telemetry.handler.errors` and logged. The handler takes its next event.
- A handler takes one event at a time. An `async` handler gets its next event when its promise settles. Up to 10,000 events wait for one handler. When its queue is full, the next event is dropped and counted in `perennial.telemetry.handler.dropped`.
- `event` is a `FeedEvent`, the same union that the feed reader returns.

## At Least Once

A reader that crashes after it handled an event and before its next `acknowledgeAndRead` sees the event again. Perennial saves the position of a reader at most every 10 seconds, so a reader that starts again from the position of `feed.register` can also see the events of the last seconds again. Make the handler safe to run twice for one event. The feed position of an event is a stable name for it.
