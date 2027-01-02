# Monitoring and operations

Every read and every command gives its outcome as a value. A read gives `FOUND` with `value` or `NOT_READ` with `reason` (or a call-specific kind such as `PUBLISHED`).
A command gives `APPLIED`, `ALREADY_IN_TARGET_STATE`, `NOT_APPLIED` or `MAYBE_APPLIED`. Three commands have their own outcome in place of the first two: `requestEnd` gives `END_REQUEST_RECORDED` or `EARLIER_END_REQUEST_KEPT`, `moveToVersion` gives `VERSION_MOVE_RECORDED`, and `limits.setMaxOpen` gives `MAX_OPEN_CHANGED`. After `MAYBE_APPLIED`, make the same command again. Its answer shows the state: `ALREADY_IN_TARGET_STATE`, or `NOT_APPLIED` with the state that the command asked for (`RUN_ALREADY_ENDED` after a cancel, `NOT_QUARANTINED` after an unblock, `SCHEDULE_WAS_REMOVED` after a remove). `app.repeat` does not take `MAYBE_APPLIED`. The `reason` of a command, a rerun and a schedule write is 1 to 1,024 bytes.
No call throws for an expected failure. A defect of the program throws `PerennialDefect`.

All names import from the top level: `import { ... } from "perennial-engine"`.
An import names each name once per page. Later blocks of a page use the names of the blocks above them.
Open this page for: run reads, run lists, the event feed, queue and limit control, workers and health, the web UI, quarantines, telemetry.

## Read one run

```ts
import { Duration, Perennial, defineError, defineTask, err, h, implement, ok } from "perennial-engine";
import type { RunRefOf, TaskResult } from "perennial-engine";

const Job = h.object({ n: h.int() });
type Job = h.infer<typeof Job>;

const Rejected = defineError("REJECTED", h.object({ why: h.string() }));
type Rejected = h.infer<typeof Rejected>;

const checkedJob = defineTask({
  name: "checked_job",
  input: Job,
  output: h.int(),
  errors: [Rejected],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

const checkedJobBody = implement(checkedJob, async (_attempt, input): Promise<TaskResult<number, Rejected>> => {
  if (input.n < 0) {
    return err(Rejected({ why: "negative" }));
  }

  return ok(input.n);
});

async function describe(app: Perennial, run: RunRefOf<typeof checkedJob>): Promise<string> {
  const read = await app.state(run);

  switch (read.kind) {
    case "FOUND": {
      const state = read.value;
      const queue = state.queue.kind === "ON_QUEUE" ? state.queue.name : state.queue.kind;

      return `${state.taskName} ${state.state.text} on ${queue} sent ${state.sentAt}`;
    }
    case "NOT_READ":
      return `not read: ${read.reason.code} (retry: ${read.reason.retry})`;
    default:
      return read satisfies never;
  }
}
```

| Call | Gives |
|---|---|
| `app.state(run)` | `FOUND` with a task state or a workflow state: state, origin, times, idempotency key, limit place, trace id; a task adds the start bound, the queue, the operation key and the priority; a workflow adds the deadline, `allowedCommands`, version, form, pending version move. |
| `app.input(run)` | `FOUND` with the input, typed from the ref. |
| `app.attempts(taskRun)` | `FOUND` with an array of attempts: `OPEN`, `RELEASED_AT_DRAIN` or `ENDED` (`end`, `endedHow`, exit facts). Every state and attempt has a `text` form (`ENDED FAILED`). |
| `app.steps(workflowRun, { pageSize })` | `FOUND` with a page of step facts: `OPEN` (state `PENDING`, `READY`, `STARTED`), `ENDED`, `SKIPPED`, `KEPT_RUNNING`. |
| `app.step(durableRun, 1, task)` / `app.step(graphRun, "nodeId", task)` | One step of a durable function by number, or one node of a graph by id, typed by the definition. A step of another definition, or of none (a recorded value, a sleep), gives `STEP_OF_ANOTHER_DEFINITION`. A send step and a start step run no definition: `app.steps` gives the run that they made. |
| `app.step(graphRun, "nodeId", signal)` | One signal wait node of a graph: `COMPLETED` with the payload, or the failure `SIGNAL_WAIT_TIMED_OUT`. |
| `app.history(workflowRun, { pageSize })` | The events of a workflow run with UTC times, in order. A task run has no history call: read its attempts. |
| `app.endHooks(workflowRun)` | The runs that the end hooks started, or `SUBJECT_NOT_ENDED`. `app.endHooks(run, { step })` and `app.endHooks(run, { node })` read the runs that the end hooks of one step or one node started. |
| `app.published(run, declaration)` | `PUBLISHED` with the value, or `NOT_PUBLISHED_YET`. |
| `app.workflowRun(runId)` | The ref of a workflow run from its id alone (a log line, an event), with encoded values. Check `form`: `DURABLE_FUNCTION` or `GRAPH`. |
| `app.runForKey(definition, "key")` | The run that a `Once` key names, open or ended (`FOUND`), or `NO_RUN_FOR_KEY`. |

States: a task run is `OPEN` with code `WAITING`, `WAITS_FOR_WORKFLOW_RUN`, `CLAIMED`, `RUNNING`, `CANCELLING`, or `ENDED` with `end`.
A workflow run is `OPEN` (`ACTIVE`, `ENDING`), `PAUSED`, `QUARANTINED` (its `code` is `QUARANTINED_WHILE_ENDING` when the run was ending), `QUARANTINED_WHILE_PAUSED` or `ENDED`.
`end` is `COMPLETED`, `FAILED`, `CANCELLED` or `DEADLINE_PASSED`.

Waits that read changes: `app.wait(run, { maxWait })` (the end), `app.waitChange(run, { after, maxWait })` (workflow state),
`app.waitPublished(run, declaration, { after, maxWait })`, `app.waitReply(sent, { maxWait })`, `app.waitOutput(run, { after, maxWait })` (live output chunks of a task).
`maxWait: Duration.seconds(0)` reads the current answer once. A pause never ends a wait.

## List runs

```ts
import { NOT_COMPLETED_ENDS, RunFilter } from "perennial-engine";
import type { RunSummary } from "perennial-engine";

async function listFailed(app: Perennial): Promise<readonly RunSummary[]> {
  const listed = await app.ops.listRuns(RunFilter.endedTaskRuns({ ends: NOT_COMPLETED_ENDS }), { pageSize: 100 });

  switch (listed.kind) {
    case "FOUND":
      return listed.value.items;
    case "NOT_READ":
      throw new Error(`list not read: ${listed.reason.code}`);
    default:
      return listed satisfies never;
  }
}

function runText(summary: RunSummary): string {
  switch (summary.kind) {
    case "TASK":
      return `task ${summary.name} ${summary.runId.toText()} ${summary.state.text}`;
    case "WORKFLOW":
      return `workflow ${summary.name} v${summary.workflowVersion} ${summary.runId.toText()} ${summary.state.text}`;
    default:
      return summary satisfies never;
  }
}
```

- Filters: `RunFilter.openTaskRuns({ task, states, before })`, `endedTaskRuns({ task, ends, before })` (without the runs of steps),
  `openWorkflowRuns({ workflow, states, before })` (active, paused and ending), `endedWorkflowRuns({ children, workflow, ends, before })` (`children` is needed: `"INCLUDED"` or `"LEFT_OUT"`),
  `quarantinedWorkflowRuns({ workflow, reasons, before })`, `childrenOf(run)`, `stepsOf(run)`, `rerunsOf(run)`.
- An option that you leave out is every state, end or reason; an empty list does not type-check. `NOT_COMPLETED_ENDS` holds `"FAILED"`, `"CANCELLED"` and `"DEADLINE_PASSED"`.
- A name string matches every registered version of a workflow. A definition matches one version.
- `pageSize` is 1 to 1,000. Page with `after: page.nextPage` until it is absent.
- `RunFilter.childrenOf`, `stepsOf` and `rerunsOf` list the open and the ended runs together. The other lists do not. Read the open list first and the ended list after it: a run that ends in between is in both, and none is missed. Pass `before` from `app.ops.databaseTime()` to pin the end of a list while you page.
- A row names the run and its form (`form`), so you can act on it with no read for each run. Make the ref of a workflow run from the definition: `definition.ref(id)`. `DurableRunRef.ofId(id)` and `GraphRunRef.ofId(id)` make a ref with encoded values for a tool that has no definition.

## Event feed

The feed is a sequenced, durable stream of events (task run sent and ended, workflow run started, ended, state changed, quarantined, signals, step records, schedule fire refusals, refused held calls, child process incidents, task placement changes: `"TASK_PLACEMENT_CHANGED_EVENT"`). A `switch` over every kind of event needs each case.
A registered reader keeps its unread events for `maxLag` (at least 1 minute). The position that you pass as `acknowledgeTo` acknowledges every event up to it. Retention may drop every event up to `acknowledgeTo`: pass only the position of the last event that you processed.

```ts
import type { FeedPosition } from "perennial-engine";

type FeedDrain =
  | { readonly kind: "READ"; readonly position: FeedPosition; readonly ended: number }
  | { readonly kind: "FAILED"; readonly detail: string };

async function drainFeed(app: Perennial, saved: FeedPosition | undefined): Promise<FeedDrain> {
  const registered = await app.feed.register("audit", { start: "OLDEST", maxLag: Duration.hours(6) });

  switch (registered.kind) {
    case "READER_REGISTERED":
    case "READER_ALREADY_REGISTERED":
      break;
    case "READER_NOT_REGISTERED":
      return { kind: "FAILED", detail: registered.reason.code };
    case "MAYBE_READER_REGISTERED":
      return { kind: "FAILED", detail: "reply lost: call register again" };
    default:
      return registered satisfies never;
  }

  // A saved position resumes the reader. With none, read from the position of the registration:
  // `acknowledgeAndRead` acknowledges every event up to `acknowledgeTo`, so the position of `currentPosition()` would skip the backlog.
  const after = saved ?? registered.position;

  const window = await app.feed.acknowledgeAndRead("audit", { acknowledgeTo: after, maxWait: Duration.seconds(1) });

  switch (window.kind) {
    case "FEED_WINDOW":
      return {
        kind: "READ",
        position: window.lastPosition,
        ended: window.events.filter((item) => item.event.kind === "TASK_RUN_ENDED_EVENT").length,
      };
    case "FEED_EMPTY":
      return { kind: "READ", position: window.position, ended: 0 };
    case "NOT_READ":
      return { kind: "FAILED", detail: window.reason.code };
    case "MAYBE_ACKNOWLEDGED":
      return { kind: "FAILED", detail: "reply lost: call read again" };
    default:
      return window satisfies never;
  }
}
```

- `maxWait` of `acknowledgeAndRead` can be zero: the read then gives what is there now.
- `read` gives at most 1,000 events. Every event has its own `position`: save one, and a restart resumes at the next event.
- `NOT_READ` with `FEED_GAP`: the reader lagged past `maxLag` and events were lost (read on from `lowestPosition`). `FEED_READER_NOT_REGISTERED`: register first.
- `app.ops.onNotice(handler)` registers a handler for the events that this worker writes. It is best effort. The handler runs in a child process of the worker, not in the program that called `app.serve()`: a counter or another variable of that program does not change. Send the result out of the process, for example as a log line or to a metrics service. Use the feed for durable delivery.
  It is a defect with no `worker`, after `serve()` started, or past the 32nd handler.

## Queues, limits, schedules

- `app.queues.state("name")` gives `FOUND` with `{ state, waiting, claimed }`. `app.queues.pause("name", { reason })` stops new claims; running attempts go on. `resume` reverses it.
  A run that waits in a paused queue can pass its deadline (`DEADLINE_PASSED_WHILE_QUEUE_PAUSED`).
- Exit codes of a child process, in the log of the worker: 71 the worker is gone, 72 a broken frame of the worker, 73 wrong arguments, 75 the start failed, 78 another protocol version, 80 the core stopped and 84 the engine panicked (both after a body began), 83 the lease of its runs ended, 85 a thread seat was lost, 86 a defect of Perennial before any body began (it blames no run), 173 a start hook failed.
- A task that crashes shared child processes is found by its name. After a crash, the next attempt of each suspected task runs alone; a task that crashes there, blocks its event loop or does not stop runs alone until 100 attempts in a row end without a crash.
  `app.tasks.state("name")` gives `FOUND` with `SHARES_PROCESS`, `ON_TEST` (`runsLeft`, `since`) or `RUNS_ALONE` (`cause`, `since`, `runsWithoutCrash`).
  After a repair call `app.tasks.shareAgain("name", { reason })`. `app.tasks.runAlone("name", { reason })` lets each new attempt run alone until then.
  The live check names such a task as `TASK_RUNS_ALONE`. A worker without isolated processes runs one such attempt at a time.
- `app.limits.state("name")` gives the live and initial `maxOpen`. `app.limits.setMaxOpen("name", { maxOpen, reason })` sets the live bound (1 to 10,000) and gives `MAX_OPEN_CHANGED`.
  `app.limits.listRuns("name", { role: "WAITS_FOR_PLACE", pageSize })` lists runs that hold or wait for a place.
- `app.schedules.state("name")`, `pause`, `resume`, `fire`, `fires(name, { pageSize })`. See `configs.md`.

## Workers and health

- `app.ops.health()` gives `FOUND` with a report: one entry per worker (`WORKER_FACTS` with its snapshot, or `WORKER_WITHOUT_SNAPSHOT`) and a list of named checks
  (`SCHEMA`, `FUTURE_ID_RANGES`, `FEED_READER_LAG`, `UNSERVED_ROUTES`, ...), each `PASSING` or `FAILING`, with a detail. `FEED_SEQUENCER_LAG` fails when an event group has waited for 10 seconds or longer: the sequencer stopped, or it is too slow.
  `refusedHeldCalls` counts the held calls that were refused at their apply in the last 24 hours, or a shorter time when there were more than 10,000 refusals (`window`), by code. It is a fact, and no check fails for it. `check --live` lists the same counts as the finding `HELD_CALLS_REFUSED`.
- Worker states: `LIVE`, `DRAIN_REQUESTED`, `STOPPED`, `DECLARED_DEAD`.
- `app.ops.drainWorker(workerId, { reason })` asks a worker to finish its running work and claim nothing new. A run that it claimed and did not begin goes back to the queue. An attempt is released with no failure and no retry only when its body returns the `WORKER_DRAINING` stop request.
- `app.ops.checkLive()` runs the live checks (see `configs.md`). `app.ops.registeredWorkflow(name)` lists the registered versions of a workflow.

## Quarantine: a workflow run that cannot go on

The engine quarantines a workflow run when a replay differs from the record, a body threw an exception, a step input changed, a recorded value does not decode, or a wake-up crashed too many times.
A quarantined run is not failed. It waits for an operator. Read the reason, fix the cause, then command the run.

```ts
import { DurableRunRef } from "perennial-engine";

async function repairIfQuarantined(app: Perennial, run: DurableRunRef<unknown, unknown, unknown>): Promise<string> {
  const read = await app.state(run);

  switch (read.kind) {
    case "NOT_READ":
      return `not read: ${read.reason.code}`;
    case "FOUND":
      break;
    default:
      return read satisfies never;
  }

  const state = read.value.state;

  switch (state.kind) {
    case "QUARANTINED":
    case "QUARANTINED_WHILE_PAUSED": {
      const quarantine = state.quarantine;

      if (quarantine.reason !== "WORKFLOW_CODE_RAISED") {
        return `left alone: ${quarantine.reason} (${quarantine.detail})`;
      }

      const outcome = await app.unblock(run, { quarantine: quarantine.id, reason: "code fixed in the new deploy" });

      return `unblock: ${outcome.kind}`;
    }
    case "OPEN":
    case "PAUSED":
    case "ENDED":
      return "not quarantined";
    default:
      return state satisfies never;
  }
}
```

- `unblock` returns the run to the state that it had (running, paused or ending). A quarantine id never becomes current again: read the state again after a change.
- A run quarantined by `STEP_INPUT_CHANGED` can move to a version that matches. Record the move first with `app.moveToVersion(run, { version: 2, reason })`, then unblock the run with `app.unblock(run, { quarantine: quarantine.id, reason })`: the run has no wake-up until the unblock, and the next wake-up replays on the new version. A graph run has no version move.
- A cancel of a run that is quarantined while ending lifts the quarantine and keeps the end.
- Find them with `RunFilter.quarantinedWorkflowRuns({ workflow: "name" })`. Find them before a deploy with `app.ops.replayTest({ maxRuns })`.

## Web UI

`app.ops.webUi({ access, allowCommands: false })` gives a handler: `await webUi.handle({ method, path, headers, body, basePath: "/ops" })` gives `{ status, headers, body }`; leave out `basePath` at the root of an origin. Options of `webUi`: `traceLink` (from `TraceLink.parse("https://traces.example.com/{trace_id}")`: `OK`, or `ERR` with `TEXT_FORM_MALFORMED`) and `styleSheetUrl`. The page reads an event stream, and one request of it waits up to 20 s: set the idle limit of your server above that (`Bun.serve({ idleTimeout: 30, ... })`; the default of Bun is 10 s).
Call it from the request handler of your HTTP server. `allowCommands: false` is read only.
It needs an app from `Perennial.create`: the app of a test runtime has no web UI (a call is a defect).

- Reads are under `/api` (`/api/meta`, `/api/tasks`, `/api/workflows`, `/api/queues`, `/api/schedules`, `/api/quarantines`, ...). Pages take `size` and `after` in the query. A page gives `has_more` and `next_cursor`: pass `next_cursor` as `after`, and read on until `has_more` is `false`. A page of `/api/tasks` with `task_name` or `origin` looks at 10,000 runs at most, so it can hold fewer entries than `size`, or none, and still have a next page. The JSON writes a run id as `toText()` does (`tr_...`, `wr_...`), and a path takes that text or the UUID.
- `styleSheetUrl` is a path of your site, or an `http` or `https` URL whose host has only letters, digits, `.` and `-` (a name or an IPv4 address), with a port or none and no user name. A text that is empty, has a space at its start or end, a control character or a `\`, and every other URL, is a `PerennialDefect` at `webUi(...)`. The page loads styles, fonts and pictures only from its own origin and from the origin of that URL, and scripts only from its own origin. A frame on another origin is refused; a frame on the same origin works.
- `GET /metrics` of the web UI gives the fleet metrics (queue depth, live workers) for Prometheus. It needs the level `"VIEW"`: the rule must let the scraper in.
- A command (pause, resume, cancel, unblock, queue pause) is a `POST` that carries the header `x-perennial-intent: action`. Without it the request is refused before any command runs.
- `GET /api/health` answers 200 when each check is `PASSING` and 503 when one is `FAILING`, with the checks in the body: give it to an uptime checker, which needs the level `"VIEW"`. A 503 with no `checks` has another cause: the read failed, or the access rule could not decide.
- `access` is required. `WebAccess.checkedBy(rule)`: `rule` is async and gives `ok("NO_ACCESS")`, `ok("VIEW")` or `ok("VIEW_AND_COMMAND")`, or `err({ cause })` when it cannot decide (the caller gets 503, only the log gets the cause), for each read and command, from `request.headers` (lower-case names). `WebAccess.openToEveryCaller({ hosts })`: each caller that reaches the server, under these host names with no port; another host gets 421. Use it only for a server that checks its callers itself or that only trusted callers reach.
- An error that the rule throws makes `handle` reject. Catch it in your server and answer 500.
- A rule must read a credential (a cookie, a token). A rule that gives `"VIEW"` without one is an open door and must check `request.headers.get("host")`. A rule has no time limit of its own: set a request timeout in the server.
- A command needs `allowCommands: true` and the level `"VIEW_AND_COMMAND"`.

## Telemetry

`telemetry: { logs: "JSON", metrics: { port: 9464 }, otlpTraceEndpoint: "http://collector:4318/v1/traces" }` goes in `Perennial.create(..., { telemetry })`.
Logs are text by default. A worker and its child processes write the records of INFO and above to stderr, and a process that only sends writes WARNING and above. `configureLogging({ levels, sink })` sets other thresholds and a sink function; call it where the program loads. The metrics endpoint listens on `localhost` by default: only the same container or pod reaches it. For a Prometheus on another host or a Kubernetes `httpGet` probe (`/livez`, `/readyz`), give the host: `metrics: { port: 9464, host: "0.0.0.0" }`. The endpoint has no authentication. A task attempt runs inside a span; the `traceId` of a run is captured from the active OpenTelemetry span at the send (it needs the optional peer `@opentelemetry/api`).
The endpoint of each worker (`/metrics`) has the worker metrics, for example `perennial_task_attempts_total`, `perennial_tasks_not_shared` (tasks on test and tasks that run alone, by the label `placement`; take the maximum over the workers), `perennial_recovery_runs_waiting_for_partition` and `perennial_schedule_fires_deferred_total`. The fleet metrics are at `/metrics` of the web UI.
Alert rules for both are in `deploy/prometheus/perennial-alerts.yaml` of the repository. Remove `PerennialFleetSeriesAbsent` when you run no web UI. Each rule: https://suleymanozkeskin.github.io/perennial/observability/dashboards-and-alerts/ .
`app.ops.onNotice(handler)` and the feed carry run events for your own metrics. A handler sends its numbers out of its own process (see `Event feed`).

The metrics endpoint serves the metrics of Perennial only. A counter that a body changes stays in the memory of its child process: nothing exports it, and it is gone when the child ends. Three ways work:

1. Count ends. `perennial_task_attempts_total` has the labels `task`, `outcome` and `error_code`: declare an error code for each case that you want to count.
2. Count from the events: `onNotice` (best effort), or a reader of the feed (no event is missed).
3. Push from the child: set up a metrics client that sends its numbers out in `childProcessStart`. Each child is a source of its own, so give each one its own instance name. Bind no port there: a worker has more than one child. A child that ends can lose its last numbers. A body on a thread seat runs in a thread with modules of its own: it does not see what the hook set up.

## Run it on the test runtime

<!-- check: run runMonitoringExample -->
```ts
import assert from "node:assert/strict";

import { Definitions, RunDeadline, TestRuntime, WebAccess, defineDurableFunction, ignore } from "perennial-engine";
import type { WorkflowResult } from "perennial-engine";

const CODE = { broken: true };

const brokenFlow = defineDurableFunction({
  name: "broken_flow",
  version: 1,
  input: Job,
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
});

const brokenFlowBody = implement(brokenFlow, async (_ctx, input): Promise<WorkflowResult<number>> => {
  if (CODE.broken) {
    throw new Error("a bug of the body");
  }

  return ok(input.n);
});

export async function runMonitoringExample(url: string): Promise<void> {
  const definitions = Definitions({ tasks: [checkedJobBody], workflows: [brokenFlowBody] });
  const created = await TestRuntime.create(definitions, { url });

  assert.ok(created.kind === "OK", "test runtime refused");

  const runtime = created.value;

  try {
    const app = runtime.app;
    const sent = await app.send(checkedJob, { n: -1 });

    assert.ok(sent.kind === "SENT");
    ignore(await runtime.runUntilIdle({ maxItems: 50 }));

    const failed = await app.ops.listRuns(RunFilter.endedTaskRuns({ ends: NOT_COMPLETED_ENDS }), { pageSize: 10 });

    assert.ok(failed.kind === "FOUND");
    assert.deepEqual(
      failed.value.items.map((summary) => (summary.kind === "TASK" ? summary.runId.toText() : "")),
      [sent.run.id.toText()],
    );
    assert.match(runText(failed.value.items[0] as RunSummary), /^task checked_job /);
    assert.match(await describe(app, sent.run), /^checked_job ENDED FAILED on default /);
    assert.equal((await listFailed(app)).length, 1);

    const attempts = await app.attempts(sent.run);

    assert.ok(attempts.kind === "FOUND");
    assert.equal(attempts.value[0]?.text, "ENDED FAILED");

    assert.equal((await app.queues.pause("default", { reason: "deploy" })).kind, "APPLIED");

    const queue = await app.queues.state("default");

    assert.ok(queue.kind === "FOUND" && queue.value.state === "PAUSED");
    assert.equal((await app.queues.resume("default", { reason: "deploy done" })).kind, "APPLIED");

    assert.equal((await app.ops.health()).kind, "FOUND");
    assert.ok((await app.ops.checkLive()).kind !== "NOT_CHECKED");

    const drained = await drainFeed(app, undefined);

    assert.equal(drained.kind, "READ");

    // The feed from the oldest position holds the end of the run.
    const reader = await app.feed.register("replay", { start: "OLDEST", maxLag: Duration.hours(1) });

    assert.ok(reader.kind === "READER_REGISTERED");

    const fromStart = await app.feed.acknowledgeAndRead("replay", { acknowledgeTo: reader.position, maxWait: Duration.seconds(1) });

    assert.ok(fromStart.kind === "FEED_WINDOW" || fromStart.kind === "FEED_EMPTY");

    // A quarantine: the body threw. An operator fixes the code, then unblocks the run by its id.
    const started = await app.start(brokenFlow, { n: 5 });

    assert.ok(started.kind === "STARTED");
    ignore(await runtime.runUntilIdle({ maxItems: 50 }));

    const quarantined = await app.ops.listRuns(RunFilter.quarantinedWorkflowRuns({ workflow: "broken_flow" }), { pageSize: 10 });

    assert.ok(quarantined.kind === "FOUND");

    const row = quarantined.value.items[0];

    assert.ok(row?.kind === "WORKFLOW" && row.state.kind === "QUARANTINED");
    assert.equal(row.state.quarantine.reason, "WORKFLOW_CODE_RAISED");

    CODE.broken = false;
    assert.equal(await repairIfQuarantined(app, DurableRunRef.ofId(row.runId)), "unblock: APPLIED");
    ignore(await runtime.runUntilIdle({ maxItems: 50 }));

    const repaired = await app.wait(started.run, { maxWait: Duration.seconds(0) });

    assert.ok(repaired.kind === "COMPLETED" && repaired.value === 5);

    // The web UI answers a read. It needs an app from `Perennial.create`.
    const standalone = Perennial.create(definitions, { database: { url } });

    assert.ok(standalone.kind === "OK", "app refused");

    try {
      const webUi = standalone.value.ops.webUi({ access: WebAccess.openToEveryCaller({ hosts: ["localhost"] }), allowCommands: false });
      const meta = await webUi.handle({ method: "GET", path: "/api/meta", headers: new Map([["host", "localhost"]]), body: new Uint8Array(0) });

      assert.equal(meta.status, 200);
    } finally {
      await standalone.value.close();
    }
  } finally {
    await runtime.close();
  }
}
```
