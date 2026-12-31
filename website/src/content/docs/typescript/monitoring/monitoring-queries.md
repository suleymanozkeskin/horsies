---
title: Monitoring Queries
summary: Read runs, workflow state, published values, queues, run limits and the event feed with the reads of the app, and change a run or a queue with the operator commands cancel, pause, resume, unblock, fail, requestEnd and moveToVersion.
related: [health-reads, event-handlers, web-ui-mount, ../../monitoring/action-semantics, ../../monitoring/web-ui-overview]
tags: [typescript, monitoring, app.state, app.published, ops.listRuns, queues, limits, feed, cancel, pause, resume, fail, requestEnd, moveToVersion]
---

# Monitoring Queries

The app reads the state of runs and queues, and changes them with operator commands. A read writes nothing. A command sets a state, so the same command again is safe after a lost reply.

Each call returns an outcome. It does not throw for an expected failure. See [Health Reads](/perennial/typescript/monitoring/health-reads/) for the outcome `FOUND` / `NOT_READ` and its `reason`.

## The Program

`tasks.ts` has a task with a published value, a durable function that waits for a signal, and a graph of two tasks. The queue `reports` has a cap of 2:

```ts title="tasks.ts"
import {
  AllOf,
  Cap,
  defineDurableFunction,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  RunDeadline,
  type TaskResult,
  type WorkflowContext,
  type WorkflowResult,
} from "perennial-engine";

export const REPORTS = Queue("reports", { priority: 40, cap: Cap.atMost(2) });

export const PROGRESS = definePublishedValue({ name: "progress", value: h.string() });

export const buildReport = defineTask({
  name: "build_report",
  input: h.object({ name: h.string(), seconds: h.int() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(60),
  queue: REPORTS,
  retention: Retention.days(1),
  published: [PROGRESS],
});

export const buildReportBody = implement(buildReport, async (attempt, input): Promise<TaskResult<string>> => {
  await attempt.publish(PROGRESS, `started ${input.name}`);
  const endsAt = Date.now() + input.seconds * 1000;
  while (Date.now() < endsAt) {
    // A stop request (a cancel, a fail, a drain) is answered at the next check.
    const stop = attempt.stopRequest();
    if (stop.kind === "STOP_REQUESTED") return stop;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return ok(`report ${input.name}`);
});

export const APPROVAL = defineSignal({
  name: "approval",
  payload: h.object({ by: h.string() }),
  bufferLimit: 10,
});

export const STAGE = definePublishedValue({ name: "stage", value: h.string() });

function approveReportDeclaration(version: number) {
  return {
    name: "approve_report",
    version,
    input: h.object({ name: h.string() }),
    output: h.string(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(Duration.hours(1)),
    retention: Retention.days(1),
    signals: [APPROVAL],
    published: [STAGE],
  } as const;
}

export const approveReport = defineDurableFunction(approveReportDeclaration(1));
export const approveReportV2 = defineDurableFunction(approveReportDeclaration(2));

async function approve(
  ctx: WorkflowContext,
  input: { readonly name: string },
): Promise<WorkflowResult<string, never>> {
  await ctx.publish(STAGE, "BUILDING");
  const built = await ctx.runStep(buildReport, { name: input.name, seconds: 1 });
  if (built.kind !== "COMPLETED") return built;
  await ctx.publish(STAGE, "AWAITING_APPROVAL");
  const arrival = await ctx.wait(APPROVAL.arrival(), { until: Duration.minutes(30) });
  if (arrival.kind === "TIME_REACHED") return ok("not approved");
  await ctx.publish(STAGE, "APPROVED");
  return ok(`${built.value} approved by ${arrival.payload.by}`);
}

export const approveReportBody = implement(approveReport, approve);
export const approveReportV2Body = implement(approveReportV2, approve);

export const reportBatch = defineGraph({
  name: "report_batch",
  version: 1,
  input: h.object({ names: h.array(h.string()), seconds: h.int() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
});

export const reportBatchBody = implement(reportBatch, {
  checkInputs: [{ names: ["a", "b"], seconds: 1 }],
  build(g, input) {
    const nodes = input.names.map((name, i) => g.task(`report_${i}`, buildReport, { name, seconds: input.seconds }));
    const [first, ...rest] = nodes;
    const last = nodes[nodes.length - 1];
    if (first === undefined || last === undefined) throw new Error("names is empty");
    return g.end({ output: last, completesWhen: AllOf([first, ...rest]) });
  },
});

export const definitions = Definitions({
  tasks: [buildReportBody],
  workflows: [approveReportBody, approveReportV2Body, reportBatchBody],
});
```

`app.ts` is the module that `perennial worker` loads:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "monitored-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    workflows: { wakeUpCrashLimit: 3 },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export { definitions };
export const app = created.value;
```

Start the worker in one terminal:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial worker app.ts
```

## Reads

`reads.ts` starts a durable run, a graph run and a task run, and reads them:

```ts title="reads.ts"
import { Duration, Perennial, RunFilter } from "perennial-engine";

import { approveReport, buildReport, definitions, PROGRESS, reportBatch, STAGE } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

function pause(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

try {
  // Register the reader first: it sees every event after its start position.
  const registered = await app.feed.register("docs-reader", { start: "NOW", maxLag: Duration.hours(1) });
  if (registered.kind !== "READER_REGISTERED") throw new Error(`register: ${registered.kind}`);

  const durable = await app.start(approveReport, { name: "q3" });
  const graph = await app.start(reportBatch, { names: ["a", "b"], seconds: 1 });
  const task = await app.send(buildReport, { name: "slow", seconds: 4 });
  if (durable.kind !== "STARTED" || graph.kind !== "STARTED" || task.kind !== "SENT") throw new Error("start refused");
  await pause(3500);

  // One state read per run. A workflow state lists the commands that its state allows now.
  const durableState = await app.state(durable.run);
  if (durableState.kind === "FOUND") {
    const commands = [...durableState.value.allowedCommands].join(" ");
    console.log(`${durableState.value.workflowName}: ${durableState.value.state.text}, ${durableState.value.form}, allows ${commands}`);
  }
  const graphState = await app.state(graph.run);
  if (graphState.kind === "FOUND") {
    console.log(`${graphState.value.workflowName}: ${graphState.value.state.text}, ${graphState.value.form}`);
  }

  // The latest published value of a run, or the fact that it has none yet.
  const stage = await app.published(durable.run, STAGE);
  console.log(stage.kind === "PUBLISHED" ? `stage: ${stage.value}` : `stage: ${stage.kind}`);
  const progress = await app.published(task.run, PROGRESS);
  console.log(progress.kind === "PUBLISHED" ? `progress: ${progress.value}` : `progress: ${progress.kind}`);

  // Lists: the open workflow runs, and the task runs that are the steps of the graph run.
  const workflows = await app.ops.listRuns(RunFilter.openWorkflowRuns(), { pageSize: 10 });
  if (workflows.kind === "FOUND") {
    for (const item of workflows.value.items) {
      console.log(`list: ${item.kind} ${item.name} ${item.state.text}`);
    }
  }
  const steps = await app.ops.listRuns(RunFilter.stepsOf(graph.run), { pageSize: 10 });
  if (steps.kind === "FOUND") {
    console.log(`steps of ${graphState.kind === "FOUND" ? graphState.value.workflowName : "?"}: ${steps.value.items.length}`);
  }

  // The versions of a workflow that the workers registered.
  const registeredVersions = await app.ops.registeredWorkflow("approve_report");
  if (registeredVersions.kind === "FOUND") {
    for (const version of registeredVersions.value.versions) {
      console.log(`registered: approve_report v${version.version} on ${version.queue} (${version.execution})`);
    }
  }

  // The feed: the events after the position of the reader.
  const window = await app.feed.acknowledgeAndRead("docs-reader", { acknowledgeTo: registered.position, maxWait: Duration.seconds(2) });
  if (window.kind === "FEED_WINDOW") {
    const kinds = new Set(window.events.map((item) => item.event.kind));
    console.log(`feed kinds: ${[...kinds].sort().join(", ")}`);
  }
  await app.feed.unregister("docs-reader");

  await app.wait(task.run, { maxWait: Duration.seconds(10) });
} finally {
  await app.close();
}
```

```bash
bun reads.ts
```

```text
approve_report: OPEN ACTIVE, DURABLE_FUNCTION, allows PAUSE FAIL CANCEL REQUEST_END MOVE_TO_VERSION
report_batch: ENDED COMPLETED, GRAPH
stage: AWAITING_APPROVAL
progress: started slow
list: WORKFLOW approve_report OPEN ACTIVE
steps of report_batch: 2
registered: approve_report v1 on default (SHARED_ASYNC)
registered: approve_report v2 on default (SHARED_ASYNC)
feed kinds: STEP_RECORDED_EVENT, TASK_RUN_ENDED_EVENT, TASK_RUN_SENT_EVENT, WAKE_UP_ENDED_EVENT, WORKFLOW_RUN_ENDED_EVENT, WORKFLOW_RUN_STARTED_EVENT
```

| Call | Reads |
|------|-------|
| `app.state(run)` | A `TaskRunFacts` or a `WorkflowRunFacts`. The workflow state has `allowedCommands`: the commands that its state allows now. |
| `app.published(run, value)` | The latest value that the run published: `PUBLISHED` with `value`, or `NOT_PUBLISHED_YET`. Not having a value yet is a fact, not a failure. |
| `app.ops.listRuns(filter, { pageSize, after })` | One page of runs. See [Health Reads](/perennial/typescript/monitoring/health-reads/#appopslistruns) for the filters. |
| `app.ops.registeredWorkflow(name)` | The versions of a workflow that workers registered, with queue and execution mode. |
| `app.runForKey(definition, key)` | The run that an idempotency key names. |
| `app.queues.state(name)` | `CLAIMING` or `PAUSED`, with the counts `waiting` and `claimed`. |
| `app.limits.state(name)`, `app.limits.listRuns(name, ...)` | The live bound of a run limit, and the runs that hold or wait for a place. |
| `app.endHooks(run)` | The runs that the end hooks of a workflow run started. `app.endHooks(run, { step })` and `app.endHooks(run, { node })` read one step or one node. |
| `app.workflowRun(id)` | The ref of a workflow run of either form, from its id, with its values left encoded. |
| `app.feed.*` | The event feed. See below. |

A run declares each published value in `published`. The task body publishes with `attempt.publish`. A durable body publishes with `ctx.publish`.

## The Event Feed

The feed holds the events of every run in the order of the transactions. A reader has a name and a position.

- `feed.register(name, { start, maxLag })` creates a durable reader. `start` is `"NOW"`, `"OLDEST"` or a `FeedPosition`. `maxLag` is at least 1 minute: the feed keeps the unread events of the reader for that long.
- `feed.acknowledgeAndRead(name, { acknowledgeTo, maxWait })` acknowledges every event up to `acknowledgeTo`. Then it returns up to 1,000 events after it, or waits up to `maxWait`. `maxWait` can be zero: the read then gives what is there now.
- `feed.unregister(name)` removes the reader.
- `feed.currentPosition()` reads the end of the feed.

A reader that saves the position of its last event and restarts from it loses no event and sees none twice. A reader that is behind by more than `maxLag` gets `NOT_READ` with the reason `FEED_GAP` from `feed.acknowledgeAndRead`. The check `FEED_READER_LAG` of `app.ops.health()` warns before that.

`feed.acknowledgeAndRead` returns `FEED_WINDOW` (with `events` and `lastPosition`), `FEED_EMPTY`, `NOT_READ` or `MAYBE_ACKNOWLEDGED`. The event kinds are listed on [Event Handlers](/perennial/typescript/monitoring/event-handlers/).

## Operator Commands

A command takes the run and a `reason` text (1 to 1,024 bytes). The reason is stored with the command.

| Command | Target | What it does |
|---------|--------|--------------|
| `app.cancel(taskRun, { reason, scope })` | Task run | `scope` is `STOP_IF_RUNNING` or `ONLY_IF_NOT_RUNNING`. The run ends `CANCELLED`. |
| `app.cancel(workflowRun, { reason, runningSteps })` | Workflow run | Ends the run `CANCELLED`. |
| `app.pause(workflowRun, { reason })` | Workflow run | Nothing new starts. Running work finishes. |
| `app.resume(workflowRun, { reason })` | Workflow run | Starts the run again. |
| `app.fail(workflowRun, { reason, runningSteps })` | Workflow run | Ends the run `FAILED` and cancels its open steps. |
| `app.unblock(workflowRun, { reason, quarantine })` | Workflow run | Lets a quarantined run go on after its cause is fixed. `quarantine` is its current `QuarantineId`. |
| `app.requestEnd(durableRun, { reason, window })` | Durable run | Delivers the end request once. A run still open after `window` ends cancelled. A graph takes no end request. |
| `app.moveToVersion(durableRun, { reason, version })` | Durable run | Moves an open run to another registered version. The next wake-up checks the move by replay. A run quarantined while it ran or while it was paused has no wake-up until you unblock it: move it first, then call `app.unblock`. A run quarantined while ending (`QUARANTINED_WHILE_ENDING`) takes no move: the move gives `NOT_APPLIED` with `COMMAND_NOT_ALLOWED_IN_STATE`. |
| `app.queues.pause(name, { reason })`, `app.queues.resume(name, { reason })` | Queue | No new claims from the queue. Running attempts go on. |
| `app.tasks.runAlone(name, { reason })`, `app.tasks.shareAgain(name, { reason })` | Task | Each new attempt of the task runs alone, or shares a child process again. `app.tasks.state(name)` reads it. |
| `app.limits.setMaxOpen(name, { reason, maxOpen })` | Run limit | Changes the live bound. |

`runningSteps` is `STOP_RUNNING_STEPS` or `LET_RUNNING_STEPS_FINISH`. Waiting and claimed steps are always cancelled.

A command returns `APPLIED`, `ALREADY_IN_TARGET_STATE`, `NOT_APPLIED` with a `reason`, or `MAYBE_APPLIED`. Three commands have their own outcome for a command that happened: `requestEnd` gives `END_REQUEST_RECORDED` (or `EARLIER_END_REQUEST_KEPT` when a request is open), `moveToVersion` gives `VERSION_MOVE_RECORDED`, and `limits.setMaxOpen` gives `MAX_OPEN_CHANGED`. The reason `RUN_ALREADY_ENDED` has the retry value `NEVER`. After `MAYBE_APPLIED`, send the same command again. Its answer shows the state: `ALREADY_IN_TARGET_STATE` (for example, after a second `pause`), or `NOT_APPLIED` with the state that the command asked for (`RUN_ALREADY_ENDED` after a cancel, `NOT_QUARANTINED` after an unblock, `SCHEDULE_WAS_REMOVED` after a remove). `app.repeat` does not take a `MAYBE_APPLIED`. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).

`commands.ts` starts two durable runs, a graph run with two tasks of 3 seconds, and one slow task. It changes each of them:

```ts title="commands.ts"
import { Duration, Perennial } from "perennial-engine";

import { approveReport, buildReport, definitions, reportBatch } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

/** The kind of an outcome, with the code of its reason when it has one. */
function describe(outcome: { readonly kind: string; readonly reason?: { readonly code: string } }): string {
  return outcome.reason === undefined ? outcome.kind : `${outcome.kind} (${outcome.reason.code})`;
}

/** The kind of the end of a wait, with the kind and the code of its reason when it has one. */
function endText(ended: {
  readonly kind: string;
  readonly reason?: { readonly kind: string; readonly code: string };
}): string {
  return ended.reason === undefined ? ended.kind : `${ended.kind} (${ended.reason.kind} ${ended.reason.code})`;
}

function pause(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

try {
  const first = await app.start(approveReport, { name: "first" });
  const second = await app.start(approveReport, { name: "second" });
  const graph = await app.start(reportBatch, { names: ["a", "b"], seconds: 3 });
  const task = await app.send(buildReport, { name: "slow", seconds: 30 });
  if (first.kind !== "STARTED" || second.kind !== "STARTED" || graph.kind !== "STARTED" || task.kind !== "SENT") {
    throw new Error("a start or a send did not commit");
  }
  await pause(2500);

  // Pause: nothing new starts. A second pause finds the run in the target state.
  console.log(`pause:         ${describe(await app.pause(first.run, { reason: "docs: hold" }))}`);
  console.log(`pause again:   ${describe(await app.pause(first.run, { reason: "docs: hold" }))}`);
  const paused = await app.state(first.run);
  if (paused.kind === "FOUND") console.log(`state:         ${paused.value.state.text}`);
  console.log(`resume:        ${describe(await app.resume(first.run, { reason: "docs: go on" }))}`);

  // Cancel a graph run and let its running steps finish.
  console.log(`cancel graph:  ${describe(await app.cancel(graph.run, { reason: "docs: not needed", runningSteps: "LET_RUNNING_STEPS_FINISH" }))}`);
  console.log(`graph ended:   ${endText(await app.wait(graph.run, { maxWait: Duration.seconds(15) }))}`);

  // Fail a durable run that waits for a signal: it ends FAILED at once.
  console.log(`fail:          ${describe(await app.fail(first.run, { reason: "docs: bad input", runningSteps: "STOP_RUNNING_STEPS" }))}`);
  console.log(`first ended:   ${endText(await app.wait(first.run, { maxWait: Duration.seconds(10) }))}`);

  // Ask a durable run to end: the code can answer in the window, else the run ends cancelled.
  console.log(`request end:   ${describe(await app.requestEnd(second.run, { reason: "docs: wind down", window: Duration.seconds(3) }))}`);
  console.log(`second ended:  ${endText(await app.wait(second.run, { maxWait: Duration.seconds(15) }))}`);

  // Cancel a running task run: the body gets a stop request, and the run ends CANCELLED.
  console.log(`cancel task:   ${describe(await app.cancel(task.run, { reason: "docs: stop", scope: "STOP_IF_RUNNING" }))}`);
  console.log(`cancel again:  ${describe(await app.cancel(task.run, { reason: "docs: stop", scope: "STOP_IF_RUNNING" }))}`);
  console.log(`task ended:    ${endText(await app.wait(task.run, { maxWait: Duration.seconds(10) }))}`);

  // Pause a queue: no new claims. Running attempts go on.
  console.log(`queue pause:   ${describe(await app.queues.pause("reports", { reason: "docs: drain" }))}`);
  const queue = await app.queues.state("reports");
  if (queue.kind === "FOUND") console.log(`queue state:   ${queue.value.state}`);
  console.log(`queue resume:  ${describe(await app.queues.resume("reports", { reason: "docs: done" }))}`);
} finally {
  await app.close();
}
```

```bash
bun commands.ts
```

```text
pause:         APPLIED
pause again:   ALREADY_IN_TARGET_STATE
state:         PAUSED OPERATOR
resume:        APPLIED
cancel graph:  APPLIED
graph ended:   NOT_COMPLETED (CANCELLED CANCELLED_BY_OPERATOR)
fail:          APPLIED
first ended:   NOT_COMPLETED (BUILT_IN_FAILURE FAILED_BY_OPERATOR)
request end:   END_REQUEST_RECORDED
second ended:  NOT_COMPLETED (CANCELLED END_WINDOW_PASSED)
cancel task:   APPLIED
cancel again:  ALREADY_IN_TARGET_STATE
task ended:    NOT_COMPLETED (CANCELLED TASK_RUN_CANCELLED_BY_OPERATOR)
queue pause:   APPLIED
queue state:   PAUSED
queue resume:  APPLIED
```

- The second pause finds the run paused and answers `ALREADY_IN_TARGET_STATE`.
- `cancel` of a graph run with `LET_RUNNING_STEPS_FINISH` ends the run `CANCELLED` after its running steps end.
- `fail` of a durable run that waits for a signal ends it `FAILED` with the cause `FAILED_BY_OPERATOR`. The `kind` of the end reason is `BUILT_IN_FAILURE`.
- The durable body does not handle the end request, so the run ends cancelled with `END_WINDOW_PASSED` when the window of 3 seconds passes.
- The second cancel of the task finds the cancel recorded and answers `ALREADY_IN_TARGET_STATE`. The body of the task checks `attempt.stopRequest()` and returns the stop request, so the run ends `CANCELLED`.

### Unblock and Move a Run

`moveToVersion` needs a version that a worker registered. `tasks.ts` declares `approve_report` in versions 1 and 2, and the worker serves both. `operate.ts` starts a run of version 1, moves it to version 2, signals it, and waits. After a move, make a new ref from the definition of the target version:

```ts title="operate.ts"
import { Duration, Perennial } from "perennial-engine";

import { APPROVAL, approveReport, approveReportV2, definitions } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  const started = await app.start(approveReport, { name: "q4" });
  if (started.kind !== "STARTED") throw new Error(`start: ${started.kind}`);
  await new Promise((resolve) => setTimeout(resolve, 3000));

  // Move the open run from version 1 to version 2. The workers registered both versions.
  const moved = await app.moveToVersion(started.run, { reason: "docs: roll forward", version: 2 });
  console.log(`move: ${moved.kind}`);

  // After a move, make a new ref from the definition of the target version.
  const version2 = approveReportV2.ref(started.run.id);
  const signaled = await app.signal(version2, APPROVAL, { by: "ops" });
  console.log(`signal: ${signaled.kind}`);

  const ended = await app.wait(version2, { maxWait: Duration.seconds(15) });
  console.log(ended.kind === "COMPLETED" ? `ended: ${ended.value}` : `ended: ${ended.kind}`);
} finally {
  await app.close();
}
```

```bash
bun operate.ts
```

```text
move: VERSION_MOVE_RECORDED
signal: SIGNALED
ended: report q4 approved by ops
```

`unblock` needs a quarantined run. A quarantined run has a `QuarantineId` in its state and in the event `WORKFLOW_RUN_QUARANTINED_EVENT`. Pass it as `quarantine`; a quarantine that is not the current one is refused with `QUARANTINE_NOT_CURRENT`.

A move that would change the run limit of the run, or drop a buffered signal that the target version does not declare, is refused with `VERSION_MOVE_CHANGES_RUN_LIMIT` or `VERSION_MOVE_DROPS_BUFFERED_SIGNAL`.
