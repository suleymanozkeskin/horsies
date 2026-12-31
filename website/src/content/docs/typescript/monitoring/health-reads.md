---
title: Health Reads
summary: Read the state of a run, a page of runs, a queue, the workers and the health checks of the cluster, the database time and the live check, and handle the Found and NOT_READ outcome of each read.
related: [monitoring-queries, web-ui-mount, event-handlers, ../../monitoring/worker-health, ../../workers/heartbeats-recovery]
tags: [typescript, monitoring, health, ops.health, ops.checkLive, ops.listRuns, app.state, databaseTime]
---

# Health Reads

A read returns an outcome. It does not throw for an expected failure. A read writes nothing, so a read that failed for a transient cause is safe to repeat.

| Call | Reads |
|------|-------|
| `app.state(run)` | The state of one task run or one workflow run. |
| `app.ops.listRuns(filter, { pageSize, after })` | One page of runs. |
| `app.ops.health()` | The workers and the nine health checks of the cluster. |
| `app.ops.databaseTime()` | The clock of the database. |
| `app.ops.checkLive()` | The live checks of this build against the database and its server settings. |
| `app.ops.replayTest({ maxRuns })` | Replays the active and paused runs of each durable function on this build, with no side effect. `maxRuns` is 1 to 1,000,000. |
| `app.queues.state(name)` | The state of one queue. |

`app.ops.drainWorker(worker, { reason })` is a command, not a read. It asks a worker on any host to drain: the worker takes no new work and lets running work finish.

The reads of runs, queues, limits and the feed are on [Monitoring Queries](/perennial/typescript/monitoring/monitoring-queries/). The reads of schedules are on [Schedule Config](/perennial/typescript/scheduling/schedule-config/).

## The Outcome of a Read

A read answers `{ kind: "FOUND", value }` or `{ kind: "NOT_READ", reason }`. Switch on `kind`. The default arm with `satisfies never` makes the compiler refuse a missing arm.

`reason` has a closed `kind`, a `code`, a `retry` and a `detail`. The `kind` is one of three classes, or the code of a named reason:

| `reason.kind` | `retry` | Meaning |
|---------------|---------|---------|
| `INVALID_CALL` | `AFTER_CALL_CHANGE` | An argument is wrong. `reason.field` names it. |
| `DEPLOY_ERROR` | `AFTER_DEPLOYMENT_CHANGE` | An operator fixes the cause: a missing schema, a dropped database, a refused login. |
| `TRANSIENT_ERROR` | `LATER` | The database did not answer in time. The same call later can work. |

A named reason has a `kind` that equals its `code`. `app.state` gives `RUN_NOT_FOUND`, `RUN_DROPPED_BY_RETENTION`, `RUN_DROPPED_OUTSIDE_RETENTION`, `RUN_NOT_FOUND_MAY_STILL_COMMIT` and `RUN_OF_ANOTHER_DEFINITION`. A `switch` on `reason.kind` that has only the three classes does not compile with `satisfies never`.

`checkLive` has its own outcome (`LIVE_CHECK_PASSED`, `LIVE_CHECK_REPORT`, `NOT_CHECKED`).

## The Program

`tasks.ts` has one task on a queue with a cap of 2 attempts at once:

```ts title="tasks.ts"
import { Cap, defineTask, Definitions, Duration, h, implement, ok, Queue, Retention, type TaskResult } from "perennial-engine";

export const REPORTS = Queue("reports", { priority: 40, cap: Cap.atMost(2) });

export const buildReport = defineTask({
  name: "build_report",
  input: h.object({ name: h.string(), seconds: h.int() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(60),
  queue: REPORTS,
  retention: Retention.days(1),
});

export const buildReportBody = implement(buildReport, async (_attempt, input): Promise<TaskResult<string>> => {
  await new Promise((resolve) => setTimeout(resolve, input.seconds * 1000));
  return ok(`report ${input.name}`);
});

export const definitions = Definitions({ tasks: [buildReportBody] });
```

`app.ts` is the module that `perennial worker` loads. It exports `definitions` and `app`:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "monitored-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export { definitions };
export const app = created.value;
```

`monitor.ts` sends four runs, waits, and reads. It builds an app with no `worker`, so it can send and read but cannot serve:

```ts title="monitor.ts"
import { Duration, Perennial, RunFilter } from "perennial-engine";

import { buildReport, definitions } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  const runs = [];
  for (const name of ["r0", "r1", "r2", "r3"]) {
    const sent = await app.send(buildReport, { name, seconds: 3 });
    if (sent.kind !== "SENT") throw new Error(`send did not commit: ${sent.kind}`);
    runs.push(sent.run);
  }
  await new Promise((resolve) => setTimeout(resolve, 1500));

  const state = await app.state(runs[0]!);
  if (state.kind === "FOUND") {
    console.log(`run ${runs[0]!.id.toText()}: ${state.value.state.text}, queue ${JSON.stringify(state.value.queue)}`);
  } else {
    throw new Error(`state not read: ${state.reason.code}`);
  }

  const queue = await app.queues.state("reports");
  if (queue.kind === "FOUND") {
    console.log(`queue reports: ${queue.value.state}, waiting ${queue.value.waiting}, claimed ${queue.value.claimed}`);
  } else {
    throw new Error(`queue not read: ${queue.reason.code}`);
  }

  const page = await app.ops.listRuns(RunFilter.openTaskRuns({ task: buildReport }), { pageSize: 50 });
  if (page.kind === "FOUND") {
    const codes = page.value.items.map((item) => item.state.text);
    console.log(`open build_report runs: ${page.value.items.length} (${codes.join(", ")})`);
  } else {
    throw new Error(`runs not read: ${page.reason.code}`);
  }

  const health = await app.ops.health();
  if (health.kind === "FOUND") {
    for (const worker of health.value.workers) {
      if (worker.kind === "WORKER_FACTS") {
        console.log(`worker ${worker.profile ?? "-"} ${worker.state}: seats ${worker.seatsBusy}/${worker.seatsTotal}, queues ${worker.queues.join(",")}`);
      } else {
        console.log(`worker ${worker.id.toText()} ${worker.state}: no snapshot yet`);
      }
    }
    for (const check of health.value.checks) {
      console.log(`check ${check.name}: ${check.status}`);
    }
  } else {
    throw new Error(`health not read: ${health.reason.code}`);
  }

  const time = await app.ops.databaseTime();
  if (time.kind === "FOUND") {
    const skewMilliseconds = Math.abs(Date.now() - time.value.toDate().getTime());
    console.log(`database clock within 5 s of this host: ${skewMilliseconds < 5000}`);
  }

  const live = await app.ops.checkLive();
  switch (live.kind) {
    case "LIVE_CHECK_PASSED":
      console.log("live check passed");
      break;
    case "LIVE_CHECK_REPORT":
      for (const problem of [...live.problems, ...live.findings]) {
        console.log(`live check ${problem.severity} ${problem.code}`);
      }
      break;
    case "NOT_CHECKED":
      console.log(`live check did not run: ${live.reason.code}`);
      break;
    default:
      live satisfies never;
  }

  const waited = await app.wait(runs[0]!, { maxWait: Duration.seconds(20) });
  console.log(`first run: ${waited.kind}`);
} finally {
  await app.close();
}
```

Start the worker, then run the script. The worker runs until it gets `SIGINT` or `SIGTERM`.

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial worker app.ts
```

```bash
bun monitor.ts
```

```text
run tr_...: OPEN RUNNING, queue {"kind":"ON_QUEUE","name":"reports"}
queue reports: CLAIMING, waiting 2, claimed 2
open build_report runs: 4 (OPEN WAITING, OPEN WAITING, OPEN RUNNING, OPEN RUNNING)
worker monitored-worker LIVE: seats 0/8, queues reports
check SCHEMA: PASSING
check FUTURE_ID_RANGES: PASSING
check FEED_READER_LAG: PASSING
check TASK_BODY_MISSING: PASSING
check FEED_SEQUENCER_LAG: PASSING
check PINNED_RANGES: PASSING
check ENDING_RUNS: PASSING
check UNSERVED_ROUTES: PASSING
check APP_DATABASE_RELAYS: PASSING
database clock within 5 s of this host: true
live check PROBLEM IDLE_TRANSACTION_TIMEOUT_OFF
live check FINDING SYNCHRONOUS_REPLICATION_OFF
first run: COMPLETED
```

- `app.state` gave `OPEN RUNNING` for the first run. The `text` of a state is `OPEN` and its code, or `ENDED` and its end.
- The queue `reports` has a cap of 2, so 2 attempts are claimed and 2 wait.
- The list shows the order of the page, not the order of the sends.
- A worker writes a snapshot every 30 seconds, so `seats` can lag behind the runs.
- The live check of the test database found two items. A `PROBLEM` needs a decision before a deploy. A `FINDING` is advice. The codes are in the `CheckProblemCode` type.

## `app.ops.listRuns`

`pageSize` is 1 to 1,000. A page has `items`, `nextPage` (absent on the last page) and `position` (the feed position of the snapshot). Pass `nextPage` as `after` for the next page. Go on until `nextPage` is absent. A cursor of one list is refused by another list.

`RunFilter` names the list. Each constructor takes one options object.

| Filter | Lists |
|--------|-------|
| `RunFilter.openTaskRuns({ task, states, before })` | The task runs that did not end, the runs of steps included. `states` is a list of `"WAITING"`, `"WAITS_FOR_WORKFLOW_RUN"`, `"CLAIMED"`, `"RUNNING"` and `"CANCELLING"`. |
| `RunFilter.endedTaskRuns({ task, ends, before })` | The task runs that ended. The runs of steps are left out: `stepsOf` lists them. |
| `RunFilter.openWorkflowRuns({ workflow, states, before })` | The workflow runs that did not end and are not quarantined, child runs included. `states` is a list of `"ACTIVE"`, `"PAUSED"` and `"ENDING"`. |
| `RunFilter.endedWorkflowRuns({ children, workflow, ends, before })` | The workflow runs that ended. `children` is needed: `"INCLUDED"` or `"LEFT_OUT"`. |
| `RunFilter.quarantinedWorkflowRuns({ workflow, reasons, before })` | The quarantined workflow runs, also the ones that were paused or ending, child runs included. |
| `RunFilter.childrenOf(run)`, `stepsOf(run)`, `rerunsOf(run)` | The children, the steps and the reruns of a run. |

`task` and `workflow` take a definition or a name. A workflow definition lists the runs of its version. A name lists the runs of every version.

An option that you leave out is every state, end or reason. An empty list does not type-check. `NOT_COMPLETED_ENDS` holds the three ends of a run that did not complete: `"FAILED"`, `"CANCELLED"` and `"DEADLINE_PASSED"`.

`before` holds only runs whose time is before it: the time of the id of an open run, the end of an ended run, and the start of the quarantine of a quarantined run. The lists of open runs come newest first, the lists of ended runs with the last end first.

No filter lists the open and the ended runs together. To see both, read the open list first and the ended list after it: a run that ends in between is in both lists, and none is missed. To follow every change, read the event feed.

A row holds the id of its run and its `form`. Make the ref from both, and act on it: no read for each run is needed.

```ts title="pause_listed.ts"
import { DurableRunRef, GraphRunRef, Perennial, RunFilter } from "perennial-engine";

export async function pauseListed(app: Perennial, workflow: string): Promise<void> {
  const listed = await app.ops.listRuns(RunFilter.openWorkflowRuns({ workflow }), { pageSize: 100 });
  if (listed.kind !== "FOUND") throw new Error(`list not read: ${listed.reason.code}`);

  for (const row of listed.value.items) {
    if (row.kind !== "WORKFLOW") continue;
    const run = row.form === "GRAPH" ? GraphRunRef.ofId(row.runId) : DurableRunRef.ofId(row.runId);
    const paused = await app.pause(run, { reason: "maintenance" });
    console.log(row.runId.toText(), paused.kind);
  }
}
```

`TaskRunRef.ofId(row.runId)` makes the ref of a task row. A ref from `ofId` leaves the values encoded. When you have the definition, `definition.ref(row.runId)` gives a typed ref.

## `app.ops.health()`

The report has `workers` and `checks`. A worker is `WORKER_FACTS` (a snapshot) or `WORKER_WITHOUT_SNAPSHOT` (registered, not yet reported and no snapshot yet; this covers its first boot until its partition coverage pass returns).

| Field of `WORKER_FACTS` | Meaning |
|-------------------------|---------|
| `id`, `profile`, `hostname`, `pid` | Who the worker is. `profile` is the `name` of the `Worker`. |
| `state` | `LIVE`, `DRAIN_REQUESTED`, `STOPPED` or `DECLARED_DEAD`. |
| `lastBeatAt`, `snapshotAt`, `startedAt` | The times of the last beat, the snapshot and the start. |
| `attemptsRunning`, `attemptsClaimed`, `wakeUpsRunning` | The work of the worker now. |
| `seatsBusy`, `seatsTotal`, `seatsDown`, `seatsIsolated`, `seatsSharedAsync`, `seatsSharedThread` | The seats of the worker. |
| `telemetryState` | `OFF`, `BINDING`, `SERVING` or `DOWN`: the state of the metrics endpoint. |
| `memoryBytes`, `childrenMemoryBytes`, `cpuMillicores`, `childrenCpuMillicores` | The memory and the CPU use of the worker process and of its children. Each can be absent. |
| `queues` | The queues that the worker claims from. |
| `tasksWithoutBody`, `tasksWithoutBodyCount` | Tasks that the worker released because it holds no body for them, and their count. |
| `childProcesses`, `childProcessCount` | One entry per child process: `pid`, `execution`, `state` (`SERVING`, `CLOSING`, `DRAINING` or `KILLED_EXIT_NOT_SEEN`), `occupants`, `stuck`, `drain`. `drain` is `NO_DRAIN_CLOCK` or `RUNNING` with `startedAt` and `deadline`: the time at which the worker kills the draining child at the latest. |
| `appDatabasesWithoutListen` | One entry for each app database whose relay should listen and has no `LISTEN`: its `name`, and `since`, the start of the worker or the time at which it lost the connection. The relay polls, and the worker tries the `LISTEN` again. |

The lists `tasksWithoutBody` and `childProcesses` hold up to 64 items each. The count fields hold the full number.

A check has a `name`, a `status` (`PASSING` or `FAILING`) and a `detail`. The report holds each check once, in a fixed order. Read a check by its `name`.

| Check | Fails when |
|-------|------------|
| `SCHEMA` | The schema of the database does not admit this build. A newer schema that still admits it passes. |
| `FUTURE_ID_RANGES` | A retention class has fewer id ranges ahead than it needs, or the partitions of a class that is kept forever do not exist yet. This is the readiness check for sends. |
| `FEED_READER_LAG` | A registered feed reader is close to the end of its `maxLag`. |
| `FEED_SEQUENCER_LAG` | An event group has waited for the sequencer of the event feed for 10 seconds or longer, as the health reads of this process saw it. The sequencer has stopped, or it moves the groups more slowly than they are written. The first health read of a process passes, because it has seen no group before. |
| `PINNED_RANGES` | Many id ranges are pinned by old open runs. |
| `TASK_BODY_MISSING` | A live worker released tasks because it holds no body for them. |
| `ENDING_RUNS` | A workflow run has been ending for 10 minutes, or the window of an end request passed 1 minute ago and the run is not ending yet. |
| `UNSERVED_ROUTES` | Due work waits on a queue and an execution mode that no live worker serves, or whose live workers have no seat in service. |
| `APP_DATABASE_RELAYS` | A relay of an app database on a live worker should listen and has no `LISTEN` now: it was never set up, or its connection was lost. The detail names the database and the time since when. The relay polls: it looks for held calls about every 5 seconds. While the app database does not answer, its held calls wait. |

`FUTURE_ID_RANGES` is the readiness check for sends. A send, a start or a fire by hand during a worker's first boot is refused with `ID_RANGE_NOT_OPEN` (a `TransientError` with retry `LATER`). The refusal clears when the worker's coverage pass ends; repeat the call after the check passes. Before any worker has registered its definitions, `FUTURE_ID_RANGES` passes with `0 classes have their ranges ahead`, a send is refused with `TASK_NOT_REGISTERED`, and a start with `WORKFLOW_VERSION_NOT_REGISTERED`. So a program that waits for its first worker waits for both: the entry of the worker is of kind `WORKER_FACTS`, and the check passes.

### Refused Held Calls

`refusedHeldCalls` counts the calls of `tx.afterCommit`, and of an app outbox, that were refused at their apply. The transaction of the caller committed, and the run was not made. `window` is how far back the counts go: 24 hours, or less when that time has more than 10,000 refusals. `byCode` has one entry for each refusal code, with `code` and `calls`, the most frequent first. It is a fact, and no check fails for it: a key conflict or a full run limit is a normal result of a call. A deploy code or an invalid call code needs a repair. The metric [`perennial.held_calls.refused`](/perennial/observability/metric-reference/#perennialheld_callsrefused) counts the same refusals.

## `app.ops.replayTest({ maxRuns })`

The call replays the active and paused runs of each durable function on this build. A run that is ending or quarantined is not tested and is in no count. The replay has no side effect and runs no step. A run whose next inline or database step has no body in this build is a problem. The call answers:

| Outcome | Meaning |
|---------|---------|
| `REPLAY_CLEAN` | Every tested run replays with no problem. `report` has `tested`, `notTested` and `couldNotTest`. |
| `REPLAY_FOUND_PROBLEMS` | This build would quarantine open runs. `groups` lists them by version, step and reason. This outcome wins over `REPLAY_INCOMPLETE`. |
| `REPLAY_INCOMPLETE` | No problem found, but some runs could not be tested, or were above `maxRuns`. |
| `NOT_TESTED` | The test did not run. `reason` says why. |

## `app.ops.drainWorker(worker, { reason })`

The call asks the worker to drain. `reason` is a text of 1 to 1,024 UTF-8 bytes. It answers `APPLIED`, `ALREADY_IN_TARGET_STATE`, `NOT_APPLIED` or `MAYBE_APPLIED`. After `MAYBE_APPLIED`, make the same call again (see [The Same Call Again](/perennial/tasks/errors/#the-same-call-again)). `NOT_APPLIED` has the reason `WORKER_NOT_FOUND`, `WORKER_ALREADY_DECLARED_DEAD` or a call fault.

## `app.ops.checkLive()`

`checkLive` checks this build against the database: the schema, the server settings and the registered definitions. It returns `LIVE_CHECK_PASSED`, `LIVE_CHECK_REPORT` with the lists `problems` and `findings`, or `NOT_CHECKED` with a `reason`. The command `perennial check app.ts --live` runs it. See [CLI Reference](/perennial/typescript/cli/).

## A Read That Did Not Read

A read of a database that does not exist gives `NOT_READ` with a `DEPLOY_ERROR`:

```ts title="not-read.ts"
import { Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: "postgresql://postgres:postgres@localhost:5432/no_such_database" },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  const health = await app.ops.health();
  if (health.kind === "NOT_READ") {
    console.log(`${health.reason.kind} ${health.reason.code} retry=${health.reason.retry}`);
  }
} finally {
  await app.close();
}
```

```text
DEPLOY_ERROR DATABASE_DROPPED retry=AFTER_DEPLOYMENT_CHANGE
```
