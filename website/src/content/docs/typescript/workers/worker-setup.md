---
title: Worker Setup
summary: Describe a worker with Worker, give it shared and isolated child process groups, a workflow policy and timing settings, run it with the Perennial command, and read how it stops.
related: [thread-seats, ../configuration/app-config, ../quick-start/getting-started, ../cli, ../../workers/heartbeats-recovery, ../../workers/worker-architecture]
tags: [typescript, worker, Worker, sharedAsync, isolated, workflows, heartbeat, perennial worker]
---

# Worker Setup

A `Worker` describes what one process runs when it serves. The process is a parent with child processes. The parent claims runs, sends a heartbeat and watches the children. The children run the bodies. See [Worker Architecture](/perennial/workers/worker-architecture/) for the model.

## A Worker with Both Groups

`tasks.ts`:

```ts title="tasks.ts"
import { defineDurableFunction, defineTask, Definitions, Duration, h, implement, ok, Retention, RunDeadline, type TaskResult, type WorkflowResult } from "perennial-engine";

export const shout = defineTask({
  name: "shout",
  input: h.object({ text: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

export const thumbnail = defineTask({
  name: "thumbnail",
  input: h.object({ image: h.string() }),
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

export const publish = defineDurableFunction({
  name: "publish",
  version: 1,
  input: h.object({ text: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

export const definitions = Definitions({
  tasks: [
    implement(shout, async (_attempt, input): Promise<TaskResult<string>> => ok(input.text.toUpperCase())),
    implement(thumbnail, async (_attempt, input): Promise<TaskResult<string>> => ok(`thumb:${input.image}`)),
  ],
  workflows: [
    implement(publish, async (ctx, input): Promise<WorkflowResult<string, never>> => {
      const shouted = await ctx.runStep(shout, { text: input.text });
      return shouted.kind === "COMPLETED" ? ok(shouted.value) : ok("shout failed");
    }),
  ],
});
```

`app.ts`:

```ts title="app.ts"
import { Duration, Perennial, type Worker } from "perennial-engine";
import { definitions } from "./tasks.ts";

export const WORKER: Worker = {
  name: "media-worker",
  // Shared child processes: 2 processes with 8 async seats each.
  sharedAsync: { count: 2, seatsPerProcess: 8, maxDrainTime: Duration.seconds(20), recycleAfterCount: 10_000 },
  // Isolated child processes: 2, one run each at a time.
  isolated: { count: 2, recycleAfterCount: 500 },
  // Required because the definitions hold a workflow.
  workflows: { wakeUpCrashLimit: 3, wakeUpTimeLimit: Duration.seconds(60) },
  claimLease: Duration.seconds(60),
  beatInterval: Duration.seconds(10),
  selfStopAfter: Duration.seconds(120),
  livenessMargin: Duration.seconds(30),
  shutdownWaitLimit: Duration.seconds(60),
  parentCpu: "SHARED",
};

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: WORKER,
});
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}

export { definitions };
export const app = created.value;
```

Run it:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial check app.ts
perennial worker app.ts
```

`producer.ts` sends one task of each mode and starts one durable function. In a second terminal:

```ts title="producer.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions, publish, shout, thumbnail } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}
const app = created.value;

try {
  const sentShout = await app.send(shout, { text: "hello" });
  const sentThumb = await app.send(thumbnail, { image: "a.png" });
  const startedFlow = await app.start(publish, { text: "from a workflow" });
  if (sentShout.kind !== "SENT" || sentThumb.kind !== "SENT" || startedFlow.kind !== "STARTED") {
    throw new Error("a call did not commit");
  }
  const maxWait = { maxWait: Duration.seconds(30) };
  const results = [
    await app.wait(sentShout.run, maxWait),
    await app.wait(sentThumb.run, maxWait),
    await app.wait(startedFlow.run, maxWait),
  ];
  for (const result of results) {
    console.log(result.kind === "COMPLETED" ? result.value : result.kind);
  }
} finally {
  await app.close();
}
```

```bash
bun producer.ts
```

```text
HELLO
thumb:a.png
FROM A WORKFLOW
```

## `Worker`

| Field | Meaning |
|-------|---------|
| `name` | The name of the worker. Required. It is a free text of 1 to 255 bytes with no control character, such as a line feed. `Perennial.create` refuses another length with `NAME_INVALID` and a control character with `NAME_TEXT_INVALID`. |
| `sharedAsync` | A group of shared child processes with async seats. |
| `sharedThread` | A group of shared child processes with thread seats. It serves `execution: "SHARED_THREAD"` tasks. See [Execution Modes](/perennial/typescript/workers/thread-seats/). |
| `isolated` | A group of isolated child processes. |
| `workflows` | The policy for workflow wake-ups. Required when the definitions hold a graph or a durable function. |
| `prefetchBuffer` | Attempts claimed ahead of free seats. Absent: no prefetch. Not allowed with a `clusterCap`. |
| `childProcessStart` | `{ run, maxDuration }`. `run` runs once in each new child process before any work. A `run` that rejects, or that runs longer than `maxDuration`, fails the child start (`CHILD_START_HOOK_FAILED`): the worker refuses to start, and a running worker stops. |
| `claimLease` | How long a claimed attempt belongs to this worker before recovery (1 second to 1 hour, default 60 seconds). |
| `beatInterval` | How often the worker sends a heartbeat (1 second to 2 minutes, default 30 seconds). |
| `selfStopAfter` | How long after the send of the last confirmed heartbeat the worker stops itself (2 seconds to 1 hour, default 120 seconds). It must be longer than `beatInterval`. |
| `livenessMargin` | A part of the time that other workers wait before they declare this worker dead: `selfStopAfter + beatInterval + 5 seconds + livenessMargin` (1 second to 10 minutes, default 30 seconds). |
| `shutdownWaitLimit` | The longest wait for running work at a stop or a drain (1 second to 1 hour, default 300 seconds). |
| `parentCpu` | `"SHARED"` (default) or `"OWN_CORE"`. `"OWN_CORE"` gives the parent process a CPU core of its own on Linux. |

The cluster settings are not part of `Worker`. Give them in `Definitions({ cluster })`. See [App Config](/perennial/typescript/configuration/app-config/#cluster-settings).

A worker needs at least one group. `Perennial.create` refuses a worker with none: `WORKER_HAS_NO_CHILD_PROCESSES`.

## Child Process Groups

| Group | Fields |
|-------|--------|
| `sharedAsync` | `count` (1 to 1,024), `seatsPerProcess` (1 to 1,000), `maxDrainTime`, `databaseStepConnections`, `recycleAfterCount`, `recycleAboveMemoryBytes` |
| `sharedThread` | `count` (1 to 1,024), `seatsPerProcess` (1 to 256), `maxDrainTime`, `databaseStepConnections`, `recycleAfterCount`, `recycleAboveMemoryBytes` |
| `isolated` | `count` (1 to 1,024), `recycleAfterCount`, `recycleAboveMemoryBytes` |

- `count`, `seatsPerProcess` and `maxDrainTime` are required for a shared group. The capacity of a worker is always explicit.
- `maxDrainTime` bounds a child with a stuck run (a body that did not stop after its timeout). The child takes no new run, and the worker kills it this time later at the latest. The stuck run ends `TASK_STUCK`, and the other runs of the child end `NEIGHBOUR_STUCK`. At a stop of the worker, `shutdownWaitLimit` counts, not this time.
- The retry of a stuck attempt, and of an attempt that was lost with its shared child process, runs in an isolated child process. With the default `suspectedTasks`, the test attempts of a suspected task and each attempt of a task that runs alone go there too. A worker with shared groups only starts one isolated child for it, in the place of one shared seat. A worker with no `isolated` group logs one warning at its start when a task that it serves has such a retry policy.
- `databaseStepConnections` gives each child that many pooled connections for database steps. Not set, when a workflow of the kind of the group runs a database step: a shared async child has one for each 10 seats, at least 2 and at most 40, and never more than `poolSize`; a shared thread child has as many as its pool for wake-ups. 0 disables database steps, and `Perennial.create` refuses a workflow that runs one on the group with `WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`.
- `recycleAfterCount` and `recycleAboveMemoryBytes` retire a child after that many attempts, or above that resident memory. Absent: no recycle for that reason.

The seats of a worker are `count * seatsPerProcess` for a shared group, and `count` for the isolated group. A worker with no isolated group can start one isolated child for work that must run alone: the retry of an attempt, or the next wake-up of a workflow run, that killed its child process; the test attempts of a suspected task; and each attempt of a task that runs alone (see `app.tasks.state` and `TASK_RUNS_ALONE`). That child takes the place of one shared seat.

## `workflows`

`workflows: { wakeUpCrashLimit, wakeUpTimeLimit, wakeUpTimeSlice, linger }` sets the policy of the wake-ups of graphs and durable functions.

| Field | Meaning |
|-------|---------|
| `wakeUpCrashLimit` | Required. The count of failed wake-ups of one run that quarantines it (1 to 1,000). These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses for a cause that stays, a stored row or an answer of the database that breaks its contract, and a value codec that fails on the value that ends the run. A stored value that does not decode into its declared type quarantines the run at once, at every limit. A stop, a lost worker and a database failure that can clear (such as 40P01 or 40001) do not count. A wake-up that ran well sets the count to 0. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit). |
| `wakeUpTimeLimit` | The longest wall time of one wake-up (1 second to 1 hour, default 60 seconds). It must be longer than `wakeUpTimeSlice + linger`. |
| `wakeUpTimeSlice` | The longest slice of work before a wake-up saves its state (1 second to 10 minutes, default 10 seconds). |
| `linger` | How long a wake-up of a durable function keeps its seat while all that it waits for can answer now: a task step or a child run that runs or is ready to run, or a signal (0 to 60 seconds, default 2 seconds). A wait for a time or for a change of another run gives the seat back at once, and so does a wake-up whose seat another due run or task needs. It ends sooner when the run is due: at the bound of its wait, at its deadline or at the end of its end window. |

A worker without `workflows` that serves definitions with a workflow is refused with `WORKFLOW_POLICY_MISSING`.

`bad.ts` shows the refusals of `Perennial.create` for two workers:

```ts title="bad.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions } from "./tasks.ts";

const database = { url: process.env["DATABASE_URL"] ?? "" };
const workers = [
  { name: "no-groups" },
  { name: "no-workflow-policy", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) }, isolated: { count: 1 } },
];
for (const worker of workers) {
  const created = Perennial.create(definitions, { database, worker });
  if (created.kind === "ERR") {
    for (const problem of created.error.problems) {
      console.log(`${worker.name}: ${problem.code} (${problem.subject.text})`);
    }
  } else {
    await created.value.close();
  }
}
```

```text
no-groups: WORKFLOW_POLICY_MISSING (worker)
no-groups: WORKER_HAS_NO_CHILD_PROCESSES (worker profile no-groups)
no-groups: WORKER_HAS_NO_SEAT_FOR_TASK_MODE (worker profile no-groups)
no-groups: WORKER_HAS_NO_SEAT_FOR_TASK_MODE (worker profile no-groups)
no-workflow-policy: WORKFLOW_POLICY_MISSING (worker)
```

## Run a Worker

`perennial worker <module>` imports the module, reads its `app` export and calls `app.serve()`. Each child process of the worker serves the definitions of that app, and `perennial check` reads them.

```bash
perennial worker app.ts
```

- The worker installs the schema if the database has none, registers the definitions, starts its child processes and claims runs.
- Each child process runs the same command line again with a child marker. The command must name a script file. A worker started from inline code (`-e`), from standard input, from a compiled executable or from a bundle that holds the `perennial-engine` package is refused with `WORKER_ENTRY_NOT_RERUNNABLE`. Keep the package out of the bundle.
- The first `SIGINT` or `SIGTERM` starts a stop. The worker drains its seats and ends. A later signal does not end the stop again.
- After the drain the process ends when nothing of your module is open any more. A cleanup of the module (a listener for `SIGTERM` or `SIGINT`, or for `beforeExit`) has up to `shutdownWaitLimit` for it, after the worker stopped. Add this time to the stop time of the supervisor. Close in it what the module opened. Without a cleanup, a handle that stays open (a timer, a client that connects at import) ends the process 5 seconds after the drain. In a child process, open handles and a cleanup at `beforeExit` have 5 seconds.
- A worker whose liveness check fails stops itself (exit code 5). Its process writes the cause to standard error and ends at once. No cleanup of the module runs.

The exit code of `perennial worker` names the cause of its end. All codes of all commands are in one table: [Exit Codes](/perennial/typescript/cli/#exit-codes). Start the worker again after 4 (the database could not be reached), 5 (it stopped itself) and 70 (a defect).

After the exit code 3, look at the code in the output. A schema, a registration or a setting needs a change of the deployment. Child processes that cannot start any more can have a cause that passes, such as a short outage of a service that the start of a child needs: a restart then helps. Use a supervisor that starts the worker again with a growing pause.

`perennial check` gives 0 when it lists nothing, 7 for findings only, and 8 for at least one problem.

`app.serve()` returns `OK` with a `WorkerStopped` (`cause` is `"STOP_SIGNAL"` or `"DRAIN_REQUEST"`, and `stoppedAt`), or `ERR` with the refusal. A process with no `worker` gets `WORKER_CONFIG_MISSING`.

## Liveness

The worker sends a heartbeat every `beatInterval`. A heartbeat that the database confirms renews the claims of the worker. A worker that gets no confirmation for `selfStopAfter` stops itself and ends. The watchdog counts from the send of the last confirmed beat, so a database outage that starts just before a beat stops the worker after `selfStopAfter − beatInterval − 5 s −` the time of one beat: about 85 s with the defaults, not 120 s. See [The Outage That a Worker Rides Through](/perennial/workers/heartbeats-recovery/#the-outage-that-a-worker-rides-through). Another worker declares it dead when no heartbeat came for `selfStopAfter + beatInterval + 5 seconds + livenessMargin` (185 seconds with the defaults). Its running work is recovered `beatInterval + 5 seconds` after that. `livenessMargin` is the time that a worker that is alive but slow has to recover before another worker takes its runs. See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

## Things to Avoid

- Do not start a worker with `bun -e` or from a compiled executable. The children cannot run the command again.
- Do not set `selfStopAfter` close to `beatInterval`. One late heartbeat then stops the worker.
- Do not serve a second app in one program. Each child runs the program from its start and compares its definitions with the ones of its worker. A child that reaches the `serve` of another app takes no run, and the worker stops with `CHILD_BOOT_ATTEMPTS_EXHAUSTED`. A new start ends the same way: give each app a program of its own.
- Do not build an app that serves in a task body. A task body uses `attempt.app`.
