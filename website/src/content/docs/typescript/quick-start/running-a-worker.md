---
title: Running a Worker
summary: Describe the child processes of a worker, match them to the execution kind of each task, run the worker with the horsies command, and stop it.
related: [getting-started, first-graph, first-durable-function, ../cli, ../../workers/execution-modes, ../../workers/worker-architecture]
tags: [typescript, quick start, worker, execution, serve, cli, exit codes]
---

# Running a Worker

A worker is a process that claims runs from the database and executes them in child processes. A `Worker` value describes the child processes. `horsies worker <module>` runs it.

## Execution Kinds and Child Processes

A task declares where it runs with `execution`.

| Declaration | The run gets | Child process group of the worker |
|-------------|--------------|-----------------------------------|
| `"SHARED_ASYNC"` | an async seat in a shared child process | `sharedAsync: { count, seatsPerProcess, maxDrainTime }` |
| `"ISOLATED"` | a child process that serves one run at a time | `isolated: { count }` |
| `"SHARED_THREAD"` | a thread seat in a shared child process | `sharedThread: { count, seatsPerProcess, maxDrainTime }` |

The TypeScript client runs `"SHARED_ASYNC"`, `"SHARED_THREAD"` and `"ISOLATED"` task bodies on Node and Bun. `SUPPORTED_EXECUTION_KINDS` lists them. A workflow with `"SHARED_THREAD"` is refused with `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`. A thread seat takes no `cancelGrace` or `onStopRequest`: a thread cannot be cancelled.

A worker has one or more groups. A worker with no group is refused with `WORKER_HAS_NO_CHILD_PROCESSES`. A worker with no group for the kind of a task is refused with `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`, unless the worker has an isolated group. An isolated child serves a task of any kind. Give at least one worker an isolated group: after a crash of a shared child process, the next attempt of a run [waits for one](/horsies/workers/execution-modes/#where-the-next-attempt-runs).

A worker that serves a workflow sets `workflows: { wakeUpCrashLimit }`. A definition set with workflows and a worker without the policy is refused with `WORKFLOW_POLICY_MISSING`.

| Field | Group | Meaning |
|-------|-------|---------|
| `count` | all | The number of child processes. |
| `seatsPerProcess` | shared | The number of runs that one child process serves at the same time. |
| `maxDrainTime` | shared | The bound for a child process with a stuck run (a body that did not stop after its timeout). The child takes no new run, and the worker kills it this time later at the latest. At a stop of the worker, `shutdownWaitLimit` counts, not this time. |
| `databaseStepConnections` | shared | A number that `horsies check --live` adds to the connections of each child process. Not set: as many as its pool for wake-ups has, when a workflow of the kind runs a database step. 0 disables database steps. A database step runs with every value. |
| `recycleAfterCount` | all | Recycle a child process after it served this number of runs. The default is no recycling. |
| `recycleAboveMemoryBytes` | all | Recycle a child process above this memory size in bytes. The default is no limit. |

## A Worker with Two Groups

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, type TaskResult } from "horsies";

export const fetchTitle = defineTask({
  name: "fetch_title",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const fetchTitleBody = implement(fetchTitle, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`title of ${input}`);
});

export const renderReport = defineTask({
  name: "render_report",
  input: h.string(),
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.minutes(1),
  cancelGrace: Duration.seconds(2),
});

export const renderReportBody = implement(renderReport, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`report ${input}`);
});

export const definitions = Definitions({ tasks: [fetchTitleBody, renderReportBody] });
```

`app.ts`:

```ts title="app.ts"
import { Duration, Horsies } from "horsies";

import { definitions } from "./tasks.ts";

const created = Horsies.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "two-groups-worker",
    sharedAsync: { count: 1, seatsPerProcess: 16, maxDrainTime: Duration.seconds(30) },
    isolated: { count: 2 },
  },
});

if (created.kind !== "OK") {
  throw new Error(`invalid horsies config: ${JSON.stringify(created.error.problems)}`);
}

export { definitions };
export const app = created.value;
```

This worker starts one shared child with 16 async seats and 2 isolated children. `fetch_title` runs on an async seat. `render_report` runs alone in an isolated child.

`Horsies.create` refuses a worker that does not fit its definitions. The refusal lists each problem with its code. `created.error.problems` lists them. A worker named `two-groups-worker` with only `sharedAsync` and the task `render_report` has one problem:

```text
code: WORKER_HAS_NO_SEAT_FOR_TASK_MODE
subject: worker profile two-groups-worker
detail: the profile runs no child for the mode ISOLATED, and no isolated child serves it; 1 definition(s) need it: task render_report
```

## Timing Settings

These fields of `Worker` have defaults. Change them only for a reason that you can state.

| Field | Default | Bounds | Meaning |
|-------|---------|--------|---------|
| `claimLease` | 60 s | 1 s to 1 h | The claim expiry. |
| `beatInterval` | 30 s | 1 s to 2 min | The heartbeat cadence. |
| `selfStopAfter` | 120 s | 2 s to 1 h | The time after which the worker stops itself, before its leases expire. |
| `livenessMargin` | 30 s | 1 s to 10 min | The grace of the reaper beyond `selfStopAfter`. |
| `shutdownWaitLimit` | 300 s | 1 s to 1 h | The drain timeout of the worker. |

See [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/) for what these times do to a crashed worker.

## Run It from the Command Line

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/horsies
horsies check app.ts
horsies worker app.ts
```

`app.ts` is the module of the app. The command imports the module and reads its export `app`, or the `default` export. It takes the definitions from the app. See [What the Module Exports](/horsies/typescript/cli/#what-the-module-exports). A child process runs on the same runtime as the worker, with the same arguments.

| Command | Does |
|---------|------|
| `horsies check <module>` | Validates the definitions. No database connection. |
| `horsies check <module> --live` | Also reads the database and its server settings. |
| `horsies worker <module>` | Runs `app.serve()` of the exported `app` until a stop. |

| `horsies check` exit code | Meaning |
|---------------------------|---------|
| 0 | The check listed nothing. |
| 1 | The check listed findings only. |
| 2 | The check listed a problem, or the live check was refused by the deployment. |
| 3 | The live check did not run for a transient cause. |
| 5 | Importing the module raised, or the module has no `definitions`. |
| 64 | The command line is wrong. |
| 70 | An error stopped the check. The stack and `CHECK_CRASHED: <error>` are on stderr. |

| `horsies worker` exit code | Meaning |
|----------------------------|---------|
| 0 | The worker stopped. |
| 1 | The worker was refused for its configuration. |
| 2 | The module has no `app`, or the app has no `worker`. |
| 3 | The worker was refused for its deployment, for example a missing database, or a stored schema that serves only newer builds, at start or while the worker runs. |
| 4 | The worker could not reach the database. |
| 5 | The worker stopped itself because its liveness check failed. |
| 6 | Importing the module raised. |
| 64 | The command line is wrong. |
| 70 | A defect ended the worker. The same command may succeed later. |

A refusal of a worker is written to stderr with its code:

```text
horsies worker refused [DATABASE_DROPPED]: <detail>
```

Each child process starts the same command again with the child marker after its arguments. Every line of the module runs in each child. Keep the module free of work that must not run in each child. A process that runs inline code (`-e`), reads its script from stdin or is a compiled executable cannot be started again, and `serve` refuses it.

## The Entry of a Worker

`horsies worker <module>` is the entry of a worker. It calls `app.serve()` and it handles the child marker that each child process gets. Start every worker with this command, or call `app.serve()` from a script that a child process can run again.

`serve` returns `{ kind: "OK", value }` after a stop, with the cause of the stop (`STOP_SIGNAL` or `DRAIN_REQUEST`) and the time. It returns `{ kind: "ERR", error }` for a refusal, and the command writes the refusal and sets the exit code.

## Stop the Worker

Send `SIGTERM` or `SIGINT` to the process. The worker drains and the process exits with the code 0. A second signal does not end the stop again. A supervisor must give the worker more time to stop than `shutdownWaitLimit`: see [Run the Worker under a Supervisor](/horsies/workers/worker-architecture/#run-the-worker-under-a-supervisor).

## Next Steps

- [CLI Reference](/horsies/typescript/cli/)
- [Choosing an Execution Mode](/horsies/workers/execution-modes/)
- [Worker Architecture](/horsies/workers/worker-architecture/)
