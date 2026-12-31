---
title: Running a Worker
summary: Describe the child processes of a worker, match them to the execution kind of each task, run the worker with the Perennial command, and stop it.
related: [getting-started, first-graph, first-durable-function, ../cli, ../../workers/execution-modes, ../../workers/worker-architecture]
tags: [typescript, quick start, worker, execution, serve, cli, exit codes]
next:
  link: /perennial/typescript/monitoring/web-ui-mount/
  label: Web UI Mount
---

# Running a Worker

A worker is a process that claims runs from the database and executes them in child processes. A `Worker` value describes the child processes. `perennial worker <module>` runs it.

Use a new folder with the setup of [Getting Started](/perennial/typescript/quick-start/getting-started/), and stop the worker of the last page with Ctrl+C: this page writes its own `tasks.ts` and `app.ts`.

## Execution Kinds and Child Processes

A task declares where it runs with `execution`.

| Declaration | The run gets | Child process group of the worker |
|-------------|--------------|-----------------------------------|
| `"SHARED_ASYNC"` | an async seat in a shared child process | `sharedAsync: { count, seatsPerProcess, maxDrainTime }` |
| `"ISOLATED"` | a child process that serves one run at a time | `isolated: { count }` |
| `"SHARED_THREAD"` | a thread seat in a shared child process | `sharedThread: { count, seatsPerProcess, maxDrainTime }` |

The TypeScript client runs `"SHARED_ASYNC"`, `"SHARED_THREAD"` and `"ISOLATED"` task bodies on Node and Bun. `SUPPORTED_EXECUTION_KINDS` lists them. A workflow with `"SHARED_THREAD"` is refused with `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`. A thread seat takes no `cancelGrace` or `onStopRequest`: a thread cannot be cancelled.

A worker has one or more groups. A worker with no group is refused with `WORKER_HAS_NO_CHILD_PROCESSES`. A worker with no group for the kind of a task is refused with `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`, unless the worker has an isolated group. An isolated child serves a task of any kind. After a crash of a shared child process, the next attempt of a run needs [an isolated child process](/perennial/workers/execution-modes/#where-the-next-attempt-runs). A worker with no isolated group starts one for it, in the place of one shared seat. With the default `suspectedTasks`, the next attempts of each task that had a run in the child also run alone. A task that crashes there runs alone until 100 attempts end without a crash. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

A worker that serves a workflow sets `workflows: { wakeUpCrashLimit }`. A definition set with workflows and a worker without the policy is refused with `WORKFLOW_POLICY_MISSING`.

| Field | Group | Meaning |
|-------|-------|---------|
| `count` | all | The number of child processes. |
| `seatsPerProcess` | shared | The number of runs that one child process serves at the same time. |
| `maxDrainTime` | shared | The bound for a child process with a stuck run (a body that did not stop after its timeout). The child takes no new run, and the worker kills it this time later at the latest. At a stop of the worker, `shutdownWaitLimit` counts, not this time. |
| `databaseStepConnections` | shared | A number that `perennial check --live` adds to the connections of each child process. Not set, when a workflow of the kind runs a database step: a shared async child has one for each 10 seats, at least 2 and at most 40, and never more than `poolSize`; a shared thread child has as many as its pool for wake-ups. 0 disables database steps. While its transaction is open, a step does not wait for a turn of the event loop, so the steps of one child can begin together: as many as it has of these connections. |
| `recycleAfterCount` | all | Recycle a child process after it served this number of runs. The default is no recycling. |
| `recycleAboveMemoryBytes` | all | Recycle a child process above this memory size in bytes. The default is no limit. |

## A Worker with Two Groups

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, type TaskResult } from "perennial-engine";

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
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

export function buildApp() {
  return Perennial.create(definitions, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: {
      name: "two-groups-worker",
      sharedAsync: { count: 1, seatsPerProcess: 16, maxDrainTime: Duration.seconds(30) },
      isolated: { count: 2 },
    },
  });
}

export { definitions };
```

This worker starts one shared child with 16 async seats and 2 isolated children. `fetch_title` runs on an async seat. `render_report` runs alone in an isolated child.

`Perennial.create` refuses a worker that does not fit its definitions. The refusal lists each problem with its code. `created.error.problems` lists them. A worker named `two-groups-worker` with only `sharedAsync` and the task `render_report` has one problem:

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
| `selfStopAfter` | 120 s | 2 s to 1 h | The time after the send of the last confirmed beat at which the worker stops itself and kills its children, before other workers can declare it dead. |
| `livenessMargin` | 30 s | 1 s to 10 min | The last part of the death span (`selfStopAfter + beatInterval + 5 s + livenessMargin`), after the self-stop and the kill of the children. |
| `shutdownWaitLimit` | 300 s | 1 s to 1 h | The drain timeout of the worker. |

See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/) for what these times do to a crashed worker.

## Run It from the Command Line

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
npx perennial check app.ts:buildApp
npx perennial worker app.ts:buildApp
```

`app.ts:buildApp` names the module and its function that returns the result of `Perennial.create`. The command calls it with no argument, and each child process and each thread seat calls it too. A path with no export name reads the export `app`, or the `default` export. See [Name an Export of the Module](/perennial/typescript/cli/#name-an-export-of-the-module). A child process runs on the same runtime as the worker, with the same arguments.

| Command | Does |
|---------|------|
| `perennial check <module>` | Validates the definitions. No database connection. |
| `perennial check <module> --live` | Also reads the database and its server settings. |
| `perennial worker <module>` | Runs `serve()` of the app that the module gives, until a stop. |

`perennial check` exits with 0 when it lists nothing, with 7 for findings only, and with 8 for at least one problem. `perennial worker` exits with 0 after a stop. Every other code names a cause: see [Exit Codes](/perennial/typescript/cli/#exit-codes).

A refusal of a worker is written to stderr with its code:

```text
perennial worker refused [DATABASE_DROPPED]: <detail>
```

Each child process starts the same command again with the child marker after its arguments. Every line of the module runs in each child. Keep the module free of work that must not run in each child. A process that runs inline code (`-e`), reads its script from stdin or is a compiled executable cannot be started again, and `serve` refuses it.

## The Entry of a Worker

`perennial worker <module>` is the entry of a worker. It calls `app.serve()` and it handles the child marker that each child process gets. Start every worker with this command, or call `app.serve()` from a script that a child process can run again.

`serve` returns `{ kind: "OK", value }` after a stop, with the cause of the stop (`STOP_SIGNAL` or `DRAIN_REQUEST`) and the time. It returns `{ kind: "ERR", error }` for a refusal, and the command writes the refusal and sets the exit code.

## Stop the Worker

Send `SIGTERM` or `SIGINT` to the process. The worker drains and the process exits with the code 0. A second signal does not end the stop again. Give the supervisor a stop time of at least the time that the worker logs at its start (562 s with the default times). On a platform with a shorter stop time, set `shutdownWaitLimit` so that it and the steps after the drain fit inside the stop time: see [Restart Settings](/perennial/workers/worker-architecture/#restart-settings).

## Next Steps

- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
- [Web UI Mount](/perennial/typescript/monitoring/web-ui-mount/): see your runs in a browser.
- [CLI Reference](/perennial/typescript/cli/)
- [Choosing an Execution Mode](/perennial/workers/execution-modes/)
- [Worker Architecture](/perennial/workers/worker-architecture/)
