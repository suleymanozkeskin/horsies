---
title: Execution Modes
summary: Choose the execution mode of a task or workflow (SHARED_ASYNC, SHARED_THREAD, ISOLATED), see how a worker places a mode, and what a crash or a timeout does in each mode.
related: [worker-setup, ../tasks/defining-tasks, ../configuration/app-config, ../../workers/execution-modes, ../../workers/heartbeats-recovery]
tags: [typescript, execution, SHARED_ASYNC, SHARED_THREAD, ISOLATED, seats, child process]
---

# Execution Modes

A task and a workflow declare `execution:` with one word. The word sets which child process group of a worker runs the work. See [Choosing an Execution Mode](/perennial/workers/execution-modes/) for the model. The model is the same in every client.

## The Modes

| `execution` | A seat is | Child process group | Runs in this client |
|-------------|-----------|---------------------|---------------------|
| `"SHARED_ASYNC"` | One async body on the event loop of a shared child process. | `sharedAsync` | Yes |
| `"SHARED_THREAD"` | One worker thread of a shared child process. | `sharedThread` | Yes |
| `"ISOLATED"` | One child process for one run. | `isolated` | Yes |

- A shared child serves `seatsPerProcess` runs at the same time. The runs share the memory of the process.
- An isolated child serves one run at a time. A new run reuses the child until `recycleAfterCount` or `recycleAboveMemoryBytes` retires it. An idle child that ran something is also replaced when a waiting run needs a new child process: for example the last attempt of an isolated task with retries, or [the test of a suspected task](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).
- Every TypeScript body is `async`. A `"SHARED_THREAD"` task runs its body on a worker thread of a shared child process; blocking that thread holds only its seat.
- A graph or a durable function declares `execution` too. Its wake-ups take seats of that mode, like a task attempt. A TypeScript workflow with `execution: "SHARED_THREAD"` is refused (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`).
- `SHARED_ASYNC` takes `cancelGrace` (the default is 5 seconds). `ISOLATED` takes `cancelGrace` and `onStopRequest` (`"KILL_AFTER_GRACE"` or `"LEAVE_TO_BODY"`). `SHARED_THREAD` takes neither: a thread cannot be cancelled.

`SUPPORTED_EXECUTION_KINDS` lists the kinds that this client runs: `ISOLATED`, `SHARED_ASYNC` and `SHARED_THREAD`.

## `SHARED_THREAD` on a Worker Thread

A task with `execution: "SHARED_THREAD"` runs on a worker thread of a shared child process. `perennial check` and `Perennial.create` accept it; the worker profile needs a `sharedThread` group, or an `isolated` group to run it with more isolation. The worker thread loads the native addon in its own context: a body can call the pure functions of the package. A workflow that declares `"SHARED_THREAD"` is refused with `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`.

`thread.ts`:

<!-- ts-check: alone -->

```ts title="thread.ts"
import { check, defineDurableFunction, defineTask, Definitions, Duration, h, implement, ok, RunDeadline, SUPPORTED_EXECUTION_KINDS } from "perennial-engine";

console.log("supported:", SUPPORTED_EXECUTION_KINDS.join(", "));

const onThread = defineTask({
  name: "on_thread",
  input: h.none(),
  output: h.none(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(10),
});
const threadFlow = defineDurableFunction({
  name: "thread_flow",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_THREAD",
  deadline: RunDeadline.after(Duration.minutes(5)),
});

const taskResult = check(Definitions({ tasks: [implement(onThread, async () => ok(null))] }));
console.log("task on_thread:", taskResult.kind);
const flowResult = check(Definitions({ workflows: [implement(threadFlow, async () => ok(null))] }));
if (flowResult.kind === "ERR") {
  for (const problem of flowResult.error.problems) {
    console.log(`${problem.code} (${problem.subject.text}): ${problem.detail}`);
  }
}
```

```text
supported: ISOLATED, SHARED_ASYNC, SHARED_THREAD
task on_thread: OK
EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT (workflow thread_flow version 1): the TYPESCRIPT client does not run SharedThread wake-ups
EXECUTION_MODE_BODY_KIND_MISMATCH (workflow thread_flow version 1): a shared thread definition needs a blocking body
```

A body on a `"SHARED_ASYNC"` seat that blocks the event loop with a synchronous call holds the whole child process. The worker kills a child whose loop does not turn for 5 seconds, and the encode of the returned value counts too. Bodies that start at the same time start one after the other, and the loop turns between two starts. The same holds for bodies whose Perennial calls are answered at the same time. So many short bodies do not add up to one block. The timeout of a run counts from the begin of its body: the time in which the body waits for the loop to begin it does not count. A database step waits for a held loop with its transaction open: when `idle_in_transaction_session_timeout` of the server is shorter than that wait, the server ends the transaction and the step runs again. Bodies that wait for the same moment with a timer do add up. Run such work as `"SHARED_THREAD"` for a worker thread of a shared child, or as `"ISOLATED"` for a child process of its own.

- **Preloads on Bun:** A Bun worker thread reads neither `BUN_OPTIONS` nor the preload flags of its process, so the pool collects preload files from `--preload`, `-r`, `--require`, and `--import` in `process.execArgv` and then `BUN_OPTIONS` (deduplicated in order) and passes them to each seat worker thread via its `preload` option. A Node worker thread inherits `process.execArgv` itself.
- **Seat setup at child boot:** Before it is ready, a child whose app has a `"SHARED_THREAD"` task checks its seat setup. If the script to load is not known, or `BUN_OPTIONS` cannot be read, it exits with code `73` (`BAD_ARGUMENTS`). A seat thread itself starts at its first run.
- **Top-level code runs once per seat:** Each seat thread loads the app again in its own worker thread. When a worker starts by calling `app.serve()` from a script of its own, each seat thread imports that whole program script again: every statement above `app.serve()` (an HTTP listener, a database pool, timers, signal handlers) runs once per seat until `app.serve()` enters the seat protocol. If top-level code fails (for example, a second listener failing with `EADDRINUSE`) or the script returns without calling `app.serve()`, the seat does not start: its run ends with `ATTEMPT_LOST_SEAT_START_FAILED` (or `ATTEMPT_LOST_SEAT_START_TIMED_OUT` after 30 seconds if top-level code never reaches `app.serve()`), and the child goes on. For apps with `"SHARED_THREAD"` tasks, run the worker with `perennial worker <module>` so each seat thread imports only the worker module and calls `app.serve()` on the app it exports, and keep the top level of the module or script free of side effects.
- **A seat that does not start:** A run whose seat thread cannot start, or ends before it is ready, ends `ATTEMPT_LOST_SEAT_START_FAILED`. No body ran, the run is not blamed, and the child goes on.
- **Seats at the end of the child:** When the child process ends, a run that a ready seat holds ends `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED`: its body may have run in part. A run whose seat is not ready yet ends `ATTEMPT_LOST_BEFORE_BODY_START`: no body ran. Both codes are in `PROCESS_LOSS_CODES`, and no run is blamed.
- **Seat loss while holding runs:** If the thread of a ready seat ends or fails while it holds a run, the child exits immediately with code `85` (`SEAT_LOST`). No Node or Bun exit handler runs while other seats execute bodies, and the worker settles the held runs as a lost child process: a run alone in a fresh child is blamed (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`).
- **A defect of the seat protocol:** If a message between the child and a seat that holds a run does not read or breaks the protocol, the child exits with code `80` (`CORE_STOPPED`). The body can have caused it (a message on the parent port of its thread), so a run alone in a fresh child is blamed (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`). A defect before any body began in the child, such as a failure of the metadata of an attempt before its run is posted to a seat, exits with `86` (`DEFECT_BEFORE_ANY_BODY`): each held run ends `ATTEMPT_LOST_SEAT_DEFECT`, and no run is blamed.

## Choose by the Work

| The work | Mode |
|----------|------|
| Waits on the network or a database | `"SHARED_ASYNC"` |
| CPU work or synchronous blocking calls | `"SHARED_THREAD"` |
| Work that needs a process of its own: a native library with global state, a memory spike, code that may crash the process | `"ISOLATED"` |

## How a Worker Places a Mode That It Has No Group For

A worker gives a run more isolation than it asked for, never less.

- A worker with a group for the mode of a run claims the run into the seats of that group.
- A worker with no `sharedAsync` group but with an `isolated` group claims shared runs into its isolated seats. Each such run is the only run in its child process at that time.
- A run of an isolated task is never claimed into a shared seat.
- `Perennial.create` refuses a worker that has no group for a mode that a definition needs and no isolated group: `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`.

`placement.ts` creates the app of the program below with two workers:

<!-- ts-check: alone -->

```ts title="placement.ts"
import { Duration, Perennial, type Worker } from "perennial-engine";
import { definitions } from "./tasks.ts";

const database = { url: process.env["DATABASE_URL"] ?? "" };
const sharedOnly: Worker = {
  name: "shared-only",
  sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) },
};
const isolatedOnly: Worker = { name: "isolated-only", isolated: { count: 2 } };

for (const worker of [sharedOnly, isolatedOnly]) {
  const created = Perennial.create(definitions, { database, worker });
  if (created.kind === "OK") {
    console.log(`${worker.name}: accepted`);
    await created.value.close();
  } else {
    for (const problem of created.error.problems) {
      console.log(`${worker.name}: ${problem.code} (${problem.subject.text})`);
    }
  }
}
```

```text
shared-only: WORKER_HAS_NO_SEAT_FOR_TASK_MODE (worker profile shared-only)
isolated-only: accepted
```

## What a Crash or a Timeout Does in Each Mode

The program runs five runs one after the other against one worker with one shared async child and one isolated child.

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

const pause = h.object({ seconds: h.float() });

function declare(name: string, execution: "SHARED_ASYNC" | "SHARED_THREAD" | "ISOLATED", timeout: Duration) {
  return defineTask({ name, input: pause, output: h.string(), execution, timeout, retention: Retention.days(1) });
}

export const fetchPage = declare("fetch_page", "SHARED_ASYNC", Duration.seconds(10));
export const fetchThenDie = declare("fetch_then_die", "SHARED_ASYNC", Duration.seconds(10));
export const slowFetch = declare("slow_fetch", "SHARED_ASYNC", Duration.seconds(2));
export const render = declare("render", "ISOLATED", Duration.seconds(10));

export const definitions = Definitions({
  tasks: [
    implement(fetchPage, async (_attempt, input): Promise<TaskResult<string>> => {
      await new Promise((resolve) => setTimeout(resolve, input.seconds * 1000));
      return ok("fetched");
    }),
    implement(fetchThenDie, async (_attempt, input): Promise<TaskResult<string>> => {
      await new Promise((resolve) => setTimeout(resolve, input.seconds * 1000));
      process.exit(9);
    }),
    implement(slowFetch, async (_attempt, input): Promise<TaskResult<string>> => {
      await new Promise((resolve) => setTimeout(resolve, input.seconds * 1000));
      return ok("fetched late");
    }),
    implement(render, async (): Promise<TaskResult<string>> => {
      process.exit(9);
    }),
  ],
});
```

`app.ts`:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "modes-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) },
    isolated: { count: 1 },
  },
});
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}

export { definitions };
export const app = created.value;
```

`producer.ts`:

```ts title="producer.ts"
import { Duration, Perennial, type TaskDefinition } from "perennial-engine";
import { definitions, fetchPage, fetchThenDie, render, slowFetch } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}
const app = created.value;

async function runOne(task: TaskDefinition<{ seconds: number }, string, never>, seconds: number): Promise<void> {
  const sent = await app.send(task, { seconds });
  if (sent.kind !== "SENT") {
    throw new Error(`send did not commit: ${sent.kind}`);
  }
  const result = await app.wait(sent.run, { maxWait: Duration.seconds(60) });
  switch (result.kind) {
    case "COMPLETED":
      console.log(`${task.name}: completed ${result.value}`);
      break;
    case "NOT_COMPLETED":
      console.log(`${task.name}: ${result.reason.code}`);
      break;
    case "STILL_OPEN":
    case "NOT_READ":
      throw new Error(`wait gave no end: ${result.kind}`);
    default:
      result satisfies never;
  }
}

try {
  await runOne(render, 0);
  await runOne(fetchThenDie, 0.1);
  await runOne(fetchPage, 0.1);
  await runOne(fetchThenDie, 0.1);
  await runOne(slowFetch, 5);
} finally {
  await app.close();
}
```

With the worker running (`perennial worker app.ts`), `bun producer.ts` prints:

```text
render: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
fetch_then_die: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
fetch_page: completed fetched
fetch_then_die: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
slow_fetch: TASK_TIMEOUT
```

After run 2 the task `fetch_then_die` runs alone (see [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes)), so run 4 runs in the isolated child, which has run nothing since `render` crashed the one before it.

| Event | Code of the run | Why |
|-------|-----------------|-----|
| A fresh isolated child dies while it runs a task | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | One run was in the child, and the child had run nothing before: the run is the culprit. |
| A reused isolated child dies while it runs a task | `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | An earlier run could have left the cause. No run is blamed. |
| A shared child that has run nothing yet dies with one run in it | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | A fresh child with one run: the run is the culprit. |
| A child goes above its memory limit | None: its runs end as usual | The worker reads the memory after a run ends, gives the child no new run and replaces it. No client of 0.10.0 gives `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`. |
| A child ends at a defect of Perennial before any body began in it (exit 86), or sends a frame of another protocol version | `ATTEMPT_LOST_SEAT_DEFECT` for every run | Perennial is the cause. No run is blamed, and the runs do not leave their seats. |
| A child ends at a defect of Perennial after a body began in it (its core stopped, 80; the engine of a wake-up panicked, 84; a frame of the worker does not read, 72), or sends a frame that breaks the protocol | As a death of the child: `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` for a run alone in a fresh child | A body can have caused it, so the lone run of a fresh child is blamed, and the end keeps the exit. |
| A shared child that already ran work dies with one run in it | `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | An earlier run could have left the cause. No run is blamed. |
| A shared child dies with two or more runs in it | `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` for every run | The culprit is unknown. Each run is a suspect. A run runs again only if its retry policy lists this code. Otherwise the run ends failed. |
| An isolated body is still running at its timeout | `TASK_TIMEOUT` | The body can read the stop request for `cancelGrace` (5 seconds with `"LEAVE_TO_BODY"`). Then the worker kills the child process. |
| An async body on a shared seat ends after its timeout | `TASK_TIMEOUT` | The body can read the stop request. |
| An async body on a shared seat goes on after its timeout and its `cancelGrace` | `TASK_STUCK` | JavaScript cannot stop a running function. The worker kills the child when its other runs have ended, and after `maxDrainTime` at the latest. See [A Shared Async Body That Does Not Stop](/perennial/typescript/tasks/cancellation/#a-shared-async-body-that-does-not-stop). |
| A thread body is still running at its timeout | `TASK_TIMEOUT` or `TASK_STUCK` | A thread cannot be cancelled. The run ends `TASK_TIMEOUT` when its body returns. The child takes no new run, and the worker kills it when only stuck runs remain in it, or `maxDrainTime` later at the latest. A body that still runs then ends `TASK_STUCK`. |

With `suspectedTasks: "TEST_ALONE"` (the default), a task whose attempt crashes a fresh child alone, blocks the event loop or does not stop runs each later attempt alone in an isolated child. It shares a child again after 100 attempts in a row end without a crash, or after `app.tasks.shareAgain`. After a crash with two or more runs, each shared task that had a run in the child is on test: its next attempts, of new runs too, run alone first.

A retry of a lost run needs the code in the `on` list of its `Retry`. See [Retry Policy](/perennial/tasks/retry-policy/).

After a crash, the next attempt of a shared task and the next wake-up of a workflow run in an isolated child, and so do the test attempts of a suspected task and each attempt of a task that runs alone. A worker with shared groups only starts one isolated child for this work, in the place of one shared seat. An `isolated` group keeps every shared seat for the other runs. See [Where the Next Attempt Runs](/perennial/workers/execution-modes/#where-the-next-attempt-runs).

## Next Steps

- [Worker Setup](/perennial/typescript/workers/worker-setup/)
- [Defining Tasks](/perennial/typescript/tasks/defining-tasks/)
