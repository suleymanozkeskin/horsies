---
title: Cancellation
summary: Cancel a task run with app.cancel, choose its scope, and write a body that sees a stop request. Covers the three ways a running body stops and the outcomes of the call.
related: [defining-tasks, retry-policy, retrieving-results, errors, ../../workers/heartbeats-recovery]
tags: [typescript, tasks, cancel, stop request, cancelGrace, onStopRequest]
---

# Cancellation

`app.cancel(run, { reason, scope })` cancels a task run. A run that has not started ends cancelled at once. A run whose body runs gets a stop request. The scope says which of the two cases the call may act on.

A cancelled run ends with `NOT_COMPLETED`. Its `reason.kind` is `CANCELLED` and its `reason.code` is `TASK_RUN_CANCELLED_BY_OPERATOR`. Work that the body did before the stop stays done: Perennial undoes nothing. A cancelled attempt is not retried.

## A Complete Example

`tasks.ts` defines four tasks and the `quick` task. Each long task has a different way to stop.

- `cooperative` runs on an async seat and reads `attempt.stopRequest()` between short steps.
- `sleeper` runs on an async seat and never looks.
- `stubborn` is isolated with `onStopRequest: "KILL_AFTER_GRACE"` and never looks.
- `tidy` is isolated with `onStopRequest: "LEAVE_TO_BODY"` and returns the stop request after it cleans up.

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, Retention, Retry, type TaskResult } from "perennial-engine";

const sleep = (milliseconds: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, milliseconds));

const RETENTION = Retention.days(1);

/** A shared async body that looks for a stop request between two short steps. */
export const cooperative = defineTask({
  name: "cooperative",
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.minutes(1),
  cancelGrace: Duration.seconds(5),
  retention: RETENTION,
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(1), on: ["UNHANDLED_EXCEPTION"] }),
});

/** An isolated body that never looks: the child process is killed when cancelGrace passes. */
export const stubborn = defineTask({
  name: "stubborn",
  input: h.none(),
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.minutes(1),
  cancelGrace: Duration.seconds(2),
  onStopRequest: "KILL_AFTER_GRACE",
  retention: RETENTION,
});

/** An isolated body that decides: it sees the stop request, cleans up and returns it. */
export const tidy = defineTask({
  name: "tidy",
  input: h.none(),
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.minutes(1),
  onStopRequest: "LEAVE_TO_BODY",
  retention: RETENTION,
});

/** A shared async body that never looks at a stop request. */
export const sleeper = defineTask({
  name: "sleeper",
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.minutes(1),
  cancelGrace: Duration.seconds(2),
  retention: RETENTION,
});

export const quick = defineTask({
  name: "quick",
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: RETENTION,
});

export const cooperativeBody = implement(cooperative, async (attempt): Promise<TaskResult<string>> => {
  for (let step = 0; step < 600; step += 1) {
    const stop = attempt.stopRequest();

    if (stop.kind === "STOP_REQUESTED") {
      return stop;
    }

    await sleep(100);
  }

  return ok(`finished on attempt ${attempt.number}`);
});

export const stubbornBody = implement(stubborn, async (): Promise<TaskResult<string>> => {
  await sleep(60_000);
  return ok("finished");
});

export const tidyBody = implement(tidy, async (attempt): Promise<TaskResult<string>> => {
  for (let step = 0; step < 600; step += 1) {
    const stop = attempt.stopRequest();

    if (stop.kind === "STOP_REQUESTED") {
      // Clean up here, then hand the stop request back.
      return stop;
    }

    await sleep(100);
  }

  return ok("finished");
});

export const sleeperBody = implement(sleeper, async (): Promise<TaskResult<string>> => {
  await sleep(60_000);
  return ok("finished");
});

export const quickBody = implement(quick, async (): Promise<TaskResult<string>> => ok("done"));

export const definitions = Definitions({ tasks: [cooperativeBody, stubbornBody, tidyBody, sleeperBody, quickBody] });
```

`app.ts` is the app of the worker, as in [Defining Tasks](/perennial/typescript/tasks/defining-tasks/):

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

export { definitions };

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "docs-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    isolated: { count: 2 },
  },
});

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

export const app = created.value;
```

`producer.ts` cancels a waiting run, then each running run with each scope.

```ts title="producer.ts"
import { Duration, Perennial, type TaskDefinition, type TaskRunRef } from "perennial-engine";

import { cooperative, definitions, quick, sleeper, stubborn, tidy } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;
const sleep = (milliseconds: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, milliseconds));

/** Sends a task with no input and waits until a worker runs it. */
async function sendRunning(task: TaskDefinition<null, string, never>): Promise<TaskRunRef<null, string, never>> {
  const sent = await app.send(task, null);

  if (sent.kind !== "SENT") {
    throw new Error(`send refused: ${sent.kind}`);
  }

  for (let poll = 0; poll < 100; poll += 1) {
    const state = await app.state(sent.run);

    if (state.kind === "FOUND" && state.value.state.kind === "OPEN" && state.value.state.code === "RUNNING") {
      return sent.run;
    }

    await sleep(100);
  }

  throw new Error("the run did not start");
}

/** Says how a run ended. */
async function endOf(run: TaskRunRef<null, string, never>): Promise<string> {
  const end = await app.wait(run, { maxWait: Duration.seconds(30) });

  switch (end.kind) {
    case "COMPLETED":
      return `completed: ${end.value}`;
    case "NOT_COMPLETED":
      return `${end.reason.kind} ${end.reason.code}`;
    case "STILL_OPEN":
      return `still open: ${end.state}`;
    case "NOT_READ":
      return `not read: ${end.reason.code}`;
    default:
      return end satisfies never;
  }
}

try {
  // A run that no worker has claimed yet: cancel it while it waits. It is delayed, so it cannot start first.
  const delayed = await app.send(quick, null, { delay: Duration.minutes(10) });

  if (delayed.kind !== "SENT") {
    throw new Error(`send refused: ${delayed.kind}`);
  }

  const cancelWaiting = await app.cancel(delayed.run, { reason: "not needed", scope: "ONLY_IF_NOT_RUNNING" });
  console.log("waiting run, cancel:", cancelWaiting.kind, "->", await endOf(delayed.run));

  // A running run, with the scope that refuses to stop a body.
  const running = await sendRunning(cooperative);
  const refused = await app.cancel(running, { reason: "try", scope: "ONLY_IF_NOT_RUNNING" });
  console.log("running run, ONLY_IF_NOT_RUNNING:", refused.kind, refused.kind === "NOT_APPLIED" ? refused.reason.code : "");

  // The same run with STOP_IF_RUNNING: the body sees the stop request and returns it.
  const stopped = await app.cancel(running, { reason: "stop it", scope: "STOP_IF_RUNNING" });
  const stoppedAgain = await app.cancel(running, { reason: "stop it again", scope: "STOP_IF_RUNNING" });
  console.log("running run, STOP_IF_RUNNING:", stopped.kind, "| again:", stoppedAgain.kind, "->", await endOf(running));

  const attempts = await app.attempts(running);
  console.log("attempts of the cancelled run:", attempts.kind === "FOUND" ? attempts.value.length : attempts.kind);

  // A body that never looks: the child process is killed after cancelGrace.
  const stubbornRun = await sendRunning(stubborn);
  const started = Date.now();
  await app.cancel(stubbornRun, { reason: "stop it", scope: "STOP_IF_RUNNING" });
  const stubbornEnd = await endOf(stubbornRun);
  console.log("isolated, KILL_AFTER_GRACE:", stubbornEnd, "| waited at least cancelGrace:", Date.now() - started >= 2000);

  // A shared async body that never looks: its child process is killed after cancelGrace, and the run ends cancelled then.
  const sleeperRun = await sendRunning(sleeper);
  await app.cancel(sleeperRun, { reason: "stop it", scope: "STOP_IF_RUNNING" });
  console.log("shared async, never looks:", await endOf(sleeperRun));

  // A body that decides what to do at the stop request.
  const tidyRun = await sendRunning(tidy);
  await app.cancel(tidyRun, { reason: "stop it", scope: "STOP_IF_RUNNING" });
  console.log("isolated, LEAVE_TO_BODY:", await endOf(tidyRun));

  // A run that ended: a cancel changes nothing.
  const done = await app.send(quick, null);

  if (done.kind === "SENT") {
    await app.wait(done.run, { maxWait: Duration.seconds(30) });
    const late = await app.cancel(done.run, { reason: "late", scope: "STOP_IF_RUNNING" });
    console.log("ended run, cancel:", late.kind, late.kind === "NOT_APPLIED" ? late.reason.code : "");
  }
} finally {
  await app.close();
}
```

```bash
export DATABASE_URL=postgresql://postgres@127.0.0.1:5432/perennial
perennial check app.ts
perennial worker app.ts
bun producer.ts
```

```text
check passed: 5 definitions, 0 builders
[DEFAULT] queue (task cooperative): default (priority 50)
[DEFAULT] queue (task stubborn): default (priority 50)
[DEFAULT] retry (task stubborn): none (at most one attempt)
[DEFAULT] queue (task tidy): default (priority 50)
[DEFAULT] retry (task tidy): none (at most one attempt)
[DEFAULT] queue (task sleeper): default (priority 50)
[DEFAULT] retry (task sleeper): none (at most one attempt)
[DEFAULT] queue (task quick): default (priority 50)
[DEFAULT] retry (task quick): none (at most one attempt)
[DEFAULT] cancel_grace (task quick): 5 s
[DEFAULT] output_limit (task quick): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
waiting run, cancel: APPLIED -> CANCELLED TASK_RUN_CANCELLED_BY_OPERATOR
running run, ONLY_IF_NOT_RUNNING: NOT_APPLIED CANCEL_REFUSED_TASK_RUNNING
running run, STOP_IF_RUNNING: APPLIED | again: ALREADY_IN_TARGET_STATE -> CANCELLED TASK_RUN_CANCELLED_BY_OPERATOR
attempts of the cancelled run: 1
isolated, KILL_AFTER_GRACE: CANCELLED TASK_RUN_CANCELLED_BY_OPERATOR | waited at least cancelGrace: true
shared async, never looks: CANCELLED TASK_RUN_CANCELLED_BY_OPERATOR
isolated, LEAVE_TO_BODY: CANCELLED TASK_RUN_CANCELLED_BY_OPERATOR
ended run, cancel: NOT_APPLIED RUN_ALREADY_ENDED
```

## The Scope

| `scope` | A run that waits | A run whose body runs |
|---------|------------------|-----------------------|
| `"ONLY_IF_NOT_RUNNING"` | Ends cancelled: `APPLIED`. | `NOT_APPLIED` with `CANCEL_REFUSED_TASK_RUNNING`. Nothing changes. |
| `"STOP_IF_RUNNING"` | Ends cancelled: `APPLIED`. | Sends a stop request to the attempt: `APPLIED`. The run ends cancelled when the attempt stops. |

`reason` is a text of 1 to 1,024 UTF-8 bytes. It names the operator or the cause.

## The Outcomes

| Outcome | Meaning |
|---------|---------|
| `APPLIED` | The cancel was recorded. |
| `ALREADY_IN_TARGET_STATE` | A cancel of the run was already recorded and the body is stopping. Nothing was written. With `"ONLY_IF_NOT_RUNNING"` the answer is `NOT_APPLIED` with `CANCEL_REFUSED_TASK_RUNNING`, because the body still runs. |
| `NOT_APPLIED` | Nothing changed. `reason.code` says why: `RUN_ALREADY_ENDED`, `CANCEL_REFUSED_TASK_RUNNING`, `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN` (command the workflow run instead), the absence of the run, or a call fault. The absence has its reason, as for a read: `RUN_NOT_FOUND_MAY_STILL_COMMIT` (the id window is open and a caller transaction can still commit the run: cancel again later), `RUN_NOT_FOUND` (the window is closed), `RUN_DROPPED_BY_RETENTION` or `RUN_DROPPED_OUTSIDE_RETENTION`. |
| `MAYBE_APPLIED` | The reply was lost. A cancel sets a state, so the same call again is safe. A second cancel answers `NOT_APPLIED` with `RUN_ALREADY_ENDED` after the end of the run. `app.repeat` does not take this outcome. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again). |

## How a Running Body Stops

`attempt.stopRequest()` returns `NO_STOP_REQUEST`, or `STOP_REQUESTED` with a `cause` and `requestedAt`. The causes are `TASK_RUN_CANCEL`, `TASK_RUN_CANCEL_BY_RUN`, `WORKFLOW_RUN_ENDING`, `STOPPED_BY_WORKFLOW_CODE`, `TIMEOUT_PASSED`, `WAKE_UP_TIME_LIMIT`, `WORKER_DRAINING` and `CLAIM_LOST`. A cancel or a timeout that comes after `WORKER_DRAINING` replaces it: the next call gives the new cause.

`stopRequest()` is a read: it does not interrupt a call that the body awaits. `attempt.stopSignal` is an `AbortSignal` that aborts when the first stop request reaches the attempt. Give it to each call that takes a signal, such as `fetch(url, { signal: attempt.stopSignal })`. The call then rejects with an `AbortError` at the stop request. Catch the error, and return the request:

```ts
import { setTimeout as sleep } from "node:timers/promises";

import { type Attempt, ok, type TaskResult } from "perennial-engine";

/** Sleeps, for example for the time of a `Retry-After` header, and ends early at a stop request. */
export async function sleepOrStop(attempt: Attempt, milliseconds: number): Promise<TaskResult<null>> {
  try {
    await sleep(milliseconds, undefined, { signal: attempt.stopSignal });
  } catch (error) {
    const stop = attempt.stopRequest();

    if (stop.kind === "STOP_REQUESTED") {
      return stop;
    }

    throw error;
  }

  return ok(null);
}
```

- The signal is aborted already when a stop request came before the first read.
- It does not abort after the body returned.
- A cancel that replaces `WORKER_DRAINING` does not abort it again. `stopRequest()` gives the new cause.
- To add a limit for one call, combine two signals: `AbortSignal.any([attempt.stopSignal, AbortSignal.timeout(5_000)])`.
- A body that blocks its thread gets no abort event. It reads `stopRequest()` between its steps.

A body that sees `STOP_REQUESTED` cleans up and returns that value as its result. The end follows the cause. The four cancel causes end the run cancelled. `WORKER_DRAINING` releases the attempt: the run waits for the next claim, with no failure and no retry. `TIMEOUT_PASSED`, `WAKE_UP_TIME_LIMIT` and `CLAIM_LOST` keep the end that Perennial writes for them.

| Task | After a cancel |
|------|----------------|
| `"SHARED_ASYNC"` | The body has `cancelGrace` (default 5 seconds) to stop. After that its child process takes no new work, and a new child process replaces it. See [A Shared Async Body That Does Not Stop](#a-shared-async-body-that-does-not-stop). |
| `"SHARED_THREAD"` | The body can read the request. It runs on: a thread cannot be cancelled. The request does not change its `timeout`. After the `timeout` the child process takes no new run, and the worker kills it when only stuck runs remain in it, or `maxDrainTime` later at the latest. |
| `"ISOLATED"` with `onStopRequest: "KILL_AFTER_GRACE"` (default) | The body has `cancelGrace` to stop. After that its child process is killed. |
| `"ISOLATED"` with `onStopRequest: "LEAVE_TO_BODY"` | The body reads `attempt.stopRequest()` or uses `attempt.stopSignal`, and decides. A cancel never kills the child process. Perennial kills it for the `timeout` of the task, when the attempt lost its claim, and at the end of `shutdownWaitLimit` when the worker stops. `perennial check` lists a body that uses neither with the finding `STOP_REQUEST_NOT_READ`. |

`cancelGrace` is a `Duration` above zero. The `timeout` of the task (`TIMEOUT_PASSED`) and a worker drain (`WORKER_DRAINING`) also send a stop request. The `timeout` bounds an isolated task with both settings of `onStopRequest`: a body that goes on is killed `cancelGrace` after its `timeout`, and with `"LEAVE_TO_BODY"` 5 seconds after it. The attempt then ends with `TASK_TIMEOUT`. After the stop request of a drain, the body has the `shutdownWaitLimit` of the worker in place of `cancelGrace`: the worker waits for the body.

## A Shared Async Body That Does Not Stop

JavaScript cannot stop a running function. A shared async body that does not look at its stop request goes on after `cancelGrace`. The body stays part of its attempt until it settles or its child process is gone, so no retry starts beside it, and no other run starts on its seat. See [When a Seat Is Free Again](/perennial/workers/execution-modes/#when-a-seat-is-free-again).

A body that goes on after `cancelGrace` is stuck. Its child process takes no new run. The worker kills the child process when its other runs have ended, and after `maxDrainTime` at the latest. A neighbour that still runs then ends with `NEIGHBOUR_STUCK`.

The end of the run depends on the stop. What the body returns is dropped in both cases:

- **A cancel**: the run ends cancelled when the body settled, or when its child process is gone. Until then the state of the run is `CANCELLING`.
- **The `timeout` of the attempt**: the attempt ends with `TASK_TIMEOUT` when the body settled, or with `TASK_STUCK` when its child process was killed.

A task that must run again after its timeout names both codes in its [Retry Policy](/perennial/typescript/tasks/retry-policy/): `on: [...TIMEOUT_CODES]`. The retry of a stuck attempt runs in an isolated child process, and with the default `suspectedTasks` each later attempt of the task runs alone too, not only the retry. A worker with no `isolated` group starts one for it, in the place of one shared seat.

A body that calls `attempt.stopRequest()` between its steps, or gives `attempt.stopSignal` to its calls, stops in time. It costs no child process, and its neighbours go on.

## Work Left by an Async Body

An async attempt ends after its body returns and after the timers that the body left have ended. A timer is tracked when
it is created in the `AsyncLocalStorage` context of the body.

| Tracked | Not tracked |
|---------|-------------|
| `setTimeout`, `setInterval` and `setImmediate` created in the context of the body, including inside a promise continuation that carries the context | Promises and microtasks |
| Timers that a tracked timer's callback creates, because the context follows the callback | Async I/O callbacks |
| Timers still pending when the body's promise settles become pieces of host-held work of the run | A timer created outside the context |
| A timer that a left timer's callback creates after the body settled registers before the creating timer ends its piece | A timer that code of the body creates after the run ended: it runs, and no attempt waits for it |
| A timer that the body ends before it fires (`clearTimeout`, `clearInterval`, `clearImmediate`, `timer.close()` or `using`) ends at once | A timer that the core refuses after the run holds its most work is cleared at once only when a left callback created it |
| The timers of a body that was stopped (its `timeout`, a cancel) and settles after its `cancelGrace` are cleared at once | A timer with the mark of `unref()`: no attempt waits for it, and no cancel round clears it. `ref()` takes the mark away |

The work of a `SHARED_THREAD` body is not tracked: its body runs on a worker-thread seat and has no run work set.

While the body runs, its timers are tracked only by the client and cost no host call. A timer that the body awaits is
never cleared by the tracker, even when the body has more timers than the run's work bound. When the body returns while
a tracked timer is pending, the attempt keeps the value or error that the body returned. It waits up to `cancelGrace`
for the timer to end. After `cancelGrace`, each cancel round clears the live timers; the timer callbacks no longer run.
The child process then takes no new run, and a new child process replaces it. An isolated child process is replaced after
each body that left a timer. A deadline that passes during this wait does not change the result of the body. A body must
still await the promises and async I/O that it starts.

The timers of a durable function belong to its wake-up. See [How a Run Executes](/perennial/typescript/concepts/workflows/durable-functions/#how-a-run-executes).

A client library can start a timer of its own in the context of a body. A `pg` pool starts an idle timer when the body gives
a connection back, and the attempt then waits for that timer up to `cancelGrace`. Make the pool with
`allowExitOnIdle: true`: it marks its idle timers with `unref()`, and the attempt ends when its body returns.

## Cancel in a Workflow

A task run that is a step of a workflow run takes no cancel of its own: `app.cancel` gives `NOT_APPLIED` with `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`. Cancel the workflow run with `runningSteps`: `"STOP_RUNNING_STEPS"` sends a stop request to each running step, and `"LET_RUNNING_STEPS_FINISH"` lets them end. See [Workflow API](/perennial/typescript/concepts/workflows/workflow-api/).

## Next Steps

- [Retry Policy](/perennial/typescript/tasks/retry-policy/)
- [Retrieving Results](/perennial/typescript/tasks/retrieving-results/)
- [Errors Reference](/perennial/typescript/tasks/errors/)
