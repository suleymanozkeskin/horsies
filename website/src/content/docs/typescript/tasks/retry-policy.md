---
title: Retry Policy
summary: Choose which failures start a new attempt of a task run, how long the delay is, and how to make a retried body safe.
related: [defining-tasks, errors, cancellation, retrieving-results, ../../concepts/fencing-token]
tags: [typescript, tasks, retry, attempts, process loss, idempotency]
---

# Retry Policy

A retry policy says which failures of an attempt start a new attempt of the same run. The default of every task is `Retry.none()`: the first failed attempt ends the run. A policy is part of the definition: `defineTask({ ..., retry })`.

## A Complete Example

`tasks.ts` defines four tasks. `flaky` returns a declared error on attempts 1 and 2. `hopeless` returns it on every attempt. `crashy` throws on attempt 1. `noRetry` has no policy.

```ts title="tasks.ts"
import {
  defineError,
  defineTask,
  Definitions,
  Duration,
  err,
  h,
  implement,
  ok,
  PROCESS_LOSS_CODES,
  Retention,
  Retry,
  type TaskResult,
} from "perennial-engine";

export const Unavailable = defineError("UNAVAILABLE", h.object({ attemptNumber: h.int() }));

const RETENTION = Retention.days(1);

export const flaky = defineTask({
  name: "flaky",
  input: h.string(),
  output: h.string(),
  errors: [Unavailable],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: RETENTION,
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(1), on: [Unavailable] }),
});

export const hopeless = defineTask({
  name: "hopeless",
  input: h.string(),
  output: h.string(),
  errors: [Unavailable],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: RETENTION,
  retry: Retry.exponential({
    maxAttempts: 3,
    base: Duration.seconds(1),
    maxDelay: Duration.seconds(4),
    jitterPct: 10,
    on: [Unavailable, ...PROCESS_LOSS_CODES],
  }),
});

export const crashy = defineTask({
  name: "crashy",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: RETENTION,
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: ["UNHANDLED_EXCEPTION"] }),
});

export const noRetry = defineTask({
  name: "no_retry",
  input: h.string(),
  output: h.string(),
  errors: [Unavailable],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: RETENTION,
});

export const flakyBody = implement(flaky, async (attempt, input): Promise<TaskResult<string, h.infer<typeof Unavailable>>> => {
  if (attempt.number < 3) {
    return err(Unavailable({ attemptNumber: attempt.number }));
  }
  return ok(`${input} on attempt ${attempt.number}`);
});

export const hopelessBody = implement(hopeless, async (attempt): Promise<TaskResult<string, h.infer<typeof Unavailable>>> => {
  return err(Unavailable({ attemptNumber: attempt.number }));
});

export const crashyBody = implement(crashy, async (attempt, input): Promise<TaskResult<string>> => {
  if (attempt.number < 2) {
    throw new Error("first attempt fails");
  }
  return ok(`${input} on attempt ${attempt.number}`);
});

export const noRetryBody = implement(noRetry, async (attempt): Promise<TaskResult<string, h.infer<typeof Unavailable>>> => {
  return err(Unavailable({ attemptNumber: attempt.number }));
});

export const definitions = Definitions({ tasks: [flakyBody, hopelessBody, crashyBody, noRetryBody] });
```

`app.ts` is the app of the worker, as in [Defining Tasks](/perennial/typescript/tasks/defining-tasks/).

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

export { definitions };

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: { name: "docs-worker", sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) } },
});

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

export const app = created.value;
```

`producer.ts` sends each task and reads the attempts of each run.

```ts title="producer.ts"
import { Duration, Perennial, type TaskRunRef } from "perennial-engine";

import { crashy, definitions, flaky, hopeless, noRetry } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;
const wait = { maxWait: Duration.seconds(60) };

async function attemptsOf(run: TaskRunRef<unknown, unknown, unknown>): Promise<number> {
  const attempts = await app.attempts(run);

  if (attempts.kind !== "FOUND") {
    throw new Error(`attempts: ${attempts.kind}`);
  }

  return attempts.value.length;
}

try {
  const flakySent = await app.send(flaky, "job");

  if (flakySent.kind !== "SENT") {
    throw new Error(`send refused: ${flakySent.kind}`);
  }

  const flakyEnd = await app.wait(flakySent.run, wait);

  if (flakyEnd.kind === "COMPLETED") {
    console.log("flaky:", flakyEnd.value, "| attempts:", await attemptsOf(flakySent.run));
  }

  const hopelessSent = await app.send(hopeless, "job");

  if (hopelessSent.kind !== "SENT") {
    throw new Error(`send refused: ${hopelessSent.kind}`);
  }

  const hopelessEnd = await app.wait(hopelessSent.run, wait);

  if (hopelessEnd.kind === "UNAVAILABLE") {
    console.log("hopeless: UNAVAILABLE from attempt", hopelessEnd.attemptNumber, "| attempts:", await attemptsOf(hopelessSent.run));
  }

  const crashySent = await app.send(crashy, "job");

  if (crashySent.kind !== "SENT") {
    throw new Error(`send refused: ${crashySent.kind}`);
  }

  const crashyEnd = await app.wait(crashySent.run, wait);

  if (crashyEnd.kind === "COMPLETED") {
    console.log("crashy:", crashyEnd.value, "| attempts:", await attemptsOf(crashySent.run));
  }

  const noRetrySent = await app.send(noRetry, "job");

  if (noRetrySent.kind !== "SENT") {
    throw new Error(`send refused: ${noRetrySent.kind}`);
  }

  const noRetryEnd = await app.wait(noRetrySent.run, wait);

  if (noRetryEnd.kind === "UNAVAILABLE") {
    console.log("no_retry: ended on the first error | attempts:", await attemptsOf(noRetrySent.run));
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
check passed: 4 definitions, 0 builders
[DEFAULT] queue (task flaky): default (priority 50)
[DEFAULT] cancel_grace (task flaky): 5 s
[DEFAULT] output_limit (task flaky): 1 GiB
[DEFAULT] queue (task hopeless): default (priority 50)
[DEFAULT] cancel_grace (task hopeless): 5 s
[DEFAULT] output_limit (task hopeless): 1 GiB
[DEFAULT] queue (task crashy): default (priority 50)
[DEFAULT] cancel_grace (task crashy): 5 s
[DEFAULT] output_limit (task crashy): 1 GiB
[DEFAULT] queue (task no_retry): default (priority 50)
[DEFAULT] retry (task no_retry): none (at most one attempt)
[DEFAULT] cancel_grace (task no_retry): 5 s
[DEFAULT] output_limit (task no_retry): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
flaky: job on attempt 3 | attempts: 3
hopeless: UNAVAILABLE from attempt 3 | attempts: 3
crashy: job on attempt 2 | attempts: 2
no_retry: ended on the first error | attempts: 1
```

## The Policy

| Policy | Delay before attempt n |
|--------|------------------------|
| `Retry.none()` | No retry. This is the default. |
| `Retry.fixed({ maxAttempts, delay, on, jitterPct })` | `delay` each time. `jitterPct` is optional (default 0). |
| `Retry.exponential({ maxAttempts, base, maxDelay, jitterPct, on })` | `min(base * 2^(n-2), maxDelay)`. |

- `maxAttempts` counts every attempt, the first one too. It is from 2 to 32,767.
- `jitterPct` (0 to 100) moves each delay by up to that percentage in both directions. The delay never exceeds `maxDelay`, with its jitter too. `delay` and `base` are at least 1 second, and no delay is below 1 second.
- `on` is the closed list of failures that start a new attempt. A failure that is not in the list ends the run. `on` has no default: a policy always says what it retries.
- A declared error in `on` must be in the `errors` list of the same task. The type checker refuses another error. `Perennial.create` and `perennial check` also refuse it.
- `Retry.none()` has no `on`.

## What `on` Can Name

| Entry | Matches |
|-------|---------|
| A value of `defineError(...)` | The declared error that the body returns with `err(...)`. The task must list it in `errors`. |
| A code text such as `"UNHANDLED_EXCEPTION"` or `"TASK_TIMEOUT"` | An attempt that ends with that Perennial code. |
| `...PROCESS_LOSS_CODES` | An attempt that was lost with its process and that did not cause the loss. See [When a Worker Is Lost](#when-a-worker-is-lost). |
| `...TIMEOUT_CODES` | An attempt that ran longer than its `timeout`: `TASK_TIMEOUT` and `TASK_STUCK`. |

A body on a shared seat that does not stop after its timeout ends with `TASK_STUCK`, not with `TASK_TIMEOUT`. So a policy with `on: ["TASK_TIMEOUT"]` alone does not retry it. Write `on: [...TIMEOUT_CODES]` to retry after every timeout. The retry of a stuck attempt runs in an isolated child process, and with the default `suspectedTasks` each later attempt of the task runs alone too, not only the retry. A worker with no `isolated` group starts one for it, in the place of one shared seat.

A body that returned does not run again after a timeout code. When the work of Perennial after the return stops, the attempt ends with `TASK_STUCK_AFTER_RETURN`. A policy retries it only when `on` names `"TASK_STUCK_AFTER_RETURN"`. Name it only for a body that can run twice: its effects already happened once.

`UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` retry only when listed. `UNHANDLED_MAYBE_OUTCOME` never retries: a body that left a `MAYBE_...` outcome unlooked-at may have written, and a retry could write twice. The type of `on` refuses the code, and `Perennial.create` refuses a policy that lists it with `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`.

`Perennial.create` and `perennial check` also refuse these policies:

- A policy that names `STORED_INPUT_UNREADABLE`, `TASK_RUN_RECORD_UNREADABLE`, `TASK_RUN_BEGIN_REFUSED`, `RESULT_TOO_LARGE`, `STEP_INPUT_REFUSED`, `RUN_LIMIT_FULL`, `CHILD_DEPTH_LIMIT_REACHED` or `SIGNAL_WAIT_TIMED_OUT` (`RETRY_CODE_NOT_DECLARED_BY_TASK`). A task retry policy never retries these ends. The type of `on`, `RetryableBuiltInCode`, leaves these codes out, so the type check refuses such a policy first.
- A policy that names `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` or `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT` without every code of `PROCESS_LOSS_CODES` (`CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`).

## When a Worker Is Lost

By default, a body does not run again when its worker or its child process is lost, for example in a deploy without a drain: the attempt fails, and the run ends as failed. Perennial cannot know whether the body already had its outside effect. [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost) says why, names each code with the time when it comes, and says how to deploy without failed attempts.

To run the body again, name `PROCESS_LOSS_CODES`, and give each outside effect the [operation key](/perennial/concepts/fencing-token/#the-operation-key) of the attempt:

```ts title="charge_order.ts"
import { defineTask, Duration, h, implement, ok, PROCESS_LOSS_CODES, Retry, type TaskResult } from "perennial-engine";

export const chargeOrder = defineTask({
  name: "charge_order",
  input: h.object({ orderId: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.exponential({
    maxAttempts: 5,
    base: Duration.seconds(2),
    maxDelay: Duration.minutes(1),
    jitterPct: 20,
    on: [...PROCESS_LOSS_CODES],
  }),
});

export const chargeOrderBody = implement(chargeOrder, async (attempt, input): Promise<TaskResult<string>> => {
  const answer = await fetch(process.env["PAYMENT_URL"] ?? "http://localhost:8080/charges", {
    method: "POST",
    headers: { "content-type": "application/json", "idempotency-key": attempt.operationKey },
    body: JSON.stringify({ orderId: input.orderId }),
  });
  return ok(await answer.text());
});
```

## A Retried Body Must Be Safe to Run Again

A retry runs the body again, after a failure that may have happened in the middle of a side effect. Two facts make the repeat safe:

- `attempt.operationKey` is the same in every attempt of the run and in every rerun of it. Pass it to an outside system as its equality key: the system then does one effect for the run and all its reruns.
- `attempt.fencingToken` grows with every attempt. A store that refuses a write with a lower token stops an old attempt from overwriting the work of a newer one. See [Fencing Token](/perennial/concepts/fencing-token/).

A task with process-loss codes in `on` is only correct when its outside effects use these two facts.

## Reading the Attempts

`app.attempts(run)` gives `FOUND` with the attempts in attempt order. A run that ended after a retry has one entry per attempt. A retried run keeps one run id.

## Next Steps

- [Errors Reference](/perennial/typescript/tasks/errors/)
- [Cancellation](/perennial/typescript/tasks/cancellation/)
- [Fencing Token](/perennial/concepts/fencing-token/)
