---
title: Testing
summary: Test tasks, graphs and durable functions against a real PostgreSQL test database with TestRuntime, move its clock, replace a body, and inject a crash, a lost reply or a lost worker.
related: [../tasks/defining-tasks, ../workers/worker-setup, ../configuration/app-config, ../../operations/testing]
tags: [typescript, testing, TestRuntime, clock, fault injection, withBody]
---

# Testing

`TestRuntime` runs the real engine on a real PostgreSQL test database. It fakes only two things: the clock, and the faults that you inject. A test runs one due item at a time, so it needs no worker process and no sleep.

## Create a Runtime

`TestRuntime.create(definitions, { url, wakeUpCrashLimit, giveUpAfter })` makes a fresh Perennial schema in the database at `url`. It registers `definitions` on a worker in the same process. The worker needs no `Worker` setting and runs every execution kind. `wakeUpCrashLimit` is 1 to 1,000. The default is 3. `giveUpAfter` is a `Duration` of 0 or more. It says how long the calls of the app repeat a lost or failed database call, as the option of `Perennial.create` does. Zero is one try. The default is 5 seconds.

- The database must exist and must hold no production schema (`TEST_DATABASE_IS_PRODUCTION`). Another live runtime must not hold it (`TEST_DATABASE_IN_USE`).
- `runtime.app` is a `Perennial` app. Use it as in production: `send`, `start`, `wait`, `signal`.
- `runtime.close()` drops the test schema and closes the connections. `await using runtime = ...` closes it at the end of the block.

## A Test with a Retry, a Sleep, a Crash and a Lost Reply

The task `charge_card` calls an outside payment gateway. The durable function `settle_order` charges the card, sleeps for one hour and returns.

`definitions.ts`:

```ts title="definitions.ts"
import {
  defineDurableFunction,
  defineError,
  defineTask,
  Definitions,
  Duration,
  err,
  h,
  implement,
  ok,
  passedUp,
  Retention,
  Retry,
  RunDeadline,
  type TaskResult,
  type WorkflowResult,
} from "perennial-engine";

export const GatewayDown = defineError("GATEWAY_DOWN");

// The call to the outside payment gateway. It retries 3 times in all, 30 seconds apart.
export const chargeCard = defineTask({
  name: "charge_card",
  input: h.object({ orderId: h.string(), cents: h.int() }),
  output: h.object({ receipt: h.string() }),
  errors: [GatewayDown],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(30), on: [GatewayDown] }),
  retention: Retention.days(1),
});

export const settleOrder = defineDurableFunction({
  name: "settle_order",
  version: 1,
  input: h.object({ orderId: h.string(), cents: h.int() }),
  output: h.object({ receipt: h.string(), settledAfterHours: h.int() }),
  errors: [GatewayDown],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(2)),
  retention: Retention.days(1),
});

// The real body calls the gateway. A test replaces it with `withBody`.
export const chargeCardBody = implement(chargeCard, async (): Promise<TaskResult<{ receipt: string }, ReturnType<typeof GatewayDown>>> => {
  return err(GatewayDown());
});

export const settleOrderBody = implement(settleOrder, async (ctx, input): Promise<WorkflowResult<{ receipt: string; settledAfterHours: number }, ReturnType<typeof GatewayDown>>> => {
  const charged = passedUp(await ctx.runStep(chargeCard, { orderId: input.orderId, cents: input.cents }));
  if (charged.kind !== "COMPLETED") {
    return charged;
  }
  // A durable timer. The test moves the clock past it.
  await ctx.sleep(Duration.hours(1));
  return ok({ receipt: charged.value.receipt, settledAfterHours: 1 });
});

export const definitions = Definitions({ tasks: [chargeCardBody], workflows: [settleOrderBody] });
```

`settle.test.ts`:

```ts title="settle.test.ts"
import assert from "node:assert/strict";
import { test } from "node:test";

import { Duration, err, ok, TestRuntime } from "perennial-engine";
import { chargeCard, definitions, GatewayDown, settleOrder } from "./definitions.ts";

const TEST_DATABASE_URL = process.env["TEST_DATABASE_URL"] ?? "";

test("a durable function retries a charge after a gateway outage and settles after its sleep", async () => {
  const created = await TestRuntime.create(definitions, { url: TEST_DATABASE_URL });
  assert.equal(created.kind, "OK");
  if (created.kind !== "OK") {
    return;
  }
  await using runtime = created.value;

  // The gateway is down for the first attempt and up for the second.
  let calls = 0;
  runtime.withBody(chargeCard, async (_attempt, input) => {
    calls += 1;
    return calls === 1 ? err(GatewayDown()) : ok({ receipt: `receipt-${input.orderId}` });
  });

  // The reply of the start is lost; the call repeats itself and the app sees the start.
  runtime.loseNextReply("START");
  // The engine pass that claims the first attempt dies after its commit; a new worker recovers it.
  runtime.crashAt("AFTER_CLAIM_COMMIT");

  const started = await runtime.app.start(settleOrder, { orderId: "o-1", cents: 1250 });
  assert.equal(started.kind, "STARTED");
  if (started.kind !== "STARTED") {
    return;
  }

  // Run due work. The retry waits 30 seconds and the sleep waits 1 hour on the test clock.
  assert.equal((await runtime.runUntilIdle({ maxItems: 200 })).kind, "OK");
  assert.equal(calls, 1);

  assert.equal((await runtime.clock.advance(Duration.seconds(31))).kind, "OK");
  assert.equal((await runtime.runUntilIdle({ maxItems: 200 })).kind, "OK");
  assert.equal(calls, 2);

  assert.equal((await runtime.clock.advance(Duration.hours(2))).kind, "OK");
  assert.equal((await runtime.runUntilIdle({ maxItems: 200 })).kind, "OK");

  const ended = await runtime.app.wait(started.run, { maxWait: Duration.seconds(5) });
  assert.equal(ended.kind, "COMPLETED");
  if (ended.kind === "COMPLETED") {
    assert.deepEqual(ended.value, { receipt: "receipt-o-1", settledAfterHours: 1 });
  }
});
```

Run it against a test database:

```bash
export TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial_test
bun test settle.test.ts
```

```text
 1 pass
 0 fail
Ran 1 test across 1 file.
```

The test proves five behaviours in one run:

- `withBody` replaces the body of `charge_card` in this runtime. The outside gateway is a stand-in that is down for the first attempt.
- `loseNextReply("START")` loses the reply of the start once. The call repeats itself inside `giveUpAfter`, so the app sees `STARTED`.
- `crashAt("AFTER_CLAIM_COMMIT")` kills the next engine pass right after it claims the first attempt. The runtime then recovers as a new worker would.
- `clock.advance(Duration.seconds(31))` moves the clock past the retry delay of 30 seconds. The second attempt runs.
- `clock.advance(Duration.hours(2))` moves the clock past the durable sleep. The function ends.

## The Calls

| Call | Does |
|------|------|
| `runNext()` | Runs one step: the first of these that has work: the recovery, the move of new events into the feed, the due fires, one wake-up, one attempt. `OK(true)` does not say that a body ran. `OK(false)`: nothing was due. Use `runUntilIdle` to run a body to its end. |
| `runUntilIdle({ maxItems })` | Runs due work until none is due. Answers the step count. `maxItems` is 1 to 1,000,000. It gives `ITEM_LIMIT_REACHED` when it ran `maxItems` items and did not yet find that nothing is due: give more than the count of due items. |
| `clock.advance(by)` | Moves the database clock forward. Timers that are now due fire at the next step. `by` is more than 0. |
| `clock.now()` | Reads the database clock. |
| `withBody(task, standIn)` | Runs `standIn` in place of the body of `task` in this runtime. A database step task takes a stand-in with `(tx, input)`. |
| `crashAt(point)` | The next engine pass that reaches `point` dies there. The runtime recovers as a new worker would. |
| `loseNextReply(call)` | The next call of that name commits and its reply is lost once. The call repeats itself, so the app sees the success. This holds for a call of the app of the runtime. A call of an attempt answers its lost reply form, and a call in your own transaction gives `CALLER_TRANSACTION_FAILED`. |
| `loseReplyUntilGiveUp(call)` | The next call of that name commits and the reply of every try is lost until the bound of `giveUpAfter` passes. The app sees the `MAYBE_...` outcome with a `LostReply` for a write, and the transient error of a read. |
| `loseWorker()` | The worker of this process dies with its claims. The next step recovers as a new worker would. |

A jump over more than one due time is an outage of the fleet: nothing ran between, and the next step sees every time as passed. A jump of three hours over a wait of one hour and a run deadline of two hours ends the run by its deadline. To see each time answered in its turn, move the clock in parts and run the due items after each part.

The crash points are: `AFTER_SEND_COMMIT`, `AFTER_CLAIM_COMMIT`, `AFTER_BEGIN_COMMIT`, `CHILD_PROCESS_DIES_IN_BODY`, `BEFORE_END_COMMIT`, `AFTER_END_COMMIT`, `AFTER_WAKE_UP_CLAIM_COMMIT`, `AFTER_WAKE_UP_BEGIN_COMMIT`, `CHILD_PROCESS_DIES_IN_WAKE_UP`, `BEFORE_WAKE_UP_SLICE_COMMIT`, `AFTER_WAKE_UP_SLICE_COMMIT`, `AFTER_FRONTIER_COMMIT`, `AFTER_RECORDED_CALL_COMMIT` (a call of a durable body on another run), `BEFORE_DATABASE_STEP_COMMIT`, `AFTER_SEGMENT_COMMIT` (a durable run moved to its next segment), `AFTER_QUARANTINE_COMMIT` and `AFTER_RUN_END_BEFORE_NOTICE`.

A fault that you arm must happen. When a crash point was never reached, when an armed call lost no reply, or when a second armed crash point took the place of one that had not happened, the end of the runtime throws a `PerennialDefect` that names the fault. Such a test would pass and prove nothing. Each armed lost reply stands for one call: arm `"SEND"` twice, and the next two calls lose a reply. Arm it again before each later call of the same name; then a call that lost no reply leaves an arm, and the end reports it. Close the runtime with `await using`: when the test itself failed first, JavaScript then gives a `SuppressedError` with both errors. A `close()` in a `finally` block hides the error of the test.

`loseNextReply` names a call such as `"SEND"`, `"START"` or `"SIGNAL"`. The calls `SERVE`, `CREATE`, `CHECK`, `PARSE` and `TEST_RUNTIME` have no reply to lose. Naming one is a defect.

## What a Test Run Covers

- A test runtime runs bodies in the process of the test, not in a child process. A body has the timeout, the stop request and the cancel grace that a worker gives it, and these times pass in real time, not on the test clock. `CHILD_PROCESS_DIES_IN_BODY` lets the body run to its end, then ends the attempt as if its child process had died. The effects of the body stay, and a retry makes them again. `CHILD_PROCESS_DIES_IN_WAKE_UP` lets the child process of a wake-up die before the wake-up commits its end. The wake-up runs again, and the run is quarantined at the wake-up crash limit of the runtime. Use a live worker for the proof of a child process crash or of an execution mode. See [Execution Modes](/perennial/typescript/workers/thread-seats/).
- A graph and a durable function run through their real engine. `clock.advance` is the way to pass a sleep, a deadline or a retry delay.
- A test that sleeps for real time is a bug. Move the clock instead.

## Things to Avoid

- Do not point `TestRuntime.create` at a database that you use for anything else.
- Do not share one test database between two runtimes at once.
- Do not replace a body with `withBody` in a test that must prove the real body. Test the real body in its own test.
