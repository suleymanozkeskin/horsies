---
title: Durable Functions
summary: A workflow that you write as an async function. The body runs tasks, waits for signals and time, and branches with ordinary code. The run survives crashes and deployments because every call is recorded and replayed.
related: [signals, workflow-api, subworkflows, ../../quick-start/getting-started, ../../../concepts/workflows/workflow-semantics]
tags: [typescript, durable function, defineDurableFunction, replay, steps, signals, versions]
---

# Durable Functions

A durable function is one of the two forms of a workflow. The other form is a [graph](/perennial/typescript/concepts/workflows/workflow-api/). Both forms run on the same engine. They have the same run states, the same commands, the same deadlines, the same signals and the same child runs.

A durable function is an async function. The body runs steps (tasks), waits for signals and time, and decides with `if` and `switch`. The run can wait for days. While it waits, after a short linger, it holds no worker seat and no process.

## An Example

The program has four files. `tasks.ts` defines two tasks. `workflow.ts` defines a checkout. The function prices an item and checks the stock at the same time, waits for an approval signal, sleeps, and returns a receipt. `app.ts` is the app of the worker. `producer.ts` starts two runs. The first run is approved. The second run asks for an item that is out of stock.

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Duration, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

export const priceItem = defineTask({
  name: "price_item",
  input: h.string(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const priceItemBody = implement(priceItem, async (_attempt, sku): Promise<TaskResult<number>> => {
  return ok(sku.length * 100);
});

export const checkStock = defineTask({
  name: "check_stock",
  input: h.string(),
  output: h.bool(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const checkStockBody = implement(checkStock, async (_attempt, sku): Promise<TaskResult<boolean>> => {
  return ok(!sku.startsWith("x"));
});
```

`workflow.ts`:

```ts title="workflow.ts"
import {
  defineDurableFunction,
  defineError,
  definePublishedValue,
  defineSignal,
  Duration,
  err,
  h,
  Instant,
  implement,
  ok,
  Retention,
  RunDeadline,
  type WorkflowResult,
} from "perennial-engine";

import { checkStock, priceItem } from "./tasks.ts";

export interface CheckoutInput {
  readonly orderId: string;
  readonly sku: string;
}

export interface Receipt {
  readonly receiptId: string;
  readonly totalCents: number;
  readonly startedAt: Instant;
  readonly approvedBy: string;
}

export const OutOfStock = defineError("OUT_OF_STOCK", h.object({ sku: h.string() }));
export const NotApproved = defineError("NOT_APPROVED", h.object({ orderId: h.string() }));
export const PricingTimedOut = defineError("PRICING_TIMED_OUT", h.object({ orderId: h.string() }));
const CHECKOUT_ERRORS = [OutOfStock, NotApproved, PricingTimedOut] as const;
export type CheckoutError = h.infer<(typeof CHECKOUT_ERRORS)[number]>;

export const STAGE = definePublishedValue({ name: "stage", value: h.string() });

export const approved = defineSignal({
  name: "approved",
  payload: h.object({ by: h.string() }),
  bufferLimit: 5,
  matchKey: "REQUIRED",
});

export const checkout = defineDurableFunction({
  name: "checkout",
  version: 1,
  input: h.object({ orderId: h.string(), sku: h.string() }),
  output: h.object({ receiptId: h.string(), totalCents: h.int(), startedAt: h.instant(), approvedBy: h.string() }),
  errors: CHECKOUT_ERRORS,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
  signals: [approved],
  published: [STAGE],
});

type CheckoutResult = WorkflowResult<Receipt, CheckoutError>;

export const checkoutBody = implement(checkout, async (ctx, input): Promise<CheckoutResult> => {
  const startedAt = await ctx.now();
  const receiptId = await ctx.newId();
  await ctx.publish(STAGE, "pricing");

  const price = await ctx.startStep(priceItem, input.sku);
  const stock = await ctx.startStep(checkStock, input.sku);
  const both = await ctx.waitAll([price, stock], { until: Duration.minutes(1) });
  if ("kind" in both) return err(PricingTimedOut({ orderId: input.orderId }));
  const [priced, stocked] = both;
  if (priced.kind !== "COMPLETED") return priced;
  if (stocked.kind !== "COMPLETED") return stocked;
  if (!stocked.value) return err(OutOfStock({ sku: input.sku }));

  await ctx.publish(STAGE, "waiting for approval");
  const approval = await ctx.wait(approved.arrival({ matchKey: input.orderId }), { until: Duration.minutes(10) });
  if (approval.kind === "TIME_REACHED") return err(NotApproved({ orderId: input.orderId }));

  await ctx.sleep(Duration.seconds(1));
  await ctx.publish(STAGE, "done");
  return ok({ receiptId, totalCents: priced.value, startedAt, approvedBy: approval.payload.by });
});
```

`app.ts` builds the app and exports it as `app`, the name that `perennial check` and `perennial worker` load:

```ts title="app.ts"
import { Definitions, Duration, Perennial } from "perennial-engine";

import { checkStockBody, priceItemBody } from "./tasks.ts";
import { checkoutBody } from "./workflow.ts";

export const definitions = Definitions({
  tasks: [priceItemBody, checkStockBody],
  workflows: [checkoutBody],
});

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "docs-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    workflows: { wakeUpCrashLimit: 3 },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export const app = created.value;
```

`producer.ts`:

```ts title="producer.ts"
import { Duration, Perennial, type ChangeToken } from "perennial-engine";

import { definitions } from "./app.ts";
import { approved, checkout, STAGE } from "./workflow.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  const started = await app.start(checkout, { orderId: "o-1", sku: "widget" });
  if (started.kind !== "STARTED") throw new Error(`start refused: ${started.kind}`);
  const run = started.run;

  // Wait until the run publishes that it waits for the approval.
  let token: ChangeToken | undefined;
  for (;;) {
    const seen = token === undefined
      ? await app.waitPublished(run, STAGE, { maxWait: Duration.seconds(10) })
      : await app.waitPublished(run, STAGE, { after: token, maxWait: Duration.seconds(10) });
    if (seen.kind !== "SEEN") throw new Error("the run did not reach the approval");
    if (seen.value === "waiting for approval") break;
    token = seen.token;
  }

  const signaled = await app.signal(run, approved, { by: "ada" }, { matchKey: "o-1" });
  if (signaled.kind !== "SIGNALED") throw new Error(`signal: ${signaled.kind}`);

  const first = await app.wait(run, { maxWait: Duration.seconds(30) });
  if (first.kind !== "COMPLETED") throw new Error(`checkout: ${first.kind}`);
  console.log("receipt total:", first.value.totalCents, "approved by:", first.value.approvedBy);

  const second = await app.start(checkout, { orderId: "o-2", sku: "xylophone" });
  if (second.kind !== "STARTED") throw new Error(`start refused: ${second.kind}`);
  const ended = await app.wait(second.run, { maxWait: Duration.seconds(30) });
  switch (ended.kind) {
    case "OUT_OF_STOCK":
      console.log("declared error OUT_OF_STOCK for", ended.sku);
      break;
    default:
      throw new Error(`checkout: ${ended.kind}`);
  }
} finally {
  await app.close();
}
```

```bash
perennial check app.ts
perennial worker app.ts
bun producer.ts
```

```text
check passed: 3 definitions, 0 builders
[DEFAULT] queue (task price_item): default (priority 50)
[DEFAULT] retry (task price_item): none (at most one attempt)
[DEFAULT] cancel_grace (task price_item): 5 s
[DEFAULT] output_limit (task price_item): 1 GiB
[DEFAULT] queue (task check_stock): default (priority 50)
[DEFAULT] retry (task check_stock): none (at most one attempt)
[DEFAULT] cancel_grace (task check_stock): 5 s
[DEFAULT] output_limit (task check_stock): 1 GiB
[DEFAULT] queue (workflow checkout version 1): default (priority 50)
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
receipt total: 600 approved by: ada
declared error OUT_OF_STOCK for xylophone
```

- `defineDurableFunction` takes `name`, `version`, `input`, `output`, `execution` and `deadline` as required fields. The deadline is `RunDeadline.after(duration)` or `RunDeadline.NO_DEADLINE`.
- `errors` lists the declared errors of the function. The body returns one as `err(OutOfStock({ sku }))`. The caller of `app.wait` gets it as a value with `kind: "OUT_OF_STOCK"`.
- `implement(definition, body)` gives the body. The `Definitions` of a process lists the implementations.
- `app.wait(run, ...)` answers `COMPLETED`, a declared error of the function, `NOT_COMPLETED`, `STILL_OPEN` or `NOT_READ`. See [Retrieving Results](/perennial/typescript/tasks/retrieving-results/).

## Declare Wait Targets

A version of a durable function lists the tasks and child workflows that its runs can start. These are its wait edges. The list holds:

- the target that each step and child call of the body names;
- the definitions in `among` of each call;
- the definitions in `otherTargets` of `defineDurableFunction`.

`perennial check` and `Perennial.create` read the source of the body for this list.

**A call that picks its target at run time lists its candidates in `among`.** Each step and child call takes it: `ctx.runStep(picked, order, { among: [chargeCard, refundCard] })`. Write the list at the call, by name. The check cannot read a list that a variable holds.

- With no `among`, a call with a variable of the body or with an expression is refused with `WAIT_TARGETS_NOT_DECLARED`. An `otherTargets` does not replace the list of the call.
- When the code picks a definition outside the list, the run is quarantined with `STEP_NOT_IN_DEFINITIONS`, before the step is written. A step that is already recorded is not checked again, so a deploy can change the list.

A call names a definition by the variable, or by the member of an object, that holds it. With `const sendEmail = defineTask({ name: "send_email_v2", ... })`, the call `ctx.runStep(sendEmail, input)` names `send_email_v2`. For this, `perennial check` and `Perennial.create` read the source line of each `defineTask`, `defineDatabaseStepTask`, `defineDurableFunction` and `defineGraph` call. An import with another name (`import { sendEmail as mail }`) and a definition that a function of the program makes are not followed: list them in `otherTargets`. When a source file cannot be read, the check compares the name of the definition: `sendEmail` names `send_email`.

**`otherTargets: [taskOrWorkflow, ...]` is for calls that the check cannot follow:** a body whose source it cannot read, a context that goes to another function, and a name that it does not follow, as above. The check does not read the helpers of a body. So a body whose calls stand in a helper lists every target in `otherTargets`, also when these calls have an `among`.

- With no `otherTargets`, `WAIT_TARGETS_NOT_DECLARED` refuses a body that the check cannot read and a context that goes to another function. `STEP_CALL_NOT_IN_DEFINITIONS` refuses a call by a name that the check does not follow.
- With an `otherTargets`, `perennial check` lists a context that goes to another function, and a name that it does not follow, as the finding `WAIT_TARGET_NOT_NAMED`. A body that it cannot read is the finding `BODY_SOURCE_NOT_AVAILABLE` or `BODY_SCAN_BOUND_REACHED`. Make sure that the list holds every target. A finding does not refuse the app, and `perennial check` ends with the exit code 7.

The wait edges stay the same when the build adds an unrelated task or workflow, so the next deploy does not refuse the version with `VERSION_DEFINITION_CONFLICT`.

A body that reads another run (`ctx.state`, `ctx.published`) or waits on it (`ChangeOf.end`, `ChangeOf.state`, `ChangeOf.published`, `ChangeOf.reply`) lists the definition of that run in `otherTargets`. A child of the run is another run too. `perennial check` refuses such a body with `WAIT_TARGETS_NOT_DECLARED` when `otherTargets` is empty, and when the call writes a definition that `otherTargets` does not list (`ChangeOf.end(chargeCard.ref(runId))`). A ref whose definition the call does not write is checked at run time: a read or a wait of a run whose definition is not listed quarantines the run with `OBSERVED_RUN_NOT_IN_DEFINITIONS`. A read of a published value, or a wait on one, whose name the definition of the run does not register answers `NOT_READ` with the reason `INVALID_CALL` and the code `PUBLISHED_VALUE_NOT_DECLARED`, and the run goes on. The record keeps that answer, also after a deploy that registers the name. A token of another run, of another value or of the other kind of wait answers `TOKEN_OF_ANOTHER_RUN` at once.

<!-- ts-check: skip partial -- shows a step chosen by a helper and its candidates -->
```ts
implement(settleOrder, async (ctx, order) => {
  const picked = pickCardTask(order);
  const settled = await ctx.runStep(picked, order, { among: [chargeCard, refundCard] });

  return settled.kind === "COMPLETED" ? ok({ orderId: order.orderId }) : settled;
});
```

## How a Run Executes

A run of a durable function is a record of calls. The worker runs the body in a **wake-up**:

1. The wake-up starts the body from its first line, with the recorded input.
2. A call on the context that the record already holds is not run again. It returns the recorded answer. This is the **replay**.
3. The first call that the record does not hold runs for real, and its answer is recorded.
4. A call that has to wait (a step that has not ended, a signal that has not come, a sleep) suspends the body. For a queued step, a child run or a signal, the wake-up first keeps its seat for a short time (`workflows: { linger }` of the `Worker`, default 2 s), because the answer can come soon. Due work that finds no free seat takes the seat at once. Then the wake-up ends, and the run holds no seat.
5. When the wait is over (a step ended, a signal arrived, the time passed), a new wake-up replays the record up to the wait and goes on.

A wake-up holds its seat until its body has settled, and until the timers that the body left have ended. So the next wake-up of the run never starts beside them. The body of a durable function starts no timer itself (see [The Rules of the Body](#the-rules-of-the-body)), but a library that it calls can start one. [Work Left by an Async Body](/perennial/typescript/tasks/cancellation/#work-left-by-an-async-body) says which timers count.

- When the body suspends, the timers that it left are cleared at once. When it returns or throws, they have 5 s to end, and are cleared then.
- When the body returns and no step of the run is open, the end of the run is recorded at once. The result does not wait for timers that the body left.
- When the body returns with open steps, the run stops them and ends in a later wake-up. The worker that still holds the seat starts that wake-up when the seat is free.
- The timers that a database step leaves belong to the wake-up too. The timers that an inline step leaves have the `cancelGrace` of its task.
- JavaScript cannot stop a running function. A body that does not settle after its suspend holds the seat up to the time limit of the wake-up (`workflows: { wakeUpTimeLimit }` of the `Worker`, default 60 s) and 5 s more. Then the worker replaces the child process, also a shared one. It kills a shared child when the other runs in it have ended, and after `maxDrainTime` at the latest.

A stop or a crash of a worker ends its wake-up. The next wake-up replays the record, so a run goes on from where it was. The run holds no state in the process. A run that waits for a signal goes on after every worker stopped. A signal that is sent while no worker runs is stored until a worker starts. See [a signal across a worker restart](/perennial/typescript/concepts/workflows/signals/#a-signal-across-a-worker-restart).

A run is quarantined when its count of failed wake-ups reaches `workflows.wakeUpCrashLimit` (a field of the `Worker`), so that a bug does not loop for ever. These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run and a body that does not stop (reason `WAKE_UP_CRASH_LIMIT_REACHED`), a statement that the database refuses for a cause that stays (`DATABASE_STATEMENT_REFUSED`), a stored row or an answer of the database that breaks its contract (`RECORD_UNREADABLE`), and a value codec that fails on the value that ends the run (`RESULT_REFUSED_BY_VALUE_CODEC`). A stored value that does not decode into its declared type gives `RECORD_UNREADABLE` at once, at every limit. A stop, a lost worker and a database failure that can clear (such as 40P01 or 40001) do not count. A wake-up that ran well sets the count to 0. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit).

A step that the record holds is not run again. A step that started before a crash and has not ended is claimed by a worker like any task run. The retry policy of the task applies.

### An Inline Step That Does Not Stop

The time limit of the wake-up can pass while an inline step runs. Its body then gets a stop request with the cause `WAKE_UP_TIME_LIMIT`, and the `cancelGrace` of its task does not run. JavaScript cannot stop a running function, so a body that does not read the request goes on:

- **Its effects happen.** A row that the body writes to your database, or a request that it sends, is not undone.
- **Its result is dropped.** The step ends with `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT` when the body settled.
- **Nothing starts beside it.** The next wake-up of the run, and a retry of the step, start after the body settled.
- A body that has not settled 5 s after the limit is stuck. The worker replaces the child process, and the step ends with `TASK_STUCK`.

Read `attempt.stopRequest()` before each effect, and return the request when there is one. [Cancellation](/perennial/typescript/tasks/cancellation/) shows such a body. A limit can still pass between the read and the effect. Make the effect safe to repeat when a retry policy names this code.

## The Rules of the Body

Replay needs a body that makes the same calls in the same order, given the same recorded answers. The body therefore:

- reads no clock, no randomness, no file, no network and no database directly. It reads time with `await ctx.now()`, makes an id with `await ctx.newId()`, and puts every other effect in a task. `await ctx.record(schema, compute)` runs a pure function once and records its value.
- starts no concurrency of its own: no `Promise.all`, `Promise.allSettled`, `Promise.race`, `Promise.any`, timer (`setTimeout`, `setInterval`, `setImmediate`, `queueMicrotask`) and no `new Worker()`. Use `ctx.startStep` with `ctx.waitAll`, and `ctx.sleep`.
- does not catch the suspend of a `ctx` call and go on. A `try` around a `ctx` call that swallows the suspend quarantines the run with `DURABLE_SUSPEND_SWALLOWED`: the state of the run is `QUARANTINED` and the quarantine reason names the code.
- does not catch the error of a `ctx` call that quarantined the run, and go on. A recorded value that does not fit its declared type quarantines the run with `RECORD_UNREADABLE`. When the value codec raises on a value of a `ctx` call or on a stored value, the wake-up ends, and the run is due again after 5 seconds. When it raises on the returned value, the wake-up ends with `RESULT_REFUSED_BY_VALUE_CODEC`: the run is due again after 30 seconds, and the end counts toward `wakeUpCrashLimit`. A call that has no `InvalidCall` outcome quarantines the run with `WORKFLOW_CODE_RAISED` when Perennial refuses it: a step input, a published value or a reply that does not fit its schema, an option that the call does not take, a length with a part below one microsecond, an `until` that is no time, a step deadline of zero length, a sleep of zero, a second reply to one signal. The detail of the quarantine names the call and the code of the refusal. A `catch` around the `ctx` call does not change that, and each later `ctx` call throws the same error. A call that has an `InvalidCall` outcome, for example `ctx.signal`, gives the refusal to the body, and the body goes on. A step or a child whose input is above the stored value limit does not quarantine the run: it ends at its start with a `NOT_COMPLETED` outcome and the code `STEP_INPUT_REFUSED`, and the body gets that outcome. This end is recorded, so a replay gives the same end, also after you raise the limit.
- makes the calls of a replay in the same order. A replay that meets another kind of call, another name or another order quarantines the run with `JOURNAL_MISMATCH`, and so does a body that returns before it made every recorded call. A replay that meets another input for a recorded step quarantines it with `STEP_INPUT_CHANGED`.
- makes one `ctx` call at a time. A call with no `await` runs until it ends. A call that comes while another one runs is refused, and the run is quarantined with `WORKFLOW_CODE_RAISED`, also when the body catches the refusal. To run steps beside each other, start each one with `await ctx.startStep(...)` and wait with `ctx.waitAll`.

`Perennial.create` and `perennial check` scan the body for direct reads of a clock, randomness, files, the network and the database. A body that calls `Date.now()` is refused with the problem `DURABLE_BODY_READS_CLOCK`. The other codes are `DURABLE_BODY_READS_RANDOMNESS`, `DURABLE_BODY_CALLS_NETWORK`, `DURABLE_BODY_CALLS_DATABASE`, `DURABLE_BODY_READS_ENVIRONMENT`, `DURABLE_BODY_READS_FILE` and `DURABLE_BODY_CONCURRENCY_PRIMITIVE`. The compute of `ctx.record` is scanned too: a call on the context gives `RECORD_FUNCTION_CALLS_ENGINE`, and file, network or database work gives `RECORD_FUNCTION_DOES_IO`. A body whose source is not available gives `BODY_SOURCE_NOT_AVAILABLE`, and a body over a bound of the scan gives `BODY_SCAN_BOUND_REACHED`. These two are findings: they do not refuse the app. With no `otherTargets`, such a body is refused with `WAIT_TARGETS_NOT_DECLARED`. See [Versions and Patches](#versions-and-patches) for a code change that keeps open runs valid.

The body scan reads only direct calls in the body source. It cannot see a call through helpers, type aliases or renamed imports, and it cannot see a body whose source it cannot read. A body that gives its context to a helper needs `otherTargets`; a side effect in a helper that reaches no recorded context call can repeat on every replay.

### The Rules Hold for Every Helper

The rules hold for the body **and for every function that the body calls**, at every depth. A helper gets the time, an id or a random value as an argument, from `await ctx.now()`, `await ctx.newId()` or `await ctx.record(schema, compute)`. A helper does no I/O: a task does it.

<!-- ts-check: skip partial -- shows one helper in the wrong and in the right form -->
```ts
// Wrong: the helper reads the clock. Each replay makes another invoice.
function makeInvoice(order: Order): Invoice {
  return { orderId: order.orderId, issuedAt: Instant.fromDate(new Date()) };
}

// Right: the helper gets the time, and the record of the run holds it.
function makeInvoice(order: Order, issuedAt: Instant): Invoice {
  return { orderId: order.orderId, issuedAt };
}

// In the body:
const invoice = makeInvoice(order, await ctx.now());
const sent = await ctx.runStep(sendInvoice, invoice);
```

**What the check reads.** `Perennial.create` and `perennial check` read the text of the body only. They read no helper: `makeInvoice` with the clock read passes the check. So this rule is yours to keep.

**What happens when a helper breaks the rule:**

- The value goes into the input of a step: the next replay finds another input, and the run is quarantined with `STEP_INPUT_CHANGED`.
- The value decides which `ctx` call comes next: the run is quarantined with `JOURNAL_MISMATCH` at the first call that differs.
- In both cases the run does not fail, and a step that the record holds does not run again. The run waits until you repair the code and unblock it.
- A request, a file or a row that the helper itself writes is in no record. It happens again on each replay, and nothing reports it.
- A value that reaches no `ctx` call is not compared either.

**How to find it before a deploy.** `app.ops.replayTest({ maxRuns: 1_000 })` replays the open runs on this build and gives `REPLAY_FOUND_PROBLEMS` with the runs that would be quarantined. It needs open runs with a recorded call after the helper. A repair that adds a `ctx` call changes the order of the calls of open runs: put it behind a patch, see [Versions and Patches](#versions-and-patches).

## The Calls of the Context

| Call | What it does |
|------|--------------|
| `ctx.runStep(task, input)` | Sends a task run as a step and waits for its end. The answer is `COMPLETED` with a `value`, a declared error of the task as itself, or `NOT_COMPLETED` with a `reason`. A step whose `startBy` (`FirstAttempt(time)` or `EveryAttempt(time)`) names a time that passed before the start of the step sends no task run: it ends `NOT_COMPLETED` with `DEADLINE_PASSED_BEFORE_ATTEMPT`. |
| `ctx.startStep(task, input)` | Sends a step with no wait. It gives a `Pending`. Pass it to `waitFirst`, `waitAll` or `stopSteps`. |
| `ctx.startSteps(task, items)` | Sends one step of `task` for each item `{ input, startBy, priority, endHooks }`, 1 to 10,000, and gives their `Pending` in item order for `waitAllList`. An item that a full run limit or a passed start bound refuses is a step that failed; the other items start. A list that does not fit into the segment starts nothing: raise `maxStepsPerSegment` (default 1,000). A wait takes one place of the segment too, so with a wait the largest list is 9,999. |
| `ctx.runInlineStep(task, input)` | Runs a short task in the seat of the wake-up, with no queue. It takes no deadline and no priority. A step that passes its timeout, or that still runs at the time limit of its wake-up, gets a stop request. JavaScript cannot stop its body: see [An Inline Step That Does Not Stop](#an-inline-step-that-does-not-stop). The step ends when its code has stopped, so a retry never starts beside it. It also gets a stop request when the run is cancelled or failed with its running steps, and when the deadline of the run or the window of an end request passes (`WORKFLOW_RUN_ENDING`): it has the same grace, its result is dropped, it ends cancelled, and then the run ends. When its worker stops (`WORKER_DRAINING`), it gets a stop request and can run on up to the drain deadline of the worker. The retry policy of the task applies. `check` refuses `INLINE_STEP_OF_LIMITED_TASK`, `INLINE_STEP_TASK_PUBLISHES_VALUE` and `INLINE_STEP_ISOLATION_REFUSED`, and, for an app with a worker, `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`. |
| `ctx.runDatabaseStep(task, input)` | Runs a `defineDatabaseStepTask` task. Its body writes your tables in the transaction that records the step. The `retry` of the task applies. A body that returns after a refused call or a failed statement of its transaction stores nothing: the attempt ends with `STEP_TRANSACTION_ABORTED`, and a retry policy can name this code. A deadlock or a serialization failure (SQLSTATE class 40) uses no attempt: the next wake-up runs the step again. The body holds no lock of the run: a signal, a cancel and a pause of the run do not wait for it. When another worker took the run during the body, nothing of the step is written. See [Database Steps](#database-steps). |
| `ctx.runChild(workflow, input)`, `ctx.startChild(workflow, input, { whenParentEnds })` | Starts a durable function or a graph as a child run. See [Subworkflows](/perennial/typescript/concepts/workflows/subworkflows/). |
| `ctx.send`, `sendKeyed`, `start`, `startKeyed`, `signal`, `signalOrStart` | The writes of an app, recorded. The body does not wait for the run that it made. A target that is not registered quarantines the run with `SENT_RUN_NOT_IN_DEFINITIONS`. An argument that Perennial refuses is recorded too: `send`, `start` and `signalOrStart` give `INVALID_CALL` with the code and the `field` of the refusal, for example `DEADLINE_NOT_AFTER_DUE_TIME` at `startBy`, and the replay gives the same refusal. When the worker cannot make the id of the new run (its clock is outside the time range of an id), nothing is recorded: the wake-up ends, and the run is due again after 5 seconds. |
| `ctx.state(run)`, `ctx.published(run, value)` | Reads, recorded. List the definition of the other run in `otherTargets`. |
| `ctx.publish(value, v)` | Writes a published value of this run. No outcome. A value over the registered limit quarantines the run. No step records it: after a deploy that raises the limit, an unblock publishes the value. |
| `ctx.reply(received, value)` | Answers a received signal that has a reply type. A second reply to one signal is a defect (`PerennialDefect`): it writes nothing and quarantines the run. |
| `ctx.wait(member, { until, unfinished })` | Waits for one member (a signal arrival, the end request, a `Pending`, a `ChangeOf` member), or for `until`. The answer is the answer of the member itself, or `TIME_REACHED`. See [Members That Have Not Finished](#members-that-have-not-finished). |
| `ctx.waitFirst(members, { until, unfinished })` | Waits for the first of 2 to 8 named members, or for `until`. The answer is `FIRST` with `member` and `answer`, or `TIME_REACHED`. See [Waits for the First Member](#waits-for-the-first-member). |
| `ctx.waitFirstList(members, { until, unfinished })` | Waits for the first of a list of 1 to 10,000 members that the program builds at run time, or for `until`. The answer is `FIRST_OF_LIST` with `index` and `answer`, or `TIME_REACHED`. |
| `ctx.waitAll(members, { until, onSignal })` | Waits for 1 to 8 members. With no options it answers a tuple in the order of the members. With `until`, the answer can be `TIME_REACHED`. A signal in `onSignal` ends the wait early. `ctx.waitAllList(list)` takes 1 to 10,000 members. |
| `ctx.stopSteps(pending)` | Stops 1 to 1,000 open steps or children, and waits until each one has ended. A running step has its cancel grace. A step that ended keeps its outcome. |
| `ctx.sleep(until)` | Suspends for a `Duration` (more than 0) or until a time (a `Date` or an `Instant`, such as one from `ctx.now()`). A sleep past the deadline of the run is not refused: the run ends `DEADLINE_PASSED`. |
| `ctx.now()`, `ctx.newId()` | A recorded time and a recorded id. |
| `ctx.record(schema, compute)` | Runs `compute` once and records its value. It answers `OK` with the value, or `ERR` with `VALUE_TOO_LARGE` for a value above 1 MiB. |
| `ctx.patchApplies(patch)` | Recorded: true in a run that first asks for the patch on a build that has it. False in a run whose record already goes past that first call. Each later call gives the same answer, until a new segment. |
| `ctx.newSegment(workflow, input)` | Goes on in a fresh record with the same run id. See below. |
| `ctx.cancel`, `pause`, `resume`, `unblock`, `fail`, `requestEnd`, `moveToVersion` | The commands of an app, recorded. A body cannot command its own run. |
| `ctx.segmentStepsLeft()` | The calls left in the segment. |
| `ctx.origin()`, `ctx.rootOrigin()` | What made this run, and the origin of the root run of its tree. A rerun starts a new tree, so its `rootOrigin()` is `RERUN_OF` with its direct source. |

## The Kinds of a Step

| Call | Where the body runs | Use it for |
|------|---------------------|------------|
| `ctx.runStep`, `ctx.startStep` | In a task run of its own. It waits in the queue of the task, and each worker that serves the queue can run it. | Most work. |
| `ctx.runInlineStep` | In the seat of the wake-up, with no queue. | Short work. The `timeout` of the task is below `wakeUpTimeLimit` of the worker, 60 seconds by default. |
| `ctx.runDatabaseStep` | In the seat of the wake-up, in the transaction that records the step. | Writes to your own tables in the Perennial database. See [Database Steps](#database-steps). |

- Each kind keeps its result in the record of the run. A replay does not run the body again.
- A worker that dies during a `runStep` or a `runInlineStep` ends the attempt with a code of `PROCESS_LOSS_CODES`. The step is tried again only when the `retry` policy of the task lists the code (see [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost)). A database step runs again without a policy: nothing of it was recorded.
- An inline step has no live output. Perennial records a call of `attempt.output.write` as a failure, and the body goes on.
- `perennial check` refuses an inline step of an `"ISOLATED"` task, and of a `"SHARED_THREAD"` task in a `"SHARED_ASYNC"` function (`INLINE_STEP_ISOLATION_REFUSED`), of a task with a run limit (`INLINE_STEP_OF_LIMITED_TASK`), of a task that publishes a value (`INLINE_STEP_TASK_PUBLISHES_VALUE`), and of a task whose `timeout` is not below the time limit of the wake-up (`INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). It compares the `timeout` only when the app has a worker, so run the check on the app of the worker.

## Steps and Their Failure

A step that ends with a declared error of its task comes back as that error. The author decides what a declared error means for the run: return an error of the function, compensate, or go on.

A step that fails, is cancelled or misses its deadline comes back as `NOT_COMPLETED` with a `reason`. A body that returns that answer ends the run as failed, with the step as the cause (`FAILED_OUTCOME_RETURNED`). The example does this with `return priced;`. A body that gets a failed outcome from a call and never looks at it ends the run with `UNHANDLED_FAILED_OUTCOME`. A step of `ctx.startStep` that the body never waits for does not count. `ignore(outcome)` is the written discard.

### Pass a Failure Up

When a failure of a step or a child is also the failure of the run, return `passedUp(outcome)`:

<!-- ts-check: skip partial -- the end of a durable body; the page shows no body around it -->
```ts
const reserved = passedUp(await ctx.runStep(reserveStock, order));
if (reserved.kind !== "COMPLETED") return reserved;
return ok(reserved.value);
```

- `COMPLETED` and `NOT_COMPLETED` stay as they are. The run then ends as in the paragraph above.
- A declared error becomes `err(error)`: the run ends with that error.
- The compiler refuses `return reserved` when the errors of the function do not include a declared error of the step. Add the error to the function, or say with a branch what it means for the run.
- Handle a failure on the outcome itself, and use `passedUp` only to return it. A read of `kind` of the result is not a look at the outcome when the step gave a declared error: a body that handles the `ERR` there and returns something else ends the run with `UNHANDLED_FAILED_OUTCOME`.

It takes the outcome of `runStep`, `runInlineStep`, `runDatabaseStep` and `runChild`, and each outcome that `waitAll` gives for a `Pending`.

## Database Steps

A database step writes your own tables and the record of the step in one transaction. Both commit, or neither does. Declare the task with `defineDatabaseStepTask`, list its body in `Definitions({ tasks: [...] })`, and call it with `ctx.runDatabaseStep(task, input)`:

<!-- ts-check: alone -->
```ts
import { Duration, defineDatabaseStepTask, defineDurableFunction, defineTask, h, implement, ok, RunDeadline } from "perennial-engine";
import type { DatabaseStepResult, TaskResult, WorkflowResult } from "perennial-engine";

const Payment = h.object({ orderId: h.string(), cents: h.int() });

const sendReceipt = defineTask({
  name: "send_receipt",
  input: Payment,
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

export const sendReceiptBody = implement(sendReceipt, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`receipt for ${input.orderId}`);
});

const recordPayment = defineDatabaseStepTask({
  name: "record_payment",
  input: Payment,
  output: h.string(),
  timeout: Duration.seconds(10),
});

export const recordPaymentBody = implement(recordPayment, async (tx, input): Promise<DatabaseStepResult<string>> => {
  await tx.connection.query("UPDATE orders SET paid_cents = paid_cents + $1 WHERE order_id = $2", [
    input.cents,
    input.orderId,
  ]);
  const sent = await tx.now.send(sendReceipt, input);

  if (sent.kind !== "SENT_ON_COMMIT") {
    return sent;
  }

  return ok(sent.run.id.toText());
});

const takePayment = defineDurableFunction({
  name: "take_payment",
  version: 1,
  input: Payment,
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
});

export const takePaymentBody = implement(takePayment, async (ctx, input): Promise<WorkflowResult<string>> => {
  const recorded = await ctx.runDatabaseStep(recordPayment, input);

  if (recorded.kind !== "COMPLETED") {
    return recorded;
  }

  return ok(recorded.value);
});
```

The tables of a database step are in the Perennial database, and the database role of the worker has the rights to write them. For another database, use a task whose write is safe to repeat.

`tx` is a [caller transaction](/perennial/typescript/operations/send-in-your-transaction/). A call of `tx.now` makes a new run with no key (a send, a start, a batch of each, a rerun), and it is written with the step: the run exists if and only if the step commits. Every other call is in `tx.afterCommit` (a keyed call, a signal), and it is held: Perennial applies it after the commit.

### How a Database Step Ends

| The body | Your writes | The step |
|----------|-------------|----------|
| Returns `ok(value)` | Commit | Ends `COMPLETED` with the value. |
| Returns a declared error, throws, or runs past its `timeout` | Roll back | Ends with that error. When the `retry` policy of the task lists the code, the body runs again in a new transaction. |
| Returns after a refused call or a failed statement of its transaction | Roll back | Ends with `STEP_TRANSACTION_ABORTED`. A `retry` policy can list the code. |
| Loses its connection, meets a deadlock or a serialization failure, or meets the time limit of the wake-up | Roll back | Is not recorded. The next wake-up runs the body again. This uses no attempt of the policy. |
| Runs when its run is told to stop: a cancel or a fail that includes the running steps, the deadline of the run, or the end of the window of an end request | Roll back | Perennial cancels the statement that runs. This attempt is not recorded, and the run ends. An end hook of the step runs only when an earlier attempt of the step is recorded. |

So the body can run more than one time, and its writes commit one time. Do nothing else in the body: a call to another system belongs in a task.

A deadlock and a serialization failure (SQLSTATE class 40) throw in the body as each failed statement does. The step uses no attempt for them, whatever the body does next: the next wake-up runs the body again. You need no retry policy for them.

The step runs in the seat of the wake-up and holds one database connection until it ends. Keep it short. At its `timeout` (1 second or more) Perennial cancels the statement that runs. It does not interrupt other code: the step ends when the body returns. Set the `timeout` below `wakeUpTimeLimit` of the worker, 60 seconds by default: `perennial check` does not compare the two for a database step.

### The SQL of a Database Step

`tx.connection` is a connection of Perennial, not a client of `pg`. It has one method, `query(text, params)`, with the placeholders `$1`, `$2` and so on. It gives a `StatementAnswer`, `{ rows, rowCount }`. A row is an array of its values in column order, and a value has the type `unknown`. `rowCount` is the number of rows that the command read or wrote, and `null` for a command that has no count, such as `SET`.

| Subject | Rule |
|---------|------|
| Parameters | `null`, a boolean, a `bigint`, a finite number, a string, a `Uint8Array`, a `Date`, and an object or an array (as `jsonb`). Pass a value of another type as text and cast it: `$1::uuid`, `$1::numeric`. `null` goes as `text`: cast it for a column of another type (`$1::integer`). A `Uint8Array` whose memory is a `SharedArrayBuffer` is refused with a `PerennialDefect`, because another thread can write it while Perennial reads it: pass a copy (`view.slice()`). |
| Columns of an answer | `boolean`, the integer types, `real`, `double precision`, the text types, `bytea`, `uuid`, `timestamptz`, `json` and `jsonb`. Cast a column of another type: `amount::text`. A `uuid` comes as text, a `timestamptz` as a `Date`, and an integer above 2^53 - 1 as a `bigint`. A function that returns nothing (the type `void`, as `pg_notify`) answers `null`. |
| Rows of an answer | At most 10,000 for each statement. An `UPDATE` with no `RETURNING` answers none, and its `rowCount` is the number of rows that it wrote. |
| Transaction control | A statement that starts with `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` or a similar word is refused. |
| Isolation level | The transaction of the step runs at READ COMMITTED, also when the server has another default. The body cannot change the level: Perennial has run statements before it, so PostgreSQL refuses `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` (SQLSTATE `25001`), and nothing of the transaction can commit. Two steps at once can each read rows that the other one changes. When a write depends on rows that the body read, lock them with `SELECT ... FOR UPDATE`. When it depends on rows that do not exist yet, use a unique or exclusion constraint, or `pg_advisory_xact_lock` with one key for the rule. |
| Settings | `statement_timeout` and `lock_timeout` are the time that the step has left. `search_path` and the planner settings (`jit`, `plan_cache_mode`, `enable_seqscan`, `enable_bitmapscan`) are those of your server, your database and your role, so a table name without a schema is your table. A `SET LOCAL` of the body holds for the body only. So does a `SET`, a `RESET ALL` or a `set_config`: the session gets the settings of Perennial back with the end of the step. Behind a transaction pooler use `SET LOCAL` only, because the server session is shared and keeps a `SET`. There the step resets only the settings that a later statement of Perennial relies on: the user and the role, `synchronous_commit`, `client_min_messages`, `default_transaction_isolation`, `default_transaction_read_only`, `statement_timeout`, `lock_timeout` and `session_replication_role`. |
| Advisory locks | An advisory lock of the session (`pg_advisory_lock`) ends with the body, before the commit. Use `pg_advisory_xact_lock`, which holds up to the commit. Behind a transaction pooler `pg_advisory_lock` stays on the shared session. |
| A failed statement | `query` throws a `DatabaseStatementFailed`. After a refusal of the database, nothing of the transaction can commit. Let the error leave the body, or return an error. **Do not catch it and return a value.** |

The `cause` of `DatabaseStatementFailed` has one of three kinds:

| `cause.kind` | Meaning |
|--------------|---------|
| `REFUSED_BY_DATABASE` | PostgreSQL refused the statement. `cause.sqlstate` is its SQLSTATE, for example `23505`. |
| `CONNECTION_LOST` | The connection was lost. Nothing of the step commits, whatever the body does next. The next wake-up runs the body again, and this uses no attempt of the policy. |
| `REFUSED_BY_ENGINE` | Perennial refused the statement or its answer. `cause.code` is `TRANSACTION_CONTROL`, `TRANSACTION_ABORTED` (an earlier statement or call failed), `STEP_TIMEOUT_PASSED` (the `timeout` of the step passed before the statement; the attempt ends with `TASK_TIMEOUT`), `WAKE_UP_STOPPED` (the next wake-up runs the body again), `WORKFLOW_RUN_ENDING`, `ANSWER_TOO_LARGE`, `COLUMN_TYPE_NOT_SUPPORTED`, `PARAMETER_REFUSED` or `NO_OPEN_STEP` (the body has ended). |

## Waits for the First Member

Use `ctx.waitFirst` when the code names each member. Use `ctx.waitFirstList` when the program builds the list at run time and each member has the same answer type. Use `ctx.wait` for one member.

`ctx.waitFirst` takes 2 to 8 members, each under its name in one object literal. Do not use a name that reads as an integer. `perennial check` gives `WAIT_MEMBER_NAME_NOT_LITERAL` when the members are a variable, hold a spread or have a computed key. Match the member name first, then the answer:

<!-- ts-check: skip partial -- one wait of a durable body; the page shows no body around it -->
```ts
const charge = await ctx.startStep(chargeCard, order);
const first = await ctx.waitFirst(
  { charge, endRequest: EndRequest.arrival() },
  { until: Duration.minutes(2) },
);
if (first.kind === "TIME_REACHED") {
  // No member came.
} else {
  switch (first.member) {
    case "charge":
      // `first.answer` is the outcome of `chargeCard`.
      break;
    case "endRequest":
      // `first.answer` is the end request.
      break;
  }
}
```

`ctx.waitFirstList` gives the position of the member in the list as `index`, and its answer as `answer`.

The engine records members by position, so reordering the members of a wait that is still open, across a deploy, is a change that the version rule must handle.

## Members That Have Not Finished

`unfinished` of `ctx.wait`, `ctx.waitFirst` and `ctx.waitFirstList` says what happens to a member that has not finished when the answer comes. When `until` passed, that is each member.

| `unfinished` | Meaning |
|----------|---------|
| `"LET_RUN"` (the default) | A step or a child goes on while the body runs. Wait for it later, or stop it with `ctx.stopSteps([pending])`. |
| `"STOP"` | The open steps and children among them are stopped, as `ctx.stopSteps` does. One wait stops at most 1,000 open steps. |

<!-- ts-check: skip partial -- one wait of a durable body; the page shows no body around it -->
```ts
const charge = await ctx.startStep(chargeCard, order);
const answer = await ctx.wait(charge, { until: Duration.minutes(2), unfinished: "STOP" });
// When `answer.kind` is "TIME_REACHED", `chargeCard` does not run any more.
```

With `"STOP"`, the answer comes when the stopped steps have ended. A step that waits is cancelled at once. An attempt that runs gets a stop request (`STOPPED_BY_WORKFLOW_CODE`) and ends inside its cancel grace, so a wait whose `until` passed can answer that much later. The effect of an attempt before its stop is not undone. A signal arrival and a `ChangeOf` member have nothing to stop.

The history of the run shows the stop as a step of its own after the wait. The option is a part of the call: a body that changes it for an open run differs from the record of the run.

## Open Steps When the Body Returns

When the body returns, Perennial stops every step that is still open. A waiting step is cancelled, and a running step gets a stop request (`WORKFLOW_RUN_ENDING`). It gets the request in the next wake-up after the run is `ENDING`, also after a cancel and at the deadline. A body that returns before that keeps its value, and its step ends `COMPLETED`. A child of `startChild` follows its `whenParentEnds`. The run ends with the result of the body after the last open step ended.

For work that must go on after the run, use `ctx.send` or `ctx.start`. The run that they make is not a part of this run, and its end does not stop it.

## Segments

A run record holds up to `maxStepsPerSegment` calls (1 to 10,000, default 1,000). A body that loops without end, such as a polling loop or a subscription, must end its segment before the record is full. `ctx.newSegment(workflow, input)` answers `OK` with a `NewSegment` in `value`, or `ERR` with `NEW_SEGMENT_WITH_OPEN_STEPS` or `INVALID_CALL`. Return the value, not the answer: `return next.kind === "OK" ? next.value : next;`. The run goes on from the first line of the function with the new input, a fresh record and the same run id. It needs every step of the old segment to be ended (`NEW_SEGMENT_WITH_OPEN_STEPS`). An input over the size limit of a stored value gives `VALUE_TOO_LARGE`: the size is known when the body has returned, so Perennial records the refusal and runs the body again at once. Return the segment right after the call: a body that makes another `ctx` call between the two is held (`WORKFLOW_CODE_RAISED`) when the input is over the limit. A full record quarantines the run with `SEGMENT_FULL`. A segment keeps the limit that your code declared when the segment began: a deploy with a lower limit holds from the next segment. After a deploy with a higher limit, you can unblock a run that was quarantined with `SEGMENT_FULL`. A new segment can name another version of the workflow. That version must have the same run limit and must accept each signal that waits in the buffer of the run. Otherwise the run is quarantined with `NEW_SEGMENT_CHANGES_RUN_LIMIT` or `NEW_SEGMENT_DROPS_BUFFERED_SIGNAL`.

## Versions and Patches

A durable function has a `version` from 1 to 32,767. Several versions of one name can be registered in one `Definitions`. `app.start(definition, input)` starts the version of the definition object that the call names. A rerun runs the version of its source. A run that is open stays on its version. The `Definitions` of a worker must therefore hold every version that has open runs.

A wake-up decodes the input of the run and each recorded value (a step outcome, a child outcome, a signal payload, a reply) with the schema that the build declares. A value that does not decode quarantines the run with `RECORD_UNREADABLE` at its first wake-up on that build. Deploy a build that reads the value, then unblock the run. `perennial check --live` reads the newest stored results of each task, of each workflow version and of each task step before the deploy, and reports `STORED_OUTCOME_TYPE_CHANGED`. It does not read run inputs, signal payloads or replies.

A **patch** is a named change inside a version. `await ctx.patchApplies(PATCH)` is true in a run that first asks for the patch on a build that has it, and false in a run whose record already goes past that first call. So one body serves both. An open run that has not reached the call takes the new branch. The first call decides the answer for the run, until a new segment: each later call gives the same answer and records nothing. For a second change, declare a second patch. `app.moveToVersion(run, { version, reason })` makes the next wake-up of an open run replay on another version. The replay must find the calls that the record holds, so the new body keeps the calls that came before the move.

`workflow_v2.ts` declares the second version of `checkout` with a patch:

```ts title="workflow_v2.ts"
import { defineDurableFunction, Duration, err, h, implement, ok, Patch, Retention, RunDeadline, type WorkflowResult } from "perennial-engine";

import { checkStock, priceItem } from "./tasks.ts";
import {
  approved,
  checkout,
  NotApproved,
  OutOfStock,
  PricingTimedOut,
  STAGE,
  type CheckoutError,
  type CheckoutInput,
  type Receipt,
} from "./workflow.ts";

export const FINAL_STAGE = Patch("final-stage");

// The second version of `checkout`: the same name, the version 2, and one patch.
export const checkoutV2 = defineDurableFunction({
  name: "checkout",
  version: 2,
  input: h.object({ orderId: h.string(), sku: h.string() }),
  output: h.object({ receiptId: h.string(), totalCents: h.int(), startedAt: h.instant(), approvedBy: h.string() }),
  errors: [OutOfStock, NotApproved, PricingTimedOut],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
  signals: [approved],
  published: [STAGE],
  patches: [FINAL_STAGE],
});

export const checkoutV2Body = implement(
  checkoutV2,
  async (ctx, input: CheckoutInput): Promise<WorkflowResult<Receipt, CheckoutError>> => {
    const startedAt = await ctx.now();
    const receiptId = await ctx.newId();
    await ctx.publish(STAGE, "pricing");

    const price = await ctx.startStep(priceItem, input.sku);
    const stock = await ctx.startStep(checkStock, input.sku);
    const both = await ctx.waitAll([price, stock], { until: Duration.minutes(1) });
    if ("kind" in both) return err(PricingTimedOut({ orderId: input.orderId }));
    const [priced, stocked] = both;
    if (priced.kind !== "COMPLETED") return priced;
    if (stocked.kind !== "COMPLETED") return stocked;
    if (!stocked.value) return err(OutOfStock({ sku: input.sku }));

    await ctx.publish(STAGE, "waiting for approval");
    const approval = await ctx.wait(approved.arrival({ matchKey: input.orderId }), { until: Duration.minutes(10) });
    if (approval.kind === "TIME_REACHED") return err(NotApproved({ orderId: input.orderId }));

    await ctx.sleep(Duration.seconds(1));
    // A run that reaches this line for the first time on a build with the patch publishes the new text.
    await ctx.publish(STAGE, (await ctx.patchApplies(FINAL_STAGE)) ? "done (version 2)" : "done");
    return ok({ receiptId, totalCents: priced.value, startedAt, approvedBy: approval.payload.by });
  },
);
```

`app_v2.ts` of this worker registers both versions:

```ts title="app_v2.ts"
import { Definitions, Duration, Perennial } from "perennial-engine";

import { checkStockBody, priceItemBody } from "./tasks.ts";
import { checkoutBody } from "./workflow.ts";
import { checkoutV2Body } from "./workflow_v2.ts";

// The worker holds both versions: every version with an open run stays registered.
export const definitions = Definitions({
  tasks: [priceItemBody, checkStockBody],
  workflows: [checkoutBody, checkoutV2Body],
});

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "docs-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    workflows: { wakeUpCrashLimit: 3 },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export const app = created.value;
```

`producer_v2.ts` starts a run of version 1, waits until it waits for the approval, moves it to version 2, approves it, and reads the last published stage:

```ts title="producer_v2.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./app_v2.ts";
import { approved, checkout, STAGE } from "./workflow.ts";
import { checkoutV2 } from "./workflow_v2.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;
const WAIT = Duration.seconds(30);

try {
  // A run of version 1 waits for its approval.
  const started = await app.start(checkout, { orderId: "o-7", sku: "widget" });
  if (started.kind !== "STARTED") throw new Error(`start refused: ${started.kind}`);
  const waiting = await app.waitPublished(started.run, STAGE, { maxWait: WAIT });
  if (waiting.kind !== "SEEN") throw new Error("the run did not publish");
  const atApproval = waiting.value === "waiting for approval" ? waiting : await app.waitPublished(started.run, STAGE, { after: waiting.token, maxWait: WAIT });
  if (atApproval.kind !== "SEEN") throw new Error("the run did not reach the approval");

  // Move the open run to version 2. The next wake-up replays the record with the body of version 2.
  const moved = await app.moveToVersion(started.run, { version: 2, reason: "docs example" });
  if (moved.kind !== "VERSION_MOVE_RECORDED") throw new Error(`moveToVersion: ${moved.kind}`);
  console.log("moved to version 2");

  const signaled = await app.signal(started.run, approved, { by: "ada" }, { matchKey: "o-7" });
  if (signaled.kind !== "SIGNALED") throw new Error(`signal: ${signaled.kind}`);
  const ended = await app.wait(checkoutV2.ref(started.run.id), { maxWait: WAIT });
  if (ended.kind !== "COMPLETED") throw new Error(`checkout: ${ended.kind}`);
  const last = await app.published(started.run, STAGE);
  console.log("stage:", last.kind === "PUBLISHED" ? last.value : last.kind);
} finally {
  await app.close();
}
```

```text
moved to version 2
stage: done (version 2)
```

After a move, make the typed ref from the definition of the target version: `checkoutV2.ref(run.id)`.

## Limits

| Limit | Value |
|-------|-------|
| Nesting depth of child runs | 32 (`CHILD_DEPTH_LIMIT_REACHED`) |
| Members of one `waitFirst` | 2 to 8 |
| Members of one `waitAll` | 1 to 8 |
| Members of `waitFirstList` | 1 to 10,000 |
| Members of `waitAllList` | 1 to 10,000 |
| Items of `startSteps` | 1 to 10,000 |
| Calls in one segment | `maxStepsPerSegment`, 1 to 10,000, default 1,000 |
| `endHooks` of a definition | 0 to 8 (see [End Hooks](/perennial/typescript/concepts/workflows/workflow-api/#end-hooks)) |
| `deadline` | `RunDeadline.after(duration)` or `RunDeadline.NO_DEADLINE`. A definition with a `WAIT` run limit needs a finite deadline. |

## Next Steps

- [Signals](/perennial/typescript/concepts/workflows/signals/)
- [Subworkflows](/perennial/typescript/concepts/workflows/subworkflows/)
- [Workflow API](/perennial/typescript/concepts/workflows/workflow-api/)
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/)
