---
title: Signals
summary: Send typed messages to a running workflow, buffer them, match them by key, deduplicate them, answer them with a reply, and end a durable function with an end request.
related: [durable-functions, workflow-api, subworkflows, ../../tasks/retrieving-results, ../../../concepts/workflows/workflow-semantics]
tags: [typescript, signals, defineSignal, matchKey, dedupKey, reply, signalOrStart, end request]
---

# Signals

A signal is a typed message that a program sends to a workflow run. A durable function takes a signal with a wait: `ctx.wait(signal.arrival({ matchKey }), { until })`. A graph takes a signal with a `g.signalWait(...)` node. A signal that arrives before the wait is stored in the buffer of the run and delivered when a wait asks for it.

## An Example

The program is a basket that collects items. Each item is a signal with a reply: the run answers with the number of the item. The run ends when it has three items, or ends cancelled when it receives an end request.

`basket.ts`:

```ts title="basket.ts"
import {
  defineDurableFunction,
  defineSignal,
  Definitions,
  Duration,
  EndRequest,
  h,
  implement,
  ok,
  Retention,
  RunDeadline,
  type WorkflowResult,
} from "perennial-engine";

export const addItem = defineSignal({
  name: "add_item",
  payload: h.object({ item: h.string() }),
  reply: h.object({ position: h.int() }),
  bufferLimit: 3,
  matchKey: "REQUIRED",
});

export const basket = defineDurableFunction({
  name: "basket",
  version: 1,
  input: h.object({ basketId: h.string(), size: h.int() }),
  output: h.array(h.string()),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
  signals: [addItem],
});

export const basketBody = implement(basket, async (ctx, input): Promise<WorkflowResult<readonly string[]>> => {
  const items: string[] = [];
  while (items.length < input.size) {
    const next = await ctx.waitFirst(
      { item: addItem.arrival({ matchKey: input.basketId }), endRequest: EndRequest.arrival() },
      { until: Duration.minutes(5) },
    );
    if (next.kind === "TIME_REACHED") {
      return ok(items);
    }
    switch (next.member) {
      case "item":
        items.push(next.answer.payload.item);
        await ctx.reply(next.answer, { position: items.length });
        break;
      case "endRequest":
        return next.answer.endRunCancelled();
      default:
        return next satisfies never;
    }
  }
  return ok(items);
});

export const definitions = Definitions({ workflows: [basketBody] });
```

`app.ts`:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./basket.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "docs-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    workflows: { wakeUpCrashLimit: 3 },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export { definitions };
export const app = created.value;
```

`producer.ts`:

```ts title="producer.ts"
import { Duration, Perennial, Once } from "perennial-engine";

import { addItem, basket, definitions } from "./basket.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;
const WAIT = { maxWait: Duration.seconds(30) };

try {
  // signalOrStart: the key names the basket. The first call starts the run with the signal.
  const key = Once("basket-b1", { keep: Duration.hours(1) });
  const input = { basketId: "b1", size: 3 };
  const first = await app.signalOrStart(basket, input, addItem, { item: "apple" }, { key, matchKey: "b1", dedupKey: "apple-1" });
  if (first.kind !== "STARTED_WITH_SIGNAL") throw new Error(`signalOrStart: ${first.kind}`);
  console.log("started with the first item");
  const run = first.run;
  const firstReply = await app.waitReply(first.sent, WAIT);
  if (firstReply.kind !== "REPLIED") throw new Error(`reply: ${firstReply.kind}`);
  console.log("reply: position", firstReply.value.position);

  // The same call again signals the open run.
  const again = await app.signalOrStart(basket, input, addItem, { item: "pear" }, { key, matchKey: "b1", dedupKey: "pear-1" });
  if (again.kind !== "SIGNALED_OPEN_RUN") throw new Error(`signalOrStart again: ${again.kind}`);
  console.log("signalled the open run");
  const secondReply = await app.waitReply(again.sent, WAIT);
  if (secondReply.kind !== "REPLIED") throw new Error(`reply: ${secondReply.kind}`);
  console.log("reply: position", secondReply.value.position);

  // A dedup key: the same signal sent twice is stored once.
  const options = { matchKey: "b1", dedupKey: "plum-1" };
  const plum = await app.signal(run, addItem, { item: "plum" }, options);
  if (plum.kind !== "SIGNALED") throw new Error(`signal: ${plum.kind}`);
  console.log("delivery:", plum.sent.delivery);
  const plumAgain = await app.signal(run, addItem, { item: "plum" }, options);
  if (plumAgain.kind !== "SIGNALED") throw new Error(`signal: ${plumAgain.kind}`);
  console.log("second delivery:", plumAgain.sent.delivery);

  const done = await app.wait(run, WAIT);
  if (done.kind !== "COMPLETED") throw new Error(`basket: ${done.kind}`);
  console.log("basket:", JSON.stringify(done.value));

  // An end request: the run takes it with a wait and ends cancelled.
  const second = await app.start(basket, { basketId: "b2", size: 3 });
  if (second.kind !== "STARTED") throw new Error(`start: ${second.kind}`);
  const requested = await app.requestEnd(second.run, { window: Duration.minutes(1), reason: "docs example" });
  if (requested.kind !== "END_REQUEST_RECORDED" && requested.kind !== "EARLIER_END_REQUEST_KEPT") {
    throw new Error(`requestEnd: ${requested.kind}`);
  }
  console.log("end requested");
  const cancelled = await app.wait(second.run, WAIT);
  if (cancelled.kind !== "NOT_COMPLETED") throw new Error(`second basket: ${cancelled.kind}`);
  console.log("second basket:", cancelled.reason.kind, cancelled.reason.code);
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
check passed: 1 definitions, 0 builders
[DEFAULT] queue (workflow basket version 1): default (priority 50)
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
started with the first item
reply: position 1
signalled the open run
reply: position 2
delivery: DELIVERED
second delivery: DUPLICATE
basket: ["apple","pear","plum"]
end requested
second basket: CANCELLED END_REQUEST_ACCEPTED_BY_CODE
```

## Declaring a Signal

`defineSignal({ name, payload, reply?, bufferLimit, matchKey? })` makes a signal definition.

- `name` is the stored name of the signal.
- `payload` is the schema of the payload.
- `reply` is the schema of the reply. A signal with no `reply` takes no reply. The type refuses `ctx.reply` for it.
- `bufferLimit` is the number of signals of this name that the buffer of one run holds before it refuses new ones (1 to 10,000). All versions of one workflow declare one limit for a signal name (`SIGNAL_BUFFER_LIMIT_CONFLICT`).
- `matchKey` says whether each send and each wait of the signal gives a match key: `"NOT_TAKEN"` (the default) or `"REQUIRED"`. See [Match Keys](#match-keys).
- A definition lists the signals that it receives: `signals: [addItem]`. A signal that the version of the run does not declare is refused with `SIGNAL_NOT_DECLARED`, also when another version of the workflow declares it. While a move to another version waits, a signal of either version is accepted.

A graph takes only signals with no reply.

## Sending a Signal

`app.signal(run, signal, payload, { matchKey, dedupKey })` writes a signal to a workflow run.

| Outcome `kind` | Meaning |
|----------------|---------|
| `SIGNALED` | The signal committed. `sent.delivery` is `DELIVERED` (a wait took it), `BUFFERED` (stored until a wait takes it), or `DUPLICATE` (an earlier signal has the same dedup key and payload; nothing was written). |
| `NOT_SIGNALED` | Nothing was written. `reason.code` is `RUN_ALREADY_ENDED`, `SIGNAL_REFUSED_WORKFLOW_RUN_ENDING`, `SIGNAL_BUFFER_FULL` (retry after the target changes), `SIGNAL_DEDUP_KEY_CONFLICT` (the key names another signal, match key or payload), or a reason of every call. A payload that does not fit the schema of the signal gives `INVALID_CALL` with `PAYLOAD_REFUSED`. |
| `MAYBE_SIGNALED` | The reply of a signal with no `dedupKey` was lost. `reason.retry` is `ONLY_AS_REPEAT`: call `app.repeat(maybe)`. |
| `MAYBE_KEYED_SIGNALED` | The reply of a signal with a `dedupKey` was lost. `reason.retry` is `SAME_CALL_AGAIN`: make the same call again, or call `app.repeat(maybe)`. |

A signal with a reply type goes only to a durable function. `SIGNALED` then carries a `sent` that `app.waitReply` takes.

## Match Keys

`matchKey` selects the wait that takes a signal. A wait `addItem.arrival({ matchKey: "b1" })` takes only a signal that was sent with `matchKey: "b1"`. One run can wait on many keys at once, so one run can serve many conversations.

The declaration of the signal says whether it takes a match key:

| `matchKey` of `defineSignal` | Send and wait |
|------------------------------|---------------|
| `"NOT_TAKEN"` (the default) | They give no match key. |
| `"REQUIRED"` | Each of them gives one. |

The type refuses a call of the other form. In plain JavaScript, a send gives `NOT_SIGNALED` with `INVALID_CALL`, and nothing is written: `SIGNAL_MATCH_KEY_MISSING` for a forgotten key, `SIGNAL_MATCH_KEY_NOT_TAKEN` for a key that the signal does not take. A wait of a durable function with the wrong form quarantines the run, and `perennial check` reports the same two codes for a graph.

Give each declaration of one signal name of a workflow the same rule, in all its versions. `perennial check` reports `SIGNAL_MATCH_KEY_RULE_CONFLICT` for two rules. For another rule in a new version, give the signal a new name while the old version stays declared.

A match key has 1 to 255 bytes. A send with a key of another size gives `NOT_SIGNALED` with `TEXT_SIZE_OUT_OF_RANGE`. `perennial check` reports `SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE` for such a key in a graph.

A key with a wrong text is not refused: the signal stays in the buffer. When the run ends, the event `SIGNAL_NOT_CONSUMED_AT_END_EVENT` names the signal.

## Dedup Keys

`dedupKey` makes a send safe to repeat. A second send with the same dedup key, signal, match key and payload writes nothing and gives `delivery: "DUPLICATE"`. When one of them differs, it gives `NOT_SIGNALED` with `SIGNAL_DEDUP_KEY_CONFLICT`.

## Replies

A body answers a received signal with `await ctx.reply(received, value)`. `received` is the answer of the signal member: `ctx.wait` gives it directly. `ctx.waitFirst` and `ctx.waitFirstList` give it in `answer`: match `member` (or read `index`) first, then use `answer`. A second reply to one signal is a defect (`PerennialDefect`).

The sender reads the answer with `app.waitReply(sent, { maxWait })`:

| Answer `kind` | Meaning |
|---------------|---------|
| `REPLIED` | The run replied. `value` is the reply. |
| `REPLY_NOT_COMING` | The run ended and will not reply. `cause` is `SIGNAL_NOT_CONSUMED` (no wait took the signal) or `CONSUMED_WITH_NO_REPLY` (a wait took it and the run ended without a reply). |
| `STILL_OPEN` | `maxWait` passed. |
| `NOT_READ` | The wait could not read. A receiving run that is not in the database gives the reasons of every read of an absent run: `RUN_NOT_FOUND`, `RUN_NOT_FOUND_MAY_STILL_COMMIT`, `RUN_DROPPED_BY_RETENTION` or `RUN_DROPPED_OUTSIDE_RETENTION`. |

A durable body can wait for the reply of a signal that it sent with `ChangeOf.reply(sent)` as the member of `wait`, or as a member of `waitFirst` or `waitAll`. An absent receiving run gives the same four reasons there. List the receiving durable function in `otherTargets`: `perennial check` refuses the body when the list is empty (`WAIT_TARGETS_NOT_DECLARED`). A run that waits on a run whose definition is not listed is quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`.

## Start or Signal

`app.signalOrStart(workflow, input, signal, payload, { key, matchKey, dedupKey })` signals the open run that holds the key, or starts a new run with the key and the signal in one step. `dedupKey` is optional, as for `app.signal`. It decides how a lost reply is repaired: see `MAYBE_SIGNALED_OR_STARTED` below.

| Outcome `kind` | Meaning |
|----------------|---------|
| `STARTED_WITH_SIGNAL` | No open run had the key. A run started with the signal. |
| `SIGNALED_OPEN_RUN` | The key named an open run. The signal went to it. |
| `NOT_SIGNALED_OR_STARTED` | The key run is ending (`KEY_RUN_ENDING`), the run ended inside the keep window (`KEY_RUN_ENDED_INSIDE_WINDOW`), the key is kept for ever (`KEY_RUN_ENDED_KEY_KEPT_FOREVER`), the limit of the run is full (`RUN_LIMIT_FULL`), the signal buffer is full (`SIGNAL_BUFFER_FULL`), the dedup key names another signal, match key or payload (`SIGNAL_DEDUP_KEY_CONFLICT`), or a reason of every call. A refused call stores nothing, so its payload is lost. The window also counts after a failed run. When the next signal after an end must start a new run, give `Once(key, { keep: Duration.seconds(0) })`. Of the three codes of the key, only `KEY_RUN_ENDING` is then left: it is short, so make the call again. With `keep: Duration.seconds(0)`, send the signal with no `dedupKey`. Then `app.repeat(maybe)` repairs a lost reply. With a dedup key the repair is the same call again, and after the end of the run that call starts a new run with the signal once more. |
| `MAYBE_SIGNALED_OR_STARTED` | The reply was lost. With no `dedupKey`, `reason.retry` is `ONLY_AS_REPEAT`: call `app.repeat(maybe)`. It answers what the first call did, `STARTED_WITH_SIGNAL` or `SIGNALED_OPEN_RUN`, or it makes the call now. With a `dedupKey`, `reason.retry` is `SAME_CALL_AGAIN`: make the same call again. After an applied first call it answers `SIGNALED_OPEN_RUN` with delivery `DUPLICATE`. This holds while the key refuses a new start: also when the run ends, and after its end inside the window of the key. After the window, the same call starts a new run, as a keyed start does. |

`maybe.toText()` stores a `MAYBE_SIGNALED_OR_STARTED` with no dedup key, and `parseLostCall(text)` reads it back for `app.repeat`. One limit of `app.repeat`: the first call signaled a run, that run ended, its key window passed, and a later run took the key. A repeat of the outcome in the same process still finds the first signal. A repeat from the stored text cannot find it, and signals the later run.

## The End Request

`app.requestEnd(run, { window, reason })` delivers one end request to a durable-function run. The request is not a signal: a graph cannot wait for it, and the type refuses a graph run. A body takes it as a wait member: `EndRequest.arrival()`.

- `END_REQUEST_RECORDED` says that the request was recorded. A second request while one is open gives `EARLIER_END_REQUEST_KEPT`.
- The body that takes the request decides. `requested.endRunCancelled()` ends the run as cancelled with `END_REQUEST_ACCEPTED_BY_CODE`. A body can instead finish its work first. `requested.windowEndsAt` is the end of the window.
- A run that is still open at the end of the window ends cancelled with `END_WINDOW_PASSED`. A run that waits for its run limit place ends with `END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE`, and a run whose queue is paused with `END_WINDOW_PASSED_WHILE_QUEUE_PAUSED`.

A graph ends gracefully with `app.cancel(run, { runningSteps: "LET_RUNNING_STEPS_FINISH", reason })`, plus an end hook.

## A Signal Across a Worker Restart

A run that waits for a signal holds no seat and no process after a short linger (default 2 s). The worker can stop while the run waits. A signal that is sent while no worker runs is stored, and the next worker delivers it.

`restart.ts` has two steps. The step `first` starts a basket of two items and sends the first item. The step `second` sends the second item. `finish.ts` waits for the end of the run.

```ts title="restart.ts"
import { Duration, Perennial, WorkflowRunId } from "perennial-engine";

import { addItem, basket, definitions } from "./basket.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;
const WAIT = { maxWait: Duration.seconds(30) };
const [step, runText] = process.argv.slice(2);

try {
  if (step === "first") {
    const started = await app.start(basket, { basketId: "b3", size: 2 });
    if (started.kind !== "STARTED") throw new Error(`start: ${started.kind}`);
    const signaled = await app.signal(started.run, addItem, { item: "apple" }, { matchKey: "b3" });
    if (signaled.kind !== "SIGNALED") throw new Error(`signal: ${signaled.kind}`);
    const reply = await app.waitReply(signaled.sent, WAIT);
    if (reply.kind !== "REPLIED") throw new Error(`reply: ${reply.kind}`);
    console.log("first item, position", reply.value.position);
    console.log(started.run.id.toText());
  } else {
    // No worker runs now. The signal is stored.
    const parsed = WorkflowRunId.parse(runText ?? "");
    if (parsed.kind !== "OK") throw new Error("bad run id");
    const run = basket.ref(parsed.value);
    const signaled = await app.signal(run, addItem, { item: "pear" }, { matchKey: "b3" });
    if (signaled.kind !== "SIGNALED") throw new Error(`signal: ${signaled.kind}`);
    console.log("signal sent with no worker:", signaled.sent.delivery);
  }
} finally {
  await app.close();
}
```

```ts title="finish.ts"
import { Duration, Perennial, WorkflowRunId } from "perennial-engine";

import { basket, definitions } from "./basket.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;
try {
  const parsed = WorkflowRunId.parse(process.argv[2] ?? "");
  if (parsed.kind !== "OK") throw new Error("bad run id");
  const done = await app.wait(basket.ref(parsed.value), { maxWait: Duration.seconds(30) });
  console.log("basket:", done.kind === "COMPLETED" ? JSON.stringify(done.value) : done.kind);
} finally {
  await app.close();
}
```

The commands run the steps with a worker stop between them. The first worker ends with the first stop signal, and no worker runs while `second` sends:

```bash
perennial worker app.ts &
bun restart.ts first | tee first.out
RUN=$(tail -1 first.out)
kill -TERM %1 && wait %1
bun restart.ts second "$RUN"
perennial worker app.ts &
bun finish.ts "$RUN"
```

```text
first item, position 1
wr_AQIBool8UihwAJh6BwCoKEy0GKD24g
signal sent with no worker: DELIVERED
basket: ["apple","pear"]
```

## Next Steps

- [Durable Functions](/perennial/typescript/concepts/workflows/durable-functions/)
- [Workflow API](/perennial/typescript/concepts/workflows/workflow-api/)
- [Retrieving Results](/perennial/typescript/tasks/retrieving-results/)
