---
title: Sending Tasks
summary: Send a task run with send, sendKeyed, sendBatch and sendBatchKeyed; set delay, start bound, priority and a key; read each outcome; repair a lost reply.
related: [defining-tasks, retrieving-results, errors, retry-policy, ../operations/send-in-your-transaction]
tags: [typescript, tasks, send, sendKeyed, sendBatch, Once, FirstAttempt, outcomes]
---

# Sending Tasks

A send writes one task run, or one batch of runs, to the database. Every send call returns an outcome. It does not throw for an expected failure. The outcome names what is true after the call: `SENT`, `NOT_SENT` or `MAYBE_SENT`.

## A Complete Example

`tasks.ts` defines two tasks. `single_flight` has a run limit of one open run, with `whenFull: "REFUSE"`.

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, Retention, RunLimit, type TaskResult } from "perennial-engine";

const ONE_AT_A_TIME = RunLimit("one_at_a_time", { initialMaxOpen: 1, whenFull: "REFUSE" });

export const echo = defineTask({
  name: "echo",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const singleFlight = defineTask({
  name: "single_flight",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
  runLimit: ONE_AT_A_TIME,
});

export const echoBody = implement(echo, async (_attempt, input): Promise<TaskResult<string>> => ok(input));

export const singleFlightBody = implement(singleFlight, async (_attempt, input): Promise<TaskResult<string>> => {
  await new Promise((resolve) => setTimeout(resolve, 3000));
  return ok(input);
});

export const definitions = Definitions({ tasks: [echoBody, singleFlightBody] });
```

`app.ts` is the app of the worker, as in [Defining Tasks](/perennial/typescript/tasks/defining-tasks/):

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

`producer.ts` sends with a repair, a delay and a start bound, a key, a batch and a run limit.

```ts title="producer.ts"
import { FirstAttempt, Duration, Perennial, Once } from "perennial-engine";

import { definitions, echo, singleFlight } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;

/** A send without a key: a lost reply is repaired with app.repeat, never by sending again. */
async function sendWithRepair(text: string): Promise<void> {
  const sent = await app.send(echo, text);

  switch (sent.kind) {
    case "SENT":
      console.log("sent", sent.run.taskName);
      return;
    case "NOT_SENT":
      throw new Error(`send refused (${sent.reason.code}, retry ${sent.reason.retry}): ${sent.reason.detail}`);
    case "MAYBE_SENT": {
      const repaired = await app.repeat(sent);

      if (repaired.kind !== "SENT") {
        throw new Error(`repair did not settle: ${repaired.kind}`);
      }

      console.log("repaired", repaired.run.taskName);
      return;
    }
    default:
      return sent satisfies never;
  }
}

try {
  await sendWithRepair("plain");

  // A delay, a start bound for the first attempt, and a priority within the queue.
  const later = await app.send(echo, "later", {
    delay: Duration.seconds(2),
    startBy: FirstAttempt(Duration.minutes(5)),
    priority: 1,
  });

  if (later.kind !== "SENT") {
    throw new Error(`send refused: ${later.kind}`);
  }

  const laterEnd = await app.wait(later.run, { maxWait: Duration.seconds(30) });

  if (laterEnd.kind !== "COMPLETED") {
    throw new Error(`delayed run: ${laterEnd.kind}`);
  }

  console.log("delayed run completed:", laterEnd.value);

  // A key: the same request again names the same run; another request under the key is a conflict.
  const key = Once("greeting-1", { keep: Duration.hours(1) });
  const first = await app.sendKeyed(echo, "hello", { key });

  if (first.kind !== "SENT") {
    throw new Error(`keyed send: ${first.kind}`);
  }

  console.log("keyed: first send");

  const again = await app.sendKeyed(echo, "hello", { key });

  if (again.kind !== "ALREADY_SENT") {
    throw new Error(`keyed repeat: ${again.kind}`);
  }

  console.log("keyed: same request, same run");

  const conflict = await app.sendKeyed(echo, "something else", { key });

  if (conflict.kind !== "KEY_CONFLICT") {
    throw new Error(`keyed conflict: ${conflict.kind}`);
  }

  console.log("keyed: conflict with", conflict.run.taskName);

  // A batch: every item commits in one transaction, or none does.
  const batch = await app.sendBatch(echo, [{ input: "a" }, { input: "b", priority: 1 }, { input: "c" }]);

  if (batch.kind !== "BATCH_SENT") {
    throw new Error(`batch: ${batch.kind}`);
  }

  console.log("batch: sent", batch.answers.length);

  // A run limit with whenFull REFUSE: the second run is refused while the first is open.
  const firstRun = await app.send(singleFlight, "first");

  if (firstRun.kind !== "SENT") {
    throw new Error(`limit first: ${firstRun.kind}`);
  }

  console.log("limit: first run sent");

  const secondRun = await app.send(singleFlight, "second");

  if (secondRun.kind !== "NOT_SENT" || secondRun.reason.code !== "RUN_LIMIT_FULL") {
    throw new Error(`limit second: ${secondRun.kind}`);
  }

  console.log(`limit: second run refused by ${secondRun.reason.limit}, maxOpen ${secondRun.reason.maxOpen}`);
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
check passed: 2 definitions, 0 builders
[DEFAULT] queue (task echo): default (priority 50)
[DEFAULT] retry (task echo): none (at most one attempt)
[DEFAULT] cancel_grace (task echo): 5 s
[DEFAULT] output_limit (task echo): 1 GiB
[DEFAULT] queue (task single_flight): default (priority 50)
[DEFAULT] retry (task single_flight): none (at most one attempt)
[DEFAULT] cancel_grace (task single_flight): 5 s
[DEFAULT] output_limit (task single_flight): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
sent echo
delayed run completed: later
keyed: first send
keyed: same request, same run
keyed: conflict with echo
batch: sent 3
limit: first run sent
limit: second run refused by one_at_a_time, maxOpen 1
```

## The Calls

| Call | Writes | Notes |
|------|--------|-------|
| `app.send(task, input, options?)` | one run | No key. A lost reply gives `MAYBE_SENT` with `retry` `ONLY_AS_REPEAT`. |
| `app.sendKeyed(task, input, { key, ... })` | one run, or names an existing run | A lost reply gives `MAYBE_KEYED_SENT` with `retry` `SAME_CALL_AGAIN`. |
| `app.sendBatch(task, items)` | 1 to 1,000 runs in one transaction | Each item is `{ input, ...options }`. No key. |
| `app.sendBatchKeyed(task, items)` | 1 to 1,000 runs in one transaction | Each item has a `key`. |

The input is checked against the type of the task at compile time. Perennial checks it again against the schema at run time.

Each call takes these options. Each item of a batch takes the same options.

| Option | Meaning |
|--------|---------|
| `delay` | A `Duration` from now, or a time (a `Date` or an `Instant`). The run is not claimable before then. |
| `startBy` | `FirstAttempt(time)`: only the first attempt must begin by then. `EveryAttempt(time)`: every attempt, retries included, must begin by then. `time` is a `Duration` from the due time, or a time (a `Date` or an `Instant`). A run that cannot begin in time ends with a `DEADLINE_PASSED_*` code. |
| `priority` | 1 to 100. 1 is the highest. The default is the priority of the queue. |
| `retention` | A `Retention` for this run. Absent: the call carries none and the core uses the retention class of the registered task definition. |
| `queue` | A `Queue` that replaces the queue of the task for this run. |

A call keeps repeating a lost write, always with the same run id, for the `giveUpAfter` time of `Perennial.create` (default 5 seconds). Then it gives `NOT_SENT` or `MAYBE_SENT`.

## The Outcomes

| Outcome | Meaning |
|---------|---------|
| `SENT` | The send committed. `run` names the task run that this call made. |
| `ALREADY_SENT` | Keyed calls only. An earlier, equal send made `run`. This call wrote nothing. |
| `NOT_SENT` | Nothing was sent, and nothing will be. `reason` has `code`, `retry` and `detail`. |
| `MAYBE_SENT`, `MAYBE_KEYED_SENT` (with a key) | The send may have committed. `reason.retry` says the repair. |
| `KEY_CONFLICT` | Keyed calls only. The key names a run of another request. `run` is that run. Nothing was written. |
| `BATCH_SENT` | Every item committed. `answers` has one `SENT` per item, in input order. |
| `KEYED_BATCH_SENT` | `sendBatchKeyed` only. `answers` has one `SENT` or `ALREADY_SENT` per item, in input order. |
| `MAYBE_BATCH_SENT`, `MAYBE_KEYED_BATCH_SENT` (with keys) | A batch call: the batch may have committed. `reason.retry` says the repair. |

Switch on `kind`. End the switch with `satisfies never`, so that the type checker finds a missing case.

## Sends That Are Refused

A send is refused with `NOT_SENT` when the deployment cannot take it. A deploy reason has `retry` `AFTER_DEPLOYMENT_CHANGE`. For example, `RETENTION_CLASS_NOT_REGISTERED` says that no worker has registered the retention of the task, and `TASK_NOT_REGISTERED` says that no worker has registered the task. Start a worker with the definitions, then send again. An input that does not fit its schema gives `INVALID_CALL` with the code `INPUT_REFUSED`, before any write. See [Wire Types](/perennial/typescript/tasks/wire-types/).

A batch commits every item or none. These reasons of a refused batch name the item (`item`, from 0) that stopped it:

- `BATCH_ITEM_REFUSED`: an argument of the item is refused, for example its start bound. `cause` is the reason.
- `BATCH_ITEM_KEY_CONFLICT`: the key of the item names the run `existing` of another request.
- `BATCH_ITEM_RUN_LIMIT_FULL`: the run limit `limit` of the item is full and refuses.

## Keys

`Once(key, { keep })` names one request of one task or workflow. The same key text of two definitions names two requests. A key has 1 to 255 bytes and no NUL character (`TEXT_HAS_NUL`).

A request is the input and the options of the call: the delay, the start bound or the deadline, the priority, the retention and the queue. While the run is open, and for `keep` after it ends, the same request gives the existing run: `ALREADY_SENT`. Another input or another option under the key gives `KEY_CONFLICT`, and the run of the first request is untouched. Give the delay and the start bound as a `Duration`: a `Date` that the code computes from its clock is another request at each call. A repeat that the library makes inside one call, after a lost reply, is the same call with the same run id, so it answers `SENT`. `Once.forever(key)` never frees the key.

- The window of `keep` starts at each end of the run, also when the run failed, was cancelled or passed its deadline. Inside it no new run starts: the same request gives the ended run (`ALREADY_SENT`), and another request gives `KEY_CONFLICT`. `ALREADY_SENT` does not say that the run has ended: read it with `app.runForKey(task, "key-text")`.
- Choose the key by what it names:
  - One request, for example an idempotency header or the id of an event. Set `keep` to the time in which a repeat can come. The repeat gets the run of the first call, also a failed one.
  - A thing that your code may try again after a failure, for example an invitation. Put a round into the key: ``Once(`invite-${id}-${round}`, { keep: length })``. Store `round` with the thing, and raise it for each new try. A repeat in one round gives the run of that round.
  - "One open run at a time": `Once(key, { keep: Duration.seconds(0) })`. Each end of the run frees the key, also a completed one.
- `app.rerun(run, { reason })` makes a new run of a failed one, also inside the window. The key still names the first run.

A key is the safe way to send from code that may run twice: a retried HTTP request, a redelivered message, a restarted job.

## Run Limits

A run of a task that names a `runLimit` takes a place when it is sent, or, with a `delay`, when it is due. With `whenFull: "REFUSE"`, a send with no delay at a full limit gives `NOT_SENT` with the code `RUN_LIMIT_FULL` and writes nothing. A delayed run that finds the limit full when it is due ends `CANCELLED` with `REFUSED_BY_RUN_LIMIT`. With `whenFull: "WAIT"`, the run waits for a place in arrival order, bounded by its start bound. `limit.perKey({ field })` on a `RunLimit` value keeps one limit for each value of that input field.

## When the Reply Is Lost

A database call can lose its reply: the write may have committed. The call then gives `MAYBE_SENT`, or `MAYBE_KEYED_SENT` when it had a key. The repair depends on the key.

- With a key, `reason.retry` is `SAME_CALL_AGAIN`. Make the same call again, or call `app.repeat(maybe)`. The key makes both safe. The answer can also be `ALREADY_SENT` or `KEY_CONFLICT`: the key can name the run of another call.
- Without a key, `reason.retry` is `ONLY_AS_REPEAT`. Call `app.repeat(maybe)`. It uses the same run id as the first call, so it never writes a second run.
- `maybe.toText()` gives the text of a lost reply to store, and `task.parseLostSend(text)` reads back the text of a send with no key. `task.parseLostKeyedSend(text)` reads back the text of a keyed send. Each refuses the text of the other with `TEXT_OF_ANOTHER_KIND`. The text holds the input: treat it as private data.
- While the database does not answer, `app.repeat` gives the same `MAYBE_...` outcome again: the first call may still have written the run. Call `app.repeat` again later.
- `app.repeat` can give a `MAYBE_...` outcome with `OUTCOME_UNKNOWABLE` when retention removed the record of the first call. Then reconcile by run ids.

Never answer `MAYBE_SENT` by sending again with no key. That can write the run twice.

## Next Steps

- [Retrieving Results](/perennial/typescript/tasks/retrieving-results/)
- [Errors Reference](/perennial/typescript/tasks/errors/)
- [Send in Your Transaction](/perennial/typescript/operations/send-in-your-transaction/)
