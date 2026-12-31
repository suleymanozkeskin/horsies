---
title: Defining Tasks
summary: Define a task with defineTask, give it a body with implement, choose its execution kind, queue and retention, list it in Definitions, and read the facts of an attempt.
related: [wire-types, errors, retry-policy, cancellation, sending-tasks, ../configuration/app-config, ../workers/worker-setup, ../../workers/execution-modes, ../../concepts/fencing-token]
tags: [typescript, task, defineTask, implement, definitions, execution, queue, attempt]
---

# Defining Tasks

A task has two parts:

- The **definition**, from `defineTask`: the name, the schemas of the input and the output, the declared errors, the execution kind, the time limit, and the optional queue, retry policy and retention. It is a pure value with no body.
- The **implementation**, from `implement(task, body)`: the body that a worker runs for the definition.

`Definitions({ tasks: [...] })` is the registry of the program. `Perennial.create(definitions, { database, worker })` builds the app from it.

## A Complete Example

`tasks.ts` defines three tasks. `greet` runs on an async seat. `checksum` runs on an async seat of another queue, with its own retention. `describe_attempt` runs alone in an isolated child process and returns the facts of its attempt.

```ts title="tasks.ts"
import {
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  type TaskResult,
} from "perennial-engine";

export const REPORTS = Queue("reports", { priority: 20 });

export const greet = defineTask({
  name: "greet",
  input: h.object({ name: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const checksum = defineTask({
  name: "checksum",
  input: h.string(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  queue: REPORTS,
  retention: Retention.days(30),
});

const attemptFactsSchema = h.object({ number: h.int(), operationKey: h.string(), fencingToken: h.int(), origin: h.string() });

export const describeAttempt = defineTask({
  name: "describe_attempt",
  input: h.none(),
  output: attemptFactsSchema,
  execution: "ISOLATED",
  timeout: Duration.seconds(30),
  cancelGrace: Duration.seconds(2),
  onStopRequest: "KILL_AFTER_GRACE",
});

export const greetBody = implement(greet, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`hello, ${input.name}`);
});

export const checksumBody = implement(checksum, async (_attempt, input): Promise<TaskResult<number>> => {
  let sum = 0;

  for (const character of input) {
    sum = (sum + character.charCodeAt(0)) % 65_521;
  }

  return ok(sum);
});

export const describeAttemptBody = implement(describeAttempt, async (attempt): Promise<TaskResult<h.infer<typeof attemptFactsSchema>>> => {
  return ok({
    number: attempt.number,
    operationKey: attempt.operationKey,
    fencingToken: attempt.fencingToken,
    origin: attempt.origin.kind,
  });
});

export const definitions = Definitions({
  tasks: [greetBody, checksumBody, describeAttemptBody],
  defaultRetention: Retention.days(7),
});
```

`app.ts` builds the app of the worker. The worker has one shared async group and one isolated group. `export const app` is the name that `perennial check` and `perennial worker` load.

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

`producer.ts` builds an app without a worker, sends the three tasks and reads the answers.

```ts title="producer.ts"
import { Duration, Perennial } from "perennial-engine";

import { checksum, definitions, describeAttempt, greet } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;
const maxWait = { maxWait: Duration.seconds(30) };

try {
  const greeted = await app.send(greet, { name: "world" });
  const summed = await app.send(checksum, "perennial");
  const described = await app.send(describeAttempt, null);

  if (greeted.kind !== "SENT" || summed.kind !== "SENT" || described.kind !== "SENT") {
    throw new Error("a send was refused");
  }

  const greeting = await app.wait(greeted.run, maxWait);
  const sum = await app.wait(summed.run, maxWait);
  const facts = await app.wait(described.run, maxWait);

  if (greeting.kind === "COMPLETED") {
    console.log("greet:", greeting.value);
  }

  if (sum.kind === "COMPLETED") {
    console.log("checksum:", sum.value);
  }

  if (facts.kind === "COMPLETED") {
    console.log("attempt number:", facts.value.number, "| origin:", facts.value.origin);
    console.log("operation key is text:", facts.value.operationKey.length > 0, "| fencing token is a number:", facts.value.fencingToken > 0);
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
check passed: 3 definitions, 0 builders
[DEFAULT] queue (task greet): default (priority 50)
[DEFAULT] retry (task greet): none (at most one attempt)
[DEFAULT] retention (task greet): 7 days
[DEFAULT] cancel_grace (task greet): 5 s
[DEFAULT] output_limit (task greet): 1 GiB
[DEFAULT] retry (task checksum): none (at most one attempt)
[DEFAULT] cancel_grace (task checksum): 5 s
[DEFAULT] output_limit (task checksum): 1 GiB
[DEFAULT] queue (task describe_attempt): default (priority 50)
[DEFAULT] retry (task describe_attempt): none (at most one attempt)
[DEFAULT] retention (task describe_attempt): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
greet: hello, world
checksum: 765
attempt number: 1 | origin: SENT_BY_CALLER
operation key is text: true | fencing token is a number: true
```

## The Definition

`defineTask({ name, input, output, execution, timeout, ... })` has five required fields. Every other field has a default.

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `name` | yes | | The name that the database stores. Keep it stable: renaming a task orphans its stored runs. |
| `input` | yes | | The schema of the input, from `h.*`. See [Wire Types](/perennial/typescript/tasks/wire-types/). |
| `output` | yes | | The schema of the value of `ok(...)`. |
| `execution` | yes | | `"SHARED_ASYNC"`, `"SHARED_THREAD"` or `"ISOLATED"`. See below. |
| `timeout` | yes | | The time limit of one attempt, a `Duration` from 1 second to 49.7 days. An attempt over the limit ends with the code `TASK_TIMEOUT`, or `TASK_STUCK` when the body does not stop and Perennial kills its child process. On a shared async seat the time counts from the begin of the body: the wait for a turn of the event loop does not count. |
| `errors` | no | none | The declared errors that the body may return. See [Errors Reference](/perennial/typescript/tasks/errors/). |
| `queue` | no | `Queue.DEFAULT` | The queue where runs wait to be claimed. |
| `retry` | no | `Retry.none()` | Which failures start a new attempt. See [Retry Policy](/perennial/typescript/tasks/retry-policy/). |
| `retention` | no | `defaultRetention` of `Definitions`, 7 days | How long the record of an ended run is kept: `Retention.days(n)` (1 to 18,250) or `Retention.forever()`. |
| `cancelGrace` | no | 5 seconds | `SHARED_ASYNC` and `ISOLATED` tasks only: a `SHARED_THREAD` task takes none. The time that the body has after a stop request, before Perennial ends the attempt. A grace on an isolated task with `onStopRequest: "LEAVE_TO_BODY"` is not stored. See [Cancellation](/perennial/typescript/tasks/cancellation/). |
| `onStopRequest` | no | `"KILL_AFTER_GRACE"` | Isolated tasks only: what happens after `cancelGrace`. `"LEAVE_TO_BODY"` leaves the stop to the body: the body must call `attempt.stopRequest()` or use `attempt.stopSignal`. `perennial check` lists a body that does neither with the finding `STOP_REQUEST_NOT_READ`. |
| `outputLimit` | no | 1 GiB | How much live output one attempt stores: `OutputLimit.atMostBytes(bytes)` or `OutputLimit.UNLIMITED`. See [Live Output](/perennial/typescript/tasks/retrieving-results/#live-output). |
| `published` | no | none | The published values that the task writes. See [Retrieving Results](/perennial/typescript/tasks/retrieving-results/). |
| `runLimit` | no | none | A `RunLimit` that bounds the open runs of this kind. See [Sending Tasks](/perennial/typescript/tasks/sending-tasks/). |

The input and the output types come from the schemas. The type of the body, the type of `send` and the type of the answers of `wait` follow from them.

## Execution Kinds

`execution` chooses the seat of a run.

| Kind | Seat | Supported by the TypeScript client |
|------|------|------------------------------------|
| `"SHARED_ASYNC"` | an async seat in a shared child process | yes |
| `"ISOLATED"` | a child process that serves one run at a time | yes |
| `"SHARED_THREAD"` | a thread seat in a shared child process | yes |

`SUPPORTED_EXECUTION_KINDS` lists the kinds that the TypeScript client runs: `ISOLATED`, `SHARED_ASYNC` and `SHARED_THREAD`. A `"SHARED_THREAD"` task runs its body on a worker thread of a shared child process and takes no `cancelGrace` or `onStopRequest`: a thread cannot be cancelled. A workflow with `execution: "SHARED_THREAD"` is refused by `Perennial.create` and `perennial check` with `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`.

The worker needs a child process group for the kind of each task. A shared async group serves `"SHARED_ASYNC"`, and a shared thread group serves `"SHARED_THREAD"`. An isolated group serves every kind. A worker with no seat for a task refuses the definitions with `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`. See [Worker Setup](/perennial/typescript/workers/worker-setup/).

A body reads a stop request with `attempt.stopRequest()`. What stops the body depends on the kind:

| Kind | After a cancel | At the `timeout` | At a worker drain |
|------|----------------|------------------|-------------------|
| `"SHARED_ASYNC"` | The body has `cancelGrace` to stop. JavaScript cannot stop a running function: a body that goes on keeps its seat until it settles or its child process is gone. The child process takes no new run, and a new one replaces it. See [A Shared Async Body That Does Not Stop](/perennial/typescript/tasks/cancellation/#a-shared-async-body-that-does-not-stop). | As after a cancel. | The worker waits for the body, up to `shutdownWaitLimit`. |
| `"SHARED_THREAD"` | The body runs on. | The body runs on. The child process takes no new run. The worker kills it when only stuck runs remain in it, or `maxDrainTime` later at the latest. | The worker waits for the body, up to `shutdownWaitLimit`. |
| `"ISOLATED"` | The child process is killed when `cancelGrace` passes. With `onStopRequest: "LEAVE_TO_BODY"` the body stops itself. | As after a cancel. With `onStopRequest: "LEAVE_TO_BODY"` the child process is killed 5 seconds after the timeout. | The worker waits for the body, up to `shutdownWaitLimit`. |

See [Cancellation](/perennial/typescript/tasks/cancellation/#how-a-running-body-stops).

## The Body

`implement(task, async (attempt, input) => ...)` gives the body. It returns a `TaskResult`. Write the return type of the body, `Promise<TaskResult<O, E>>`: the type checker then refuses a declared error that the task does not list, on the line that returns it. The ESLint rule `perennial/implement-return-type` asks for it.

- `ok(value)` ends the run as completed with the value.
- A value that a body returned belongs to Perennial until the end of the run is stored. Other code must not change it: no timer, promise or shared cache may write to an array, map or object that the body returned. A large value is encoded in pieces, and other code of the process runs between them, so a change can be stored in part. When other code keeps the object, return a copy.
- `err(error)` ends the run with a declared error. The error value comes from the error definition that the task lists in `errors`, such as `err(DivisionByZero({ numerator: 7 }))`.
- A body that throws ends the attempt with the code `UNHANDLED_EXCEPTION`. A returned value that does not fit the output schema ends it with `RETURN_TYPE_MISMATCH`. Neither is a declared error.
- A body can return the failed outcome of a call that it made with `attempt.app`. The attempt then ends with `FAILED_OUTCOME_RETURNED`.
- An async body must await its promises. Timers that it leaves behind are tracked as left work; see [Cancellation](/perennial/typescript/tasks/cancellation/).

The attempt gives the facts of this try:

| Property | Meaning |
|----------|---------|
| `attempt.number` | The 1-based attempt number. |
| `attempt.operationKey` | The same text in every attempt of the run and in every rerun of it. Pass it to an outside system as its equality key. |
| `attempt.fencingToken` | Grows with every attempt. Pass it to a store that refuses a write with a lower token. See [Fencing Token](/perennial/concepts/fencing-token/). |
| `attempt.runId` | The id of the task run. |
| `attempt.app` | The calls that a body may make without waiting: `send`, `start`, `signal`, reads and commands. A call that writes commits only while the attempt holds its claim: after that it gives `ATTEMPT_LOST_CLAIM`, and nothing was written. |
| `attempt.origin` | What made this run, as an `Origin` value. |
| `attempt.rootOrigin` | The origin of the root run of the run tree of this attempt. A rerun starts a new tree, so every attempt in that tree reads `RERUN_OF` with the direct source of the rerun. |
| `attempt.worker` | The id of the worker. On the test runtime, an object of the kind `RAN_ON_TEST_RUNTIME`. |
| `attempt.publish(declaration, value)`, `attempt.readPublished(declaration)` | Write a published value, and read the latest one that this run wrote. |
| `attempt.output` | The writer of the live output. |
| `attempt.stopRequest()` | The stop request that reached the attempt, or none. |
| `attempt.stopSignal` | An `AbortSignal` that aborts at the first stop request. See [How a Running Body Stops](/perennial/typescript/tasks/cancellation/#how-a-running-body-stops). |

## Definitions

`Definitions({ tasks, workflows, schedules, defaultRetention })` is a pure value. `perennial check` reads it with no database. Each list holds up to 10,000 entries. A queue, a run limit, a signal or a published value comes from the definitions that name it, so it needs no list of its own. A task that another definition uses must be in the list: otherwise `Perennial.create` refuses with `STEP_CALL_NOT_IN_DEFINITIONS` (a step or child call of a durable body), `NODE_DEFINITION_NOT_IN_DEFINITIONS` (a graph node) or `DEFINITION_REFERENCED_NOT_LISTED` (an end hook, a schedule target, `otherTargets`). A send or a start of a durable body is refused with `SENT_RUN_NOT_IN_DEFINITIONS` when its source file shows the unlisted definition: the file declares it at module level and implements the body there. For another send of an unlisted definition (an import, an alias), the run is quarantined at the call with the same code.

A process that runs no body can list the definition in place of the implementation, so it imports no code of the worker. This applies to an app with no `worker` and to `check(definitions)`:

```typescript
import { Definitions, defineTask, Duration, h } from "perennial-engine";

const greet = defineTask({
  name: "greet",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

export const definitions = Definitions({ tasks: [greet] });
```

An app with a `worker` and a `TestRuntime` run the bodies. They refuse a definition with no body with `IMPLEMENTATION_NOT_LISTED`.

## Queues

`Queue(name, { priority, cap })` names a queue. `priority` 1 is the highest and 100 the lowest. `cap` is `Cap.UNLIMITED` or `Cap.atMost(limit)`: the most attempts and workflow wake-ups of the queue that are claimed or running at once. A definition with no `queue` uses `Queue.DEFAULT`: the name `default`, priority 50, no cap.

## Next Steps

- [Sending Tasks](/perennial/typescript/tasks/sending-tasks/)
- [Retrieving Results](/perennial/typescript/tasks/retrieving-results/)
- [Retry Policy](/perennial/typescript/tasks/retry-policy/)
- [Errors Reference](/perennial/typescript/tasks/errors/)
