---
title: Retrieving Results
summary: Wait for the end of a task run, read its state, input and attempts, follow its published values and live output, and handle each answer.
related: [sending-tasks, errors, retry-policy, cancellation, ../monitoring/health-reads]
tags: [typescript, tasks, wait, state, published values, output, outcomes]
---

# Retrieving Results

A run ref names a task run. The ref comes from a `SENT` outcome. Reads and waits take the ref. Every one returns an outcome. None throws for an expected failure.

## A Complete Example

`tasks.ts` defines three tasks. `copy_files` publishes a value and writes live output. `divide` declares an error. `explode` throws.

```ts title="tasks.ts"
import {
  defineError,
  definePublishedValue,
  defineTask,
  Definitions,
  Duration,
  err,
  h,
  implement,
  ok,
  Retention,
  type TaskResult,
} from "perennial-engine";

export const PERCENT = definePublishedValue({ name: "percent", value: h.int() });
export const DivisionByZero = defineError("DIVISION_BY_ZERO", h.object({ numerator: h.int() }));

export const copyFiles = defineTask({
  name: "copy_files",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.minutes(1),
  retention: Retention.days(1),
  published: [PERCENT],
});

export const divide = defineTask({
  name: "divide",
  input: h.object({ numerator: h.int(), denominator: h.int() }),
  output: h.int(),
  errors: [DivisionByZero],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const explode = defineTask({
  name: "explode",
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const copyFilesBody = implement(copyFiles, async (attempt, input): Promise<TaskResult<number>> => {
  for (let step = 1; step <= input; step += 1) {
    await attempt.output.write(new TextEncoder().encode(`copied ${step}\n`));
    await attempt.publish(PERCENT, Math.floor((step * 100) / input));
    await new Promise((resolve) => setTimeout(resolve, 300));
  }

  return ok(input);
});

export const divideBody = implement(divide, async (_attempt, input): Promise<TaskResult<number, h.infer<typeof DivisionByZero>>> => {
  if (input.denominator === 0) {
    return err(DivisionByZero({ numerator: input.numerator }));
  }

  return ok(Math.trunc(input.numerator / input.denominator));
});

export const explodeBody = implement(explode, async (): Promise<TaskResult<null>> => {
  throw new Error("boom");
});

export const definitions = Definitions({ tasks: [copyFilesBody, divideBody, explodeBody] });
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

`producer.ts` sends the tasks and reads them in each form.

```ts title="producer.ts"
import { type ChangeToken, Duration, Perennial, type OutputPosition } from "perennial-engine";

import { copyFiles, definitions, divide, explode, PERCENT } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;

try {
  const sent = await app.send(copyFiles, 4);

  if (sent.kind !== "SENT") {
    throw new Error(`send refused: ${sent.kind}`);
  }

  const run = sent.run;

  // maxWait zero reads the current answer once.
  const early = await app.wait(run, { maxWait: Duration.seconds(0) });
  console.log(early.kind === "STILL_OPEN" ? "open" : early.kind);

  // Follow the published value until the run ends.
  let last: number | undefined;
  let token: ChangeToken | undefined;

  for (;;) {
    const seen =
      token === undefined
        ? await app.waitPublished(run, PERCENT, { maxWait: Duration.seconds(10) })
        : await app.waitPublished(run, PERCENT, { after: token, maxWait: Duration.seconds(10) });

    if (seen.kind === "NO_NEW_VALUE_YET") {
      continue;
    }

    if (seen.kind !== "SEEN") {
      break;
    }

    last = seen.value;
    token = seen.token;
  }

  console.log("last published percent:", last);

  // Read the live output from chunk 1 of the newest attempt, until the run ends.
  const lines: string[] = [];
  let position: OutputPosition | undefined;

  for (;;) {
    const read =
      position === undefined
        ? await app.waitOutput(run, { maxWait: Duration.seconds(5) })
        : await app.waitOutput(run, { after: position, maxWait: Duration.seconds(5) });

    if (read.kind !== "OUTPUT_READ") {
      break;
    }

    for (const chunk of read.chunks) {
      lines.push(new TextDecoder().decode(chunk.data).trim());
    }

    const lastChunk = read.chunks.at(-1);

    if (lastChunk !== undefined) {
      position = { attempt: read.attempt, number: lastChunk.number };
    }
  }

  console.log("output:", lines.join(" "));

  const end = await app.wait(run, { maxWait: Duration.seconds(30) });

  if (end.kind === "COMPLETED") {
    console.log("completed with", end.value);
  }

  const state = await app.state(run);

  if (state.kind === "FOUND") {
    console.log("state:", state.value.state.text);
  }

  const published = await app.published(run, PERCENT);

  if (published.kind === "PUBLISHED") {
    console.log("published:", published.value);
  }

  const input = await app.input(run);

  if (input.kind === "FOUND") {
    console.log("input:", input.value);
  }

  const attempts = await app.attempts(run);

  if (attempts.kind === "FOUND") {
    console.log("attempts:", attempts.value.length);
  }

  // A declared error is an answer of wait: its code is its kind.
  const division = await app.send(divide, { numerator: 7, denominator: 0 });

  if (division.kind === "SENT") {
    const answer = await app.wait(division.run, { maxWait: Duration.seconds(30) });

    switch (answer.kind) {
      case "COMPLETED":
        console.log("divide:", answer.value);
        break;
      case "DIVISION_BY_ZERO":
        console.log("divide: DIVISION_BY_ZERO for numerator", answer.numerator);
        break;
      case "NOT_COMPLETED":
        console.log("divide: no output,", answer.reason.code);
        break;
      case "STILL_OPEN":
        console.log("divide: still open in state", answer.state);
        break;
      case "NOT_READ":
        console.log("divide: wait refused,", answer.reason.code);
        break;
      default:
        answer satisfies never;
    }
  }

  // A body that throws ends the run with the code UNHANDLED_EXCEPTION.
  const boom = await app.send(explode, null);

  if (boom.kind === "SENT") {
    const answer = await app.wait(boom.run, { maxWait: Duration.seconds(30) });

    if (answer.kind === "NOT_COMPLETED" && answer.reason.kind === "BUILT_IN_FAILURE") {
      console.log("explode failed:", answer.reason.code);
    }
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
[DEFAULT] queue (task copy_files): default (priority 50)
[DEFAULT] retry (task copy_files): none (at most one attempt)
[DEFAULT] cancel_grace (task copy_files): 5 s
[DEFAULT] output_limit (task copy_files): 1 GiB
[DEFAULT] queue (task divide): default (priority 50)
[DEFAULT] retry (task divide): none (at most one attempt)
[DEFAULT] cancel_grace (task divide): 5 s
[DEFAULT] output_limit (task divide): 1 GiB
[DEFAULT] queue (task explode): default (priority 50)
[DEFAULT] retry (task explode): none (at most one attempt)
[DEFAULT] cancel_grace (task explode): 5 s
[DEFAULT] output_limit (task explode): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
open
last published percent: 100
output: copied 1 copied 2 copied 3 copied 4
completed with 4
state: ENDED COMPLETED
published: 100
input: 4
attempts: 1
divide: DIVISION_BY_ZERO for numerator 7
explode failed: UNHANDLED_EXCEPTION
```

## Waiting for the End

`app.wait(run, { maxWait })` waits for the end of the run for at most `maxWait`. `maxWait` is a `Duration` of 0 or more with no maximum. Zero reads the current answer once. A `maxWait` can be the time left until a deadline (`Duration.milliseconds(deadline - performance.now())`): the client rounds a part below one microsecond up. A length that Perennial stores (a timeout, a delay, a key window) is a whole number of microseconds, else the call is refused with `DURATION_NOT_WHOLE_MICROSECONDS`. When the database fails during a wait, the wait reads again inside `maxWait`. It answers `TransientError` when no read worked for `giveUpAfter`, counted from the first failed read.

The answer of a task run is one of these:

| Answer `kind` | Meaning |
|---------------|---------|
| `COMPLETED` | The run completed. `value` has the output type of the task. |
| a declared error code | The run ended with `err(error)`. The error value is the answer itself: its `kind` is its code, and its data fields sit beside it. |
| `NOT_COMPLETED` | The run ended with no value and with no declared error. `reason.kind` is `BUILT_IN_FAILURE`, `FAILED_OUTCOME_RETURNED`, `CANCELLED` or `DEADLINE_PASSED`, and `reason.code` says why. `FAILED_OUTCOME_RETURNED` also has a typed `cause`, the outcome that the body returned. |
| `STILL_OPEN` | `maxWait` passed and the run is open. `state` is a task run state code. |
| `NOT_READ` | The wait could not read: the run does not exist, its value was erased, the call is invalid, or the database failed. `reason` says which. |

Switch over every kind, or test for the success: `if (answer.kind !== "COMPLETED")`. A test for `"NOT_COMPLETED"` misses the declared errors of the task, because a declared error is an answer of its own.

The type checker knows this list from the ref. A task with no declared error has no declared-error case. End the switch with `satisfies never`, so that a missing case is a type error.

A build can read a run that another build ran. A stored value that does not fit the type of the ref gives `NOT_READ` with the code `RUN_VALUE_UNREADABLE`. An error that the definition of the ref does not declare gives `NOT_READ` with the code `RUN_ERROR_CODE_UNKNOWN`, and the detail names the error. Both have the reason `DEPLOY_ERROR`: the value is in the database, and a build that declares it reads it. A value whose key was destroyed is another case: no build can read it, and a read gives `VALUE_ERASED`. A rerun or a start that needs such a value as its input gives `RUN_VALUE_UNREADABLE` too, and there no build helps. A durable function that meets such a value is quarantined with `RECORD_UNREADABLE`.

## State

`app.state(run)` reads the state of a run once. `FOUND` carries `value` with `state` (open with a code, or ended with its end), `taskName`, `queue`, `origin`, `sentAt`, `dueAt`, `startBy`, `idempotencyKey`, `operationKey`, `priority`, `limitPlace` and `traceId`. `value.state.text` is the text form, such as `ENDED COMPLETED`. The task run codes are `WAITING`, `WAITS_FOR_WORKFLOW_RUN`, `CLAIMED`, `RUNNING`, `CANCELLING` and `ENDED`.

## Published Values

A task declares a value with `definePublishedValue({ name, value })`, lists it in `published`, and writes it with `await attempt.publish(declaration, value)`. A reader sees the latest value.

- `app.published(run, declaration)` gives `PUBLISHED`, or `NOT_PUBLISHED_YET` when the run has not written one.
- `app.waitPublished(run, declaration, { after, maxWait })` waits for a value newer than `after`. `SEEN` carries the `value` and its `token`. `skipped` counts the values between `after` and `token`: the wait gives the latest value, not each value. `NO_NEW_VALUE_YET` says that no newer value came within `maxWait` and that the run is open: wait again. `NO_MORE_VALUES` says that the run ended (`end`) and published no newer value: leave the loop. It comes at once after the end of the run. A value that the run published before its end and that you have not seen comes first, as `SEEN`.
- A token belongs to one run. A token of another run gives `NOT_READ` with the code `TOKEN_OF_ANOTHER_RUN`.
- A task body that fails to write gets no outcome: Perennial records the failure and the attempt goes on. A value that does not fit its schema, or that is over the size limit of a stored value (default 8 MiB), throws a `PerennialDefect` in the body.

## Live Output

`await attempt.output.write(chunk)` appends a chunk of 1 to 65,536 bytes (a `Uint8Array`) to the output of the attempt. Chunk numbers start at 1 in every attempt. When a worker gives a running attempt back at its drain, the attempt runs again, and its new chunks follow the chunks that are there.

`app.waitOutput(run, { after, maxWait })` reads the chunks after `after`. With no position it reads from chunk 1 of the newest attempt. `OUTPUT_READ` carries the `attempt` number and up to 1,000 chunks (4 MiB). `OUTPUT_DONE` says that the run ended and every chunk was read. `NO_OUTPUT_YET` says that `maxWait` passed with no new chunk. The next position is `{ attempt, number }` of the last chunk. Chunks send no notice: a waiting call reads again each second and at the end of the task, so it sees a chunk at most about 1 second after the write of the chunk.

An attempt stores at most the output limit of its task: 1 GiB when the task names none. The limit counts the bytes of each chunk and 112 bytes for its row and index entry, so many small chunks reach it as few large ones do. A task sets its own limit with `outputLimit: OutputLimit.atMostBytes(bytes)`, or none with `OutputLimit.UNLIMITED`.

- The chunk that would pass the limit is not stored, and no later chunk of this attempt is. The body goes on: `attempt.output.write` gives no outcome, and Perennial records the cut once with the code `OUTPUT_AFTER_LIMIT`.
- The limit is for each attempt. A retry starts its own output from chunk 1.
- `OUTPUT_CUT` says that the output of the attempt was cut and that every stored chunk was read. Read on with its `position`: the call then waits for the next attempt or the end of the run.
- With no limit the output of an attempt is cut only before chunk number 2,147,483,647.

## Input and Attempts

- `app.input(run)` gives `FOUND` with the input. A run whose retention erased its values gives `NOT_READ` with the code `VALUE_ERASED`.
- `app.attempts(run)` gives `FOUND` with the attempts in attempt order: one entry per attempt, up to 32,767. When a claim goes back to the queue before the body begins, the entry of that attempt goes, and the attempt number does not grow. An attempt that a drain released keeps its number, and the next claim shows the same number again.

## Run Refs Made From an Id

When your code has the definition of the run, make a typed ref from the id: `greet.ref(runId)` for a task, a durable function or a graph. `app.wait` then gives the typed value and the declared errors. `TaskRunId.parse(text)` and `WorkflowRunId.parse(text)` read an id from its text.

When you only have a run id (for example from a log line or another service), build an id-only ref with `TaskRunRef.ofId`, `DurableRunRef.ofId`, or `GraphRunRef.ofId`. The metadata fields that the id does not give return the exported value `NOT_KNOWN` (type `NotKnown`, value `{ readonly kind: "NOT_KNOWN" }`):

- `TaskRunRef.ofId(id).taskName` is `NOT_KNOWN`
- `DurableRunRef.ofId(id).workflowName` and `workflowVersion` are `NOT_KNOWN`
- `GraphRunRef.ofId(id).workflowName` and `workflowVersion` are `NOT_KNOWN`

The JSON text of a run ref is its id. So `JSON.stringify` of an answer writes `"run":"tr_..."` or `"run":"wr_..."`, and the id text makes a ref again.

Id-only refs are accepted by the calls that act on an existing run, and the core locates the run by id on the database:

- **Reads and waits:** `app.state`, `app.input`, `app.attempts`, `app.steps`, `app.history`, `app.published`, `app.wait`, `app.waitChange`, `app.waitPublished`, `app.waitOutput`, the context forms `ctx.state` and `ctx.published`, and the `ChangeOf` members of the durable waits
- **Signal and end request:** `app.signal`, `ctx.signal`, `app.requestEnd`, `ctx.requestEnd`
- **Commands and cancel:** `app.pause`, `app.resume`, `app.unblock`, `app.fail`, `app.cancel`, `app.moveToVersion`, and their context forms
- **Rerun:** `app.rerun`, `app.rerunKeyed`, and in a caller transaction `tx.now.rerun` / `tx.afterCommit.rerunKeyed` (in an app outbox both are in `tx.afterCommit`, and the relay locates the run by id and keeps the workflow form from the ref's type)

An id-only ref names no definition, so its calls check no name. A workflow ref names the form of the run, and a read, a wait, a rerun, a signal or a command by a ref of the other form answers `RUN_OF_ANOTHER_DEFINITION`: `found` names the workflow of the run, and nothing changes. In a durable body, the core reads the definition of the run from its row when the ref names none. A recorded read, a wait member or a command through a ref of another definition or of the other workflow form answers `RUN_OF_ANOTHER_DEFINITION` and changes nothing.

The values that a call by an id-only ref reads are left encoded. Inside a durable function, a replay takes the recorded answer of each read. So the replay stays valid after retention removed the target run.

```ts
import {
  DurableRunRef,
  NOT_KNOWN,
  TaskRunRef,
  type Perennial,
  type TaskRunId,
  type WorkflowRunId,
} from "perennial-engine";

async function readRunsById(app: Perennial, taskId: TaskRunId, workflowId: WorkflowRunId): Promise<void> {
  const taskRef = TaskRunRef.ofId(taskId);
  // taskRef.taskName === NOT_KNOWN ({ kind: "NOT_KNOWN" })

  const workflowRef = DurableRunRef.ofId(workflowId);
  // workflowRef.workflowName === NOT_KNOWN
  // workflowRef.workflowVersion === NOT_KNOWN

  const state = await app.state(workflowRef);
  const rerun = await app.rerun(workflowRef, { reason: "retry after fix" });
}
```

## Next Steps

- [Retry Policy](/perennial/typescript/tasks/retry-policy/)
- [Errors Reference](/perennial/typescript/tasks/errors/)
- [Cancellation](/perennial/typescript/tasks/cancellation/)
