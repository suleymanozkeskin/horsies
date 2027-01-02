---
name: perennial
description: Guidance for the Perennial TypeScript client, a typed PostgreSQL task queue and durable workflow engine for Node and Bun. Use when code imports from `perennial-engine`, or uses `defineTask`, `defineGraph`, `defineDurableFunction`, `implement`, `Definitions`, `Perennial.create`, `TestRuntime`, `h.object`, or the outcomes `COMPLETED` and `NOT_COMPLETED`, or when the user works on perennial tasks, graphs, durable functions, workers, schedules, checks, tests or monitoring in TypeScript.
---

# Perennial (TypeScript): quick reference

Perennial is a task queue and a workflow engine on PostgreSQL. It has three parts that use one engine and one run model:

- Tasks: a typed function that a worker runs, with retry, deadlines, queues and run limits.
- Graphs: a DAG of tasks and child workflows that a builder makes from the input of a run.
- Durable functions: code that calls steps, waits for signals and sleeps. A replay rebuilds its state from the record.

A task runs in one of three execution modes: an async seat of a shared child process (`"SHARED_ASYNC"`), a worker-thread seat of a shared child process (`"SHARED_THREAD"`), or an isolated child process (`"ISOLATED"`).
Graphs and durable functions call each other in both directions.

The package has one entry point: `import { ... } from "perennial-engine"`. It is an ES module. It runs on Node 26 and later and on Bun 1.4 and later, and it loads the core as a native addon.
The addon is there for Linux with glibc (x64, arm64) and for macOS (arm64). It does not load on Linux with musl, such as Alpine: use an image with glibc, for example `node:26-trixie-slim` or `oven/bun:debian`.
Importing starts no thread and no connection.

| File | Open it for |
|---|---|
| `tasks.md` | Task definitions, execution modes, retry, queues, run limits, `send`, `wait`, lost replies, rerun, cancel, caller transactions |
| `workflows.md` | Graphs, durable functions, signals, steps, children, end hooks, versions, composition |
| `configs.md` | `Definitions`, `Perennial.create`, worker profiles, schedules, telemetry, value codec, the CLI, checks, the test runtime |
| `monitoring.md` | Reads, run lists, the event feed, queue and limit control, health, quarantine, the web UI |

## The model in six rules

1. Every call gives its outcome as a value. No call throws for an expected failure. A defect of the program throws `PerennialDefect`. `inTransaction` throws again an exception of your body.
   The call past 65,536 in flight in one process is refused with the transient code `CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED`, and nothing was sent: bound the concurrency, or use `sendBatch`.
   Do not wrap Perennial calls in `try`. Switch on the `kind` of the outcome, and end the `switch` with `default: return outcome satisfies never` so that the type checker proves every outcome is handled.
2. A write has three facts: it happened (`SENT`, `STARTED`, `SIGNALED`, `RERUN`), it did not happen (`NOT_SENT`, ...: nothing was written and nothing will be),
   or it may have happened (`MAYBE_SENT`, ...: the reply was lost). A `MAYBE_...` is repaired, never repeated blind.
3. A task and a durable body return `ok(value)`, `err(declaredError)`, or a failed outcome of a call. A declared error comes from `defineError(code, dataSchema?)`. Write the return type of the body.
4. A reason says what to do next. `reason.code` is a closed string union. `reason.retry` says what must change before a second try works.
5. A body that never looks at a failed outcome ends as failed. `ignore(outcome)` is the one deliberate discard. The lint rule `perennial/no-dropped-result` finds a dropped outcome in any code.
6. The same `Definitions` object builds the sender and the worker. `perennial check ./setup.ts:buildApp` validates it with no database.

## A first program

A type does not exist at run time, so a definition carries run-time schemas built with `h`. `h.infer<typeof X>` is the type of the schema `X`.
`defineTask` makes the definition. `implement` gives it a body.

```ts
import { Definitions, Duration, defineTask, h, implement, ok } from "perennial-engine";
import type { TaskResult } from "perennial-engine";

const Greeting = h.object({ name: h.string() });
type Greeting = h.infer<typeof Greeting>;

const greet = defineTask({
  name: "greet",
  input: Greeting,
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

const greetBody = implement(greet, async (_attempt, input): Promise<TaskResult<string>> => ok(`hello ${input.name}`));
```

The sender and the worker share the registry:

```ts
import { Perennial } from "perennial-engine";
import type { Err, InvalidConfig, Ok } from "perennial-engine";

const DEFINITIONS = Definitions({ tasks: [greetBody] });

export function buildApp(): Ok<Perennial> | Err<InvalidConfig> {
  return Perennial.create(DEFINITIONS, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: {
      name: "main-worker",
      sharedAsync: { count: 1, seatsPerProcess: 16, maxDrainTime: Duration.seconds(30) },
    },
  });
}
```

`Perennial.create` reads the source files that declare the definitions, and no database. It gives `OK` with the app, or `ERR` with every problem at once.
The CLI takes the module path and the name of the function: `perennial check ./setup.ts:buildApp`, then `perennial worker ./setup.ts:buildApp`.
The command calls the function with no argument, and so do each child and each thread seat of the worker. The function is not async and returns the result of `create`.
When `create` refuses the app, the command prints each problem with its place and its fix: `check` exits with 8, `worker` with 1.
Do not throw at the import of the module or in the function: the command then gives `APP_IMPORT_RAISED` and 6, and no problems.
A program that sends calls `buildApp()` too, and switches on `kind`. Send and wait with the app:

```ts
async function greetAndWait(app: Perennial): Promise<string> {
  const sent = await app.send(greet, { name: "Ada" });

  switch (sent.kind) {
    case "SENT":
      break;
    case "NOT_SENT":
      return `not sent: ${sent.reason.code}`;
    case "MAYBE_SENT":
      return `reply lost: repair with app.repeat (${sent.reason.code})`;
    default:
      return sent satisfies never;
  }

  const outcome = await app.wait(sent.run, { maxWait: Duration.seconds(10) });

  switch (outcome.kind) {
    case "COMPLETED":
      return outcome.value;
    case "NOT_COMPLETED":
      return `ended without a value: ${outcome.reason.code}`;
    case "STILL_OPEN":
      return `still ${outcome.state}`;
    case "NOT_READ":
      return `not read: ${outcome.reason.code}`;
    default:
      return outcome satisfies never;
  }
}
```

Test it with no worker process. `TestRuntime` runs the engine in the test process on a real PostgreSQL test database:

<!-- check: run runFirstProgram -->
```ts
import assert from "node:assert/strict";

import { TestRuntime, ignore } from "perennial-engine";

export async function runFirstProgram(url: string): Promise<void> {
  const created = await TestRuntime.create(DEFINITIONS, { url });

  if (created.kind === "ERR") {
    throw new Error(`test runtime refused: ${created.error.code}`);
  }

  // `await using` closes the runtime, and drops its schema, at the end of the function.
  await using runtime = created.value;

  const sent = await runtime.app.send(greet, { name: "Ada" });

  assert.ok(sent.kind === "SENT");
  ignore(await runtime.runUntilIdle({ maxItems: 50 }));

  const done = await runtime.app.wait(sent.run, { maxWait: Duration.seconds(1) });

  assert.ok(done.kind === "COMPLETED" && done.value === "hello Ada");
}
```

## Vocabulary

| Word | Meaning |
|---|---|
| `SENT`, `STARTED`, `SIGNALED`, `RERUN`, `APPLIED`, `FOUND` | The call worked. |
| `NOT_SENT`, `NOT_STARTED`, `NOT_SIGNALED`, `NOT_RERUN`, `NOT_APPLIED`, `NOT_READ` | The call did not work. `reason` says why. |
| `MAYBE_SENT`, `MAYBE_STARTED`, `MAYBE_SIGNALED`, `MAYBE_RERUN`, `MAYBE_KEYED_...` (with a key), `MAYBE_APPLIED` | The call may have worked. `reason.retry` says the repair. `app.repeat` does not take `MAYBE_APPLIED`: make the same command again. |
| `COMPLETED` (`value`) | A run or step ended with a value. |
| a declared error (its code is its `kind`, for example `CARD_DECLINED`) | A run or step ended with that error. It comes as itself. |
| `NOT_COMPLETED` (`reason`) | A run or step ended with no value and no declared error. `reason.kind` is `BUILT_IN_FAILURE`, `FAILED_OUTCOME_RETURNED` (the body returned a failed outcome, and `reason.cause` holds it), `CANCELLED`, `DEADLINE_PASSED`, `NODE_SKIPPED`, `END_JOIN_NOT_MET` or `CHILD_STEP_KEPT_RUNNING`. |
| `STILL_OPEN` (`state`) | `maxWait` passed, the run is open. |
| `ALREADY_SENT`, `ALREADY_STARTED`, `ALREADY_RERUN` (`run`) | A keyed call named the run of an earlier, equal call. This call wrote nothing. |
| `KEY_CONFLICT` (`run`) | A keyed call named a run of another request. |

Reasons are `INVALID_CALL` (change the call), `DEPLOY_ERROR` (change the deployment), `TRANSIENT_ERROR` (try later) and the named reasons of one call (`RUN_LIMIT_FULL`, `RUN_ALREADY_ENDED`, ...).

The types of one call have names by one rule: `[place][Keyed][Batch][target]Verb`, and then `Outcome`, `Reason` or `Answer`. `SendOutcome` is what `app.send` gives, `KeyedBatchSendOutcome` what `app.sendBatchKeyed` gives. The place says where the call is made: `Tx` (in your transaction), `Outbox`, `Held`, `NoWait`, `Recorded` (in a durable body) or `Repeat`; no place is the app. So `TxKeyedSendOutcome` is what `tx.afterCommit.sendKeyed` gives. The codes of one reason have the same name with `Transient`, `Deploy` or `Invalid` (`SendDeploy`). These exact sets are in `perennial-engine/sets` and not in the root. Import one only to type a value that you pass on; a `switch` on `kind` needs no import.

A body returns `ok(value)`, `err(error)` with an error that this run declares, or a failed-call or control outcome of `ctx` or `attempt` (`NotCompleted`, `NotSent`, `EndRunCancelled`, `NewSegment`, `StopRequested`, ...) unwrapped, as it came. A call returns `ok` or `err` only when it has exactly two outcomes. A call that can lose a reply, or that runs a step, has its own variants (`Sent`, `NotSent` and `MaybeSent`; `Completed`, `NotCompleted` and the declared error itself). A declared error of a step is not the error of the run until the body wraps it in `err`.

Pass a definition to a call (`app.send(greet, ...)`), and its implementation (`implement(greet, body)`) to `Definitions`. The sender and the worker use the same `Definitions`. Write the schemas of the stored values with `h.*`.

## Rules for code that you write

- Give each task one job and a typed input. Pass an outside system the `attempt.operationKey` as its idempotency key: it is the same in every attempt of the run and in every rerun of it.
- A lost worker ends its running attempts as failed: by default no body runs again. A retry policy opts in with `PROCESS_LOSS_CODES`. See `tasks.md`, `When a Worker Is Lost`.
- Write a declared error for every failure that the caller must branch on. Return it with `err(...)`. Do not throw it.
- Write the return type of every body (`Promise<TaskResult<O, E>>`, `Promise<WorkflowResult<O, E>>`): a declared error that the task does not list fails the type check.
- Use `sendKeyed(..., { key: Once(...) })` when a caller can repeat a request. The key makes the second call return the first run, also when that run failed: see "Keyed send" in `tasks.md`.
- Never call `send` again after a `MAYBE_SENT`. Call `app.repeat(maybe)`.
- Use a durable function for control flow that depends on results, signals or time. Put every side effect in a task. The body **and every helper that it calls** read no clock, randomness or network: the time, ids and random values come from `ctx`, and a task does the I/O. The check reads no helper (see `workflows.md`).
- Use a graph for a shape that the input decides. Make every node id unique. Give `checkInputs` that cover the empty case and a large case.
- Test failure paths on `TestRuntime` before the happy path: a crash with `crashAt`, a lost worker, a lost reply (`loseNextReply`), a retry after `clock.advance`.
- Run `perennial check ./setup.ts:buildApp` in CI, and `perennial check ./setup.ts:buildApp --live` before a deploy. Each problem prints its code, its place in the code (`-->`) and a suggested fix (`= fix:`).
- Turn on `perennial/no-dropped-result`, `perennial/implement-return-type` and `@typescript-eslint/switch-exhaustiveness-check` (`eslint-plugin-perennial`): a dropped outcome, an `implement` body with no return type and a `switch` that misses an outcome are errors. The plugin also has `perennial/no-made-up-fact`, `perennial/no-default-value-on-closed-union` and `perennial/only-defects-thrown`.

## Deployment facts

- Use PostgreSQL 16 to 18.
- Set `idle_in_transaction_session_timeout` above 0 and below the wake-up time limit. PostgreSQL has 0 by default. The live check reports 0 as a problem (`IDLE_TRANSACTION_TIMEOUT_OFF`).
- Use a dedicated PostgreSQL instance for the Perennial database. Ownership, ends and workflow transitions are transactional state changes in it.
- One database serves one client family: a client of another language is refused (`DATABASE_OF_OTHER_CLIENT_FAMILY`).
- A failover under asynchronous replication can lose committed sends, claims, ends and workflow progress, so a task body can run again. Use synchronous replication, or make each effect outside Perennial idempotent. The live check reports `SYNCHRONOUS_REPLICATION_OFF`.
- After a failover that lost commits (to an asynchronous standby, or to a standby that was built again), restart every worker and every long-lived client: stop each with a drain and start it again. A process keeps the ids of the rows that it registered or read in memory, and the new primary can give the id of a lost row to another row. A published value can then be stored under another name, an event can show another name, and a send can take the maximum number of attempts of the lost options, with no error. After the promotion of a synchronous standby that has each commit, no restart is needed.
- A stored value is read strictly. Add a field with `h.optional`. Never rename a stored field, a task name, a signal name or a declared error code.
- A transaction pooler is not usable for listeners. Give `database: { poolerSessionUrl }` a direct session URL.
- Keep the clock of each sender within 5 minutes of the database clock. A send outside that range is refused (`CLIENT_CLOCK_SKEW_TOO_LARGE`).
- Start a worker with the same `Definitions` before the first send. The worker installs the schema and registers the definitions. Its database role needs `CREATE` on the database, and every worker uses that same role. A send before that gives `NOT_SENT` with a `DEPLOY_ERROR`: `DATABASE_SCHEMA_OBJECT_MISSING`, `TASK_NOT_REGISTERED` or `RETENTION_CLASS_NOT_REGISTERED`. A send while the first worker still makes its id ranges gives a `TRANSIENT_ERROR` with `ID_RANGE_NOT_OPEN`: repeat it later. The app is ready for sends when `app.ops.health()` has the worker as `WORKER_FACTS` and its check `FUTURE_ID_RANGES` passes. Before a worker has registered its definitions, that check passes too, with 0 classes.
- 0.10.0 needs a new database. A worker or an app refuses a database that 0.9.0 installed (`DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`), and nothing changes in it.
- The docs site is https://suleymanozkeskin.github.io/perennial/ . The TypeScript section is https://suleymanozkeskin.github.io/perennial/typescript/ .
- `npx perennial get-docs [--output DIR]` fetches the docs pages of this release. `npx perennial skills install --target DIR` copies these skill files into `DIR/perennial/`. `--force` replaces a changed copy, never a symbolic link.
