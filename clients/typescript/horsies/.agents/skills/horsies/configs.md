# Configuration, checks and the test runtime

All names import from the top level: `import { ... } from "horsies"`.
Open this page for: `Definitions`, `Horsies.create`, worker profiles and execution modes, schedules, telemetry,
the value codec, app databases and the outbox, the CLI, static and live checks, and the test runtime.

An import names each name once per page. Later blocks of a page use the names of the blocks above them.

## Definitions

`Definitions` is the registry of every task, workflow and code schedule. It is pure: `horsies check` reads it with no database.
It lists implementations: the result of `implement(definition, body)`. A definition with no `implement` is not a registry entry.

```ts
import { Definitions, Duration, Retention, defineTask, h, implement, ok } from "horsies";

const Ping = h.object({ host: h.string() });
type Ping = h.infer<typeof Ping>;

const ping = defineTask({
  name: "ping",
  input: Ping,
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

const pingBody = implement(ping, async (_attempt, input) => ok(`pong ${input.host}`));

const DEFINITIONS = Definitions({ tasks: [pingBody], defaultRetention: Retention.days(7) });
```

- `tasks`, `workflows`, `schedules` each hold up to 10,000 items (`DEFINITION_LIST_ABOVE_MAXIMUM`). Queues, run limits, signals and published values come from the definitions that name them.
- A definition that a graph node, a schedule or an end hook uses must be listed (`DEFINITION_REFERENCED_NOT_LISTED`). List the tasks that a durable body runs as steps too.
- Two versions of one workflow are two entries with the same name and different `version`.

## Create the app

```ts
import { Horsies } from "horsies";
import type { Err, InvalidConfig, Ok } from "horsies";

function databaseUrl(): string {
  const url = process.env["DATABASE_URL"];

  if (url === undefined) {
    throw new Error("DATABASE_URL is not set");
  }

  return url;
}

function buildApp(): Ok<Horsies> | Err<InvalidConfig> {
  return Horsies.create(DEFINITIONS, {
    database: { url: databaseUrl() },
    worker: {
      name: "main-worker",
      sharedAsync: { count: 2, seatsPerProcess: 64, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
}
```

- `create` does no I/O. It checks the settings and the definitions and gives `OK` with the app, or `ERR` with `InvalidConfig` and every problem at once (`error.problems`).
  Switch on `kind`: `created.kind === "OK"` gives `created.value`.
- An app with no `worker` only sends, reads and commands. An app with a `worker` can also `await app.serve()`.
- `database`: `{ url, poolSize: 5, acquireTimeout: 30 s, recycleAfter: 30 min, tcpUserTimeout: 30 s, poolerSessionUrl }`. Only `url` is required.
  Behind a transaction pooler, give `poolerSessionUrl`: a direct session URL for listeners.
- Other `create` options: `scheduler`, `appDatabases`, `telemetry`, `valueCodec`, `refuseSendsAndStarts` (a rolling deploy), `giveUpAfter` (5 s).
- `await app.close()` closes the connections. `await using app = ...` closes them at the end of the block. A call after close is a defect.
- The app is async only. There is no blocking twin.

## Worker and execution modes

A worker profile has up to three groups of child processes. A task needs the group of its execution mode.

| Group | Runs | Settings |
|---|---|---|
| `sharedAsync` | `execution: "SHARED_ASYNC"` | `count` 1 to 1,024, `seatsPerProcess` 1 to 1,000, `maxDrainTime` |
| `isolated` | `execution: "ISOLATED"` | `count` 1 to 1,024 |
| `sharedThread` | Nothing. The client runs no thread seat, so a profile with only this group serves no mode (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`). | |

```ts
import type { Worker } from "horsies";

const FULL_WORKER: Worker = {
  name: "full-worker",
  sharedAsync: { count: 1, seatsPerProcess: 32, maxDrainTime: Duration.seconds(30) },
  isolated: { count: 2, recycleAfterCount: 1_000 },
  workflows: { wakeUpCrashLimit: 3, wakeUpTimeLimit: Duration.seconds(60) },
  childProcessStart: { run: async () => {}, maxDuration: Duration.seconds(10) },
  cluster: { storedValueLimitBytes: 8_388_608 },
  parentCpu: "SHARED",
};
```

- A worker needs at least one group (`WORKER_HAS_NO_CHILD_PROCESSES`) and a group for each mode that a served task uses (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).
  It needs `workflows` when `Definitions` lists a workflow (`WORKFLOW_POLICY_MISSING`).
- Worker timing, all with defaults: `claimLease` 60 s, `beatInterval` 30 s, `selfStopAfter` 120 s, `livenessMargin` 30 s, `shutdownWaitLimit` 300 s, `prefetchBuffer` absent.
  `prefetchBuffer` is not compatible with `cluster: { clusterCap }` (`CLUSTER_CAP_WITH_PREFETCH`).
- `workflows`: `wakeUpCrashLimit` (required, 1 to 1,000: consecutive attributed wake-up crashes before quarantine), `wakeUpTimeLimit` 60 s,
  `wakeUpTimeSlice` 10 s, `linger` 2 s. The slice plus the linger must be below the time limit.
- `cluster` holds the settings that all workers must agree on: `storedValueLimitBytes` (8 MiB), `repeatRecords` 1 day, `workerSnapshots` 7 days,
  `incidentRecords` 30 days, `batchesAtOnce` 4, `clusterCap`. Workers that disagree are a finding of the live check.
- `await app.serve()` runs the worker until a stop signal or a drain. It gives `OK` with `{ cause, stoppedAt }`, or `ERR`.
- Run the deployed worker and the sender from the same `Definitions`. A worker serves every queue of its definitions.

## Schedules

```ts
import { Schedule, SchedulePattern } from "horsies";

const NIGHTLY_PING = Schedule({
  name: "nightly_ping",
  target: ping,
  input: { host: "db-1" },
  pattern: SchedulePattern.daily({ hour: 3, minute: 0 }),
  timezone: "Europe/Berlin",
  catchUp: 3,
});

const WITH_SCHEDULE = Definitions({ tasks: [pingBody], schedules: [NIGHTLY_PING] });
```

- A pattern is `interval(every)`, `hourly({ minute, second })`, `daily({ hour, minute })`, `weekly({ days: ["MONDAY"], hour, minute })`,
  `monthly({ day, hour, minute })` or `cron("5-field expression")`. It fires in the IANA zone that you give.
- `catchUp` (1 to 2,147,483,647): after downtime, the newest `catchUp` missed fires run once each, oldest first. Older ones are skipped and counted.
- A schedule fires a task, a durable function or a graph. A task target may take `priority` and `deadlineAfter`.
- Run schedules by giving the app `scheduler: {}` (or `{ checkInterval }`). Several schedulers never fire one slot twice.
- Code schedules come from `Definitions({ schedules })`. Data schedules come from `app.schedules.create({ name, target, input, pattern, timezone, catchUp, reason })`.
  `change` and `remove` work only on data schedules. `pause`, `resume`, `fire(name, { fireTime, reason })`, `state(name)` and `fires(name, { pageSize })` work on both.
- `SchedulePattern.fireTimes({ timezone, start, end, limit })` lists fire times with no database:

<!-- check: run runFireTimesExample -->
```ts
import assert from "node:assert/strict";

export async function runFireTimesExample(_url: string): Promise<void> {
  const pattern = SchedulePattern.weekly({ days: ["MONDAY"], hour: 9, minute: 30 });
  const times = pattern.fireTimes({
    timezone: "UTC",
    start: new Date(Date.UTC(2027, 0, 1)),
    end: new Date(Date.UTC(2027, 0, 20)),
    limit: 10,
  });

  assert.ok(times.kind === "OK");
  // The Mondays of the window.
  assert.deepEqual(
    times.value.map((time) => time.getUTCDate()),
    [4, 11, 18],
  );
}
```

## Other `create` settings

| Option | Purpose |
|---|---|
| `telemetry: { logs: "JSON", metricsPort: 9464, otlpTraceEndpoint: "http://collector:4318" }` | Logs, a Prometheus-format metrics port, OTLP traces. Off by default (text logs). |
| `valueCodec` | An object with `encode(data, context)` and `decode(data, context)` on `Uint8Array`. It encrypts or compresses stored values. Every process must use the same codec. `decode` returns `undefined` when the key was destroyed: the value reads as `VALUE_ERASED`. A throw refuses the call with `DEPLOY_ERROR` (`VALUE_CODEC_REFUSED`). |
| `appDatabases: [{ name: "billing", url, relayWake: { kind: "LISTEN_ON_DATABASE_URL" } }]` | A separate application database. A caller transaction on it writes an outbox row, and a worker relays it after the commit. `relayWake` is required: `LISTEN_ON_DATABASE_URL`, `LISTEN_ON_SESSION_URL` (with `url`) or `POLL` (with `every`). |
| `giveUpAfter: Duration.seconds(5)` | How long a call repeats a lost write or retries a passing fault before it gives `NOT_...` or `MAYBE_...`. |

## The CLI

```bash
horsies check  ./setup.ts    # static checks, no database; the module exports `definitions` (or a default export)
horsies worker ./setup.ts    # runs `app.serve()` of the exported `app` (or a default export); the module also exports `definitions`
```

The argument is a path to a module (resolved from the current directory), not a `module:attr` locator.
`check` exits 0 when it passed, 1 with problems (each is printed with its code), 2 when the argument or the export is missing.
`worker` exits 0 when the worker stopped, 1 when `serve` refused (the code and detail are printed), 2 when the argument or the export is missing.
The CLI has no live check and no installation reset. Call `app.ops.checkLive()` for the live checks.

Do not start `horsies worker` before the child process start is fixed in this client: the child processes that the worker starts
do not enter child mode (the check of `--horsies-child` does not match the arguments that the worker gives), so each one starts a worker of its own.
On Bun 1.4 this grows the number of processes without a bound. Use `check` in CI. `app.serve()` is the call that a worker program makes; no public name serves the child side yet.

## Checks

`check(definitions)` is the same check as `horsies check`. It is pure and runs every static rule:
definitions, retry policies, end hooks, run-limit keys, the graphs of the `checkInputs`, and a scan of each durable body.

<!-- check: run runCheckExample -->
```ts
import { check } from "horsies";

export async function runCheckExample(_url: string): Promise<void> {
  const passed = check(DEFINITIONS);

  assert.ok(passed.kind === "OK");
  assert.equal(passed.value.definitions, 1);
  assert.equal(passed.value.buildersRun, 0);

  const pingAgain = defineTask({
    name: "ping",
    input: Ping,
    output: h.string(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(10),
  });
  const refused = check(Definitions({ tasks: [pingBody, implement(pingAgain, async () => ok("again"))] }));

  assert.ok(refused.kind === "ERR");
  assert.deepEqual(
    refused.error.problems.map((problem) => problem.code),
    ["TASK_NAME_REPEATED"],
  );
}
```

- `OK` holds `{ definitions, buildersRun }`: the counts that the check covered.
- `ERR` holds `InvalidConfig` with `problems`, all at once. A `ConfigProblem` has `severity` (`"PROBLEM"` or `"FINDING"`), `code`, `subject.text` and `detail`.
- Static problems to know: `RETRY_CODE_NOT_DECLARED_BY_TASK`, `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES` (a policy that retries `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` must also name `PROCESS_LOSS_CODES`),
  `DURABLE_BODY_READS_CLOCK`, `DURABLE_BODY_READS_RANDOMNESS`, `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`, `DEFINITION_REFERENCED_NOT_LISTED`, `EXECUTION_MODE_BODY_KIND_MISMATCH`.
- A dropped outcome is a lint error, not a check problem: turn on `horsies/no-dropped-result` of `@horsies/eslint-plugin`, and `@typescript-eslint/switch-exhaustiveness-check` for a `switch` that misses an outcome.
- `await app.ops.checkLive()` reads the database: connection budget, workers that disagree on settings or modes, waiting work on an unserved route,
  synchronous replication, idle-transaction timeout, outbox schema, schedule ownership. It gives `LIVE_CHECK_PASSED`, `LIVE_CHECK_FOUND_PROBLEMS` (with `problems`) or `NOT_CHECKED`.
- `await app.ops.replayTest({ maxRuns: 1_000 })` replays the open durable-function runs on this build with no side effects. It gives `REPLAY_CLEAN`, `REPLAY_FOUND_PROBLEMS` (runs that would quarantine, grouped by first difference), `REPLAY_INCOMPLETE` or `NOT_TESTED`. Run it before a deploy.

## Test runtime

`TestRuntime` runs the engine in the process on a real PostgreSQL test database. It has a clock that the test moves and fault switches.
Use a database that holds nothing else: `create` makes a fresh schema, refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`)
and a database that another live runtime holds (`TEST_DATABASE_IN_USE`). `await runtime.close()` drops the schema (`await using` does it at the end of a block).

| Call | Meaning |
|---|---|
| `await TestRuntime.create(definitions, { url })` | `OK` with the runtime, or `ERR`. The runtime needs no worker profile and runs every supported execution kind. `wakeUpCrashLimit` (default 3) is an option. |
| `runtime.app` | A `Horsies`. Send, start, signal, wait and read as in production. |
| `await runtime.step()` | Run one due item (an attempt, a wake-up, a timer, a schedule fire). `ok(false)`: nothing was due. |
| `await runtime.runUntilIdle({ maxSteps })` | Run every due item. `OK` with the step count, or `ERR` with `STEP_LIMIT_REACHED`. |
| `await runtime.clock.advance(by)` | Move the database clock. Due timers fire at the next step. `clock.now()` reads it. |
| `runtime.crashAt(point)` | The next pass that reaches the point dies as a process crash would. A fresh worker recovers. |
| `await runtime.loseWorker()` | Lose the worker with its claims. The next step recovers as a new worker. |
| `runtime.loseNextReply(callName)` | Commit the next call of that name and lose one reply. The library repairs it inside the call. |
| `runtime.withBody(task, standIn)` | Replace a task body in this runtime with a stand-in function. |

`runtime.loseReplyUntilGiveUp(callName)` is in the type, and the core has no operation for it: a call is a defect. The test runtime cannot make a `MAYBE_...` outcome.

A crash point is a place where the engine can die: after a send commit, after a claim, in the body (`CHILD_PROCESS_DIES_IN_BODY`),
before or after the end commit, in the commits of a wake-up, after a quarantine, and others. See `CrashPoint`.
Test the failures that production will cause: a retry after a crash, a reply lost after a commit, a timer that fires after a restart.

<!-- check: run runCrashAndLostReplyExample -->
```ts
import { PROCESS_LOSS_CODES, Retry, TestRuntime } from "horsies";

const square = defineTask({
  name: "square",
  input: Ping,
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.fixed({
    maxAttempts: 2,
    delay: Duration.seconds(1),
    on: ["ATTEMPT_CRASHED_ITS_CHILD_PROCESS", ...PROCESS_LOSS_CODES],
  }),
});

const squareBody = implement(square, async (_attempt, input) => ok(input.host.length ** 2));

export async function runCrashAndLostReplyExample(url: string): Promise<void> {
  const created = await TestRuntime.create(Definitions({ tasks: [squareBody] }), { url });

  assert.ok(created.kind === "OK", "test runtime refused");

  const runtime = created.value;
  const readOnce = Duration.seconds(0);

  try {
    const app = runtime.app;

    runtime.crashAt("CHILD_PROCESS_DIES_IN_BODY");

    const sent = await app.send(square, { host: "abc" });

    assert.ok(sent.kind === "SENT");
    await runtime.runUntilIdle({ maxSteps: 50 });
    // The attempt died, and the run waits for its retry.
    assert.equal((await app.wait(sent.run, { maxWait: readOnce })).kind, "STILL_OPEN");
    await runtime.loseWorker();
    await runtime.clock.advance(Duration.seconds(2));
    await runtime.runUntilIdle({ maxSteps: 50 });

    const done = await app.wait(sent.run, { maxWait: readOnce });

    assert.ok(done.kind === "COMPLETED" && done.value === 9);

    // One lost reply: the library repeated the lost write with the same run id.
    runtime.loseNextReply("SEND");

    const repaired = await app.send(square, { host: "abcd" });

    assert.equal(repaired.kind, "SENT");
  } finally {
    await runtime.close();
  }
}
```
