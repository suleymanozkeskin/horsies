# Configuration, checks and the test runtime

All names import from the top level: `import { ... } from "perennial-engine"`.
Open this page for: `Definitions`, `Perennial.create`, worker profiles and execution modes, schedules, telemetry,
the value codec, app databases and the outbox, the CLI, static and live checks, and the test runtime.

An import names each name once per page. Later blocks of a page use the names of the blocks above them.

## Definitions

`Definitions` is the registry of every task, workflow and code schedule. It is pure: `perennial check` reads it with no database.
The workers of one database share one registry in the database. The newest start wins for the options of a task and for the cluster settings.
It lists implementations: the result of `implement(definition, body)`. A process that runs no body (an app with no `worker`, `check(definitions)`) can list a definition in place of its implementation. An app with a `worker` and a `TestRuntime` refuse it (`IMPLEMENTATION_NOT_LISTED`).

```ts
import { Definitions, Duration, Retention, defineTask, h, implement, ok } from "perennial-engine";
import type { TaskResult } from "perennial-engine";

const Ping = h.object({ host: h.string() });
type Ping = h.infer<typeof Ping>;

const ping = defineTask({
  name: "ping",
  input: Ping,
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

const pingBody = implement(ping, async (_attempt, input): Promise<TaskResult<string>> => ok(`pong ${input.host}`));

const DEFINITIONS = Definitions({ tasks: [pingBody], defaultRetention: Retention.days(7) });
```

- `tasks`, `workflows`, `schedules` each hold up to 10,000 items (`DEFINITION_LIST_ABOVE_MAXIMUM`). Queues, run limits, signals and published values come from the definitions that name them.
- A definition that another definition uses must be listed. The refusals by case: `STEP_CALL_NOT_IN_DEFINITIONS` for a step or child call of a durable body, `NODE_DEFINITION_NOT_IN_DEFINITIONS` for a graph node, and `DEFINITION_REFERENCED_NOT_LISTED` for an end hook, a schedule target and `otherTargets`. `SENT_RUN_NOT_IN_DEFINITIONS` is for a send or a start of a durable body: `check` finds it when the file of the body declares the definition at module level; else the run is quarantined at the call.
- Two versions of one workflow are two entries with the same name and different `version`.

## Create the app

```ts
import { Perennial } from "perennial-engine";
import type { Err, InvalidConfig, Ok } from "perennial-engine";

export function buildApp(): Ok<Perennial> | Err<InvalidConfig> {
  return Perennial.create(DEFINITIONS, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: {
      name: "main-worker",
      sharedAsync: { count: 2, seatsPerProcess: 64, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
}
```

- `create` reads the source files that declare the definitions, and no database. It checks the settings and the definitions and gives `OK` with the app, or `ERR` with `InvalidConfig` and every problem at once (`error.problems`), each with its place in the code.
  Switch on `kind`: `created.kind === "OK"` gives `created.value`.
- An app with no `worker` only sends, reads and commands. An app with a `worker` can also `await app.serve()`.
- `database`: `{ url, poolSize: 15, acquireTimeout: 30 s, recycleAfter: 30 min, closeIdleAfter: IdleClose.after(10 min), tcpUserTimeout: 30 s, poolerSessionUrl, logStatements: false }`. Only `url` is required.
  `poolSize` is the most connections for the calls of your own code in this process. Do not multiply it by the children: the worker and its children have pools of their own, which follow the seats, and a child opens none when `Definitions` holds no workflow. A pool that you open yourself in a start hook exists once in each child. See https://suleymanozkeskin.github.io/perennial/workers/worker-architecture/#connections-of-a-worker
  `logStatements: true` makes one INFO record for each SQL statement of the client on the `perennial.sql` logger. A process that only sends writes these records only with the threshold INFO on `perennial.sql` (`configureLogging`; see `monitoring.md`, `Telemetry`).
  Behind a transaction pooler, give `poolerSessionUrl`: a direct session URL for listeners.
  The live check reads two settings of such a pooler and reports a finding for each that is wrong: `STATEMENT_TIMEOUT_OFF` (set `statement_timeout` for the role of Perennial, or nothing ends a statement whose caller waits no more) and `POOLED_SESSION_LACKS_PLANNER_SETTINGS` (a claim can be slower; the detail has the `connect_query` for `pgbouncer.ini`).
  Run no session-level `SET` on a pool in transaction mode that Perennial shares, also not in a database step: it stays on the server session for the next client. Use `SET LOCAL`. `SET synchronous_commit = off` in a transaction of the app can lose the begin of an attempt in a crash, and its body runs twice.
  After a database step Perennial resets the user and the role, `synchronous_commit`, `client_min_messages`, `default_transaction_isolation`, `default_transaction_read_only`, `statement_timeout`, `lock_timeout` and `session_replication_role`. Another session setting of the body stays on the shared session.
  The commit of a database step takes the `synchronous_commit` of the server, also after `SET LOCAL synchronous_commit = off` in the body. For an asynchronous commit, write in a transaction of your own, outside the step.
- For a database that is not on the same machine, set `sslmode=verify-full` in the URL, with `sslrootcert=system` or the file of the authority. The default `prefer` can go on in plain text. `require` does not check the host name, and checks the certificate only when a root certificate file exists. `channel_binding=require` proves the server too. For a remote server with neither, the live check gives the finding `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`, and a worker logs it at its start. Neither reads the session URL of a `relayWake`: give it `sslmode=verify-full` too.
  A certificate that the connection refuses (an unknown authority, another host name, a time outside its validity) gives the `DEPLOY_ERROR` code `DATABASE_SERVER_CERTIFICATE_REFUSED`. A new try does not repair it: a worker and `check --live` end with 3.
- Other `create` options: `scheduler`, `appDatabases`, `telemetry`, `valueCodec`, `refuseSendsAndStarts` (a rolling deploy), `giveUpAfter` (5 s).
- `await app.close()` closes the connections. `await using app = ...` closes them at the end of the block. It waits up to 5 seconds for the calls in flight that write, and returns a `CloseOutcome` (its type is in `perennial-engine/sets`) with the `kind` `"NEVER_CONNECTED"`, `"ALREADY_CLOSED"`, `"CLOSED"` or `"CLOSED_WITH_WRITES_UNFINISHED"` (`unfinished` is their count). After the last one nobody knows whether these writes committed: read the state of their runs before you make them again. A call after close is a defect.
- The app is async only. There is no blocking twin.

## Worker and execution modes

A worker profile has up to three groups of child processes. A task needs the group of its execution mode, or isolated children, which also serve the shared modes. A worker with neither is refused (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).

| Group | Runs | Settings |
|---|---|---|
| `sharedAsync` | `execution: "SHARED_ASYNC"` | `count` 1 to 1,024, `seatsPerProcess` 1 to 1,000, `maxDrainTime`, `databaseStepConnections` (absent: from the definitions; 0: a durable function on this group runs no database step) |
| `isolated` | `execution: "ISOLATED"` | `count` 1 to 1,024 |
| `sharedThread` | `execution: "SHARED_THREAD"` | `count` 1 to 1,024, `seatsPerProcess` 1 to 256, `maxDrainTime` |

- Each group also takes `recycleAfterCount` and `recycleAboveMemoryBytes`: the worker replaces a child process after that many attempts, or above that memory. With no setting it replaces none for these reasons.
- `maxDrainTime`: when a body does not stop, its child process takes no new run, and the worker kills the child after this time at the latest. It kills it earlier when only stuck runs remain.

```ts
import type { Worker } from "perennial-engine";

const FULL_WORKER: Worker = {
  name: "full-worker",
  sharedAsync: { count: 1, seatsPerProcess: 32, maxDrainTime: Duration.seconds(30) },
  isolated: { count: 2, recycleAfterCount: 1_000 },
  workflows: { wakeUpCrashLimit: 3, wakeUpTimeLimit: Duration.seconds(60) },
  childProcessStart: { run: async () => {}, maxDuration: Duration.seconds(10) },
  parentCpu: "SHARED",
};
```

- A worker needs at least one group (`WORKER_HAS_NO_CHILD_PROCESSES`).
  It needs `workflows` when `Definitions` lists a workflow (`WORKFLOW_POLICY_MISSING`).
  A worker with `databaseStepConnections: 0` refuses a workflow that calls `runDatabaseStep` (`WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`). With no setting the worker runs the step.
- Worker timing, all with defaults: `claimLease` 60 s, `beatInterval` 30 s, `selfStopAfter` 120 s, `livenessMargin` 30 s, `shutdownWaitLimit` 25 s, `prefetchBuffer` absent.
  `prefetchBuffer` is not compatible with `cluster: { clusterCap }` (`CLUSTER_CAP_WITH_PREFETCH`).
- At a stop the worker waits up to `shutdownWaitLimit` (25 s) for its running bodies, and then ends the ones that still run with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. When your bodies run longer, set `shutdownWaitLimit` above the longest one (at most 1 hour).
- Give the process supervisor a stop time about 5 s longer than `shutdownWaitLimit`: 30 s with the default. Kubernetes and a Kamal role wait 30 s. Docker and Compose wait 10 s: raise that. A supervisor that kills the worker earlier loses its running attempts, and another worker ends them only minutes later. When the database does not answer, a stop takes longer: at most the time that the worker logs at its start, 287 s with the default times. Add `shutdownWaitLimit` once more when the module has a cleanup at the stop signals or at `beforeExit`: the cleanup has that time after the worker stopped.
- In a container, run the worker below an init process (`docker run --init`, `init: true` in Compose, `tini` in the image). Linux drops a signal that the first process of a container has no handler for, so a `SIGTERM` in the first moments of the start is lost there. The settings of each deploy tool: https://suleymanozkeskin.github.io/perennial/operations/rolling-deploys/
- `workflows`: `wakeUpCrashLimit` (required, 1 to 1,000: the count of failed wake-ups that quarantines a run. These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses for a cause that stays, a stored row or an answer of the database that breaks its contract, a value codec that fails on the value that ends the run. A stop, a lost worker and a database failure that can clear do not count. A wake-up that ran well sets the count to 0), `wakeUpTimeLimit` 60 s,
  `wakeUpTimeSlice` 10 s, `linger` 2 s. The slice plus the linger must be below the time limit.
  `linger` is how long a wake-up keeps its seat for a task step, a child run or a signal. A due run or task that finds no free seat takes the seat at once.
- `Definitions({ cluster })` holds the settings of the whole database: `storedValueLimit` (8 MiB; `StoredValueLimit.atMostBytes(n)` with `n` from 1,024 to 267,386,880 (255 MiB), or `StoredValueLimit.LARGEST_STORABLE` for no limit of your own), `repeatRecords` 1 day, `workerSnapshots` 7 days,
  `incidentRecords` 30 days, `batchesAtOnce` 4, `lockEntriesForOtherApps` 1,000, `suspectedTasks` `"TEST_ALONE"` (after a shared child process dies with no known cause, the next attempts of each task in it run alone; `"KEEP_SHARED"` lets only the retry of such a run run alone), `clusterCap`. A live worker with other settings is a finding of the live check.
- `await app.serve()` runs the worker until a stop signal or a drain. It gives `OK` with `{ cause, stoppedAt }`, or `ERR`.
- Run the deployed worker and the sender from the same `Definitions`. A worker serves every queue of its definitions.

## Schedules

```ts
import { Schedule, SchedulePattern, ScheduleSet } from "perennial-engine";

const NIGHTLY_PING = Schedule({
  name: "nightly_ping",
  target: ping,
  input: { host: "db-1" },
  pattern: SchedulePattern.daily({ hour: 3, minute: 0 }),
  timezone: "Europe/Berlin",
  catchUp: 3,
});

const WITH_SCHEDULE = Definitions({ tasks: [pingBody], schedules: ScheduleSet({ name: "monitoring", schedules: [NIGHTLY_PING] }) });
```

- A pattern is `interval(every)`, `hourly({ minute, second })`, `daily({ hour, minute })`, `weekly({ days: ["MONDAY"], hour, minute })`,
  `monthly({ day, hour, minute })` or `cron("5-field expression")`. It fires in the IANA zone that you give.
- `catchUp` (1 to 2,147,483,647): after downtime, the newest `catchUp` missed fires run once each, oldest first. Older ones are skipped and counted. A missed fire of a past UTC day fires too. Only when retention deletes that day, or deleted it, is the fire refused (`ID_RANGE_CLOSED`), and the schedule goes on. When the worker cannot make the storage of that day, the fire is deferred: the schedule stays due at that time, and no later fire time runs until the cause is repaired.
- A schedule fires a task, a durable function or a graph. A task target may take `priority` and `startWithin`. A workflow target starts the version that the schedule names.
- Give the app `scheduler: {}` (or `{ checkInterval }`) to make its worker fire schedules: the ones of the code and the ones of the database. A worker without it fires none; `perennial check` gives the finding `WORKER_HAS_NO_SCHEDULER` when its definitions list one, and `create` does not refuse it. Every worker of a service must still list every schedule of its set, because its start deletes the others. Several schedulers never fire one slot twice.
- The set name says which service owns the schedules. A worker that starts deletes only schedules of its own set. An empty set removes all of them, and definitions with no set delete nothing. A name of another set refuses the start (`SCHEDULE_NAME_OWNED_BY_OTHER_SET`).
- The list of the worker of the set that started last counts while that worker lives. After its stop, a live worker of the set writes its own list again. `perennial check --live` reports a live worker with another list (`WORKERS_DISAGREE_ON_SCHEDULES`).
- Code schedules come from `Definitions({ schedules })`. Data schedules come from `app.schedules.create({ name, target, input, pattern, timezone, catchUp, reason })`. The same `create` again answers `SCHEDULE_ALREADY_CREATED` (`name`, and `nextFireAt` unless the schedule is paused); another definition, or a code schedule with the name, answers `SCHEDULE_NAME_TAKEN`.
  A wrong code schedule is a problem of `check` and `Perennial.create`: `TIME_ZONE_UNKNOWN`, `CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`, `SCHEDULE_INPUT_DOES_NOT_FIT`, `SCHEDULE_INPUT_TOO_LARGE` (the JSON text and one header byte are above the stored value limit) or `SCHEDULE_LIMIT_KEY_INVALID`. When a value codec makes the stored input larger than the limit, `serve` gives `VALUE_OVER_REGISTERED_LIMIT`.
  `app.schedules.create` gives `SCHEDULE_NOT_CREATED` with an `INVALID_CALL`: `TEXT_FORM_MALFORMED` for the pattern, `TIME_ZONE_MISSING` for a time zone that is absent or unknown, `INPUT_REFUSED` for an input that does not fit.
  A target that no worker registered gives a `DEPLOY_ERROR` with `SCHEDULE_TARGET_NOT_REGISTERED`: start the worker first.
  `change` and `remove` work only on data schedules. `pause`, `resume`, `fire(name, { fireTime, reason })`, `state(name)` and `fires(name, { pageSize })` work on both.
  `fire` gives `FIRED`, `ALREADY_FIRED`, `NOT_FIRED` or `MAYBE_FIRED`.
  A fire that made no run is a `FIRE_REFUSED` with a `code` of the closed type `FireRefusalCode`.
- `pattern.fireTimes({ timezone, start, end, limit })` gives the fire times in `[start, end)`, at most `limit` (1 to 10,000), with no database. It is a method of a pattern value:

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
    times.value.map((time) => time.toDate().getUTCDate()),
    [4, 11, 18],
  );
}
```

## Other `create` settings

| Option | Purpose |
|---|---|
| `telemetry: { logs: "JSON", metrics: { port: 9464 }, otlpTraceEndpoint: "http://collector:4318/v1/traces" }` | Logs, the metrics and probe endpoint (on `localhost` unless `host` names another host), OTLP traces. The default is text logs, no endpoint and no traces. The log levels are in `monitoring.md`, `Telemetry`. |
| `configureLogging({ levels: { default: "INFO", loggers: { "perennial.sql": "WARNING" } }, sink })` | Thresholds and sink of the log records of a process. Call it where the program loads. With no call, a worker and its children write INFO and above. |
| `valueCodec` | An object with `encode(data, context)` and `decode(data, context)` on `Uint8Array`. It encrypts or compresses stored values. Every process must use the same codec. `decode` returns `undefined` when the key was destroyed: the value reads as `VALUE_ERASED`. A throw refuses the call with `DEPLOY_ERROR` (`VALUE_CODEC_REFUSED`). |
| `appDatabases: [{ name: "billing", url, relayWake: { kind: "LISTEN_ON_DATABASE_URL" } }]` | A separate application database. A caller transaction on it writes an outbox row, and a worker relays it after the commit. Install the outbox table once with `app.ops.installOutbox(name)` (idempotent). `relayWake` is required: `LISTEN_ON_DATABASE_URL`, `LISTEN_ON_SESSION_URL` (with `url`) or `POLL` (with `every`). |
| `giveUpAfter: Duration.seconds(5)` | How long a call repeats a lost write or retries a passing fault before it gives `NOT_...` or `MAYBE_...`. `app.withGiveUpAfter(bound)` is the same app with another `giveUpAfter` for its calls. It shares the connections. A bound of zero is one try. |

## The CLI

```bash
perennial check  ./setup.ts:buildApp          # static checks, no database
perennial check  ./setup.ts:buildApp --live   # the static checks, then the live checks
perennial worker ./setup.ts:buildApp          # runs `app.serve()` of the app that `buildApp` creates
perennial get-docs [--output DIR]    # fetches the docs pages of this release
perennial skills install --target DIR [--force]   # copies the skill files to DIR/perennial/; --force replaces a changed copy, never a symbolic link
perennial --version
```

The argument is a path to a module (resolved from the current directory), then a colon and the name of an export.
The export is a function that returns the result of `Perennial.create`, a created app, or a `Definitions` value (`check` with no `--live` only).
With no colon, the command reads the export `app` (or a default export), and `check` else reads `definitions`. It then calls no function.
Each child process and each thread seat of a worker loads the module again: start no server and no timer at its top level.
No public name says whether a process is the worker or a child. Put a migration, a server or a supervision loop into a program of its own. In a program that calls `app.serve()` itself, the code after it runs only in the worker process.
The CLI has no installation reset.

`perennial check` exit codes. A CI gate must fail on every code except 0:

| Code | Meaning |
|---|---|
| 0 | Nothing was listed. |
| 3 | The deployment refused the live check, for example a database with no schema, or `DATABASE_SERVER_CERTIFICATE_REFUSED`. Change the deployment. |
| 4 | A transient fault stopped the live check. Run it again. |
| 6 | The module raised on import, its function threw, or it exports no app and no `definitions`. |
| 7 | Findings only. |
| 8 | At least one problem, or an app that `create` refused. |
| 9 | The deployment refused the live check for a cause that can pass: `DATABASE_SERVER_DISK_FULL`. Run it again. |
| 64 | The command line is wrong, the function returned no result of `create`, or `--live` finds `definitions` and no app. |
| 70 | An error stopped the check. The stack is on stderr. |

Each problem and finding is three lines on stderr: the code with its subject and detail, the place in the code, and a suggested fix:

```text
[PROBLEM] RETRY_CODE_NOT_DECLARED_BY_TASK (task charge): `CARD_DECLINED` is not an error code that the task declares
  --> tasks.ts:5:16
  = fix: Retry only on codes that the task declares, or declare the error on the task.
```

A problem with no place in the code prints `--> no source:` and its cause, for example `a setting of the database server`.

`perennial worker` exit codes:

| Code | Name | Meaning |
|---|---|---|
| 0 | `STOPPED` | The worker stopped. |
| 1 | `CONFIG_INVALID` | `create` or `serve` refused the settings, or the function returned no result of `create`. |
| 2 | `WORKER_CONFIG_MISSING` | The module exports no `app`, or the app has no `worker`. |
| 3 | `DEPLOYMENT_PROBLEM` | A deploy error, for example `DATABASE_SERVER_CERTIFICATE_REFUSED`, also a stored schema that serves only newer builds (at start or while the worker runs). Change the deployment. |
| 4 | `TRANSIENT_ERROR` | Any transient cause: an unreachable database, a deadlock, a serialization conflict. The code in the line on stderr tells which. Start it again. |
| 5 | `SELF_STOPPED_BY_LIVENESS` | The worker stopped itself after it lost its liveness. |
| 6 | `MODULE_IMPORT_FAILED` | The module raised on import, or its function threw. |
| 9 | `DEPLOYMENT_PROBLEM_MAY_CLEAR` | A deploy error whose cause can pass with no change: a start hook that failed, child processes that cannot start, an older worker that still runs, a run limit cycle with another build, a read-only server, a full disk of the server. Start it again, and put an alert on a worker that starts again and again. |
| 64 | `USAGE_INVALID` | The command line is wrong. |
| 70 | `WORKER_DEFECT` | A defect ended the worker, for example a service loop that died. Start it again. When it ends the same way again, a restart does not repair it: read the log. |
| 143 | none | A `SIGTERM` came before `app.serve()`, and the module has no listener of its own for it. Nothing was claimed. `check` ends so too. |

Let the supervisor start the worker again after 4, 5, 9 and 70, and after an end by `SIGABRT` (a panic of the core). After 1, 2, 3, 6 and 64, first change the configuration, the code or the deployment.

`perennial worker ./setup.ts:buildApp` and `app.serve()` in a program both start child processes that run the same command again.
`serve()` refuses an entry that no child can run again (`WORKER_ENTRY_NOT_RERUNNABLE`).
Call `app.ops.checkLive()` for the live checks from code.

## Checks

`check(definitions)` is the same check as `perennial check`. It is pure and runs every static rule:
definitions, retry policies, end hooks, run-limit keys, the graphs of the `checkInputs`, and a scan of each durable body.

<!-- check: run runCheckExample -->
```ts
import { check } from "perennial-engine";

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

- `OK` holds `{ definitions, buildersRun, findings, defaults }`: the counts that the check covered, the findings, and the options that took their default. The CLI prints each default as a `[DEFAULT]` line.
- `ERR` holds `InvalidConfig` with `problems`, all at once. A `ConfigProblem` has `severity` (`"PROBLEM"` or `"FINDING"`), `code`, `subject.text`, `detail` and `location`: a `SourceLocation` (`file`, `line`, `column`) or a `NoSourceLocation` (`cause`).
- Static problems to know: `RETRY_CODE_NOT_DECLARED_BY_TASK`, `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES` (a policy that retries `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` or `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT` must also name `PROCESS_LOSS_CODES`),
  `DURABLE_BODY_READS_CLOCK`, `DURABLE_BODY_READS_RANDOMNESS`, `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`, `DEFINITION_REFERENCED_NOT_LISTED`, `EXECUTION_MODE_BODY_KIND_MISMATCH`.
- A dropped outcome is a lint error, not a check problem: turn on `perennial/no-dropped-result` of `eslint-plugin-perennial`, and `@typescript-eslint/switch-exhaustiveness-check` for a `switch` that misses an outcome.
- Turn on `perennial/implement-return-type` too: it asks for the return type of each `implement` body, so that a new declared error of a step is reported on its `return`.
- `await app.ops.checkLive()` reads the database: the connections of one worker against the server limit, workers that disagree on settings or modes, waiting work on an unserved route,
  the settings of a transaction pooler (`STATEMENT_TIMEOUT_OFF`, `POOLED_SESSION_LACKS_PLANNER_SETTINGS`), the identity of a remote server (`DATABASE_SERVER_IDENTITY_NOT_VERIFIED`), tasks that run alone (`TASK_RUNS_ALONE`),
  synchronous replication, idle-transaction timeout, outbox schema, schedule ownership. It gives `LIVE_CHECK_PASSED`, `LIVE_CHECK_REPORT` (with `problems` and `findings`; `problems` can be empty) or `NOT_CHECKED`.
  Each of these four codes is a finding, so the check exits with 7 when it has no problem. A database in another container is not local for `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`.
- `await app.ops.replayTest({ maxRuns: 1_000 })` replays the open durable-function runs on this build with no side effects. It gives `REPLAY_CLEAN`, `REPLAY_FOUND_PROBLEMS` (runs that would quarantine, grouped by first difference), `REPLAY_INCOMPLETE` or `NOT_TESTED`. Run it before a deploy.

## Test runtime

`TestRuntime` runs the engine in the process on a real PostgreSQL test database. It has a clock that the test moves and fault switches.
A task body has the timeout, the stop request and the cancel grace that a worker gives it. These times pass in real time, not on the test clock.
Use a database that holds nothing else: `create` makes a fresh schema, refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`)
and a database that another live runtime holds (`TEST_DATABASE_IN_USE`, a `TRANSIENT_ERROR`: wait until that runtime ends, or use another database). `await runtime.close()` drops the schema (`await using` does it at the end of a block).

| Call | Meaning |
|---|---|
| `await TestRuntime.create(definitions, { url })` | `OK` with the runtime, or `ERR`. The runtime needs no worker profile and runs every supported execution kind. `wakeUpCrashLimit` (default 3) and `giveUpAfter` (default 5 s) are options. |
| `runtime.app` | A `Perennial`. Send, start, signal, wait and read as in production. |
| `await runtime.runNext()` | Run one due item (an attempt, a wake-up, a timer, a schedule fire). `ok(false)`: nothing was due. |
| `await runtime.runUntilIdle({ maxItems })` | Run every due item. `OK` with the step count. It gives `ERR` with `ITEM_LIMIT_REACHED` when it ran `maxItems` items and did not yet find that nothing is due: give more than the count of due items. |
| `await runtime.clock.advance(by)` | Move the database clock. Due timers fire at the next step. `clock.now()` reads it. |
| `runtime.crashAt(point)` | The next pass that reaches the point dies as a process crash would. A fresh worker recovers. One point is armed at a time: arm the next one after the first one happened. |
| `await runtime.loseWorker()` | Lose the worker with its claims. The next step recovers as a new worker. |
| `runtime.loseNextReply(callName)` | Commit the next call of that name and lose one reply. The library repairs it inside the call. Each arm stands for one call: arm it again before each later call of that name. A call of `attempt.app` has no repair: it gives its `MAYBE_...`. A call in a caller transaction gives `CALLER_TRANSACTION_FAILED`. |
| `runtime.loseReplyUntilGiveUp(callName)` | Commit the next call of that name and lose every reply until `giveUpAfter` passes. The app then sees the `MAYBE_...` outcome. A fault that is armed and never happens is a defect at the end of the runtime. |
| `runtime.withBody(task, standIn)` | Replace a task body in this runtime with a stand-in function. |

A crash point is a place where the engine can die: after a send commit, after a claim, in the body (`CHILD_PROCESS_DIES_IN_BODY`),
before or after the end commit, in the commits of a wake-up, after a quarantine, and others. See `CrashPoint`.
Test the failures that production will cause: a retry after a crash, a reply lost after a commit, a timer that fires after a restart.

<!-- check: run runCrashAndLostReplyExample -->
```ts
import { PROCESS_LOSS_CODES, Retry, TestRuntime, ignore } from "perennial-engine";

const square = defineTask({
  name: "square",
  input: Ping,
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.fixed({
    maxAttempts: 2,
    delay: Duration.seconds(1),
    // A crash can come after an effect of the body: name these codes only for a body that can run twice.
    on: ["ATTEMPT_CRASHED_ITS_CHILD_PROCESS", ...PROCESS_LOSS_CODES],
  }),
});

const squareBody = implement(square, async (_attempt, input): Promise<TaskResult<number>> => ok(input.host.length ** 2));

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
    ignore(await runtime.runUntilIdle({ maxItems: 50 }));
    // The attempt died, and the run waits for its retry.
    assert.equal((await app.wait(sent.run, { maxWait: readOnce })).kind, "STILL_OPEN");
    ignore(await runtime.loseWorker());
    ignore(await runtime.clock.advance(Duration.seconds(2)));
    ignore(await runtime.runUntilIdle({ maxItems: 50 }));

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
