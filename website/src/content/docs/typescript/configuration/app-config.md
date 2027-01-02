---
title: App Config
summary: Build the app with Perennial.create from definitions and settings, read its problems, and set the database, the worker, the scheduler, queues, run limits, retention, the cluster settings, telemetry and the value codec.
related: [../tasks/defining-tasks, ../workers/worker-setup, ../scheduling/schedule-config, ../operations/send-in-your-transaction, ../../configuration/broker-config, ../../configuration/retention-config]
tags: [typescript, configuration, Perennial.create, Database, Worker, Queue, RunLimit, Cluster, Telemetry, ValueCodec]
---

# App Config

`Perennial` is the app of a TypeScript process. Every process of a deployment builds the same app with `Perennial.create(definitions, options)`. The settings are plain objects. `Perennial.create` checks each value and opens no connection.

## Create the App

`tasks.ts`:

```ts title="tasks.ts"
import { Cap, defineTask, Definitions, Duration, h, implement, ok, Queue, Retention, RunLimit, StoredValueLimit, type TaskResult } from "perennial-engine";

// A queue with a priority and a cap on the attempts that run at once.
export const REPORTS = Queue("reports", { priority: 20, cap: Cap.atMost(4) });

// At most 2 open runs for each customer. A run that finds the limit full is refused.
const PER_CUSTOMER = RunLimit("report_per_customer", { initialMaxOpen: 2, whenFull: "REFUSE" }).perKey({ field: "customerId" });

export const buildReport = defineTask({
  name: "build_report",
  input: h.object({ customerId: h.string() }),
  output: h.object({ lines: h.int() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: REPORTS,
  retention: Retention.days(3),
  runLimit: PER_CUSTOMER,
});

export const buildReportBody = implement(buildReport, async (_attempt, input): Promise<TaskResult<{ lines: number }>> => {
  return ok({ lines: input.customerId.length });
});

export const definitions = Definitions({
  tasks: [buildReportBody],
  defaultRetention: Retention.days(14),
  cluster: {
    storedValueLimit: StoredValueLimit.atMostBytes(1_048_576),
    repeatRecords: Duration.days(2),
    clusterCap: Cap.atMost(64),
  },
});
```

`app.ts`:

```ts title="app.ts"
import { gunzipSync, gzipSync } from "node:zlib";

import { Duration, Perennial, type ValueCodec } from "perennial-engine";
import { definitions } from "./tasks.ts";

// Every process of the app declares the same codec. This one compresses each stored value.
const gzipCodec: ValueCodec = {
  encode: (data) => new Uint8Array(gzipSync(data)),
  decode: (data) => new Uint8Array(gunzipSync(data)),
};

const created = Perennial.create(definitions, {
  database: {
    url: process.env["DATABASE_URL"] ?? "",
    poolSize: 8,
    acquireTimeout: Duration.seconds(10),
  },
  giveUpAfter: Duration.seconds(8),
  worker: {
    name: "reports-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    beatInterval: Duration.seconds(5),
  },
  telemetry: { logs: "JSON" },
  valueCodec: gzipCodec,
});

if (created.kind !== "OK") {
  for (const problem of created.error.problems) {
    console.error(`[${problem.severity}] ${problem.code} ${problem.subject.text}: ${problem.detail}`);
  }
  throw new Error("the configuration is refused");
}

export { definitions };
export const app = created.value;
```

Run it:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial check app.ts
perennial worker app.ts
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] retry (task build_report): none (at most one attempt)
[DEFAULT] cancel_grace (task build_report): 5 s
[DEFAULT] output_limit (task build_report): 1 GiB
[WORKER] a lost worker is declared dead after 160 s (self_stop_after 120 s + beat_interval 5 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 185 s (+ beat_interval 5 s + kill of the children 5 s + 3 recovery turns of 5 s)
```

- `Definitions` is the registry of the program. It lists each body with `implement(...)`. The workers of one database share one registry. Each worker writes its definitions there when it starts, and the newest start wins. See [One Registry for One Database](/perennial/tasks/defining-tasks/#one-registry-for-one-database). A send of a task that no worker registered is refused with `TASK_NOT_REGISTERED`: the registry in the database decides, not the `Definitions` of the process that sends.
- `Perennial.create` returns `{ kind: "OK", value }` or `{ kind: "ERR", error }`. It never throws for a setting.
- The module exports `app` for `perennial worker` and `perennial check`. A module that builds no app can export its `definitions` for `perennial check`. See [CLI Reference](/perennial/typescript/cli/).

## Options

| Option | Meaning |
|--------|---------|
| `database` | The Perennial database. Required. |
| `giveUpAfter` | How long a call of the app repeats a lost write and retries a passing fault, always with the same run id. 0 or more; 0 is one try with no repeat. The default is 5 seconds. A call of `attempt.app` is always one try. |
| `worker` | The worker that this process runs when it calls `app.serve()`. Absent: the process sends and reads only. See [Worker Setup](/perennial/typescript/workers/worker-setup/). |
| `scheduler` | Runs the scheduler in this worker: it fires the schedules of the code and of the database. Absent: the worker fires none, and `perennial check` gives the finding `WORKER_HAS_NO_SCHEDULER` when the definitions list a schedule. See [Schedule Config](/perennial/typescript/scheduling/schedule-config/). |
| `appDatabases` | The application databases that hold an outbox. See [Send in Your Transaction](/perennial/typescript/operations/send-in-your-transaction/). |
| `telemetry` | Logs, the metrics port and the trace endpoint. |
| `valueCodec` | Encodes each stored value. Absent: values are stored as they are. |
| `refuseSendsAndStarts` | This process refuses sends, starts, signal-or-starts and reruns with `SENDS_AND_STARTS_TURNED_OFF`. For a rolling deploy. The default is `false`. |

## Read a Problem

An `ERR` holds `error.problems`. Each `ConfigProblem` has a `severity`, a `code`, a `subject`, a `detail` and a `location`. `"PROBLEM"` blocks a start. `"FINDING"` does not. `location` is a `SourceLocation` (`file`, `line`, `column`: the place where you change the code) or a `NoSourceLocation` (`cause`). `perennial check` also prints a suggested fix for each problem. See [CLI Reference](/perennial/typescript/cli/#perennial-check).

`bad.ts`:

```ts title="bad.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: "not a url" },
  worker: { name: "", sharedAsync: { count: 1, seatsPerProcess: 10, maxDrainTime: Duration.seconds(15) } },
});
if (created.kind === "ERR") {
  for (const problem of created.error.problems) {
    console.log(`[${problem.severity}] ${problem.code} ${problem.subject.text}: ${problem.detail}`);
  }
}
```

```text
[PROBLEM] NAME_INVALID worker: a worker name is 1 to 255 bytes with no control character; the name is ""
[PROBLEM] DATABASE_URL_MALFORMED database: the database settings are refused: invalid database_url scheme "<no scheme>": the URL must start with 'postgresql://' or 'postgres://'; a driver suffix such as 'postgresql+psycopg://' is refused, write 'postgresql://' instead
```

The check reads the source files that declare the definitions, and no database. One answer can hold several problems. `perennial check` runs the checks of the definitions without an app, and also runs each graph builder on its check inputs.

## Database

| Field | Meaning |
|-------|---------|
| `url` | The PostgreSQL URL. Required. Perennial never writes it to a log. A URL with a driver suffix such as `postgresql+psycopg://` is refused. |
| `poolSize` | The most connections of the pool for the calls of your own code: 1 or more. The default is 15. Do not multiply it by the child processes of a worker: a child opens no connection of this pool for a task or a workflow. A worker has its own pools: see [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). |
| `acquireTimeout` | The longest wait for a pooled connection. The default is 30 seconds. It is above zero: zero is refused with `DURATION_NOT_ABOVE_ZERO`. The wait counts against the time of the statements after it: both have 30 s together, or `acquireTimeout` when that is longer. |
| `recycleAfter` | The longest age of a pooled connection. The default is 30 minutes. |
| `closeIdleAfter` | When the pool closes a connection that no call takes: `IdleClose.after(duration)` or `IdleClose.NEVER`. The default is 10 minutes. |
| `tcpUserTimeout` | The TCP retransmit timeout of the database sockets. The default is 30 seconds. |
| `poolerSessionUrl` | A direct session-mode URL for advisory locks and notices, when a transaction pooler sits in front of PostgreSQL. It must differ from `url` (`POOLER_SESSION_URL_EQUALS_DATABASE_URL`). |
| `logStatements` | `true` makes one INFO record for each SQL statement of the client on the `perennial.sql` logger. The default is `false`. A process that only sends writes these records only with the threshold INFO on `perennial.sql` (`configureLogging`): see [Logs](/perennial/observability/logs/#the-lines-of-the-worker). |

Perennial does not use libpq. When the URL has no password, it reads `PGPASSWORD`, then `~/.pgpass`. Another `PG*` variable that libpq would apply is refused at the first connection with `DATABASE_CONNECTION_VARIABLE_REFUSED`, and the detail names it: `PGSSLMODE` when the URL does not set `sslmode`, and `PGSERVICE` always. Set the parameter in the URL, or unset the variable.

### TLS

The parameter `sslmode` of the URL says what a connection checks. The default is `prefer`: TLS when the server offers it, else plain text, also after a server certificate that the root certificate file does not sign, as in libpq. `require` always uses TLS, does not check the host name, and checks the certificate only when a root certificate file exists. Set `verify-full` for each server that is not on the same machine. The process reads the root certificates from the file that `sslrootcert` names, or from the operating system with `sslrootcert=system`. With no `sslrootcert`, it reads `~/.postgresql/root.crt`, and `verify-ca` and `verify-full` are refused when that file does not exist.

```typescript
import { Definitions, Perennial } from "perennial-engine";

const app = Perennial.create(Definitions({}), {
  // DATABASE_URL=postgresql://perennial:<password>@db.example.com/perennial?sslmode=verify-full&sslrootcert=system
  database: { url: process.env["DATABASE_URL"]! },
});
```

`perennial check --live` and the start of a worker report a server that is not local and that neither `verify-full` nor `channel_binding=require` proves as `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`. For each `sslmode`, `sslrootcert` and `channel_binding`, see [TLS](/perennial/configuration/database-tls-and-rights/#tls).

A database belongs to one client family. The core refuses a database that another client installed (`DATABASE_OF_OTHER_CLIENT_FAMILY`).

## Queues

`Queue(name, { priority, cap })` names where runs wait to be claimed. `priority` is 1 to 100, and 1 is the highest. `cap` is the most attempts and wake-ups of the queue that are claimed or running at once. The default is `Cap.UNLIMITED`. `Cap.atMost(limit)` takes 1 to 2,147,483,647.

A definition names its queue with `queue:`. A definition that names none uses `Queue.DEFAULT`: the name `default`, priority 50, no cap. Queues come from the definitions that name them. `Definitions` has no list of queues.

## Run Limits

`RunLimit(name, { initialMaxOpen, whenFull })` bounds the open runs that name it. `perKey({ field })` applies it for each value of the top-level input field `field`, a text or an integer. `perCreatingRun()` applies it for each creating run: the run whose body makes the call. Runs that no run makes (a call of the app, a fire of a schedule, a rerun) count together, as one creating run.

- `whenFull: "REFUSE"`: a send gives `NOT_SENT` and a start gives `NOT_STARTED`, with `RUN_LIMIT_FULL`. A delayed run, or a run of a caller transaction, that finds the limit full when it arrives ends `CANCELLED` with `REFUSED_BY_RUN_LIMIT`.
- `whenFull: "WAIT"`: the run waits for a place, bounded by its deadline. A workflow with a `WAIT` limit declares a finite deadline (`LIMITED_WORKFLOW_WITHOUT_DEADLINE`).
- `initialMaxOpen` (1 to 10,000) is the first value only. The live value is in the database. See [Monitoring Queries](/perennial/typescript/monitoring/monitoring-queries/).
- `placeReuseDelay`: the time for which a place stays closed. `PlaceReuseDelay.fromTake(duration)` is a rate: the least time from the start of one run to the start of the next in the same place, so a run longer than the delay is followed at once. `PlaceReuseDelay.fromEnd(duration)` is a gap: the least time from the end of one run to the start of the next, also after a crash or a timeout. Without it, a place is free at the end of its run.

`limit.ts` sends three runs for one customer and one run for another, with no worker. The limit is 2 for each customer:

```ts title="limit.ts"
import { app } from "./app.ts";
import { buildReport } from "./tasks.ts";

// No worker runs, so every run stays open and holds its place.
try {
  for (const customerId of ["globex", "globex", "globex", "initech"]) {
    const sent = await app.send(buildReport, { customerId });
    switch (sent.kind) {
      case "SENT":
        console.log(`${customerId}: sent`);
        break;
      case "NOT_SENT":
        console.log(`${customerId}: not sent (${sent.reason.code}, retry=${sent.reason.retry})`);
        break;
      case "MAYBE_SENT":
        console.log(`${customerId}: maybe sent`);
        break;
      default:
        sent satisfies never;
    }
  }
} finally {
  await app.close();
}
```

```text
globex: sent
globex: sent
globex: not sent (RUN_LIMIT_FULL, retry=AFTER_TARGET_STATE_CHANGE)
initech: sent
```

## Retention

`Retention.days(count)` keeps the record of an ended run for 1 to 18,250 whole days. `Retention.forever()` keeps it for ever. A definition names its own with `retention:`. `Definitions({ defaultRetention })` sets the value for a definition that names none. The default is 7 days.

The core resolves the retention of a run. A send or start with no `retention` option carries none; the core takes the registered class of the definition: its `retention`, else the `defaultRetention` of `Definitions`. A call that names `retention` uses that class for the run. The class must be registered: a registration or call that names a class with no registered worker returns `RETENTION_CLASS_NOT_REGISTERED`. A schedule with no `retention` uses the class of its target. When a worker registers an existing workflow name and version with another declared `retention`, new runs of that version use the new class; open runs keep the class they started with.

## Cluster Settings

`Definitions({ cluster })` holds the settings of the whole database. They are a part of the definitions, not of one worker. Each worker registers them, and the newest start wins.

| Field | Default | Meaning |
|-------|---------|---------|
| `storedValueLimit` | `StoredValueLimit.atMostBytes(8_388_608)` | The largest encoded size of one stored input, output, payload or published value (1 KiB to 255 MiB). `StoredValueLimit.LARGEST_STORABLE` is the largest value that Perennial can store. |
| `repeatRecords` | 1 day | How long the records of lost-reply repairs are kept, also the answers of operator commands such as a cancel (whole days, 1 to 1,825). |
| `workerSnapshots` | 7 days | How long worker health snapshots are kept (whole days, 1 to 1,825). |
| `incidentRecords` | 30 days | How long records of child process crashes are kept (whole days, 1 to 1,825). |
| `batchesAtOnce` | 4 | The expected count of large batches at once. It sizes the lock-table live check (0 to 10,000). |
| `lockEntriesForOtherApps` | 1,000 | The lock-table room kept for other queries in live checks. |
| `clusterCap` | `Cap.UNLIMITED` | The most task attempts and workflow wake-ups claimed or running in the whole cluster. |

## Telemetry

`telemetry: { logs, metrics, otlpTraceEndpoint }`. `logs` is `"TEXT"` (the default) or `"JSON"` (one JSON object per line), and it applies to the TypeScript worker process and its child processes. The levels that they write are on [Logs](/perennial/observability/logs/#the-lines-of-the-worker). `metrics: { port, host }` serves the metrics of the worker in the Prometheus text format, and its health probes. `host` is `"localhost"` when it is absent; `"0.0.0.0"` listens on every IPv4 address. With no `metrics` the worker serves no endpoint. `otlpTraceEndpoint` turns on trace export. See [Tracing Setup](/perennial/typescript/observability/tracing-setup/).

## Value Codec

A `ValueCodec` has two functions: `encode(data, context)` and `decode(data, context)`. Each takes and returns a `Uint8Array`. Do not return a view of a `SharedArrayBuffer`: Perennial refuses it, as an answer of another type, because another thread can write that memory while Perennial reads it. The codec runs on every stored value. `context.role` says what the value is (`"INPUT"`, `"OUTPUT"`, `"SIGNAL_PAYLOAD"` and others). `context.root` names the run, schedule or held call that owns the value, so a codec can use one key for each tree. When a codec throws, the call answers `VALUE_CODEC_REFUSED` with the name of the error. The message of the error can hold a part of the value, so it is only on stderr of the process.

- Every process of an app declares the same codec.
- `decode` returns `undefined` for a destroyed key. A typed read then gives `VALUE_ERASED`.
- A codec that throws refuses the call with `VALUE_CODEC_REFUSED`.

## Things to Avoid

- Do not build the app inside a task body. A task body uses `attempt.app`.
- Do not give two processes of one deployment different `Cluster` settings or different codecs.
- Do not put the database URL in a source file. Read it from the environment.
