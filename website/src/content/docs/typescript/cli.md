---
title: CLI Reference
summary: cli.run(app) runs the worker, the scheduler, the check, the release line upgrade, the monitoring web UI or the fleet metrics server of a TypeScript app from the app's entry file and serves its worker children; the horsies bin of the package installs the skill files and fetches the docs.
related: [quick-start/getting-started, workers/worker-setup, configuration/app-config, ../workers/worker-architecture, ../monitoring/web-ui-deployment, ../observability/fleet-collector]
tags: [typescript, cli, cli.run, worker, scheduler, check, upgrade, release line, web, metrics, child mode, exit codes, log-level]
---

# CLI Reference

A TypeScript app has two command-line programs:

| Program | Commands | Why |
|---------|----------|-----|
| The app's entry file, through `cli.run(app)` | `worker`, `check`, `scheduler`, `web`, `metrics`, `upgrade`, and child mode | The implementations of the tasks are in the entry, and the worker starts the entry again for each child |
| The `horsies` bin of the package | `skills install`, `get-docs` | These commands need no app |

What a worker and a check do is on the shared pages: [Worker Architecture](/horsies/workers/worker-architecture/) and [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/).

## Run the App

End the entry file with `cli.run`:

```ts
import { cli, Horsies, OutageTolerance } from "horsies";

const created = Horsies.create({
  database: { databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" } },
  databaseOutageTolerance: OutageTolerance.none(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  workerProfiles: { default: { isolated: { kind: "isolatedChildren", count: 2 } } },
  tasks: [],
});

if (!created.ok) {
  process.exit(1);
}

process.exitCode = await cli.run(created.value);
```

Implement the tasks, provide the state and add the child start hooks before `cli.run`: see [Worker Setup](/horsies/typescript/workers/worker-setup/).

The contract of `cli.run(app: Horsies): Promise<number>`:

1. `cli.run` runs on the main thread of a process. A call on a `worker_threads` thread is a defect (`ClientDefect`).
2. Child mode first. The worker starts the entry file again for each child, with the arguments `--horsies-child <fd> <pid>` after the entry. `cli.run` reads them before any other argument and serves the child until the worker stops it. A child start with arguments that cannot be used ends with exit code 73.
3. Every line of the entry file before `cli.run` runs in each child too. Build the app there, and start nothing else: each child would start it again.
4. Any other process runs the command that the first argument after the entry names: `worker`, `check`, `scheduler`, `web`, `metrics` or `upgrade`. No command, or an unknown command, writes the usage line and ends with exit code 2.
5. `cli.run` ends the process itself, with the exit code of the command. An open handle of user code (a pool, a timer) does not keep a stopped command alive. Before the end, it waits at most 2,000 ms for the core log records that still wait to reach the log sink.
6. A command that throws ends with exit code 1. The command name, the error name and its message are written to stderr.

## Commands

| Command | Does | Python command |
|---------|------|----------------|
| `<entry> worker --profile NAME [--log-level LEVEL] [--metrics-listen HOST:PORT]` | Starts a worker of one profile of `workerProfiles` | [`horsies worker`](/horsies/cli/#horsies-worker) |
| `<entry> check [--live] [--log-level LEVEL]` | Checks the app without starting a service | [`horsies check`](/horsies/cli/#horsies-check) |
| `<entry> scheduler [--log-level LEVEL]` | Runs the scheduler of the schedules of the app | [`horsies scheduler`](/horsies/cli/#horsies-scheduler) |
| `<entry> web [--host HOST] [--port PORT] [--authorization none\|trusted-header] [--trusted-header NAME] [--enable-actions] [--trace-link TEMPLATE] [--log-level LEVEL]` | Serves the monitoring web UI of the app | [`horsies web`](/horsies/cli/#horsies-web) |
| `<entry> metrics --metrics-listen HOST:PORT [--log-level LEVEL]` | Serves the fleet metrics of the app's database at `GET /metrics` | [`horsies metrics`](/horsies/cli/#horsies-metrics) |
| `<entry> upgrade [--withdraw] [--log-level LEVEL]` | Advances the release line of the app's database to the line of this build | `horsies upgrade` |

`<entry>` is the runtime and the entry file: `node main.ts` or `bun main.ts`. A flag takes its value as `--flag value` or `--flag=value`. An unknown flag, a flag with no value, a value given to a switch, and a positional argument are argument errors: exit code 2, with the usage line of the command.

### `worker`

```bash
node main.ts worker --profile default
node main.ts worker --profile batch --log-level debug
node main.ts worker --profile default --metrics-listen 0.0.0.0:9464
```

| Flag | Default | Description |
|------|---------|-------------|
| `--profile NAME` | none | The profile of `workerProfiles` that holds the settings of the worker: children, recycling, pools, claim limits, drain timeout |
| `--log-level LEVEL` | `INFO` | The level of the core records of the worker and of its children. See [Logs](#logs) |
| `--metrics-listen HOST:PORT` | none | Serve the worker metrics (`GET /metrics`) and the health probes (`GET /livez`, `GET /readyz`) on `HOST:PORT`, or `[IPV6]:PORT`. Without it the worker serves no endpoint. See [Metrics](/horsies/observability/metrics/) |

- A missing or unknown `--profile` exits with code 1, and nothing starts. The refusal lists the profile names of the app.
- A `--metrics-listen` value that the core refuses is an argument error: exit code 2. An address that does not bind does not stop the worker. See [When the Address Does Not Bind](/horsies/observability/metrics/#when-the-address-does-not-bind).
- The check of the app runs before the worker starts. A refused check writes its report on stderr and exits with code 1. The other causes of exit code 1 are on [Worker Setup](/horsies/typescript/workers/worker-setup/#run-a-worker).
- `SIGTERM` or `SIGINT` stops the worker. It drains within the drain timeout of the profile and exits with code 0. A later signal writes one line and changes nothing. See [Graceful Shutdown](/horsies/workers/worker-architecture/#graceful-shutdown).
- A worker that an advance of the release line superseded drains and exits with code 82. A start that the release line refuses exits with code 82 (`RELEASE_LINE_NEWER`, `RELEASE_LINE_SUPERSEDED`) or 1 (`RELEASE_LINE_NOT_YET_ADVANCED`, `RELEASE_LINE_MIGRATION_FAILED`). A running worker whose line the database no longer admits (the line moved back) fails with `RELEASE_LINE_NOT_YET_ADVANCED` and exits with code 1. When the advance to its line migrates and the line records a failed migration of it, the worker fails with `RELEASE_LINE_MIGRATION_FAILED` and exits with code 1. See [Exit Code 82](#exit-code-82).

### `check`

```bash
node main.ts check
node main.ts check --live
```

| Flag | Default | Description |
|------|---------|-------------|
| `--live` | off | After a passing static check, also connect to the database, and compare each worker profile with the connection limit of the server |
| `--log-level LEVEL` | `WARNING` | See [Logs](#logs) |

The static check reads no database. It runs in phases and stops at the first phase that refuses:

1. The registrations after `Horsies.create`: an implementation of a contract that the app does not list, and a second implementation of one contract.
2. The workflows: each listed workflow with no parameters, and each check case, is built and checked. A case that is not parameters of the workflow is `HRS-028`. The walk into the sub-workflows refuses a nesting that fails for certain: past the depth limit (`HRS-036`), or a sub-workflow that includes itself with the same parameters (`HRS-037`). The walk of one root builds at most `MAX_CHECK_SUBWORKFLOW_BUILDS` child workflows, that is, `MAX_WORKFLOW_NODES` times `MAX_SUBWORKFLOW_DEPTH` (10,000 times 32 is 320,000). Past it, the walk of that root stops with one `HRS-039`. The other roots go on. See [The Check of the Workflows](/horsies/typescript/concepts/workflows/workflow-api/#the-check-of-the-workflows).
3. Each listed contract has an implementation in this entry (`HRS-300`). A check that passes means that a worker start from the same entry passes the same rule.
4. The codes of each implementation's `exceptionMapper` pass the code rules of the core.

A check that passes writes its text on stdout and exits with code 0:

```text
ok: all validations passed
  1 task(s) registered
  declared error codes: none
  after a worker crash (WORKER_CRASHED):
    greet: ends FAILED on a crash; a crash is never retried
  idempotency key horizon: 1 d (app)
    greet: 1 d (app)
```

After the declared error codes, the text has one crash rule line for each listed task, in task name order, as the Python and Rust clients print it. The core gives each line from the stored options of the task. A task with no retry policy, or one whose `retryFor` does not list `WORKER_CRASHED`, ends `FAILED` on a crash. A task that lists it prints `retried after a crash, at most N attempts`, where N is the retries plus one. The section is absent when the app lists no task.

Then the text has the app's [key horizon](/horsies/typescript/tasks/sending-tasks/#the-key-horizon) and the key horizon of each listed task, in task name order: the horizon in its largest whole unit (`d`, `h`, `min`, `s`, else `µs`), then its source: `(task)` for a task that declares `idempotencyKeyHorizon`, `(app)` for a task that takes the app's. The core writes each horizon. The app's line is there also when the app lists no task.

A refused check writes its report on stderr and exits with code 1:

```text
error[HRS-300]: tasks[0] greet: the contract has no implementation in this entry
  = help: call app.implement(contract, body) in a module that the entry imports before cli.run
error: aborting due to 1 previous errors
```

- `--live` connects and runs `SELECT 1`. In PgBouncer transaction mode it also probes `LISTEN` on the session URL. It checks each worker profile against the connection limit of the server (`HRS-219`). It installs no schema, and writes nothing but the one `NOTIFY` of its `LISTEN` probe. A failed connect, a failed `SELECT 1` and a refused profile are refusals of the report. A core of this process that refuses the live steps exits with code 1.
- Sends stay suppressed in the `check` command: a send at module level writes nothing.

### `scheduler`

```bash
node main.ts scheduler
node main.ts scheduler --log-level debug
```

| Flag | Default | Description |
|------|---------|-------------|
| `--log-level LEVEL` | `INFO` | See [Logs](#logs) |

- The command runs the schedules of the `schedule` section of the config. See [Schedules](/horsies/typescript/configuration/app-config/#schedules).
- The static check of the app runs first, with the schedules. A refusal of the app, of a schedule or of the check interval writes the report on stderr and exits with code 1. Nothing starts.
- `enabled: false` on the `schedule` section stops the command at its start.
- Sends stay suppressed in this process until the scheduler starts to serve.
- The start tries again after a database error that can clear, with the backoff of the `resilience` section of the config (no limit by default): a database that is down at the start does not stop the scheduler. A refused schedule, an error that does not clear, or the last error after `databaseRetryMaxAttempts` tries exits with code 1. See [Scheduler Overview](/horsies/scheduling/scheduler-overview/#start).
- `SIGTERM` or `SIGINT` stops the scheduler, also during the start, and exits with code 0. A scheduler run that fails exits with code 1.

### `upgrade`

```bash
node main.ts upgrade
node main.ts upgrade --withdraw
node main.ts upgrade --log-level debug
```

| Flag | Default | Description |
|------|---------|-------------|
| `--withdraw` | off | Withdraw the advance request that no running `upgrade` holds, at once. See [Withdraw](#withdraw) |
| `--log-level LEVEL` | `INFO` | See [Logs](#logs) |

- The command advances the release line of the app's database to the line of this build. Run it once per contract change, before the workers of the new build start, for example as a pre-upgrade job. The workers of the older line drain and exit with code 82. The run waits for them, runs the migrations and settles the line.
- The core runs every step and bounds every wait. The command is the same core operation as Python's `horsies upgrade` and the Rust `<binary> upgrade`, and it prints the same report text.
- The Python command finds the app by a module argument. The TypeScript command takes no argument: the entry file is the app.
- The run uses a core handle of its own, with the schema mode `OBSERVE_ONLY`, and closes it at the end. The run does its own install, whatever the `schemaMode` of the app. The app's handle is not used. Sends stay suppressed in this command.
- The command starts, stops and kills no other process.
- The steps, the outcomes and the deploy order are on [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/).

The report is one line: `horsies upgrade: <OUTCOME>: <text>`. The text names what stays in the database. The outcome name is also in the last log record of the run (logger `horsies.cli`): `horsies upgrade ended: <OUTCOME>`.

| Outcome | Exit code | Stream |
|---------|-----------|--------|
| `SETTLED`, `FIRST_LINE_SETTLED`, `ALREADY_SETTLED` | 0 | stdout |
| `WITHDRAWN` (only with `--withdraw`) | 0 | stdout |
| `RELEASE_LINE_NEWER`, `ADVANCE_IN_PROGRESS`, `ADVANCE_CONFLICT`, `SESSION_POOL_TOO_SMALL`, `POOL_SETTINGS_REFUSED`, `WORKERS_WITHOUT_RELEASE_LINE`, `OLDER_LINE_WORKERS_LIVE`, `LINE_TABLE_LOCK_WAIT_EXHAUSTED`, `LOCK_WAIT_EXHAUSTED`, `INSTALL_FAILED`, `LINE_CHANGED`, `INTERRUPTED`, `DATABASE_UNAVAILABLE`, `ROW_DECODE`, `CONNECT_FAILED` | 1 | stderr |
| `--withdraw` only: `NOT_REQUESTED`, `MIGRATION_STARTED` | 1 | stderr |
| `CORE_CALL_REFUSED`: the core of this process refused the run (it could not start, it stopped, or the process is a fork) | 1 | stderr |

#### Withdraw

- `upgrade --withdraw` reads the stored release line once. It withdraws an advance request that no running `upgrade` holds. The database stays at its settled line, and the workers of the older line start again.
- Outcome `WITHDRAWN` ends with exit code 0 and the report on stdout. Every refusal ends with exit code 1 and the report on stderr, and writes nothing.
- `NOT_REQUESTED`: the database has no advance request.
- `ADVANCE_IN_PROGRESS`: a running `upgrade` holds the request. Stop that run first.
- `MIGRATION_STARTED`: the migrations of the advance started. They are never withdrawn. Run `upgrade` again to finish them.
- `LINE_CHANGED`, `POOL_SETTINGS_REFUSED`, `DATABASE_UNAVAILABLE`, `ROW_DECODE`, `CONNECT_FAILED`: the same meaning as for the run. Nothing is written.
- The command takes no stop signal: its work is one read and one statement. It is the same core operation as `horsies upgrade --withdraw` of Python and Rust.

#### Interruption

- The first `SIGTERM` or `SIGINT` cancels the run. The run ends at its next safe point: before a write, or during a wait. It ends with `INTERRUPTED`, and the report names what stays: nothing, the advance request, or `MIGRATING`.
- An install that started runs to its end. A cancel never stops a migration transaction.
- A later signal writes one line on stderr and changes nothing.
- A process that ends in another way (`SIGKILL`, a crash) leaves the advance request or `MIGRATING` as it stands. The database session of the run ends with the process, and an open migration transaction rolls back.

- `SESSION_POOL_TOO_SMALL`: the connection pool of the run admits fewer than 2 connections for this work, and the run writes nothing. The run holds the advance lock and the install at the same time. Raise `poolSize + maxOverflow`.
- `POOL_SETTINGS_REFUSED`: the pools of the handle did not open, and the run writes nothing. Fix the pool settings.
- `LINE_TABLE_LOCK_WAIT_EXHAUSTED`: the step that writes `MIGRATING` met its lock wait on the release line table 3 times. The advance request stays.

Every report from the drain names three ways out:

- Run `upgrade` again. A rerun continues from the stored state: it continues the drain of an advance request, or installs the rest of the chain after `MIGRATING`.
- Run `upgrade --withdraw`. It withdraws an advance request that no running `upgrade` holds, at once. See [Withdraw](#withdraw).
- Start one worker of the older line. After a grace of 10 minutes with no holder, it withdraws the advance request.

### `web`

```bash
node main.ts web
node main.ts web --host 0.0.0.0 --authorization trusted-header --enable-actions
node main.ts web --trace-link 'https://grafana.example.com/explore?traceId={trace_id}'
```

| Flag | Default | Description |
|------|---------|-------------|
| `--host HOST` | `127.0.0.1` | Bind address |
| `--port PORT` | `8600` | Bind port, a whole number from 0 to 65535; `0` asks the operating system for a free port |
| `--authorization MODE` | `none` | `none` (a loopback host only) or `trusted-header` |
| `--trusted-header NAME` | `X-Forwarded-User` | The identity header that the proxy sets, in `trusted-header` mode |
| `--enable-actions` | off | Allow task cancel and workflow pause, resume and cancel. Without it the UI is view only |
| `--trace-link TEMPLATE` | none | The link of a task's trace id in the task detail: an `http` or `https` URL with one `{trace_id}`. The core checks the template; a template that breaks a rule exits 2 and names the rule |
| `--log-level LEVEL` | `INFO` | See [Logs](#logs) |

- The server serves the app's own monitoring handler, with the app's database, contracts and workflows. To mount the handler in a server of the app, see [Web UI Mount](/horsies/typescript/monitoring/web-ui-mount/).
- The check of the app runs before the server starts. A refused check writes its report on stderr and exits with code 1.
- `--authorization none` on a host that is not `localhost`, an IPv4 address in `127.0.0.0/8` or `::1` exits with code 2. A `--trusted-header` value that is not a header name exits with code 2. `--authorization trusted-header` writes a warning: the proxy must strip or overwrite that header on each incoming request. The access rules are on the shared page: [Bind rules](/horsies/monitoring/web-ui-deployment/#bind-rules) and [Trusted-header mode](/horsies/monitoring/web-ui-deployment/#trusted-header-mode).
- An address that does not bind exits with code 1.
- When the server listens, it writes `Serving horsies monitoring UI on http://HOST:PORT` on stderr.
- `SIGTERM` or `SIGINT` closes the handler, then the server, and exits with code 0.

### `metrics`

```bash
node main.ts metrics --metrics-listen 0.0.0.0:9465
```

| Flag | Default | Description |
|------|---------|-------------|
| `--metrics-listen HOST:PORT` | required | The address to serve on: `HOST:PORT`, or `[IPV6]:PORT`. There is no default |
| `--log-level LEVEL` | `INFO` | See [Logs](#logs) |

- The command serves the fleet metrics of the app's database at `GET /metrics`, in the Prometheus text format. What the metrics hold and when the command reads them: [Fleet Collector](/horsies/observability/fleet-collector/).
- The `queue` and `schedule` label values are the names of the app config; other names are `(unknown)`.
- The server reads through its own connection, with no schema step and no listener. A failed connect or a failed statement is a failure gauge in the text; it does not end the command.
- A missing `--metrics-listen`, or an address that the core refuses, is an argument error: exit code 2. The command exits with code 1 when the address does not bind, and with code 0 at `SIGTERM` or `SIGINT`.

## Logs

`--log-level` takes `DEBUG`, `INFO`, `WARNING`, `ERROR` or `CRITICAL`, in any case. Another value is an argument error: exit code 2.

- Each command sets every logger of the core to its `--log-level`. A threshold that the entry set with `configureLogging` before `cli.run` does not stay. The sink stays. The `worker` command gives its level to each child.
- `CRITICAL` forwards no core record: the core has no level above `ERROR`.
- The default sink writes one line per record on stderr. The worker, the scheduler, `check` and each worker child write these lines in the `logFormat` of the app: `{ kind: "textLogs" }` (the default) or `{ kind: "jsonLogs" }`. See [Log Format](/horsies/typescript/configuration/app-config/#log-format).
- `configureLogging({ sink })` sends the records of this process to a function in place of stderr. The format does not apply to a function, and the `--log-level` of a command does not change the sink.

```ts
import { configureLogging, type LogRecord } from "horsies";

configureLogging({
  sink: {
    kind: "function",
    sink: (records: readonly LogRecord[]) => {
      for (const record of records) {
        process.stderr.write(`${record.time.toString()} ${record.level} ${record.logger}: ${record.message}\n`);
      }

      return undefined;
    },
  },
});
```

The fields of the core's records are on [Logs](/horsies/observability/logs/).

## Exit Codes

The exit codes of `cli.run` in a process that runs a command. For `worker`, the exit code of a run end is the `exitCode` of `WorkerRunEnded`, which the core gives; a refusal before the run exits 1.

| Code | Meaning |
|------|---------|
| 0 | The worker, the scheduler, the web server or the metrics server stopped at `SIGTERM` or `SIGINT`, the check passed, or `upgrade` ended with the database at this build's release line |
| 1 | Any other end of the core, and every refusal before the run: a refused check, a refused profile, a start that failed (other than the two start causes of 82), a worker that failed, an address that does not bind, an `upgrade` that did not settle this build's line, or a command that threw |
| 2 | Arguments that do not parse, no command, or an unknown command |
| 77 | `worker`: the worker could not write runner heartbeats, and it had not stopped 120 seconds after it started to stop. See [When the Worker Cannot Write Heartbeats](/horsies/workers/heartbeats-recovery/#when-the-worker-cannot-write-heartbeats) |
| 79 | `worker`: the worker held a task, and its liveness lock was not held for its regain bound. See [Worker Liveness Lock](/horsies/workers/heartbeats-recovery/#worker-liveness-lock) |
| 82 | `worker`: superseded. An advance of the release line superseded the worker: it stopped claiming, drained and stopped; or its start met a database whose release line moved past this build (start cause `RELEASE_LINE_NEWER` or `RELEASE_LINE_SUPERSEDED`). The supervisor starts the worker again with a wait. A start of a newer build before the advance settles (`RELEASE_LINE_NOT_YET_ADVANCED`) exits 1, and so does a start that meets a recorded failure of an advance migration (`RELEASE_LINE_MIGRATION_FAILED`). See [Exit Code 82](#exit-code-82) |

A worker child ends with one of these codes. The worker reads the code to name how the child ended.

| Code | Meaning |
|------|---------|
| 0 | The worker sent its stop frame |
| 1 | Code outside every run threw, or child mode failed. The cause is on stderr |
| 71 | The worker is gone |
| 72 | The worker sent a malformed frame, or a frame over the bounds |
| 73 | The child mode arguments cannot be used |
| 75 | The child start failed, after a report that names the cause |
| 78 | The worker speaks another protocol version |
| 81 | A shared thread child reached `recycle.above` while it held runs. See [Thread Seats](/horsies/typescript/workers/thread-seats/#the-memory-bound-of-the-child) |
| 83 | The run lease of the child ended while it held a run: the worker confirmed none of the claims of its runs within its fail-closed window (for example, the worker process was stopped). The child ended itself with every run it held |
| 173 | A provider or a child start hook threw, rejected or ran past its bound |

### Exit Code 82

Exit code 82 means "superseded". `<entry> worker` exits with it in two cases:

- A running worker: `horsies upgrade` of a newer build requested an advance of the release line. The worker stopped claiming, drained its tasks and ended its liveness row. The run ends in order, not with an error: its result is `ok` with `{ kind: "superseded", toLine, reason, exitCode }` (`toLine`: the line that the advance moves to); `cli.run` waits at most 2,000 ms for the core log records, then ends the process with the `exitCode` of the run end, which is 82. The core gives that code: the command has no exit rule of its own. A worker that finds the database moved past its line while it runs (it missed the request, for example after a lost session) kills the children that hold a task and ends the run `superseded` with the reason `ADVANCED_WHILE_RUNNING` at once, with no drain, and the process exits 82; the fail-closed watchdog ends the process with 82 when the run does not end first. If the stop of the worker ends first, the exit is 82 too, also after a failed stop; the stop error is logged. An advance request together with a stop error ends the run with that error: the exit is 1.
- A starting worker: the database is at a newer release line (`RELEASE_LINE_NEWER`), or an advance away from the line of this build runs (`RELEASE_LINE_SUPERSEDED`).

Start the worker again with a wait, as after every other exit code. See [Supervisor](/horsies/workers/worker-architecture/#supervisor). A restart of the same build does no harm:

- While `horsies upgrade` of the newer build runs, a restarted worker of the older line exits 82 again at once. It takes no lock and does not delay the advance.
- After the advance settles, a restarted worker of the older build exits 82 (`RELEASE_LINE_NEWER`) until the rollout replaces its image. A worker of the newer build starts.

A start of a newer build before the advance settles (`RELEASE_LINE_NOT_YET_ADVANCED`) exits 1: run `horsies upgrade` with that build, and the same build starts after the settle.

A start that meets a recorded failure of an advance migration (`RELEASE_LINE_MIGRATION_FAILED`) exits 1 too: fix the cause that the error names, then run `horsies upgrade` with a build of `to_line`. The same start is refused until the settle of that upgrade.

When the `horsies upgrade` run dies during the drain, the advance request stays and no session holds the advance. The older workers have exited with 82. Three ways out:

- Run `upgrade` with the newer build again. It continues the drain.
- Run `upgrade --withdraw`. It withdraws the request at once, and the fleet runs on at the older line.
- Let a worker of the older line start. A worker that finds an advance request that no run holds starts a grace of 10 minutes, counted from the first such read. In that time it exits 82. After the grace it withdraws the request, and the fleet runs on at the older line. A supervisor that restarts after 82 with a wait does this by itself.

## Supervisor

Run the worker under a supervisor that starts it again after every exit that you did not ask for, with a wait between starts, and with a stop window of at least the worker stop bound. Do not exclude exit code 82. The unit files, the Docker flags and the Kubernetes settings are on [Supervisor](/horsies/workers/worker-architecture/#supervisor).

## The `horsies` Bin

The package installs one bin, `horsies`. It runs with no app:

```bash
npx horsies skills install --target .claude/skills
npx horsies get-docs
```

| Command | Does | Python command |
|---------|------|----------------|
| `horsies skills install --target DIR [--force]` | Copies the agent skill folder of this release, which ships in the package, to `DIR/horsies/` | [`horsies skills install`](/horsies/cli/#horsies-skills-install) |
| `horsies get-docs [--output DIR] [--ref main]` | Fetches the docs of this release for AI agents into `DIR` (default `.horsies-docs`): the TypeScript pages, the shared pages and `llms.txt` | [`horsies get-docs`](/horsies/cli/#horsies-get-docs) |

`horsies --version` (or `-V`) prints `horsies <version>`. The outcomes and the exit codes of each command are those of the Python command that the table links. The worker, the check, the web UI and the metrics server of an app run from the app's entry file, not from this bin: the implementations of the tasks are in the entry. The bin refuses `worker`, `check`, `scheduler`, `web`, `metrics` and `upgrade` with exit code 2 and names the entry file as the place to run them.
