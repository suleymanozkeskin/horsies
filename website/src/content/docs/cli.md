---
title: CLI Reference
section: python
summary: Command-line interface for running workers, the scheduler, the fleet metrics server and the monitoring web UI.
related: [../workers/worker-architecture, ../scheduling/scheduler-overview]
tags: [cli, worker, scheduler, commands]
---

## Commands

### horsies worker

Start a task worker.

```bash
horsies worker <module> --profile NAME [OPTIONS]
```

**Arguments:**

| Argument | Description |
| -------- | ----------- |
| `module` | Python file or dotted module path containing Horsies instance |

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--profile NAME` | (required) | Name of the worker profile in `AppConfig.worker_profiles`. The profile holds the settings of the worker: children, recycling, claim limits, drain timeout and preload. See [Worker Profiles](/horsies/workers/worker-profiles/) |
| `--log-level LEVEL` | INFO | DEBUG, INFO, WARNING, ERROR, CRITICAL |
| `--metrics-listen HOST:PORT` | none | Serve the worker metrics (`GET /metrics`) and the health probes (`GET /livez`, `GET /readyz`) on `HOST:PORT`, or `[IPV6]:PORT`. There is no default: without it the worker serves no endpoint. See [Metrics](/horsies/observability/metrics/) |

There is no default profile. A missing or unknown `--profile` exits with code 1 before the app check and before any child starts. The message lists the defined profile names.

A `--metrics-listen` value that does not parse exits with code 2 before the worker starts. An address that does not bind does not stop the worker: the endpoint binds again with a backoff.

The flags `--processes`, `--max-claim-batch`, `--max-claim-per-worker`, `--max-tasks-per-child`, `--max-memory-per-child-mb`, `--drain-timeout` and `--child-preload` were removed in 0.7.0. Each one exits with code 2 and names the profile field that replaces it. See [Migrating to 0.7.0](/horsies/migrations/migration-to-0-7-0/).

**Examples:**

```bash
# Start a worker with the 'default' profile (module:app format, recommended)
horsies worker myapp.instance:app --profile default

# Start a worker with another profile of the same app
horsies worker myapp.instance:app --profile batch

# Debug logging
horsies worker myapp.instance:app --profile default --log-level=DEBUG

# Using file path (also supported)
horsies worker app/configs/instance.py:app --profile default

# Serve the worker metrics and the health probes on port 9464
horsies worker myapp.instance:app --profile default --metrics-listen 0.0.0.0:9464
```

At boot, before any child starts, the worker logs the settings of the profile, and warns when the per-child memory limits add up to more than the memory that the worker can use (the container limit, or the host RAM), or when one worker opens more Postgres connections itself than the server has usable slots. See [Validation](/horsies/workers/worker-profiles/#validation).

### horsies scheduler

Start the scheduler service.

```bash
horsies scheduler <module> [OPTIONS]
```

**Arguments:**

| Argument | Description |
| -------- | ----------- |
| `module` | Python file or dotted module path containing Horsies instance |

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--log-level LEVEL` | INFO | DEBUG, INFO, WARNING, ERROR, CRITICAL |

**Examples:**

```bash
# Basic scheduler
horsies scheduler myapp.instance:app

# Debug logging
horsies scheduler myapp.instance:app --log-level=DEBUG
```

The start tries again after a database error that can clear, with the backoff of `AppConfig.resilience` (no limit by default): a database that is down at the start does not stop the scheduler. A refused schedule, an error that does not clear, or the last error after `database_retry_max_attempts` tries exits with code 1. A stop signal during the start exits with code 0. See [Scheduler Overview](/horsies/scheduling/scheduler-overview/#start).

### horsies check

Validate configuration, task registration, workflow structure, and optionally broker connectivity without starting services. Runs the same validation that workers and schedulers perform at startup.

For details on validation phases, `@app.check_workflow_builder`, the guarantee model, and CI usage, see [Startup Validation](../configuration/app-config#startup-validation-appcheck).

`horsies check` validates every worker profile of the app, and each error names the profile and the field path (`HRS-218`). With `--live`, a profile whose worker opens more Postgres connections itself than the server has usable slots is an error (`HRS-219`). The error also states the connections that task code that sends adds. See [Worker Profiles](/horsies/workers/worker-profiles/#validation).

```bash
horsies check <module> [OPTIONS]
```

**Arguments:**

| Argument | Description |
| -------- | ----------- |
| `module` | Dotted module path or file path containing Horsies instance |

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--log-level LEVEL` | WARNING | DEBUG, INFO, WARNING, ERROR, CRITICAL |
| `--live` | false | Also test broker connectivity (SELECT 1), compare each worker profile with the server connection limit, and read the installation id of the database |

**Output when the check passes** (stdout, exit code 0): the task count, the declared error codes, then the crash rule of each task in name order, then the app's idempotency key horizon and the key horizon of each task in name order, then the tracing setting. With `--live`, the line `installation id: <id>` comes before the tracing line. The Rust binary prints the same lines without the tracing line.

```text
ok: all validations passed
  3 task(s) registered
  declared error codes: none
  after a worker crash (WORKER_CRASHED):
    charge_card: ends FAILED on a crash; a crash is never retried
    send_receipt: retried after a crash, at most 4 attempts
    sync_ledger: ends FAILED on a crash; a crash is never retried
  idempotency key horizon: 1 d (app)
    charge_card: 1 d (app)
    send_receipt: 7 d (task)
    sync_ledger: 1 d (app)
  tracing: off
```

With `--live`, the installation id line is one of these:

| Line | Meaning |
| ---- | ------- |
| `installation id: <id>` | The id that the database stores (`horsies_installation`) |
| `installation id: not recorded (horsies_installation holds no row)` | The row was deleted outside horsies |
| `installation id: none (no horsies_installation table: ...)` | The schema is not installed, or it is older than this build. `--live` installs no schema |

A read of the installation id that fails after the connection check passed refuses the check with `CHECK_INSTALLATION_READ_FAILED` (HRS-232); the note holds the cause.

The crash rule line follows the retry policy of the task ([After a Worker Crash](/horsies/tasks/retry-policy/#after-a-worker-crash)): a task whose `retry_for` does not list `WORKER_CRASHED` ends `FAILED` on a crash, and a crash is never retried; a task that lists it retries a crash up to `max_retries + 1` attempts. The line says nothing about the retries of other codes. The section is absent when no task is registered. It adds no refusal and no warning.

Each key horizon line names the horizon in its largest whole unit (`d`, `h`, `min`, `s`, else `µs`) and the level that declares it: `task` for a task's `idempotency_key_horizon`, `app` for `AppConfig.idempotency_key_horizon`. A key of a send can replace either ([The Key Horizon](/horsies/tasks/sending-tasks/#the-key-horizon)).

**Examples:**

```bash
# Validate tasks, config, and workflows
horsies check myapp.instance:app

# Include broker connectivity and the worker connection check
horsies check myapp.instance:app --live
```

### horsies web

Serve the monitoring web UI. Requires the `horsies[web]` extra. For the UI itself, see the [web UI overview](../monitoring/web-ui-overview).

```bash
horsies web [module] [OPTIONS]
```

**Arguments:**

| Argument | Description |
| -------- | ----------- |
| `module` | App locator (for example `myapp.tasks:app`). Omit it when you use `--database-url` |

Pass either `module` or `--database-url`, not both. With `--database-url` the UI has no task registry and does not run schema migrations.

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--database-url URL` | none | Monitor a database without importing an app module |
| `--session-database-url URL` | none | Direct or session-capable URL when the main URL is pooled |
| `--pgbouncer-transaction-mode` | false | Disable prepared statements for a transaction-pooled URL |
| `--host HOST` | 127.0.0.1 | Bind address |
| `--port N` | 8600 | Bind port |
| `--authorization MODE` | none | `none` (loopback hosts only) or `trusted-header` |
| `--trusted-header NAME` | X-Forwarded-User | Identity header that the proxy sets |
| `--enable-actions` | false | Allow task cancel, and workflow pause, resume and cancel (default is view-only) |
| `--trace-link TEMPLATE` | none | The link of a task's trace id in the task detail: an `http` or `https` URL with one `{trace_id}`. A template that breaks a rule exits 2 and names the rule. Without it the id shows as text |
| `--log-level LEVEL` | INFO | DEBUG, INFO, WARNING, ERROR, CRITICAL |

**Examples:**

```bash
# From your app module
horsies web myapp.tasks:app

# Monitor a database directly
horsies web --database-url postgresql://user:pw@host/db

# Behind a proxy that authenticates callers and sets the header
horsies web myapp.tasks:app --host 0.0.0.0 \
    --authorization trusted-header --trusted-header X-Forwarded-User --enable-actions

# Behind a transaction-pooled PgBouncer: the listener takes a direct URL
horsies web \
    --database-url "$DATABASE_URL_POOLED" \
    --session-database-url "$DATABASE_URL_DIRECT" \
    --pgbouncer-transaction-mode
```

The bind rules, the trusted-header contract and the PgBouncer rule are in [Web UI Deployment & Authentication](/horsies/monitoring/web-ui-deployment/#standalone-cli).

### horsies metrics

Serve the fleet metrics of the app's database at `GET /metrics`, in the Prometheus text format. What the metrics hold and when the command reads them: [Fleet Collector](/horsies/observability/fleet-collector/).

```bash
horsies metrics <module> --metrics-listen HOST:PORT [OPTIONS]
```

**Arguments:**

| Argument | Description |
| -------- | ----------- |
| `module` | Dotted module path or file path containing Horsies instance |

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--metrics-listen HOST:PORT` | required | The address to serve on: `HOST:PORT`, or `[IPV6]:PORT`. The port is 1 to 65535. There is no default |
| `--log-level LEVEL` | INFO | DEBUG, INFO, WARNING, ERROR, CRITICAL |

**Examples:**

```bash
# Serve on all interfaces, port 9465
horsies metrics myapp.instance:app --metrics-listen 0.0.0.0:9465

# Serve on the IPv6 loopback address
horsies metrics myapp.instance:app --metrics-listen '[::1]:9465'
```

An address that does not parse exits with code 2. The command exits with code 0 at `SIGTERM` or `SIGINT`, and with code 1 when the app cannot be loaded, the broker does not build, or the address does not bind. A database that does not answer does not end it.

### horsies installation reset

Give the app's database a new installation id. The installation id names one horsies database; migration 1013 writes it, and no later migration changes it. Two databases restored from one dump share the id. Run this command on the copy (for example, a production dump restored into staging), before any process of the copy starts.

```bash
horsies installation reset <module> --current <id> [OPTIONS]
```

**Arguments:**

| Argument | Description |
| -------- | ----------- |
| `module` | Dotted module path or file path containing Horsies instance |

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--current ID` | required | The installation id that the database stores now. `horsies check --live` prints it. A database that stores another id is not changed |
| `--log-level LEVEL` | WARNING | DEBUG, INFO, WARNING, ERROR, CRITICAL |

The command connects with a handle of its own, runs no schema step, checks no client family, and writes only the installation row. A repeat with the same `--current` changes nothing, because the database then stores the new id. A running process keeps the id that it read until a send in a caller's transaction finds the new id: the handle then reads its id again, keeps the new id, and sends once more in the same transaction. No restart is needed.

**Example:**

```bash
horsies check myapp.instance:app --live
#   installation id: 0193c3f2-7a3b-4c1d-8e9f-0a1b2c3d4e5f
horsies installation reset myapp.instance:app --current 0193c3f2-7a3b-4c1d-8e9f-0a1b2c3d4e5f
# installation id reset: 0193c3f2-7a3b-4c1d-8e9f-0a1b2c3d4e5f -> 5b1e...
#   a process that read the installation id keeps it until a send in a caller's transaction finds the new id
```

| Outcome | Stream | Exit code |
| ------- | ------ | --------- |
| The database stores a new id | stdout: `installation id reset: <previous> -> <new>` | 0 |
| The database stores another id | stderr: `error: the database stores the installation id <stored>, not <id>; nothing was changed` | 1 |
| No installation row, or no installation table | stderr: the cause, and `nothing was changed` | 1 |
| The connection or the statement failed before the reset ran, or the server refused it | stderr: `error: the installation id reset failed: <cause>; nothing was changed` | 1 |
| The statement was sent and its answer is lost or unreadable | stderr: `error: the installation id reset has an unknown outcome: <cause>`, then a line that says the reset may have been written: run `check --live`; an id other than `--current` means the reset happened. Do not repeat the reset: a repeat answers `nothing was changed` when the first reset wrote | 1 |
| `--current` is missing or is not a UUID | stderr: the argparse error | 2 |

### horsies upgrade

Advance the release line of the app's database to the line of this build. Run it once for each release that changes the release line, before the workers of that build start. The workers of the older line drain and exit with code 82. The command waits for them, runs the migrations and settles the line. The steps, the outcomes and the deploy order are on [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/).

```bash
horsies upgrade <module> [OPTIONS]
```

**Arguments:**

| Argument | Description |
| -------- | ----------- |
| `module` | Dotted module path or file path containing Horsies instance |

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--withdraw` | off | Withdraw the advance request that no running `upgrade` holds, at once. The database stays at its settled line, and the workers of the older line start again |
| `--log-level LEVEL` | INFO | DEBUG, INFO, WARNING, ERROR, CRITICAL |

- With `--withdraw` the outcome `WITHDRAWN` ends with exit code 0. `NOT_REQUESTED` (no request), `ADVANCE_IN_PROGRESS` (a running `upgrade` holds the request) and `MIGRATION_STARTED` (the migrations started, and are never withdrawn) end with exit code 1 and write nothing.
- The command uses a handle of its own and does its own schema install. It starts, stops and kills no other process.
- The report is one line: `horsies upgrade: <OUTCOME>: <text>`. The text names what stays in the database.
- Exit code 0 with the report on stdout when the database is at the line of this build (`SETTLED`, `FIRST_LINE_SETTLED`, `ALREADY_SETTLED`). Exit code 1 with the report on stderr for every other outcome. Exit code 2 when the arguments do not parse.
- The first `SIGTERM` or `SIGINT` cancels the run at its next safe point. A second signal leaves the run. A rerun continues from the stored state.

### horsies get-docs

Fetch the full documentation locally as markdown files. Useful for AI agents (Claude Code, Cursor, Copilot, etc.) that need to read docs without web requests.

```bash
horsies get-docs [OPTIONS]
```

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--output DIR` | .horsies-docs | Output directory |
| `--ref main` | (none) | Download the `main` branch docs instead of the release tag |

The command downloads the docs of the release tag `v{installed version}`, so the docs match the installed code. A development version (for example `0.5.6.dev0` or `0.5.5+local`) has no tag. The command then exits with code 1 and a message, unless `--ref main` is given. A release version whose tag is not published also fails. `main` can be ahead of the installed version.

**Examples:**

```bash
# Fetch docs to default location
horsies get-docs

# Custom output directory
horsies get-docs --output my-docs/

# Update existing docs (idempotent — overwrites cleanly)
horsies get-docs
```

Uses git sparse checkout when git is available, falls back to tarball download otherwise. No app instance or database connection required.

### horsies skills install

Copy the agent skill folder from the installed package into a skills directory.

```bash
horsies skills install --target DIR [--force]
```

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--target DIR` | (required) | Skills directory of your agent tool. The skill is written to `DIR/horsies/` |
| `--force` | false | Replace an existing copy that differs from the packaged files |

**Examples:**

```bash
# Claude Code, project scope
horsies skills install --target .claude/skills

# Replace a copy that you or an older version changed
horsies skills install --target .claude/skills --force
```

Each agent tool reads a different folder, so `--target` has no default. The command creates `DIR` when it does not exist.

**Outcomes:**

| Case | Result | Exit code |
| ---- | ------ | --------- |
| `DIR/horsies/` is absent | Folder written | 0 |
| `DIR/horsies/` has the same files as the package | Nothing written | 0 |
| `DIR/horsies/` differs (edited, missing or extra files) | Nothing written. The message lists the differing paths | 1 |
| `DIR/horsies/` differs and `--force` is set | Folder replaced. Extra files are removed | 0 |
| `DIR` or `DIR/horsies` is a file | Nothing written | 1 |
| The package has no skill folder, or a filesystem call fails | Message names the path and the cause | 1 |

## Agent Skills (Repository)

Horsies ships guidance-oriented skill files as one skill folder in the package,
`horsies/.agents/skills/horsies/`. The wheel contains it; a source checkout has
it at `clients/python/horsies/.agents/skills/horsies/`. Copy it into your project with
[`horsies skills install`](#horsies-skills-install).

Available files:

- `SKILL.md` — quick orientation and routing (the only file with frontmatter)
- `tasks.md` — task authoring, send/retry, serialization, error handling
- `workflows.md` — DAG construction, handles, failure semantics, validation
- `configs.md` — configuration, scheduling, CLI checks, environment variables
- `monitoring.md` — monitoring query API, the `horsies[web]` dashboard, `horsies web`, authorization policies

These files are documentation-focused (no bundled scripts) and are intended for
on-demand loading by agents that support markdown skill files.

## Module Formats

The recommended format is a dotted module path with an explicit variable name:

```bash
horsies worker myapp.instance:app --profile default
```

Where `app` is the variable name of your `Horsies` instance in the module.

File paths are also supported:

```bash
horsies worker app/configs/instance.py:app --profile default
```

**Do not** mix dotted module notation with a `.py` extension (e.g., `myapp.instance.py`). The CLI will reject this with a helpful error.

If the module contains exactly one `Horsies` instance, the `:name` suffix can be omitted — the CLI will auto-discover it. If multiple instances exist, the suffix is required.

## Module Discovery

```python
from datetime import timedelta
# instance.py
from pydantic import SecretStr

from horsies import Horsies, AppConfig, OutageTolerance, PostgresConfig, Ok, Result, TaskError

app = Horsies(AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(database_url=SecretStr("postgresql://user:pass@localhost:5432/mydb")),
))  # Auto-discovered

@app.task("my_task")
def my_task() -> Result[None, TaskError]:
    return Ok(None)

app.discover_tasks(["myapp.tasks"])
```

Requirements:

- Module must have exactly one `Horsies` instance (or use `:name` suffix)
- Instance can have any variable name

## Process Signals

`horsies worker`, `horsies scheduler` and `horsies metrics` handle graceful shutdown:

| Signal | Behavior |
| ------ | -------- |
| `SIGTERM` | Graceful shutdown |
| `SIGINT` (Ctrl+C) | Graceful shutdown |

Workers wait up to the `drain_timeout` of their profile for running tasks. See [Graceful Shutdown](/horsies/workers/worker-architecture/#graceful-shutdown).

## Exit Codes

| Code | Meaning |
| ---- | ------- |
| 0 | Clean shutdown |
| 1 | Error (check logs), including a missing or unknown `--profile` |
| 2 | Invalid `horsies web` arguments, a removed worker flag, or an argparse error (for example, an `installation reset --current` that is not a UUID) |
| 77 | `horsies worker`: the worker could not write runner heartbeats, and it had not stopped 120 seconds after it started to stop. See [When the Worker Cannot Write Heartbeats](/horsies/workers/heartbeats-recovery/#when-the-worker-cannot-write-heartbeats) |
| 79 | `horsies worker`: the worker held a task, and its liveness lock was not held for its regain bound. See [Worker Liveness Lock](/horsies/workers/heartbeats-recovery/#worker-liveness-lock) |
| 82 | `horsies worker`: superseded. An advance of the release line superseded the worker: it stopped claiming, drained and stopped; or its start met a database whose release line moved past this build (start cause `RELEASE_LINE_NEWER` or `RELEASE_LINE_SUPERSEDED`). The supervisor starts the worker again with a wait. A start of a newer build before the advance settles (`RELEASE_LINE_NOT_YET_ADVANCED`) exits 1, and so does a start that meets a recorded failure of an advance migration (`RELEASE_LINE_MIGRATION_FAILED`). See [Exit Code 82](#exit-code-82) |

A worker child exits with one of these codes; the worker reads it to name how the child ended.

| Code | Meaning |
| ---- | ------- |
| 0 | The worker sent its stop frame |
| 71 | The worker is gone |
| 72 | The worker sent a malformed frame, or a frame over the bounds |
| 73 | The child arguments cannot be used |
| 74 | The child stopped while threads of its task loop executor still ran |
| 75 | The child start failed, after a report that names the cause |
| 76 | A child that the preload process forked did not reparent to the worker |
| 78 | The worker speaks another protocol version: the worker and its children come from different builds |
| 80 | The core of the child stopped (a panic in a core background task), or the child was forked after its core started. The child ended itself at its next core call |
| 81 | A shared-thread child: its resident memory reached `recycle_above` during a run. The child ended itself; the worker replaces it, and a run it held takes the lost-child path and the retry policy |
| 83 | The claim lease of the child ended while it held a run: with `fail_stale_running` on, the worker confirmed none of the claims of its runs within its fail-closed window (half of `running_stale_threshold_ms`), for example because the worker process was stopped. The child ended itself with every run it held; the worker writes the crash end of each run, and the claim fence decides whether it applies |
| 173 | A child start hook failed or ran past its bound |

### Exit Code 82

Exit code 82 means "superseded". `horsies worker` exits with it in two cases:

- A running worker: `horsies upgrade` of a newer build requested an advance of the release line. The worker stopped claiming, drained its tasks, ended its liveness row, and returned. The client wrote its logs and exited 82. A worker that finds the database moved past its line while it runs (it missed the request, for example after a lost session) kills the children that hold a task and exits 82 at once, with no drain; if its stop ends first, it exits 82 too, also after a failed stop.
- A starting worker: the database is at a newer release line (`RELEASE_LINE_NEWER`), or an advance away from this build's line runs (`RELEASE_LINE_SUPERSEDED`).

Start the worker again with a wait, as after every other exit code. See [Supervisor](/horsies/workers/worker-architecture/#supervisor). A restart of the same build does no harm:

- While `horsies upgrade` of the newer build runs, a restarted worker of the older line exits 82 again at once. It takes no lock and does not delay the advance.
- After the advance settles, a restarted worker of the older build exits 82 (`RELEASE_LINE_NEWER`) until the rollout replaces its image. A worker of the newer build starts.

A start of a newer build before the advance settles (`RELEASE_LINE_NOT_YET_ADVANCED`) exits 1: run `horsies upgrade` with that build, and the same build starts after the settle.

A start that meets a recorded failure of an advance migration (`RELEASE_LINE_MIGRATION_FAILED`) exits 1 too: fix the cause that the error names, then run `horsies upgrade` with a build of `to_line`. The same start is refused until the settle of that upgrade.

When the `horsies upgrade` run dies during the drain, the advance request stays and no session holds the advance. The older workers have exited with 82. Three ways out:

- Run `horsies upgrade` with the newer build again. It continues the drain.
- Run `horsies upgrade --withdraw`. It withdraws the request at once, and the fleet runs on at the older line.
- Let a worker of the older line start. A worker that finds an advance request that no run holds starts a grace of 10 minutes, counted from the first such read. In that time it exits 82. After the grace it withdraws the request, and the fleet runs on at the older line. A supervisor that restarts after 82 with a wait does this by itself.

## Environment Variables

```bash
DATABASE_URL=postgresql://... horsies worker myapp.instance:app --profile default
```

Use in config:

```python
from datetime import timedelta
from horsies import OutageTolerance
from pydantic import SecretStr
import os

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(database_url=SecretStr(os.environ["DATABASE_URL"])),
)
```

## Deployment

### Systemd

```ini
[Unit]
Description=Horsies Worker
After=postgresql.service
StartLimitIntervalSec=0

[Service]
Type=simple
User=app
WorkingDirectory=/app
ExecStart=/usr/bin/horsies worker myapp.instance:app --profile default
Restart=always
RestartSec=5s
KillMode=mixed
TimeoutStopSec=720

[Install]
WantedBy=multi-user.target
```

`Restart=always`, `RestartSec` and `StartLimitIntervalSec=0` keep the worker running after any exit, also after exit code 82. `TimeoutStopSec` must be at least the worker stop bound, which the worker logs at start: at most 717.5 seconds with the default `drain_timeout` and recovery config. `KillMode=mixed` sends SIGTERM to the worker only, so subprocesses of running tasks are not stopped by the signal. See [Supervisor](/horsies/workers/worker-architecture/#supervisor).

### Docker

```dockerfile
FROM python:3.13

WORKDIR /app
COPY . .
RUN pip install horsies

CMD ["horsies", "worker", "myapp.instance:app", "--profile", "default"]
```

Use this exec form. With the shell form, `sh` receives SIGTERM and the worker does not. Run the container with `--restart unless-stopped`. Docker waits 10 seconds by default, which is shorter than the worker stop bound, so raise `docker stop --time` to at least that bound. See [Supervisor](/horsies/workers/worker-architecture/#docker).

### Procfile

```text
worker: horsies worker myapp.instance:app --profile default
scheduler: horsies scheduler myapp.instance:app
```

## Things to Avoid

**Don't serve `horsies web` on a non-loopback address with `--authorization none`.** The command exits with code 2. See [Things to Avoid](/horsies/monitoring/web-ui-deployment/#things-to-avoid) of Web UI Deployment & Authentication.

```bash
# Wrong — refused with exit 2
horsies web myapp.tasks:app --host 0.0.0.0 --authorization none

# Correct — a proxy owns identity, and it strips the header on ingress
horsies web myapp.tasks:app --host 0.0.0.0 \
    --authorization trusted-header --trusted-header X-Forwarded-User
```
