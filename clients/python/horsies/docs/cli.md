---
title: CLI Reference
summary: Command-line interface for running workers and the scheduler.
related: [workers/worker-architecture, scheduling/scheduler-overview]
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
| `--profile NAME` | (required) | Name of the worker profile in `AppConfig.worker_profiles`. The profile holds the settings of the worker: children, recycling, claim limits, drain timeout and preload. See [Worker Profiles](workers/worker-profiles) |
| `--log-level LEVEL` | INFO | DEBUG, INFO, WARNING, ERROR, CRITICAL |

There is no default profile. A missing or unknown `--profile` exits with code 1 and lists the defined profile names. The flags `--processes`, `--max-claim-batch`, `--max-claim-per-worker`, `--max-tasks-per-child`, `--max-memory-per-child-mb`, `--drain-timeout` and `--child-preload` were removed in 0.7.0; each one exits with code 2 and names the profile field that replaces it.

**Examples:**

```bash
# Start a worker with the 'default' profile (module:app format, recommended)
horsies worker myapp.instance:app --profile default

# Debug logging
horsies worker myapp.instance:app --profile default --log-level=DEBUG

# Using file path (also supported)
horsies worker app/configs/instance.py:app --profile default
```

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

### horsies check

Validate configuration, task registration, and optionally broker connectivity without starting services.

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
| `--live` | false | Also test broker connectivity (SELECT 1), and compare each worker profile with the server connection limit |

**Examples:**

```bash
# Validate tasks and config
horsies check myapp.instance:app

# Include broker connectivity check
horsies check myapp.instance:app --live
```

### horsies web

Serve the monitoring web UI. Requires the `horsies[web]` extra. For the UI itself, see the [web UI overview](monitoring/web-ui-overview).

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
```

### horsies upgrade

Advance the release line of the app's database to the line of this build. Run it once for each release that changes the release line, before the workers of that build start. The workers of the older line drain and exit with code 82. The command waits for them, runs the migrations and settles the line.

```bash
horsies upgrade <module> [--log-level LEVEL]
```

- The report is one line: `horsies upgrade: <OUTCOME>: <text>`. The text names what stays in the database.
- Exit code 0 with the report on stdout when the database is at the line of this build (`SETTLED`, `FIRST_LINE_SETTLED`, `ALREADY_SETTLED`). Exit code 1 with the report on stderr for every other outcome. Exit code 2 when the arguments do not parse.
- The first `SIGTERM` or `SIGINT` cancels the run at its next safe point. A second signal leaves the run (`LEFT`). A rerun continues from the stored state.

### horsies get-docs

Fetch documentation locally for AI agents.

```bash
horsies get-docs [OPTIONS]
```

**Options:**

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--output DIR` | .horsies-docs | Output directory for downloaded docs |
| `--ref main` | (none) | Download the `main` branch docs. Without it, the docs of the release tag `v{installed version}` are downloaded, and a development version fails |

**Examples:**

```bash
# Default output directory
horsies get-docs

# Custom output directory
horsies get-docs --output docs/horsies
```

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
# instance.py
from horsies import Horsies, AppConfig, PostgresConfig

app = Horsies(AppConfig(...))  # Auto-discovered

@app.task("my_task")
def my_task():
    ...

app.discover_tasks(["myapp.tasks"])
```

Requirements:

- Module must have exactly one `Horsies` instance (or use `:name` suffix)
- Instance can have any variable name

## Process Signals

Both commands handle graceful shutdown:

| Signal | Behavior |
| ------ | -------- |
| `SIGTERM` | Graceful shutdown |
| `SIGINT` (Ctrl+C) | Graceful shutdown |

Workers wait up to the `drain_timeout` of their profile (default 300 seconds) for running tasks, then kill their children.

## Exit Codes

| Code | Meaning |
| ---- | ------- |
| 0 | Clean shutdown |
| 1 | Error (check logs), including a missing or unknown `--profile` |
| 2 | Invalid `horsies web` arguments, a removed worker flag, or an argparse error |
| 77 | `horsies worker`: the worker could not write runner heartbeats, and it had not stopped 120 seconds after it started to stop. See [When the Worker Cannot Write Heartbeats](workers/heartbeats-recovery#when-the-worker-cannot-write-heartbeats) |
| 79 | `horsies worker`: the worker held a task, and its liveness lock was not held for its regain bound. See [Worker Liveness Lock](workers/heartbeats-recovery#worker-liveness-lock) |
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
| 173 | A child start hook failed or ran past its bound |

### Exit Code 82

Exit code 82 means "superseded". `horsies worker` exits with it in two cases:

- A running worker: `horsies upgrade` of a newer build requested an advance of the release line. The worker stopped claiming, drained its tasks, ended its liveness row, and returned. The client wrote its logs and exited 82. A worker that finds the database moved past its line while it runs (it missed the request, for example after a lost session) kills the children that hold a task and exits 82 at once, with no drain; if its stop ends first, it exits 82 too, also after a failed stop.
- A starting worker: the database is at a newer release line (`RELEASE_LINE_NEWER`), or an advance away from this build's line runs (`RELEASE_LINE_SUPERSEDED`).

Start the worker again with a wait, as after every other exit code. A restart of the same build does no harm:

- While `horsies upgrade` of the newer build runs, a restarted worker of the older line exits 82 again at once. It takes no lock and does not delay the advance.
- After the advance settles, a restarted worker of the older build exits 82 (`RELEASE_LINE_NEWER`) until the rollout replaces its image. A worker of the newer build starts.

A start of a newer build before the advance settles (`RELEASE_LINE_NOT_YET_ADVANCED`) exits 1: run `horsies upgrade` with that build, and the same build starts after the settle.

A start that meets a recorded failure of an advance migration (`RELEASE_LINE_MIGRATION_FAILED`) exits 1 too: fix the cause that the error names, then run `horsies upgrade` with a build of `to_line`. The same start is refused until the settle of that upgrade.

A running worker can meet the same record after its start. Its line watch reads the line as not yet advanced while the advance to its line migrates, and the line records a failed migration of that advance (`RELEASE_LINE_MIGRATION_FAILED`, `WorkerFailed`). The worker exits 1. The fix is the same: fix the cause, then run `horsies upgrade` with a build of `to_line`.

When the `horsies upgrade` run dies during the drain, the advance request stays and no session holds the advance. The older workers have exited with 82. Two ways out:

- Run `horsies upgrade` with the newer build again. It continues the drain.
- Let a worker of the older line start. A worker of the older line that finds an advance request that no run holds withdraws it, and the fleet runs on at the older line. A supervisor that restarts after 82 does this by itself.

## Environment Variables

```bash
DATABASE_URL=postgresql://... horsies worker myapp.instance:app --profile default
```

Use in config:

```python
from datetime import timedelta
from horsies import OutageTolerance
import os

from pydantic import SecretStr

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

[Install]
WantedBy=multi-user.target
```

### Docker

```dockerfile
FROM python:3.13

WORKDIR /app
COPY . .
RUN pip install horsies

CMD ["horsies", "worker", "myapp.instance:app", "--profile", "default"]
```

### Procfile

```text
worker: horsies worker myapp.instance:app --profile default
scheduler: horsies scheduler myapp.instance:app
```
