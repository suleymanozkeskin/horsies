---
title: Deploy Checklist
section: shared
summary: The settings to check before a worker runs in production, with one link for each, a Compose service and a systemd unit, and the first choices of a deployment.
related: [../workers/worker-architecture, deployment-topology, ../configuration/broker-config, ../configuration/remote-postgres, ../troubleshooting/pgbouncer, ../monitoring/web-ui-deployment, ../observability/deployment]
tags: [operations, deployment, production, checklist, supervisor, stop time, systemd, docker, kubernetes]
---

# Deploy Checklist

Check each item before a worker runs in production. Each item names the setting and links the page that explains it. The settings are the same in the three clients. Only the command that starts the worker differs.

## The Worker Process

- **Stop time.** Give the process supervisor a stop time of at least the stop time that the worker logs at its start (rule A). With the default `shutdown_wait_limit` (25 s), `self_stop_after` (120 s) and `beat_interval` (30 s), it is 287 s. That covers a database that does not answer. With one that answers, 30 s are enough for the default limit (rule B): Kubernetes waits 30 s and systemd 90 s by default, and Docker only 10 s, so raise it there. See [Rolling Deploys](/perennial/operations/rolling-deploys/) for each tool, and [Rule B on Kubernetes](#rule-b-on-kubernetes). When neither rule holds, the supervisor kills the worker in its stop, and its running work is lost (`ATTEMPT_LOST_WITH_WORKER`). See [Restart Settings](/perennial/workers/worker-architecture/#restart-settings).
- **Restarts.** Let the supervisor start the worker again after a crash and after the exit codes 4, 5, 9 and 70, for as long as an outage of the database lasts. See [Run the Worker under a Supervisor](/perennial/workers/worker-architecture/#run-the-worker-under-a-supervisor).
- **Init process.** In a container, start the worker below an init process: `docker run --init`, `init: true` in Compose, or `tini`. When the worker is process 1, a helper process that a killed child process started stays as a zombie process.
- **Memory limit.** Give the worker a memory limit of its own: a container limit, or `MemoryMax=` in a systemd unit. See [Out-of-Memory Kills on Linux](/perennial/workers/worker-architecture/#out-of-memory-kills-on-linux).

### The Command of Each Client

| Client | Command |
|--------|---------|
| Python | `perennial worker app:build_app`, in the environment where Perennial is installed (`uv run perennial ...`, or the `bin` folder of the virtual environment). |
| TypeScript | `node_modules/.bin/perennial worker app.ts:buildApp` (Bun: `bunx --bun perennial worker app.ts:buildApp`). |
| Rust | Your own binary. It calls `app.serve().await`, or `perennial::cli::create_and_run` for the `worker` command. |

### A Compose Service

```yaml
services:
  worker:
    image: your-app:1.0
    command: ["perennial", "worker", "app:build_app"]
    environment:
      DATABASE_URL: ${DATABASE_URL}
    init: true
    stop_grace_period: 287s
    restart: on-failure
```

`stop_grace_period: 287s` is rule A with the default times. Put the command of your client in `command`.

### A systemd Unit

```ini
[Unit]
Description=Perennial worker
Wants=network-online.target
After=network-online.target

[Service]
WorkingDirectory=/srv/app
EnvironmentFile=/etc/perennial/worker.env
ExecStart=/srv/app/.venv/bin/perennial worker app:build_app
KillMode=mixed
TimeoutStopSec=287
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

- `KillMode=mixed` sends `SIGTERM` to the worker only, and the worker drains its child processes. With the default `control-group`, each process of the unit gets `SIGTERM`. The child processes ignore it, so the worker drains them too.
- `TimeoutStopSec=287` is rule A with the default times. `Restart=on-failure` starts the worker again after each exit code other than 0.
- `EnvironmentFile=` holds `DATABASE_URL`. Put the command of your client in `ExecStart=`.

### Rule B on Kubernetes

The default `shutdown_wait_limit` of 25 s holds rule B in the default 30 s of a pod while the database answers. For longer bodies, raise both. An example with `terminationGracePeriodSeconds: 120`, by rule B: `shutdown_wait_limit` and the steps after the drain fit inside the 120 s. After the drain, the worker kills the child processes that still run (up to 10 s), stops the spawner (up to 10 s), and closes its pools (up to 5 s and 5 s): 30 s, plus the writes of the ends and of its own stop, which wait for the database. A `shutdown_wait_limit` of 60 s leaves 30 s for these writes:

| Client | Setting |
|--------|---------|
| Python | `Worker("main-worker", shutdown_wait_limit=timedelta(seconds=60), ...)` |
| TypeScript | `worker: { name: "main-worker", shutdownWaitLimit: Duration.seconds(60), ... }` |
| Rust | `Worker::new("main-worker").shutdown_wait_limit(Duration::from_secs(60))` |

A body that still runs after 60 s ends with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. The worker writes that end itself, before the kubelet kills it.

## The Database

- **TLS.** Set `sslmode=verify-full` for each server that is not on the same machine. A database in another container is not local. With a weaker mode, `perennial check --live` gives the finding `DATABASE_SERVER_IDENTITY_NOT_VERIFIED` and exits with 7. See [TLS](/perennial/configuration/database-tls-and-rights/#tls).
- **Rights of the role.** The first worker creates the schema `perennial`: its role needs the right `CREATE` on the database. Connect all workers with the role that installed the schema. See [Rights of the Database Role](/perennial/configuration/database-tls-and-rights/#rights-of-the-database-role).
- **Server settings.** Set `idle_in_transaction_session_timeout` above 0 and below the wake-up time limit. See [Dedicated Instance and Durability](/perennial/operations/deployment-topology/#dedicated-instance-and-durability).
- **Replication.** With asynchronous replication, a failover can lose commits. Then restart every worker and every long-lived client. See [After a Failover to an Asynchronous Standby](/perennial/operations/deployment-topology/#after-a-failover-to-an-asynchronous-standby).
- **The live check.** Run `perennial check --live` against the production database before the first start (Rust: the `check --live` command of your binary). It exits with 0 for no finding, 7 for findings only, and 8 for a problem. See [Read the Server Settings](/perennial/configuration/remote-postgres/#read-the-server-settings).
- **Connections.** Count the connections of your workers and producers against `max_connections` of the server. See [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). When they do not fit, put a transaction pooler before the database. See [Many Workers: A Transaction Pooler](/perennial/configuration/remote-postgres/#many-workers-a-transaction-pooler) and [PgBouncer](/perennial/troubleshooting/pgbouncer/).

## The Web UI and the Metrics

- **Web UI.** Each mount names who reaches it with `access`. Give people and scripts a rule (`WebAccess.checked_by`). Give `WebAccess.open_to_every_caller` only to a mount behind a server that checks its callers, or that only trusted callers reach, and list its host names. See [Web UI Deployment](/perennial/monitoring/web-ui-deployment/).
- **Metrics endpoint.** The endpoint of a worker has no authentication. With the default host `localhost`, only the same machine, container or pod reaches it. See [Where a Worker Binds](/perennial/observability/deployment/#where-a-worker-binds).

## First Choices

- **Execution modes.** Start with the worker of Getting Started: one shared async child process. Choose the mode of each task by the work that it does. See [Choose by the Work](/perennial/workers/execution-modes/#choose-by-the-work).
- **Connections.** Start with a direct URL. Add a transaction pooler when the connections do not fit (see above).
- **TLS.** `sslmode=verify-full` for a server on another host.
- **Where the schema lives.** The Perennial schema can be in the database of your app, or in a database of its own. A send that must commit in the transaction of your own write needs the database of your app, or an outbox in it. Put the Perennial database on an instance of its own when the load of your app can compete with it for connections, CPU or vacuum. See [The Topologies](/perennial/operations/deployment-topology/#the-topologies).

## Next Steps

- [Worker Architecture](/perennial/workers/worker-architecture/): the processes, the stop and the restarts of a worker.
- [Deployment Topology](/perennial/operations/deployment-topology/): the databases and the server settings.
- [Deploying Code Changes](/perennial/operations/deploying-code-changes/): a new build beside a running one.
