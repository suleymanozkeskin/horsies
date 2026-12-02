---
title: Database Config
section: shared
summary: The PostgreSQL connection settings of the app - the database fields, the URL format, PgBouncer transaction pooling, JIT, pool sizing and schema initialization.
related: [broker-connections, ../rust/configuration/app-config, remote-postgres, ../troubleshooting/pgbouncer]
tags: [configuration, PostgresConfig, database]
---

The database config is the `database` field of the app config: the PostgreSQL URLs, the connection pool and the TCP settings.

The API is on the client pages: [Broker Connections](/horsies/configuration/broker-connections/) (Python: `PostgresConfig`, field types and refusals, psycopg and libpq, event loops and the connection ceiling) and [PostgresConfig](/horsies/rust/configuration/app-config/#postgresconfig) (Rust), and [Database](/horsies/typescript/configuration/app-config/#database) (TypeScript).

## Fields

| Field | Default | Range | Description |
|-------|---------|-------|-------------|
| `database_url` | required | – | PostgreSQL connection URL; see [Connection URL Format](#connection-url-format) |
| `session_database` | same as `database_url` | – | Where schema setup and LISTEN/NOTIFY connect: `database_url`, or a separate direct/session-capable URL |
| `pgbouncer_transaction_mode` | off | – | Disable prepared statements for transaction-pooled PgBouncer |
| `pool_size` | 5 | 1 to 10,000 | Connection pool size (raise for high-throughput producers) |
| `max_overflow` | 10 | 0 to 10,000 | Additional connections beyond pool_size |
| `pool_timeout_seconds` | 30 | 0 to 4,294,967,295; `0`: a checkout does not wait | Seconds to wait for connection |
| `pool_pre_ping` | on | – | Ping a pooled connection at checkout when it waited in the pool for more than 1 s, in every pool but the one of the worker process; see [Remote PostgreSQL](/horsies/configuration/remote-postgres/) |
| `worker_pool_pre_ping` | off | – | Ping a pooled connection of the worker process at checkout when it waited in the pool for more than 1 s. Off: the worker sends a one-statement write in one round trip, and a dead pooled connection fails its first statement with a connection error that the worker retries; see [Remote PostgreSQL](/horsies/configuration/remote-postgres/#health-checks-at-high-rtt) |
| `tcp_keepalives` | on | – | TCP keepalives on every connection of the core: the broker pools, the child-process pools and the listener. Off, or on with the three values below; see [Remote PostgreSQL](/horsies/configuration/remote-postgres/) |
| `tcp_keepalives.idle_seconds` | 30 | 1 to 32,767 | Idle seconds before the first keepalive probe (as libpq `keepalives_idle`) |
| `tcp_keepalives.interval_seconds` | 10 | 1 to 32,767 | Seconds between keepalive probes (as libpq `keepalives_interval`) |
| `tcp_keepalives.probes` | 3 | 1 to 127 | Unacknowledged probes before the connection is dropped (as libpq `keepalives_count`) |
| `tcp_user_timeout` | after 30000 ms | `milliseconds` 1 to 2,147,483,647 | How long sent data may stay unacknowledged before the connection is closed (as libpq `tcp_user_timeout`), or the operating system default; see [Remote PostgreSQL](/horsies/configuration/remote-postgres/) |
| `retain_rerun_input_default` | off | – | App-level default for rerun-input retention at enqueue; a per-task value overrides it |
| `echo` | off | – | Log each SQL statement at INFO on the logger `horsies.sql` (Rust: the `tracing` target `horsies.sql`): the SQL text as the message, the statement name as the field `statement`. Bound values are not shown. Python: a broker built with `echo=True` sets `horsies.sql` to INFO and, when that logger has no handler, adds one stdout handler per process |
| `pool_recycle` | after 1800 s | `seconds` 0 to 4,294,967,295, or never | Recycle a connection after `seconds`, or never |

A value outside its range is refused when the config is built (Rust: by `Horsies::new`).

The pools of a worker are not broker fields. Each child kind has its own `pool` and `task_send_pool` in the worker profile, and the worker process has the `pool` of the profile. See [Connection Pools and the Default Executor](/horsies/workers/worker-profiles/#connection-pools-and-the-default-executor) (Python).

## Connection URL Format

```
postgresql://user:password@host:port/database
```

Components:

- `postgresql` - Scheme; `postgres` is accepted too. The URL names no driver. A URL that names a driver, such as `postgresql+psycopg://`, is refused, and the error names the fix
- `user:password` - Credentials
- `host:port` - Server location (default port: 5432)
- `database` - Database name

## PgBouncer / Transaction Pooling

Use a split configuration when the main SQL URL points to PgBouncer transaction
pooling. `database_url` is used for ordinary SQL work. A separate `session_database` is
used for schema setup, partition maintenance, and PostgreSQL `LISTEN`/`NOTIFY`.
These operations need persistent session semantics.

Some managed providers, including PlanetScale Postgres, expose separate pooled
and direct connection strings. Treat provider-specific ports and hostnames as an
example, not a Horsies requirement. Check your provider dashboard or current
provider docs and copy the pooled transaction URL into `database_url` and the
direct/session-capable URL into the separate `session_database`.

Rules:

- Workers require a separate `session_database` when `pgbouncer_transaction_mode` is on.
- The two URLs must be different in transaction-pool mode.
- Worker startup checks session behavior before partition maintenance starts.
- The web UI event stream listens on the session URL for real-time updates.
- PgBouncer-only worker deployment is unsupported.
- Horsies does not infer PgBouncer mode from port numbers.

## JIT

Horsies runs `SET jit = off` once on each new broker connection that keeps
session settings. Some partition-maintenance statements have cost estimates
above the default `jit_above_cost`, so a JIT-enabled server would compile
them on every call.

- Direct connections and the session database pool always run without JIT.
- With `pgbouncer_transaction_mode` on, the `database_url` pool keeps the
  server's JIT setting, because server sessions are shared between clients.
  To disable JIT there too, set it for the role:
  `ALTER ROLE <horsies_role> SET jit = off;`
- Your `database_url` options are not changed.

## Connection Pooling

`pool_size` and `max_overflow` bound the connections of each broker pool: `pool_size` persistent connections, and up to `max_overflow` more under load. `pool_timeout_seconds` is how long a checkout waits when all connections are busy, and `pool_recycle` closes and recreates a connection after that many seconds.

### Sizing Guidelines

`pool_size` and `max_overflow` size the general broker used by producers,
web processes, schedulers, and app-level APIs. They do not size the pools of a
worker: the worker process opens `WorkerProfile.pool`, and task code in a worker
child opens the `task_send_pool` of its child kind.

| Deployment | pool_size | max_overflow |
|------------|-----------|--------------|
| Development | 2-5 | 5 |
| Small production | 5-10 | 10-20 |
| High traffic | 10-20 | 20-40 |

For direct PostgreSQL connections, budget a worker roughly as:

```
pool max_size (the pool of the worker process)
  + pool max_size again, when the session database URL differs from database_url (the session pool)
  + 1 listener connection
  + 1 runner heartbeat connection
  + 1 liveness lock connection
  + isolated children * isolated.pool max_size
  + shared async children * shared_async.pool max_size
  + shared thread children * shared_thread.pool max_size
  + task code that sends: children * task_send_pool of their kind, per event loop
```

Each `max_size` is the resolved value: a `PoolSize`, or the size that
`PoolSizeFromSeats()` derives from the seats; see
[Connections](/horsies/workers/worker-profiles/#connections). With the defaults
and a profile of 8 isolated children, the framework ceiling is about
`5 + 1 + 1 + 1 + 8 * 1 = 16` direct connections, and `8 * 2 = 16` more when
every child sends from one event loop. One listener connection carries every
`LISTEN` of the worker process, and one connection holds its
[liveness lock](/horsies/workers/heartbeats-recovery/#worker-liveness-lock).
Idle child processes keep no database connection by default because the
`min_size` of each pool is 0; connections are opened lazily when task
lifecycle work starts. An isolated child uses one connection at a time, for the
RUNNING update and the finalizing mark: the worker process writes the runner
heartbeats over its own connection. So the default
`IsolatedPool(max_size=PoolSize(connections=1))` is enough for the own work of
an isolated child. The seats of a shared child share the pool of their child;
see [Connections](/horsies/workers/shared-thread-tasks/#connections) for its
size.

When using PgBouncer transaction pooling, those client-side pool slots are
multiplexed onto fewer server backends. Connections are still not safe to share
between OS processes; Horsies creates child pools inside each child process, and
a child inherits no database socket from the worker.

## Health Checks

Connection health comes from `pool_pre_ping`, `worker_pool_pre_ping`, the TCP keepalives and `tcp_user_timeout` in the [field table](#fields). How to tune them for a remote database is on [Remote PostgreSQL](/horsies/configuration/remote-postgres/).

## Schema Initialization

The broker installs the schema at its first initialization: `app.install_schema()`, or the first operation that needs the schema (a send, a result read, a workflow start). A fresh install takes the schema advisory lock on a direct connection to the session URL. The steps, the tables and the refusals are on [Schema Creation](/horsies/internals/database-schema/#schema-creation).

`Horsies(config, schema_mode=...)` sets what the broker of the app does with the schema:

| `SchemaMode` | Behavior |
|--------------|----------|
| `MIGRATE_AND_VALIDATE` (default) | The first operation applies the migrations and checks the schema version |
| `OBSERVE_ONLY` | The broker runs no schema statement (monitoring reads). `horsies web --database-url` uses it |
| `ASSUME_INITIALIZED` | The broker runs no schema statement and has no listener: an operation that needs the listener answers `LISTENER_DISABLED` |

### Install at Startup

`await app.install_schema_async()` (sync form: `app.install_schema()`) runs the schema step of the app's handle now, the step that the first send runs otherwise. Call it once when the process starts, before the first send: a refusal then shows at start, and the first send in your transaction does not install the schema while your transaction is open.

```python
from horsies import (
    DatabaseOperationFailed,
    DatabaseReleaseLineMigrationFailed,
    DatabaseReleaseLineNewer,
    DatabaseReleaseLineNotYetAdvanced,
    DatabaseReleaseLineSuperseded,
    Err,
    Horsies,
    Ok,
    SchemaInstalled,
    SchemaInstallNotRun,
)


async def install_at_startup(app: Horsies) -> None:
    match await app.install_schema_async():
        case Ok(SchemaInstalled(version=version)):
            print(f'schema at version {version}')
        case Ok(SchemaInstallNotRun()):
            print('this schema mode runs no install')
        case Err(DatabaseReleaseLineNotYetAdvanced(message=message)):
            raise SystemExit(f'run horsies upgrade with this build: {message}')
        case Err(DatabaseReleaseLineMigrationFailed(message=message)):
            raise SystemExit(f'fix the failed migration, then run horsies upgrade: {message}')
        case Err(DatabaseReleaseLineNewer(message=message) | DatabaseReleaseLineSuperseded(message=message)):
            raise SystemExit(f"run a build of the database's release line: {message}")
        case Err(DatabaseOperationFailed(message=message, retryable=retryable)):
            raise SystemExit(f'schema install failed (retryable={retryable}): {message}')
```

| Answer | When | After it |
|--------|------|----------|
| `Ok(SchemaInstalled(version))` | `MIGRATE_AND_VALIDATE`: the stored release line admits this build; the pending migrations of this build are applied, the client family is recorded or checked, and the coverage pass ran. An empty database gets the whole chain and this build's release line | The database is at `version`, the schema version of this build |
| `Ok(SchemaInstallNotRun())` | `OBSERVE_ONLY`, `ASSUME_INITIALIZED`: the stored release line admits this build. No schema statement ran | Nothing was written |
| `Err(DatabaseReleaseLineNotYetAdvanced)` | The database does not admit this build's line yet: an older line, an advance to it that has not settled, or a schema from before the release line. In `OBSERVE_ONLY` and `ASSUME_INITIALIZED`, also a database with no horsies schema. `retryable` is `True` | Nothing was written. Run `horsies upgrade` with this build |
| `Err(DatabaseReleaseLineNewer)` | The database is at a newer release line. `retryable` is `False` | Nothing was written. Run a build of the database's line |
| `Err(DatabaseReleaseLineSuperseded)` | An advance away from this build's line runs; `to_line` is the line of the advance. `retryable` is `False` | Nothing was written. Run a build of `to_line` |
| `Err(DatabaseReleaseLineMigrationFailed)` | `horsies upgrade` recorded an advance migration that the server refused with a permanent SQLSTATE. `retryable` is `False`. The error has `from_line`, `to_line`, `own_line`, `version`, `sqlstate`, `failure` and `failed_at` | Nothing was written. Fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line`. |
| `Err(DatabaseOperationFailed)` with `SCHEMA_INIT_FAILED` | Every other failure: the database cannot be reached, the fleet schema lock did not come within its wait, the schema or the client family is refused. `retryable` is the classification of the cause | Migrations that committed before the failure stay committed |
| `Err(DatabaseAsyncContext)` | The sync form on a thread that runs an event loop | Nothing ran. Call `install_schema_async()` |

- The call never advances the release line. Only `horsies upgrade` does.
- A success is kept for the app's handle: a later call runs nothing and gives the same answer. A failure is not kept: the next call, or the next send, runs the step again.
- `app.ping_database()` is a probe: it runs one `SELECT 1` and no schema statement.
- `RELEASE_LINE_NEWER`, `RELEASE_LINE_SUPERSEDED` and `RELEASE_LINE_NOT_YET_ADVANCED` are the same on every call: a send, a workflow start, a send or a rerun in your transaction, and the install. `RELEASE_LINE_MIGRATION_FAILED` is given by a send, a workflow start, `broker.enqueue` and the install; a send or a rerun in your transaction gives `RELEASE_LINE_NOT_YET_ADVANCED` while a failed migration is recorded. The table is on [Error Types](/horsies/tasks/error-types/).
