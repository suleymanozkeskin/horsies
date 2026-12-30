---
title: PgBouncer Troubleshooting
section: shared
summary: Run Perennial behind PgBouncer in transaction mode with a second, session-capable URL, and read the refusals that a wrong setup gives.
related: [../configuration/broker-config, ../configuration/remote-postgres, ../operations/deployment-topology]
tags: [troubleshooting, pgbouncer, pooler, postgres, session]
---

# PgBouncer Troubleshooting

Perennial runs behind PgBouncer in transaction mode only with a second URL that reaches the database directly, or through a pooler in session mode.

| Python | TypeScript | Rust |
|--------|------------|------|
| `Database(url=, pooler_session_url=)` | `database: { url, poolerSessionUrl }` | `Database::new(url).pooler_session_url(..)` |
| `RelayWake.listen_on_session_url(url)` | `{ kind: "LISTEN_ON_SESSION_URL", url }` | `RelayWake::ListenOnSessionUrl(url)` |
| `RelayWake.poll(every)` | `{ kind: "POLL", every }` | `RelayWake::Poll(every)` |

The example below is Python.

```python
from perennial import Database

database = Database(
    url="postgresql://perennial:secret@pgbouncer.internal:6432/perennial",
    pooler_session_url="postgresql://perennial:secret@db.internal:5432/perennial",
)
```

- `url` is the pooled URL. The ordinary statements use it.
- `pooler_session_url` (TypeScript: `poolerSessionUrl`) is the direct or session-mode URL of the same database. The work that needs a session uses it: `LISTEN`, the installation of the schema and the maintenance of partitions.
- The server does not tell Perennial that `url` is pooled. A deployment behind a transaction pooler must set `pooler_session_url`. Do not infer pooling from a port number.
- With `pooler_session_url`, Perennial uses no named prepared statement on `url`. Without it, Perennial prepares named statements.
- **Named statements behind a transaction pooler are not safe.** A pooler that does not track prepared statements can run a statement of another client in place of yours, with no error. A wrong write is then possible. Perennial checks the URL at the start of a worker and at the first call of an app, and refuses such a URL with `SESSION_URL_KEEPS_NO_SESSION_STATE`. The check can miss two cases: an app whose first call meets a busy pooler, and a pooler that you change to transaction mode while the processes run. So always set `pooler_session_url` behind a transaction pooler. Before you change the mode of a pooler, set it and restart the processes.
- With `pooler_session_url`, Perennial sends one statement in one network write on `url`. A send of one task then owes its notice in the outbox, as every other write does. Without a pooler it sends a second statement in the same write, which sends the `NOTIFY` after the commit.

Managed services, such as PlanetScale Postgres, may show a pooled and a direct connection string. Check the current ports and hostnames in the dashboard of the service before you copy them.

## Settings of PgBouncer

| Setting | Value |
|---------|-------|
| `pool_mode` | `transaction`, for the endpoint of `url`. |
| `max_client_conn` | At least the connections of all workers and of the pools of the producers to `url`. For the number of one worker, see [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). |
| `default_pool_size` | The transactions that run at the same time for one database and one user. A transaction that finds every server connection in use waits in PgBouncer. |
| `max_prepared_statements` | No value is needed: 0 works. |

The connections to `pooler_session_url` reach the server directly. Count them in `max_connections` of the server.

## Refusals

| Code | Cause | Fix |
|------|-------|-----|
| `POOLER_SESSION_URL_EQUALS_DATABASE_URL` | `pooler_session_url` is the same as `url`. `AsyncPerennial.create` refuses it: the detail says that `LISTEN` and the maintenance of partitions need session affinity. | Give a direct or session-mode URL. |
| `SESSION_URL_KEEPS_NO_SESSION_STATE` | `pooler_session_url` does not keep session state, or it names another database than `url`. A worker refuses to start. An app with no worker finds it at its first call, and each call answers this code. Nothing is written. A session URL that an app cannot reach does not give this code: the app logs a warning and goes on, and its waits poll. | Point the URL at the database or at a pooler in session mode. |
| `APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED` | The relay of an app database could not receive `NOTIFY` through its URL. | Use `RelayWake.listen_on_session_url(url)` or `RelayWake.poll(every)`. |
| `LISTENER_SUBSCRIPTION_LIMIT_REACHED` | The listener connection of the worker reached its limit of subscriptions. | The detail of the refusal names the limit. |

## Next Steps

- [Database Config](/perennial/configuration/broker-config/)
- [Remote PostgreSQL](/perennial/configuration/remote-postgres/)
