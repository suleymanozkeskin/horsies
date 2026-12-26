---
title: PgBouncer Troubleshooting
section: shared
summary: Run horsies behind PgBouncer in transaction mode with a second, session-capable URL, and read the refusals that a wrong setup gives.
related: [../configuration/broker-config, ../configuration/remote-postgres, ../operations/deployment-topology]
tags: [troubleshooting, pgbouncer, pooler, postgres, session]
---

# PgBouncer Troubleshooting

horsies runs behind PgBouncer in transaction mode only with a second URL that reaches the database directly, or through a pooler in session mode.

| Python | TypeScript | Rust |
|--------|------------|------|
| `Database(url=, pooler_session_url=)` | `database: { url, poolerSessionUrl }` | `Database::new(url).pooler_session_url(..)` |
| `RelayWake.listen_on_session_url(url)` | `{ kind: "LISTEN_ON_SESSION_URL", url }` | `RelayWake::ListenOnSessionUrl(url)` |
| `RelayWake.poll(every)` | `{ kind: "POLL", every }` | `RelayWake::Poll(every)` |

The example below is Python.

```python
from horsies import Database

database = Database(
    url="postgresql://horsies:secret@pgbouncer.internal:6432/horsies",
    pooler_session_url="postgresql://horsies:secret@db.internal:5432/horsies",
)
```

- `url` is the pooled URL. The ordinary statements use it.
- `pooler_session_url` (TypeScript: `poolerSessionUrl`) is the direct or session-mode URL of the same database. The work that needs a session uses it: `LISTEN`, the installation of the schema and the maintenance of partitions.
- The server does not tell horsies that `url` is pooled. A deployment behind a transaction pooler must set `pooler_session_url`. Do not infer pooling from a port number.
- With `pooler_session_url`, horsies uses no named prepared statement on `url`. Without it, horsies prepares named statements, and a transaction pooler can fail them.
- With `pooler_session_url`, horsies sends one statement in one network write on `url`. A send of one task then owes its notice in the outbox, as every other write does. Without a pooler it sends a second statement in the same write, which sends the `NOTIFY` after the commit.

Managed services, such as PlanetScale Postgres, may show a pooled and a direct connection string. Check the current ports and hostnames in the dashboard of the service before you copy them.

## Settings of PgBouncer

| Setting | Value |
|---------|-------|
| `pool_mode` | `transaction`, for the endpoint of `url`. |
| `max_client_conn` | At least the connections of all workers and of the pools of the producers to `url`. For the number of one worker, see [Connections of a Worker](/horsies/workers/worker-architecture/#connections-of-a-worker). |
| `default_pool_size` | The transactions that run at the same time for one database and one user. A transaction that finds every server connection in use waits in PgBouncer. |
| `max_prepared_statements` | No value is needed: 0 works. |

The connections to `pooler_session_url` reach the server directly. Count them in `max_connections` of the server.

## Refusals

| Code | Cause | Fix |
|------|-------|-----|
| `POOLER_SESSION_URL_EQUALS_DATABASE_URL` | `pooler_session_url` is the same as `url`. `AsyncHorsies.create` refuses it: the detail says that `LISTEN` and the maintenance of partitions need session affinity. | Give a direct or session-mode URL. |
| `SESSION_URL_KEEPS_NO_SESSION_STATE` | `pooler_session_url` does not keep session state, or it names another database than `url`. A worker refuses to start. An app with no worker finds it at its first call, and each call answers this code. Nothing is written. A session URL that an app cannot reach does not give this code: the app logs a warning and goes on, and its waits poll. | Point the URL at the database or at a pooler in session mode. |
| `APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED` | The relay of an app database could not receive `NOTIFY` through its URL. | Use `RelayWake.listen_on_session_url(url)` or `RelayWake.poll(every)`. |
| `LISTENER_SUBSCRIPTION_LIMIT_REACHED` | The listener connection of the worker reached its limit of subscriptions. | The detail of the refusal names the limit. |

## Next Steps

- [Database Config](/horsies/configuration/broker-config/)
- [Remote PostgreSQL](/horsies/configuration/remote-postgres/)
