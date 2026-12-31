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
- **Named statements behind a transaction pooler are not safe.** A pooler that does not track prepared statements can run a statement of another client in place of yours, with no error. A wrong write is then possible. Perennial checks the URL at the start of a worker and at the first call of an app, and refuses such a URL with `SESSION_URL_KEEPS_NO_SESSION_STATE`. It cannot see a pooler that you change to transaction mode later, before a statement fails. When a statement fails because the server session lost a prepared statement (`26000`, `42P05` or `08P01`), that call answers the `TransientError` `DATABASE_CONNECTION_DISCARDED`, and the pool closes its connections. Each later call waits for a new check of the URL, and answers `SESSION_URL_KEEPS_NO_SESSION_STATE` when the URL keeps no session state. So set `pooler_session_url` and restart the processes before you change the mode.
- With `pooler_session_url`, Perennial sends one statement in one network write on `url`. A send of one task then owes its notice in the outbox, as every other write does. Without a pooler it sends a second statement in the same write, which sends the `NOTIFY` after the commit.

Managed services, such as PlanetScale Postgres, may show a pooled and a direct connection string. Check the current ports and hostnames in the dashboard of the service before you copy them.

## Settings of PgBouncer

| Setting | Value |
|---------|-------|
| `pool_mode` | `transaction`, for the endpoint of `url`. |
| `max_client_conn` | At least the connections of all workers and of the pools of the producers to `url`. For the number of one worker, see [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). |
| `default_pool_size` | The transactions that run at the same time for one database and one user. A transaction that finds every server connection in use waits in PgBouncer. |
| `max_prepared_statements` | No value is needed: 0 works. |

### The Entry of Perennial

Give Perennial an entry of its own in `[databases]`, with this `connect_query`:

```ini
[databases]
perennial = host=db.internal port=5432 dbname=perennial connect_query='SET jit = off; SET plan_cache_mode = force_generic_plan; SET enable_seqscan = off; SET enable_bitmapscan = off; SET search_path = perennial, pg_temp'
```

- On a direct connection Perennial sets these planner settings, the search path and `statement_timeout` itself. Through a transaction pooler it sets nothing for the session, because other clients share the server session. Set `statement_timeout` for the role of Perennial, for example `ALTER ROLE perennial SET statement_timeout = '40s'`, and not in the `connect_query`: `perennial check --live` reads the default of the role and of the server, and reports `STATEMENT_TIMEOUT_OFF` when it is 0.
- PgBouncer runs the query one time on each server connection that it opens. A call of Perennial costs nothing more.
- Without the query, a claim can read the index entries of tasks that ended. It is then slower. No answer changes.
- An entry is only a name, and two entries can lead to one database. Do not use this entry for another program: the search path hides its unqualified table names.
- PgBouncer logs an error in the query and goes on. To see whether the sessions have the settings, run `perennial check --live`. It reports `POOLED_SESSION_LACKS_PLANNER_SETTINGS` when one is missing, and a worker logs the same line at its start.
- The query holds for new server connections. After a change of the file, run `RELOAD` and then `RECONNECT perennial` on the admin console of PgBouncer.
- Leave `server_reset_query_always` at 0. With 1 and the default `server_reset_query`, PgBouncer removes the settings after each transaction.

A pooler can lack such a query. Then set the four planner settings for a database role that only Perennial uses. Do not set `search_path` for the role.

```sql
ALTER ROLE perennial SET jit = off;
ALTER ROLE perennial SET plan_cache_mode = force_generic_plan;
ALTER ROLE perennial SET enable_seqscan = off;
ALTER ROLE perennial SET enable_bitmapscan = off;
```

The settings of a role hold for the server connections that open after the change.

### No Session Settings on a Shared Connection

In transaction mode, PgBouncer gives the server session to the next client after each transaction, with its settings. So a `SET` of one client holds for the statements of another one.

- **Run no session-level `SET`, `RESET ALL` or `set_config(name, value, false)` on a pool that Perennial shares.** Use `SET LOCAL` in a transaction. This holds for your app, for the body of a database step, and for every other program on the pool.
- **`SET synchronous_commit = off` is the dangerous one.** The begin of an attempt can then run in that session and commit without a flush. When the server crashes or fails over in the next moments, the begin is lost while its body runs, and the body starts a second time beside the first.
- After a database step Perennial resets the session settings of the body that its later statements rely on: the user and the role, `synchronous_commit`, `client_min_messages`, `default_transaction_isolation`, `default_transaction_read_only`, `statement_timeout`, `lock_timeout` and `session_replication_role`. Another session setting of the body stays on the shared session. On a direct connection it resets every session setting of the body. After a transaction of your own app Perennial resets nothing.
- The commit of a database step takes the `synchronous_commit` of the server, also when the body ran `SET LOCAL synchronous_commit = off`. This is the same on a direct connection. For an asynchronous commit, write in a transaction of your own, outside the step.
- `perennial check --live` reads the settings of its own session. It does not see a setting that a client left on another one.
- The settings of the `connect_query` above are safe: they are the ones that Perennial needs, and the entry is for Perennial only.

### Connections to the Session URL

The connections to `pooler_session_url` reach the server directly. Count them in `max_connections` of the server.

## Refusals

| Code | Cause | Fix |
|------|-------|-----|
| `POOLER_SESSION_URL_EQUALS_DATABASE_URL` | `pooler_session_url` is the same as `url`. `AsyncPerennial.create` refuses it: the detail says that `LISTEN` and the maintenance of partitions need session affinity. | Give a direct or session-mode URL. |
| `SESSION_URL_KEEPS_NO_SESSION_STATE` | `pooler_session_url` does not keep session state, or it names another database than `url`. A worker refuses to start. An app with no worker finds it at its first call, and each call answers this code. Nothing is written. A `pooler_session_url` that an app cannot reach does not give this code: the app logs a warning and goes on, and its waits poll. With one URL, an app whose check cannot finish answers a `TransientError`, and its next call checks again. A URL that reaches a standby (`target_session_attrs=any`) cannot be checked: the app then reads without named statements. A process that runs already gets this code at a call after its server session lost a prepared statement, when the new check fails. | Point the URL at the database or at a pooler in session mode. |
| `DATABASE_CONNECTION_DISCARDED` | A `TransientError`: the server session of a connection lost a prepared statement (`26000`, `42P05` or `08P01`), and the statement did not run. The pool closes its connections and checks the URL again before the next call. | Make the call again. When the next calls answer `SESSION_URL_KEEPS_NO_SESSION_STATE`, see that row. |
| `APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED` | The relay of an app database could not receive `NOTIFY` through its URL. | Use `RelayWake.listen_on_session_url(url)` or `RelayWake.poll(every)`. |
| `LISTENER_SUBSCRIPTION_LIMIT_REACHED` | The listener connection of the worker reached its limit of subscriptions. | The detail of the refusal names the limit. |

## Next Steps

- [Database Config](/perennial/configuration/broker-config/)
- [Remote PostgreSQL](/perennial/configuration/remote-postgres/)
