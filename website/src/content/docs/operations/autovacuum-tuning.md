---
title: Autovacuum Tuning
section: shared
summary: The per-table autovacuum settings that the horsies schema applies to its high-churn tables, the one server setting that horsies check --live reads (autovacuum_naptime), and the queries that verify that vacuum keeps up.
related: [../configuration/remote-postgres, ../internals/database-schema, deployment-topology]
tags: [operations, autovacuum, postgres, maintenance]
---

# Autovacuum Tuning

The queue tables of horsies are rewritten many times between a send and an end. Every rewrite leaves a dead row. PostgreSQL removes dead rows with autovacuum. The default trigger of autovacuum (50 dead rows plus 20 % of the live rows) is too slow for a table that churns.

## Client Forms

The schema and the server setting are the same for every client. Only the command that reads the setting differs.

| Python | TypeScript | Rust |
|--------|------------|------|
| `horsies check <module:app> --live` | `horsies check ./setup.ts --live` | `<binary> check --live` (the binary calls `horsies::cli::run(client)`) |

The same check is a call: `app.ops.check_live()` in Python, `app.ops.checkLive()` in TypeScript, `app.ops().check_live()` in Rust. The commands in the text of this page are the Python commands.

## What the Schema Sets

The horsies schema sets the storage parameters of its tables when it installs them. You do not run `ALTER TABLE` yourself. The tables with a fixed vacuum trigger (`autovacuum_vacuum_scale_factor = 0`, `autovacuum_vacuum_threshold = 1000`, unless the table says otherwise) are:

| Table | `fillfactor` | Trigger |
|-------|--------------|---------|
| `horsies_attempt_queue` | 80 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `horsies_wake_up_queue` | 70 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `horsies_workflow_run_inbox` | 100 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `horsies_feed_pending` | 100 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `horsies_workflow_run_open_waits`, `horsies_workflow_run_quarantines`, `horsies_workflow_run_ready_steps`, `horsies_run_change_waiters`, `horsies_run_change_notices`, `horsies_operator_commands` | 100 | 1,000 dead rows |
| `horsies_caller_commands` | 90 | 1,000 dead rows |
| `horsies_idempotency_keys` | 100 | 10,000 dead rows |

Tables that are updated in place and stay small (`horsies_workers`, `horsies_queue_permit_stripes`, `horsies_run_limit_keys`, `horsies_run_limit_places`, `horsies_feed_readers`, `horsies_feed_counter`) have a lower `fillfactor` (50 to 70) so that updates stay on the same page.

The fact tables (task runs, workflow runs, steps) are partitioned by retention class and by time. Their leaves get their storage parameters when the partition manager creates them. See [Retention Config](/horsies/configuration/retention-config/).

## What You Set

One setting of the server matters for the queue tables: `autovacuum_naptime`. It is the time between two vacuum passes of a database. `horsies check app:app --live` reports a value above 1 s:

```text
[FINDING] AUTOVACUUM_NAPTIME_ABOVE_ONE_SECOND (server): autovacuum_naptime is 60s; the limit is 1 s
  --> no source: a setting of the database server
  = fix: Set `autovacuum_naptime` of the server to 1 s.
```

Set it in `postgresql.conf` (or in the parameter group of a managed service) to `1s`. A managed service may restrict the range of the setting. The finding does not stop a worker.

## Verify That Vacuum Keeps Up

The dead-row ratio and the age of the last autovacuum, from the statistics of the server:

```sql
SELECT relname,
       n_live_tup,
       n_dead_tup,
       round(n_dead_tup::numeric / NULLIF(n_live_tup + n_dead_tup, 0), 3) AS dead_ratio,
       last_autovacuum,
       now() - last_autovacuum AS autovacuum_age
FROM pg_stat_user_tables
WHERE schemaname = 'horsies' AND relname LIKE 'horsies_%'
ORDER BY n_dead_tup DESC;
```

A table whose `dead_ratio` stays above its trigger with an old `last_autovacuum` has a starved autovacuum (cost limits, too few workers), or a long transaction pins the oldest visible row. Look for old `xact_start` values in `pg_stat_activity`. `horsies check --live` reports a server with no idle-in-transaction limit as `IDLE_TRANSACTION_TIMEOUT_OFF`.

The storage parameters of a table, as the server holds them:

```sql
SELECT c.relname, c.reloptions
FROM pg_class AS c
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'horsies' AND c.relname = 'horsies_attempt_queue';
```

## Things to Avoid

- Do not run `VACUUM FULL` on a live horsies database. It takes an `ACCESS EXCLUSIVE` lock and blocks claims and ends for its duration.
- Do not disable autovacuum to reduce load. Dead rows then accumulate in the pages that the claim path reads.
