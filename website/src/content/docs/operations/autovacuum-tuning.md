---
title: Autovacuum Tuning
section: shared
summary: The per-table autovacuum settings that the Perennial schema applies to its high-churn tables, why the default autovacuum_naptime is enough, how an old transaction makes claims slower, and the queries that verify that vacuum keeps up.
related: [../configuration/remote-postgres, ../internals/database-schema, deployment-topology]
tags: [operations, autovacuum, postgres, maintenance]
---

# Autovacuum Tuning

The queue tables of Perennial are rewritten many times between a send and an end. Every rewrite leaves a dead row. PostgreSQL removes dead rows with autovacuum. The default trigger of autovacuum (50 dead rows plus 20 % of the live rows) is too slow for a table that churns.

## Client Forms

The schema and the server setting are the same for every client. Only the command that reads the setting differs.

| Python | TypeScript | Rust |
|--------|------------|------|
| `perennial check <module:app> --live` | `perennial check ./setup.ts --live` | `<binary> check --live` (the binary calls `perennial::cli::run(client)`) |

The same check is a call: `app.ops.check_live()` in Python, `app.ops.checkLive()` in TypeScript, `app.ops().check_live()` in Rust. The commands in the text of this page are the Python commands.

## What the Schema Sets

The Perennial schema sets the storage parameters of its tables when it installs them. You do not run `ALTER TABLE` yourself. The tables with a fixed vacuum trigger (`autovacuum_vacuum_scale_factor = 0`, `autovacuum_vacuum_threshold = 1000`, unless the table says otherwise) are:

| Table | `fillfactor` | Trigger |
|-------|--------------|---------|
| `perennial_attempt_queue` | 80 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `perennial_wake_up_queue` | 70 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `perennial_workflow_run_inbox` | 100 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `perennial_feed_pending` | 100 | 1,000 dead rows; no cost delay; insert trigger at 10,000 rows |
| `perennial_workflow_run_open_waits`, `perennial_workflow_run_quarantines`, `perennial_workflow_run_ready_steps`, `perennial_run_change_waiters`, `perennial_run_change_notices`, `perennial_operator_commands` | 100 | 1,000 dead rows |
| `perennial_caller_commands` | 90 | 1,000 dead rows |
| `perennial_idempotency_keys` | 100 | 10,000 dead rows |

Tables that are updated in place and stay small (`perennial_workers`, `perennial_queue_permit_stripes`, `perennial_run_limit_keys`, `perennial_run_limit_places`, `perennial_feed_readers`, `perennial_feed_counter`) have a lower `fillfactor` (50 to 70) so that updates stay on the same page.

The fact tables (task runs, workflow runs, steps) are partitioned by retention class and by time. Their leaves get their storage parameters when the partition manager creates them. See [Retention Config](/perennial/configuration/retention-config/).

## What You Set

The PostgreSQL default of `autovacuum_naptime`, 1 min, is enough for the loads in the two tables. It is the time between two vacuum passes of a database. A shorter time removes ended rows earlier. A claim does not get cheaper with it, because a claim skips the index entries of ended tasks. Each automatic `ANALYZE` makes the sessions plan their statements again, so a short time costs planning.

The table compares 1 s with 1 min: PostgreSQL 18, one worker, tasks only, 10 minutes for each load, no old open transaction on the server.

| Measurement | 1 s | 1 min |
|-------------|-----|-------|
| Pages of one claim at 250 tasks/s | 25 | 25 |
| Pages of one claim at 30 tasks/s | 18 | 19 |
| Most dead rows in `perennial_attempt_queue` at 250 tasks/s | 2,533 | 38,608 |
| Most dead rows in `perennial_attempt_queue` at 30 tasks/s | 1,039 | 5,379 |
| Largest size of `perennial_attempt_queue` at 250 tasks/s | 0.4 MiB | 5.3 MiB |
| Planning time for each task, one task at a time, one every 30 ms | 0.388 ms | 0.052 ms |

The same comparison for durable functions: one worker with 8 shared async children, 96 open runs with 10 queued steps each, 5 minutes for each setting, about 107,000 steps.

| Measurement | 1 s | 1 min |
|-------------|-----|-------|
| Pages of one claim of wake-ups (about 3 wake-ups) | 86 | 80 |
| Pages of one claim of tasks (about 17 tasks) | 406 | 361 |
| Plans that the server makes for each queued step | 9.3 | 7.7 |

## The Event Feed

The sequencer moves the event groups from `perennial_feed_pending` to the feed. One transaction of it (a pass) takes at most 100,000 writing transactions. It skips the pages of the moved groups that a vacuum has seen, and reads the pages that were written since. So a pass takes longer until the next vacuum, and is short again after it.

| Load, PostgreSQL 18, default settings, one worker | Time of a pass |
|---|---|
| 40,000 groups per second | from 0.05 s to 0.5 s in 80 s, and 0.04 s after the vacuum |
| 20,000 groups per second, with a snapshot that stays open for 150 s | from 0.03 s to 0.13 s in 75 s, and 0.02 s after the vacuum |

The feed kept up in both. An old snapshot, for example of a long `pg_dump`, makes the table larger, because vacuum removes no row that the snapshot can see. It does not stop the feed. The table does not shrink by itself afterwards, but its space is used again.

Most systems need no other setting. With more than about 40,000 groups per second for minutes, set `autovacuum_naptime` to a shorter time: vacuum then runs more often, and the passes stay short.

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
WHERE schemaname = 'perennial' AND relname LIKE 'perennial_%'
ORDER BY n_dead_tup DESC;
```

A table whose `dead_ratio` stays above its trigger with an old `last_autovacuum` has a starved autovacuum (cost limits, too few workers), or a long transaction pins the oldest visible row. `perennial check --live` reports a server with no idle-in-transaction limit as `IDLE_TRANSACTION_TIMEOUT_OFF`.

## Old Transactions on the Same Server

An open transaction that has written something makes the claims slower until it ends, also when it is in **another** database of the same PostgreSQL server. PostgreSQL marks the index entry of an ended task as dead only when no such transaction is older than the end of the task. Until then each claim reads the entries of the ended tasks again.

The read that finds 10 waiting tasks beside 15,000 ended ones touches 467 pages, and 13,207 pages while such a transaction is open (PostgreSQL 18.7, no vacuum in between). After the transaction ends, the next claim marks the entries. No action is needed on the tables.

`perennial check app:app --live` prints the oldest one on its `[TRANSACTION]` line, with its database and its age. This query finds the oldest open transactions of the whole server:

```sql
SELECT datname, pid, usename, state,
       now() - xact_start AS open_for,
       backend_xid IS NOT NULL AS has_written
FROM pg_stat_activity
WHERE backend_type = 'client backend'
  AND xact_start IS NOT NULL
  AND pid <> pg_backend_pid()
ORDER BY xact_start
LIMIT 5;
```

A role without `pg_read_all_stats` sees no times for the sessions of other roles. `idle_in_transaction_session_timeout` ends a transaction that waits for its client. It does not end a statement that still runs; `statement_timeout` of the role that sends it does.

## Storage Parameters of a Table

The storage parameters of a table, as the server holds them:

```sql
SELECT c.relname, c.reloptions
FROM pg_class AS c
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'perennial' AND c.relname = 'perennial_attempt_queue';
```

## Things to Avoid

- Do not run `VACUUM FULL` on a live Perennial database. It takes an `ACCESS EXCLUSIVE` lock and blocks claims and ends for its duration.
- Do not disable autovacuum to reduce load. Dead rows then accumulate in the pages that the claim path reads.
