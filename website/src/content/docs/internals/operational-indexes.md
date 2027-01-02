---
title: Operational Indexes
section: shared
summary: Which indexes the fact tables carry, how leaf partitions get them, and how to add an index for a query of your own.
related: [database-schema, performance, ../operations/autovacuum-tuning]
tags: [internals, indexes, postgres, performance, partitions]
---

# Operational Indexes

The 13 fact tables hold the history of runs. Perennial defines their indexes on the table. A new leaf partition gets the same indexes when it is attached. An index for a query of your application is yours to create.

## Partition Layout

Each fact table is partitioned in two levels:

| Level | Relation name | Partitioned by |
|-------|---------------|----------------|
| Table | `perennial_<table>` | `LIST (retention_class_id)` |
| Class partition | `perennial_<table>_c<class id>` | `RANGE` of the id column (a UUIDv7). A class that keeps data forever has one plain table here, and no leaf below it |
| Leaf | `perennial_<table>_c<class id>_<YYYYMMDD>` | One leaf for each window of `leaf_days` days |

`<YYYYMMDD>` is the first day of the window. A period class has windows of `max(1, ceil(period_days / 16))` days, aligned to 1970-01-01 UTC. The class table is `perennial_retention_classes`. See [Database Schema](/perennial/internals/database-schema/#perennial_retention_classes).

The default retention of a definition is 7 days in all three clients (`default_retention` of `Definitions`). That class has one-day leaves.

The partition manager creates each leaf as a plain table, adds its range `CHECK`, and attaches it. The attach gives the leaf the indexes of its class partition.

## Shipped Indexes

Run this query to list the indexes of one fact table and of one of its leaves:

```sql
SELECT tablename, indexname
FROM pg_indexes
WHERE schemaname = 'perennial'
  AND tablename IN ('perennial_task_runs', 'perennial_task_runs_c15_20261218')
ORDER BY tablename, indexname;
```

```text
           tablename           |                       indexname                        
-------------------------------+--------------------------------------------------------
 perennial_task_runs             | perennial_task_runs_fires
 perennial_task_runs             | perennial_task_runs_pkey
 perennial_task_runs             | perennial_task_runs_reruns
 perennial_task_runs_c15_20261218 | perennial_task_runs_c15_20261218_pkey
 perennial_task_runs_c15_20261218 | perennial_task_runs_c15_20261218_rerun_of_task_run_id_idx
 perennial_task_runs_c15_20261218 | perennial_task_runs_c15_20261218_schedule_name_id_id_idx
(6 rows)
```

A leaf index has the name `<leaf>_<columns>_idx`.

The shipped indexes of every table, with their columns and predicates, are in [Database Schema](/perennial/internals/database-schema/#task-run-facts). Perennial owns them.

## Add an Index for Your Own Query

Add an index only for a query that your application runs. This query reads task runs of one task name in id order:

```sql
SELECT id, task_name_id
FROM perennial.perennial_task_runs
WHERE task_name_id = 1
ORDER BY id DESC
LIMIT 20;
```

An index on a class partition covers each leaf of the class and each leaf that is attached later.

PostgreSQL builds an index on a partitioned table in one transaction, so the build blocks writes to every leaf for its duration. To build with no write block, build the index on each leaf with `CONCURRENTLY`, then attach the leaf indexes:

```sql
CREATE INDEX perennial_task_runs_c15_task_name_idx
ON ONLY perennial.perennial_task_runs_c15 (task_name_id, id);

CREATE INDEX CONCURRENTLY perennial_task_runs_c15_20261218_task_name_idx
ON perennial.perennial_task_runs_c15_20261218 (task_name_id, id);
-- the same statement for each other leaf of the class

ALTER INDEX perennial.perennial_task_runs_c15_task_name_idx
ATTACH PARTITION perennial.perennial_task_runs_c15_20261218_task_name_idx;
-- the same statement for each other leaf index

SELECT indexrelid::regclass AS index, indisvalid
FROM pg_index
WHERE indexrelid = 'perennial.perennial_task_runs_c15_task_name_idx'::regclass;
```

The query shows `indisvalid = f` after the `ONLY` statement and after each attach, except the last. It shows `t` after the last attach of a class with three leaves:

```text
                   index                    | indisvalid 
--------------------------------------------+------------
 perennial.perennial_task_runs_c15_task_name_idx | t
(1 row)
```

After the build, attach a new plain leaf to the class partition. The leaf gets the index at the attach. This output lists the indexes of such a leaf:

```text
                       indexname                        
--------------------------------------------------------
 perennial_task_runs_c15_20261221_pkey
 perennial_task_runs_c15_20261221_rerun_of_task_run_id_idx
 perennial_task_runs_c15_20261221_schedule_name_id_id_idx
 perennial_task_runs_c15_20261221_task_name_id_id_idx
(4 rows)
```

- Create the index on the class partition with `ONLY`. This creates an invalid index and takes no long lock.
- Create the index on each existing leaf with `CREATE INDEX CONCURRENTLY`.
- Attach each leaf index with `ALTER INDEX ... ATTACH PARTITION`. The index of the class partition becomes valid when the last leaf index is attached.
- A leaf that is attached later gets the index at its attach.
- Keep each index name within the PostgreSQL limit of 63 bytes.
- For a class that keeps data forever, the class partition is the leaf. It is a plain table. Run `CREATE INDEX CONCURRENTLY` on it directly. `CREATE INDEX ... ON ONLY` on a plain table builds the whole index and blocks writes.

## Write Cost

Each fact row is inserted once. The two published-value tables are written again at each publish (an upsert). Rows of `perennial_workflow_runs`, `perennial_workflow_run_steps` and `perennial_workflow_run_signals` are also updated: an extra index on a column that an update changes makes that update a non-HOT update. Each extra index adds one index entry to each insert, and build and storage cost to each leaf. The live tables are not partitioned and are not in this page.

Start from the query shape. Confirm the plan with `EXPLAIN (ANALYZE, BUFFERS)`.

## Invalid Indexes

`CREATE INDEX CONCURRENTLY` cannot run in a transaction block. A failed build leaves an invalid index. Find invalid indexes with:

```sql
SELECT indexrelid::regclass
FROM pg_index
WHERE NOT indisvalid;
```

Drop the invalid index with `DROP INDEX CONCURRENTLY`, then build it again.

## Ownership

Perennial owns the indexes that its table definitions declare. Your application owns every other index. The purge of a pinned range builds and drops its own indexes on a leaf, named `<leaf>_purge_*`. They are owned by Perennial. Retention drops whole leaves, and a leaf drop drops each index on it.
