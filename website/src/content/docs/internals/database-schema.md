---
title: Database Schema
section: shared
summary: The PostgreSQL schema of Perennial - the install, the table groups, the partitioned fact tables, retention, the notices and the locks. The table reference is generated from the installed schema.
related: [performance, operational-indexes, serialization, ../concepts/architecture]
tags: [internals, database, schema, PostgreSQL, partitions, retention]
---

The schema is one baseline. It has no migration history before it. All objects live in the PostgreSQL schema `perennial`.

The columns, types and indexes in the [table reference](#table-groups) are read from the baseline SQL files (`core/store/baseline/`). The text in the Meaning column is the comment of the baseline SQL.

Code values are `smallint` codes. A CHECK constraint fixes each closed set. The Meaning column lists the codes.

## Schema Creation

A worker installs the schema when it connects. A producer (an app handle with no worker) installs nothing: it admits the client family and the chain of the database. The install is one transaction. It applies the files of `core/store/baseline/` in name order, the bookkeeping row of version 2 and the client family row.

| File | Holds |
|------|-------|
| `0000_bookkeeping.sql` | The migration chain, the client family, the replication wait helper, the installation identity |
| `0001_schema.sql` | The tables, the indexes, the sequences and the CHECK constraints |
| `0002_row_rules.sql` | Generated. For each table of `0001_schema.sql` that has a CHECK constraint, it puts the CHECK constraints of the table into two functions, and the table keeps one CHECK that calls the first ([Rules of the Schema](#rules-of-the-schema)) |
| `0003_bookkeeping_helpers.sql` | The owed-notice functions |
| `0004_task_functions.sql` | The functions of task runs: attempts, claims, ends, limits |
| `0005_workflow_functions.sql` | The functions of workflow runs: wake-ups, steps, signals, quarantine |

The install reads the state of the database first and takes no lock when the schema is current. Then it follows this rule:

| State of the schema `perennial` | Result |
|-------------------------------|--------|
| Missing, or empty | The install runs |
| Holds this build chain and the client family of the build | Nothing is installed |
| Holds this build chain and newer rows that admit this build | Nothing is installed. A row admits a build when `min_compatible_version` is at most the version of the build |
| Holds a prefix of this build chain | Each later migration runs in a transaction of its own. A migration that raises `min_compatible_version` above the schema version of a live worker is refused |
| Any other state | The install writes nothing and is refused |

The refusals are:

| Reason code | Cause |
|-------------|-------|
| `DATABASE_SCHEMA_NEWER_THAN_CLIENT` | A stored row is above this build and its `min_compatible_version` is above the version of the build |
| `DATABASE_SCHEMA_OBJECT_MISSING` | A process that installs nothing (a producer) meets a database with no schema, or with a missing schema object |
| `DATABASE_SCHEMA_OLDER_THAN_CLIENT` | A process that installs nothing (a producer) meets a database whose schema is older than the build |
| `DATABASE_SCHEMA_NOT_OWN_CHAIN` | The schema exists and holds no chain of this build: no chain table, other versions, or no client family row |
| `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH` | An older release installed the schema, and this build has no migration from its version. Use a new database. Or stop every process of the old release and drop the schema with `DROP SCHEMA perennial CASCADE`, which deletes every run, result and schedule in it. Then start a worker of this release |
| `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT` | The checksum of a stored row differs from the text of the build |
| `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS` | A migration needs a newer schema version than a live worker has. Stop the named workers, then install again |
| `DATABASE_OF_OTHER_CLIENT_FAMILY` | The database was installed by another client family |
| `DATABASE_SERVER_VERSION_UNSUPPORTED` | The PostgreSQL server is older than the minimum supported version, PostgreSQL 16 (`server_version_num` below `160000`). The install reads the server version before it writes anything |

A deadlock or a lock timeout during the install is tried again, with a jittered backoff.

This query reads the chain of a database that a worker installed:

```sql
SELECT version, description, min_compatible_version FROM perennial.perennial_migrations;
```

```text
 version |   description   | min_compatible_version 
---------+-----------------+------------------------
       2 | baseline schema |                      2
(1 row)
```

`checksum` is the SHA-384 of the text of the baseline. `execution_time` is its run time in nanoseconds.

A restored copy of a database has the installation id of the original. `perennial installation reset <app> --current <uuid>` writes a new id.

## Rules of the Schema

- These columns have a default: `perennial_run_limits.scope` (`1`), `perennial_cluster_settings.suspected_tasks` (`1`), `perennial_attempt_queue.failed_begins` (`0`), `perennial_workflow_run_steps.recorded_at` (`now()`), and in `perennial_task_names` the columns `placement` (`1`), `tests_owed`, `tests_open`, `incident_streak` and `runs_without_crash` (`0`). No other column has one. An insert of the engine names every other column that has a value, including the trace identity columns, and names `recorded_at` too.
- A closed set is a `smallint` code with a CHECK of its codes. The codes are contiguous, except `ended_how` of `perennial_task_run_ends`.
- Each table of `0001_schema.sql` that has a CHECK constraint holds its CHECK constraints as the rules of two functions, `<table>_row_rules` and `<table>_refuse_row`. The three bookkeeping tables of `0000_bookkeeping.sql` keep their CHECK constraints as they are. PostgreSQL reads the stored text of every CHECK of a table again in each statement that writes the table, and it keeps the planned expressions of a function for the session. Such a table has one CHECK, `<table>_row_rules`, which calls the first function with the columns that a rule reads. That function tests all rules at once. For `perennial_task_runs` and `perennial_attempt_queue` it has short tests before that, for the rows that the engine writes most: the task run and the queue entry of a send of an app and of a workflow step, and the entry after its first claim and its begin. A row that passes a short test breaks no rule of the table, and every other row goes on to the test of all rules. The function gives a row that breaks a rule to `<table>_refuse_row`, so a session that writes only valid rows does not load the texts of the refusals. The second function refuses the row with SQLSTATE `23514` and the name of the constraint of that rule in `0001_schema.sql`; where a row breaks more than one rule, it names the first in the byte order of the names, as PostgreSQL does for the CHECKs of a table. The table reference counts these rules as the CHECK constraints of the table.
- A foreign key exists only between registry tables. Live tables and fact tables hold references by construction, so the hot paths pay for no foreign key check.
- Columns are ordered from the widest alignment to the narrowest. A column that a later build added follows the columns before it, so a row can have padding.
- A function binds `search_path` to `perennial, pg_temp`, or it binds no search path. A function that binds none names each object of the schema with `perennial.` and each built-in function with `pg_catalog.`, so an object of the same name in another schema of the session does not take its place. These functions bind none: the ones that the planner inlines, the helpers `perennial_owe_notice`, `perennial_owe_permit_notice`, `perennial_task_fact_leaf_name` and `perennial_workflow_fact_leaf_name`, and the `<table>_row_rules` and `<table>_refuse_row` functions.
- Every statement reads time through `perennial_now()` and `perennial_clock_timestamp()`.
- The run-locked time: an operation that takes the lock of a workflow run reads its time with `perennial_clock_timestamp()` after it holds the lock, once, and writes it in every row. The times of one run follow the order in which its writers held the lock.
- A partial index predicate never names `state`. It names a column that a CHECK constraint fills in the indexed states only.

## Stored Values

Every user value column holds bytes. The first byte is the codec header. See [Serialization](/perennial/internals/serialization/).

| Bound | Value |
|-------|-------|
| Stored value (input, output, signal payload, published value): schema ceiling | 267,386,880 bytes (255 MiB) |
| Stored value: writer limit | The cluster setting `stored_value_limit`: 8,388,608 bytes (8 MiB) by default (1 KiB to 255 MiB), or the largest storable value. A writer refuses a larger value |
| Engine wrapper columns (error data, envelopes, caller command payloads) | The value bound plus 1,048,576 bytes |
| Idempotency key text, plain / stored | 255 / 1,024 bytes |
| Signal match key text, plain / stored | 255 / 1,024 bytes |
| One output chunk | 65,536 bytes (65,537 stored) |
| Trace carrier | 4,096 bytes |
| Operator reason | 1,024 bytes |
| Hooks for one subject | 8 |
| Members of one wait | 10,000 |
| `max_open` of a run limit | 10,000 |
| Items of one batch | 1,000 |

Source: the header of `0001_schema.sql` and `core/model/src/core/defaults.rs`.

## Live Tables and Fact Tables

The schema has two kinds of table.

- Live tables hold work in flight: queue entries, limit places, waits, inbox items, worker rows. A row is small. It changes and it is deleted when the work ends.
- Fact tables hold what happened: runs, ends, steps, outcomes, signals, wake-ups, events. A fact row is written once and kept for its retention period. There are 14 fact tables, 6 for task runs and 8 for workflow runs.

A fact table is partitioned by `LIST (retention_class_id)`, then by `RANGE` of its UUIDv7 id:

| Level | Relation | Example |
|-------|----------|---------|
| Table | `perennial_<table>` | `perennial_task_runs` |
| Class partition | `perennial_<table>_c<class id>` | `perennial_task_runs_c15` |
| Leaf | `perennial_<table>_c<class id>_<YYYYMMDD>` | `perennial_task_runs_c15_20261218` |

A retention class names a family (`1` task, `2` workflow) and a period in whole days, or forever. A period class has leaves of `max(1, ceil(period_days / 16))` days, aligned to 1970-01-01 UTC. A forever class has one leaf. The period is 1 to 18,250 days. The class gives its own id: `1` and `2` for the forever class of the tasks and of the workflows, and `2 × days + family` for a period up to 16,000 days. A longer period takes the next free id from 32,003 on.

A record of a range with no open run lives at least its period. It lives at most its period plus the width of one leaf, plus the 5 minutes that a range waits before it closes, plus the time to the next partition pass. An open run pins its range. The purge pass deletes the ended runs of a pinned range row by row, one period after their end. A workflow run owns its step task runs and its hook task runs. They take the retention class of the root workflow run.

The partition manager creates each leaf ahead of time (3 leaf widths ahead) as a plain table, adds its range CHECK, attaches it, and drops the range CHECK again in the same transaction. The CHECK lets the attach skip its scan of the leaf; after the attach the partition bound holds the range, and a row outside it is refused as before. It creates a class partition in the same way: a plain table, then an attach. A plain table attach holds only a `SHARE UPDATE EXCLUSIVE` lock, so no send and no start waits for it. A drop uses `DETACH PARTITION ... CONCURRENTLY`. At that detach PostgreSQL adds a CHECK with the partition constraint to the leaf, so an attach of the same leaf (when the drop pass finds live work in the range) reads no row of it. When the clock of the server jumps ahead and is set back, the next partition pass opens the ranges again that closed before their end.

A transaction that reads a run in more than one statement holds the run leaf with `perennial_hold_leaf`. The drop of the id range waits for the end of that transaction.

`perennial_partition_ranges` records each id range. A range has these states:

| State | Meaning |
|-------|---------|
| 1 | Open |
| 2 | Closed: no live work can write into the range |
| 3 | Detaching |
| 4 | Dropped. The row stays |
| 5 | Pinned: the range admits no new work and the purge pass deletes its rows |

A run belongs to the range of the time of its call. The relay applies a held call or an outbox call after the commit, and that can be days later. For such a run the relay opens a closed range again (state 1), or it makes a range that does not exist because no worker ran on that day. The range closes again when no run of it is open. A range that a purge marked (`purged_at`), or that is detaching or dropped, stays as it is: the call is refused with `ID_RANGE_CLOSED`.

A worker registers the effective retention class of each definition. A definition that names none uses `default_retention` (7 days), so it has the 7-day class:

```sql
SELECT * FROM perennial.perennial_retention_classes;
```

```text
 retention_class_id | family | kind | period_days | leaf_days 
--------------------+--------+------+-------------+-----------
                 15 |      1 |    1 |           7 |         1
(1 row)
```

## Retention

| Data | Mechanism | Setting |
|------|-----------|---------|
| Fact rows | Leaf drop at the end of the retention class window | The `Retention` of the definition |
| Feed leaves | Leaf drop when each reader passed it, or its lag bound passed, and after 7 days at the earliest | The `max_lag` of each reader |
| Worker snapshots (`perennial_worker_states`) | Row delete by a sweep | `Cluster(worker_snapshots=)`, 7 days by default |
| Child process incidents | Row delete by a sweep | `Cluster(incident_records=)`, 30 days by default |
| Caller commands and operator commands | Row delete by a sweep. `perennial_sweep_marks` records how far each sweep deleted | `Cluster(repeat_records=)`, 1 day by default |
| Refused schedule fires | Row delete by a sweep | 30 days |
| Idempotency keys (`perennial_idempotency_keys`) of ended runs | Row delete by a sweep, after the keep window of the key and then the window of the repeat records | The keep window of the key, and `Cluster(repeat_records=)`. A key that is kept forever is not deleted |
| Graph shapes (`perennial_graph_shapes`) | Row delete by a sweep, when no workflow run names the shape | None |

Each sweep deletes the oldest rows first in bounded batches.

## Table Groups

The tables are in groups. Each table lists its columns in storage order.

### Bookkeeping

Tables of the install and of the notifications.

#### `perennial_migrations`

One row for each applied migration version. The installer writes the row in the transaction of the version. `min_compatible_version` is the oldest build version that works on a database that holds the row.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `version` | `bigint` | no |  |
| `description` | `text` | no |  |
| `installed_on` | `timestamp with time zone` | no |  |
| `checksum` | `bytea` | no |  |
| `execution_time` | `bigint` | no |  |
| `min_compatible_version` | `bigint` | no |  |

#### `perennial_client_family`

The client library that installed the database. At most one row. A handle writes only into a database of its own family: `PYTHON`, `RUST` or `TYPESCRIPT`.

CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `only_row` | `boolean` | no |  |
| `family` | `text` | no |  |
| `recorded_at` | `timestamp with time zone` | no |  |

#### `perennial_installation`

The identity of this database. Exactly one row. It tells a database from a restored copy of it.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `only_row` | `boolean` | no |  |
| `installation_id` | `uuid` | no |  |
| `recorded_at` | `timestamp with time zone` | no |  |

#### `perennial_notice_outbox`

`UNLOGGED`. The notices that committed writes owe. A drain sends them after the commit. See [Notifications](#notifications).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `id` | `bigint` | no |  |
| `channel` | `text` | no |  |
| `payload` | `text` | no |  |

#### `perennial_notice_overflow`

`UNLOGGED`. A row for each channel whose notice was not stored because the outbox was at its bound. A drain sends one empty (gap) notice on each channel that has a row.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `channel` | `text` | no |  |

#### `perennial_sweep_marks`

How far each sweep of the side records of a request has deleted. One row for each record kind.

CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `deleted_below` | `timestamp with time zone` | no |  |
| `record_kind` | `smallint` | no | 1 applied caller commands, 2 operator commands |

#### `perennial_retention_clock`

The time that retention counts. One row. Each purge pass and each drop pass writes it, and each cutoff of retention follows from it.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `seen_at` | `timestamp with time zone` | no | The server time of the last pass. It goes back with the clock |
| `trusted_for` | `interval` | no | The longest time between two passes that counts as time |
| `last_gap` | `interval` | no | The time between the last two passes. Below zero when the clock stepped back |

#### `perennial_retention_clock_gaps`

One gap between two passes that retention does not count: the server clock stepped ahead, or no worker ran. The row is deleted when it moves no cutoff any more.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `ended_at` | `timestamp with time zone` | no | The server time of the pass that found the gap |
| `length` | `interval` | no |  |

### Registries

Small tables that registration writes. A write that decides something reads these rows in its own statement, never from a process cache. A send reads one digest of them in place of the rows: `perennial_registry_digest()` covers each row and column from which a send takes an id or an option, and the last step of each registration stores it in `perennial_cluster_settings.registry_digest`. A send writes the ids that its process read with a digest, and nothing when the registry has another digest. Two equal digests mean equal rows, so an id never means another task, also after a failover that lost a registration. Only a registration may change these rows: it also gives each route the priority that its sends need. After a change by hand, the clients send with the ids and the options of before.

#### `perennial_queues`

One queue: its name, its default priority and the kind of its cap.

CHECK constraints: 3.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `queue_id` | `smallint` | no |  |
| `priority` | `smallint` | no | queue priority; lower is claimed first |
| `permit_cap_kind` | `smallint` | no | 1 uncapped, 2 capped (a capped queue has one queue permit pool) |
| `name` | `text` | no |  |

Indexes:

- `perennial_queues_name_key`: unique `(name)`

#### `perennial_task_names`

One registered task name with its kind, its stored options and, for a queued task, its declared execution mode and its queue. The newest registration wins. A writer of a task run reads the route and the options from this row. A send takes them from its process, while the registry has the digest that they were read with.

CHECK constraints: 6.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `task_name_id` | `integer` | no |  |
| `options_id` | `integer` | no | the stored options of the newest registration (timeout, cancel grace, retry policy; perennial_task_options) |
| `registered_by` | `integer` | no | the worker that wrote the row (perennial_workers.worker_id) |
| `run_limit_id` | `integer` | yes | the run limit that the task names (perennial_run_limits) |
| `queue_id` | `smallint` | yes | kind 1: the queue of the newest registration |
| `kind` | `smallint` | no | 1 queued task (a queue and a mode), 2 database step task |
| `execution_mode` | `smallint` | yes | kind 1: the declared mode: 1 isolated, 2 shared async, 3 shared thread |
| `run_limit_scope` | `smallint` | yes | with run_limit_id: 1 one key for the whole limit, 2 the value of one top-level field of the input; 3 the creating run (the key is the id of the run that created the limited run, computed by the engine). Always the scope of the limit (perennial_run_limits.scope): the composite key of the limit refuses another, and so does the registration. The column is a copy that the send, start and step statements read from the binding row without a join |
| `name` | `text` | no |  |
| `retention_class_id` | `smallint` | yes | kind 1: the task's registered retention class (its own value, or the app's default_retention as registered); kind 2: NULL |
| `placement` | `smallint` | no | 1 shares a process; 2 on test: the next tests_owed attempts run alone; 3 runs alone, found as a culprit; 4 runs alone, by an operator |
| `tests_owed` | `smallint` | no | placement 2: the attempts that still have to be sent alone |
| `tests_open` | `integer` | no | the live queue entries of the task with sent_alone |
| `incident_streak` | `smallint` | no | the incidents that the task stood in since it last proved itself, counted up to 6 |
| `runs_without_crash` | `smallint` | no | placement 3: the attempts alone in sequence that ended no process |
| `found_by` | `smallint` | yes | placement 3: 1 it crashed alone, 2 it blocked the event loop, 3 its body was stuck, 4 it passed the memory limit of its child alone |
| `found_in_task_run_id` | `uuid` | yes | placement 3: the task run that proved it |
| `placed_at` | `timestamp with time zone` | yes | placements 2, 3 and 4: since when |
| `placed_reason` | `text` | yes | placement 4: the reason of the operator |

Foreign keys: `FOREIGN KEY (options_id) REFERENCES perennial.perennial_task_options(options_id)`; `FOREIGN KEY (queue_id) REFERENCES perennial.perennial_queues(queue_id)`; `FOREIGN KEY (registered_by) REFERENCES perennial.perennial_workers(worker_id)`; `FOREIGN KEY (run_limit_id, run_limit_scope) REFERENCES perennial.perennial_run_limits(run_limit_id, scope)`.

Indexes:

- `perennial_task_names_name_key`: unique `(name)`

#### `perennial_task_options`

The stored options of a task (timeout, cancel grace, retry policy). One row for each distinct value.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `options_id` | `integer` | no |  |
| `options_digest` | `uuid` | no | 128-bit digest of the encoded options |
| `options` | `bytea` | no |  |

Indexes:

- `perennial_task_options_digest_key`: unique `(options_digest)`

#### `perennial_workflows`

One workflow name and its form: graph or durable function.

CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_id` | `integer` | no |  |
| `form` | `smallint` | no | 1 graph, 2 durable function |
| `name` | `text` | no |  |

Indexes:

- `perennial_workflows_name_key`: unique `(name)`

#### `perennial_workflow_versions`

One workflow version (name and version). A version is immutable. It holds the execution mode of its wake-ups and its definition lists.

CHECK constraints: 7.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_version_id` | `integer` | no |  |
| `workflow_id` | `integer` | no |  |
| `run_deadline_length` | `interval` | yes | run deadline kind 1: the workflow run deadline is the run's due time plus this length |
| `run_limit_id` | `integer` | yes | the run limit that the workflow names (perennial_run_limits) |
| `wake_up_queue_id` | `smallint` | no | the queue of the wake-ups, for both forms |
| `wake_up_priority` | `smallint` | no | orders wake-ups in the claim |
| `version` | `smallint` | no |  |
| `execution_mode` | `smallint` | no | the declared mode of the wake-ups: 1 isolated, 2 shared async, 3 shared thread |
| `run_limit_scope` | `smallint` | yes | with run_limit_id: 1 one key for the whole limit, 2 the value of one top-level field of the input; 3 the creating run. Always the scope of the limit (perennial_run_limits.scope), as for a task name (the composite key of the limit refuses another) |
| `run_deadline_kind` | `smallint` | no | the run deadline of the definition: 1 after a length, 2 none. A run that the engine starts (a child, a hook workflow run) and a start with no deadline of its own take it. Part of the version's definition |
| `hook_target_ids` | `integer[]` | yes | the run hooks of the version: one hook target per hook (perennial_hook_targets: a task with its written deadline, or a workflow), in hook index order (1 to HOOKS_PER_SUBJECT_MAXIMUM); NULL: no run hook. A version is immutable, so a change of run hooks is a new version |
| `signal_name_ids` | `integer[]` | yes | the signals that the version accepts (perennial_signal_names), ascending: its declared signals (at most 1,000, the maximum of a version's definition list) and, for a durable function, the end request; NULL: no signal. Written once with the version; a registration that names other signals for it is refused. A version move of a run that buffers a signal that the new version does not accept is refused |
| `registered_at` | `timestamp with time zone` | no | perennial_now() of the registration that wrote the version; never changed (no default: every insert names the value) |
| `retention_class_id` | `smallint` | no | the version's registered retention class (its own value, or the app's default_retention as registered) |

Foreign keys: `FOREIGN KEY (run_limit_id, run_limit_scope) REFERENCES perennial.perennial_run_limits(run_limit_id, scope)`; `FOREIGN KEY (wake_up_queue_id) REFERENCES perennial.perennial_queues(queue_id)`; `FOREIGN KEY (workflow_id) REFERENCES perennial.perennial_workflows(workflow_id)`.

Indexes:

- `perennial_workflow_versions_identity`: unique `(workflow_id, version)`

#### `perennial_workflow_version_waits`

One wait edge of a workflow version, written once with the version.

CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_version_id` | `integer` | no |  |
| `target_id` | `integer` | no | target_kind 1: task_name_id; 2: workflow_id |
| `edge_kind` | `smallint` | no | 1 an entry of step_definitions: the run creates the target run and waits for it; 2 an entry of observed_definitions: the run reads or waits on a run that it did not create |
| `target_kind` | `smallint` | no | 1 a task name, 2 a workflow |
| `lowest_target_version` | `smallint` | yes | edge kind 1 to a workflow only: the newest version of the target at this version's registration (1: it had none then) |

Foreign keys: `FOREIGN KEY (workflow_version_id) REFERENCES perennial.perennial_workflow_versions(workflow_version_id)`.

#### `perennial_hook_targets`

One hook target: a queued task or a workflow version that runs when a step or a run ends. Rows are never changed or deleted.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `hook_target_id` | `integer` | no |  |
| `task_name_id` | `integer` | yes | kind 1 |
| `workflow_version_id` | `integer` | yes | kind 2 |
| `deadline_length` | `interval` | yes | deadline kind 1: the hook task run's deadline is its subject's end time plus this length |
| `kind` | `smallint` | no | 1 a queued task, 2 a workflow version |
| `deadline_kind` | `smallint` | yes | kind 1: 1 after a length (`EndHook.task(target, start_within=)`), 2 none |

Foreign keys: `FOREIGN KEY (task_name_id) REFERENCES perennial.perennial_task_names(task_name_id)`; `FOREIGN KEY (workflow_version_id) REFERENCES perennial.perennial_workflow_versions(workflow_version_id)`.

Indexes:

- `perennial_hook_targets_identity`: CREATE UNIQUE INDEX perennial_hook_targets_identity ON perennial.perennial_hook_targets USING btree (kind, task_name_id, workflow_version_id, deadline_kind, deadline_length) NULLS NOT DISTINCT

#### `perennial_run_limits`

One declared run limit with its `max_open`. A run limit bounds the open runs for one limit key.

CHECK constraints: 8.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `run_limit_id` | `integer` | no |  |
| `max_open` | `integer` | no | the most limited runs of one key that hold a place at once |
| `place_reuse_after` | `interval` | yes | NULL: a place is free again at its holder's end; else this length after the point that place_reuse_from names, and not before its holder's end; a holder that ends before it may use its place leaves the place free from that same time |
| `when_full` | `smallint` | no | 1 WAIT, 2 REFUSE |
| `name` | `text` | no |  |
| `key_field` | `text` | yes | the top-level input field that keys the limit (a binding of scope 2 reads its value); NULL: no field keys the limit. Part of the limit's definition: a registration that finds another value is refused (RUN_LIMIT_DEFINITION_CONFLICT). A caller of list_runs gives the key value only; the core makes the key digest from this field |
| `scope` | `smallint` | no | the keying scope of the limit, one for every binding of it: 1 one key for the whole limit, 2 the value of the key field, 3 the creating run. Part of the limit's definition: a registration that finds another value is refused (RUN_LIMIT_DEFINITION_CONFLICT), and so is a binding of another scope. The default is for a row inserted by hand; the registration writes it |
| `initial_max_open` | `integer` | no | the value of max_open that the first registration wrote: the seed of the limit. Written once and never changed (set_max_open changes max_open only), so every reader of the limit sees the one seed. It has no default: every writer of a row names the seed |
| `place_reuse_from` | `smallint` | yes | the point from which place_reuse_after counts: 1 the take of the place (a rate), 2 the end of its holder (a gap); NULL exactly when place_reuse_after is |

Indexes:

- `perennial_run_limits_id_scope_key`: unique `(run_limit_id, scope)`
- `perennial_run_limits_name_key`: unique `(name)`

#### `perennial_claim_routes`

One claim route: the unit of one claim scan. A route is a queue and an execution mode for attempts, and a queue, a workflow version and an execution mode for wake-ups. A worker claims a route only into seats of its mode.

CHECK constraints: 3.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `route_id` | `integer` | no |  |
| `workflow_version_id` | `integer` | yes | wake-up routes only |
| `queue_id` | `smallint` | no |  |
| `kind` | `smallint` | no | 1 attempt, 2 wake-up |
| `execution_mode` | `smallint` | no | 1 isolated, 2 shared async, 3 shared thread |

Foreign keys: `FOREIGN KEY (queue_id) REFERENCES perennial.perennial_queues(queue_id)`; `FOREIGN KEY (workflow_version_id) REFERENCES perennial.perennial_workflow_versions(workflow_version_id)`.

Indexes:

- `perennial_claim_routes_attempt_identity`: unique `(queue_id, execution_mode)` where `(kind = 1)`
- `perennial_claim_routes_wake_up_identity`: unique `(queue_id, workflow_version_id, execution_mode)` where `(kind = 2)`

#### `perennial_route_priorities`

The priorities present on a claim route. The claim reads these rows instead of probing the claim index. Each registration gives the route of every registered task the priority of its queue, so a send with that priority looks for no row.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `route_id` | `integer` | no |  |
| `priority` | `smallint` | no |  |

Foreign keys: `FOREIGN KEY (route_id) REFERENCES perennial.perennial_claim_routes(route_id)`.

#### `perennial_retention_classes`

One retention class: how long the facts of one family are kept. Its id is the first partition key of every fact table.

CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `retention_class_id` | `smallint` | no |  |
| `family` | `smallint` | no | 1 task (plain task runs), 2 workflow (workflow runs and all they own) |
| `kind` | `smallint` | no | 1 a period of whole days, 2 forever |
| `period_days` | `smallint` | yes | set exactly for kind 1 |
| `leaf_days` | `smallint` | yes | kind 1: the width of one leaf in days, greatest(1, ceil(period_days / 16)) |

Indexes:

- `perennial_retention_classes_identity`: CREATE UNIQUE INDEX perennial_retention_classes_identity ON perennial.perennial_retention_classes USING btree (family, period_days) NULLS NOT DISTINCT

#### `perennial_error_codes`

One error code text. The engine writes the public names of its own codes. The codes that the app declares are registered beside them.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `error_code_id` | `integer` | no |  |
| `code` | `text` | no |  |

Indexes:

- `perennial_error_codes_code_key`: unique `(code)`

#### `perennial_signal_names`

One signal name of a durable function workflow, with its buffer limit and its match key rule.

CHECK constraints: 3.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `signal_name_id` | `integer` | no |  |
| `workflow_id` | `integer` | no |  |
| `buffer_limit` | `integer` | no | buffered signals of this name per workflow run; 1 for the reserved name of the end request |
| `match_key_rule` | `smallint` | no | whether each send and each wait gives a match key: 1 no, 2 yes |
| `name` | `text` | no |  |

Foreign keys: `FOREIGN KEY (workflow_id) REFERENCES perennial.perennial_workflows(workflow_id)`.

Indexes:

- `perennial_signal_names_identity`: unique `(workflow_id, name)`

#### `perennial_value_names`

One published value name of a workflow or of a task.

CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `value_name_id` | `integer` | no |  |
| `workflow_id` | `integer` | yes | owner kind 2 |
| `task_name_id` | `integer` | yes | owner kind 1 |
| `owner_kind` | `smallint` | no | 1 a task, 2 a workflow |
| `name` | `text` | no |  |

Foreign keys: `FOREIGN KEY (task_name_id) REFERENCES perennial.perennial_task_names(task_name_id)`; `FOREIGN KEY (workflow_id) REFERENCES perennial.perennial_workflows(workflow_id)`.

Indexes:

- `perennial_value_names_identity`: CREATE UNIQUE INDEX perennial_value_names_identity ON perennial.perennial_value_names USING btree (owner_kind, workflow_id, task_name_id, name) NULLS NOT DISTINCT

#### `perennial_schedule_names`

One registered schedule name. No path deletes a row, so a run names the schedule of its fire after the app removed the schedule.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `schedule_name_id` | `integer` | no |  |
| `name` | `text` | no |  |

Indexes:

- `perennial_schedule_names_name`: unique `(name)`

#### `perennial_schedule_definitions`

One stored schedule definition. The code or data owns it. A row of the code belongs to one named schedule set, and a registration deletes only rows of its own set. The scheduler fires every row.

Fillfactor: 100. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `schedule_name_id` | `integer` | no |  |
| `command_id` | `uuid` | yes | owner 2: the create command row (kind 20) |
| `request_digest` | `uuid` | no | the digest of the target and the plain input |
| `created_at` | `timestamp with time zone` | no |  |
| `deadline_after` | `interval` | yes | task targets: the task run deadline after its fire time |
| `task_name_id` | `integer` | yes | target_kind 1 |
| `workflow_id` | `integer` | yes | target_kind 2: the workflow of the runs that a fire starts |
| `workflow_version` | `smallint` | yes | target_kind 2: the version that every fire starts (the declared one) |
| `catch_up` | `integer` | no | the newest missed fire times that a fire sends (>= 1) |
| `priority` | `smallint` | yes | task targets: 1 to 100 |
| `retention_class_id` | `smallint` | no | the class of every run that a fire makes |
| `owner` | `smallint` | no | 1 the code, 2 data |
| `target_kind` | `smallint` | no | 1 a task, 2 a workflow |
| `input` | `bytea` | no | the encoded input of the target (the constant input) |
| `pattern` | `text` | no | the pattern, canonical JSON text; each cron expression of 255 bytes fits |
| `time_zone` | `text` | no | an IANA zone name |
| `schedule_set` | `text` | yes | owner 1: the name of the schedule set that owns the row |

Foreign keys: `FOREIGN KEY (retention_class_id) REFERENCES perennial.perennial_retention_classes(retention_class_id)`; `FOREIGN KEY (schedule_name_id) REFERENCES perennial.perennial_schedule_names(schedule_name_id)`; `FOREIGN KEY (task_name_id) REFERENCES perennial.perennial_task_names(task_name_id)`; `FOREIGN KEY (workflow_id) REFERENCES perennial.perennial_workflows(workflow_id)`.

#### `perennial_schedule_sets`

One schedule set that a worker registered, also a set with no schedule. A registration writes the row and the schedules of the set in one transaction. When the worker of `registered_by` is not live, a live worker with the set writes its schedules again. No path deletes a row.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `registered_by` | `integer` | no | the worker that wrote the set last |
| `name` | `text` | no | the name of the set (1 to 255 bytes) |

Foreign keys: `FOREIGN KEY (registered_by) REFERENCES perennial.perennial_workers(worker_id)`.

#### `perennial_graph_shapes`

One built graph. Every graph run with the same digest shares the row. Rows are immutable.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `shape_id` | `integer` | no |  |
| `shape_digest` | `uuid` | no |  |
| `created_at` | `timestamp with time zone` | no |  |
| `node_count` | `smallint` | no |  |
| `nodes` | `bytea` | no | per node: kind, the node id text (checked at the build), task name, route, priority, join rule, the node's hook list, the input sources, the match key digest of a signal-wait node,... |
| `edges` | `bytea` | no | successors per node with the edge tolerance |
| `policy` | `bytea` | no | the end join (members: node indexes, plain or outcome; the join kind; the quorum count) and the output node |

Indexes:

- `perennial_graph_shapes_digest_key`: unique `(shape_digest)`

#### `perennial_cluster_settings`

The settings that act on the whole cluster. One row. Each worker writes its declared values at registration, and the newest registration wins.

CHECK constraints: 7.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `registered_at` | `timestamp with time zone` | no |  |
| `stored_value_limit_kind` | `smallint` | no | 1 at most stored_value_limit bytes, 2 the largest storable value: STORED_VALUE_MAXIMUM of the build that reads the row |
| `stored_value_limit` | `bigint` | yes | set exactly with kind 1; bytes: the largest stored value that a writer accepts (1 KiB to STORED_VALUE_MAXIMUM); it acts at a write only |
| `registered_by` | `integer` | no | the worker that wrote the registry last: each write of a whole declaration writes this row. When that worker is not live, the newest live worker writes its declaration again |
| `cluster_cap` | `integer` | yes | the cluster cap in queue permits; NULL: no cluster cap |
| `worker_snapshot_days` | `smallint` | no | the window of perennial_worker_states |
| `incident_record_days` | `smallint` | no | the window of perennial_child_process_incidents |
| `request_record_days` | `smallint` | no | the window of every side record of a request: perennial_operator_commands, applied perennial_caller_commands and perennial_idempotency_keys whose keep window passed |
| `batches_at_once` | `integer` | no | 0 to 10,000 (`Cluster(batches_at_once=)`) |
| `registry_digest` | `uuid` | no | `perennial_registry_digest()` at the end of the last write of the registry. A send writes the ids that its process read with this digest, and nothing when the row holds another one |
| `suspected_tasks` | `smallint` | no | a task that stood in a child process incident: 1 its next attempts are tested alone, 2 it keeps sharing a process |

Foreign keys: `FOREIGN KEY (registered_by) REFERENCES perennial.perennial_workers(worker_id)`.

Indexes:

- `perennial_cluster_settings_one_row`: unique `((true))`

#### `perennial_queue_permit_pools`

The cap of one capped queue, or of the cluster, in queue permits.

CHECK constraints: 4.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `pool_id` | `smallint` | no |  |
| `permit_limit` | `integer` | no |  |
| `queue_id` | `smallint` | yes | kind 1 only |
| `kind` | `smallint` | no | 1 queue, 2 cluster |
| `stripe_count` | `smallint` | no |  |

Foreign keys: `FOREIGN KEY (queue_id) REFERENCES perennial.perennial_queues(queue_id)`.

Indexes:

- `perennial_queue_permit_pools_one_cluster`: unique `(kind)` where `(kind = 2)`
- `perennial_queue_permit_pools_one_per_queue`: unique `(queue_id)` where `(kind = 1)`

#### `perennial_queue_permit_stripes`

The counter stripes of one queue permit pool.

Fillfactor: 50. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `pool_id` | `smallint` | no |  |
| `stripe` | `smallint` | no |  |
| `capacity` | `integer` | no |  |
| `free` | `integer` | no |  |

Foreign keys: `FOREIGN KEY (pool_id) REFERENCES perennial.perennial_queue_permit_pools(pool_id)`.

### Workers



#### `perennial_workers`

One worker process. Rows are kept, because fact rows name `worker_id`. The reaper judges a worker by its beat counter and its death span, not by `alive_at`.

Fillfactor: 50. CHECK constraints: 18.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `worker_id` | `integer` | no |  |
| `beat_count` | `bigint` | no | the worker's own beat counter: each beat writes the next value of a counter in the worker's memory, so no value repeats after a lost commit; the reaper judges death by this count |
| `death_span` | `interval` | no | the time that `beat_count` may stand still before another worker declares this one dead: its own `self_stop_after` + `beat_interval` + the kill wait of its children + `liveness_margin`, written at its registration; each reaper counts it on its own monotonic clock |
| `settle_span` | `interval` | no | the time from the declaration of the death to the settlement of the begun work: a worker that still runs learns of its death at its next beat and then kills its children, so its own `beat_interval` + the kill wait of its children, written at its registration; each reaper counts it on its own monotonic clock, from its first read of the dead worker |
| `claim_lease` | `interval` | no | the time after which a wake-up that this worker claimed and never began goes back to waiting, counted from the later of the claim and the last beat (`alive_at`): the worker's own `claim_lease`, written at its registration |
| `booted_at` | `timestamp with time zone` | no |  |
| `alive_at` | `timestamp with time zone` | no | the database time of the last beat (display, and the lease of the claimed wake-ups; not used to judge death) |
| `dead_at` | `timestamp with time zone` | yes | written once, by the reaper, as greatest(perennial_now, alive_at) |
| `reaped_at` | `timestamp with time zone` | yes | written once, by a reaper that found no claimed or begun entry of this dead worker, as greatest(perennial_now, dead_at); after it no entry of the worker can exist |
| `drain_requested_at` | `timestamp with time zone` | yes | a drain request (`ops.drain_worker(worker, reason=)`; a "stop request" is the request to a running attempt); the beat returns it, and the worker runs the drain of SIGTERM |
| `drain_command_id` | `uuid` | yes | its operator command row (kind 13) |
| `pid` | `integer` | no |  |
| `hostname` | `text` | no |  |
| `process_name` | `text` | no |  |
| `capabilities` | `bytea` | no | registered task names, workflow versions, execution modes |
| `schema_version` | `bigint` | no | the schema version (the newest migration version) of the build that registered the worker; an installer refuses a migration whose min_compatible_version is above this value while the worker is live |
| `stopped_at` | `timestamp with time zone` | yes | written once, by the worker itself at the end of a clean drain, as greatest(perennial_now, alive_at), in one statement that matches only while the worker holds no claimed or begun entry; a stopped worker is not live, and the reaper never declares it dead |
| `beat_interval` | `interval` | yes | the settings that the worker started with: this column to `shared_thread_replaced_above_bytes`, written once by the registration, for the operator; no rule reads them; all NULL for the owner of the runs of a test runtime, which has no profile |
| `self_stop_after` | `interval` | yes | the worker stops itself after this time without a beat that arrived |
| `drain_timeout` | `interval` | yes | how long a stopping worker waits for its running work |
| `turn_linger` | `interval` | yes | with the next three: the limits of one workflow turn; NULL for an app with no workflow |
| `turn_time_slice` | `interval` | yes |  |
| `turn_time_limit` | `interval` | yes |  |
| `turn_crash_limit` | `smallint` | yes |  |
| `claims_past_seats` | `integer` | yes | the tasks that the worker claims past its free seats |
| `connections` | `integer` | yes | the most database connections of the worker process |
| `isolated_children` | `integer` | yes | the isolated children; NULL when the profile starts none |
| `isolated_connections` | `integer` | yes | the most database connections of one child |
| `isolated_replaced_after_tasks` | `integer` | yes | the tasks after which a child is replaced; NULL for no limit |
| `isolated_replaced_above_bytes` | `bigint` | yes | the memory at which a child is replaced; NULL for no limit |
| `shared_async_children` | `integer` | yes | the shared async children; NULL when the profile starts none |
| `shared_async_seats` | `integer` | yes | the seats of one child |
| `shared_async_connections` | `integer` | yes | the most database connections of one child |
| `shared_async_replaced_after_tasks` | `integer` | yes | the tasks after which a child is replaced; NULL for no limit |
| `shared_async_replaced_above_bytes` | `bigint` | yes | the memory at which a child is replaced; NULL for no limit |
| `shared_thread_children` | `integer` | yes | the shared thread children; NULL when the profile starts none |
| `shared_thread_seats` | `integer` | yes | the seats of one child |
| `shared_thread_connections` | `integer` | yes | the most database connections of one child |
| `shared_thread_replaced_after_tasks` | `integer` | yes | the tasks after which a child is replaced; NULL for no limit |
| `shared_thread_replaced_above_bytes` | `bigint` | yes | the memory at which a child is replaced; NULL for no limit |

Indexes:

- `perennial_workers_live`: `(worker_id)` where `((dead_at IS NULL) AND (stopped_at IS NULL))`
- `perennial_workers_unreaped`: `(worker_id)` where `((dead_at IS NOT NULL) AND (reaped_at IS NULL))`

#### `perennial_worker_workflow_versions`

The workflow versions that one worker serves. A worker deletes its rows when it stops cleanly. The reaper deletes the rows of a dead worker when it reaps the worker.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_version_id` | `integer` | no |  |
| `worker_id` | `integer` | no |  |

Foreign keys: `FOREIGN KEY (worker_id) REFERENCES perennial.perennial_workers(worker_id)`; `FOREIGN KEY (workflow_version_id) REFERENCES perennial.perennial_workflow_versions(workflow_version_id)`.

Indexes:

- `perennial_worker_workflow_versions_worker`: `(worker_id)`

#### `perennial_worker_states`

One snapshot of one worker process, with closed codes and typed lists only. One insert for each snapshot interval. The snapshot retention deletes old rows.

CHECK constraints: 8.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `worker_id` | `integer` | no | perennial_workers.worker_id |
| `snapshot_at` | `timestamp with time zone` | no |  |
| `worker_started_at` | `timestamp with time zone` | no |  |
| `memory_bytes` | `bigint` | yes | the resident memory of the worker process; NULL: not measured |
| `children_memory_bytes` | `bigint` | yes | the resident memory of its child processes; NULL: not measured |
| `pid` | `integer` | no |  |
| `cpu_millicores` | `integer` | yes | CPU use since the last snapshot, 1,000 per core; NULL: not measured |
| `children_cpu_millicores` | `integer` | yes | the CPU use of its child processes together; NULL: not measured |
| `attempts_running` | `integer` | no | begun attempts on its seats |
| `attempts_claimed` | `integer` | no | claimed attempts not begun yet |
| `wake_ups_running` | `integer` | no | wake-ups on its seats |
| `seats_isolated` | `integer` | no | seats of each execution mode that the worker declared |
| `seats_shared_async` | `integer` | no |  |
| `seats_shared_thread` | `integer` | no |  |
| `seats_down` | `integer` | no | seats out of service (a seat defect, a draining child process) |
| `child_process_count` | `integer` | no | the total of the child process list |
| `tasks_without_body_count` | `integer` | no | the total of tasks_without_body |
| `telemetry_state` | `smallint` | no | the metrics endpoint: 1 off, 2 binding, 3 serving, 4 down |
| `handler_child_state` | `smallint` | no | the handler child process of the event handlers: 1 off, 2 starting, 3 up, 4 down |
| `queue_ids` | `smallint[]` | no | the queues that it serves (perennial_queues) |
| `child_pids` | `integer[]` | no | the child process list, by position (at most MONITORING_LIST_CAP) |
| `child_modes` | `smallint[]` | no | 2 shared async, 3 shared thread (1 isolated) |
| `child_states` | `smallint[]` | no | 1 serving, 2 draining, 3 killed, exit not seen, 4 closing |
| `child_occupants` | `smallint[]` | no | seat occupants in it |
| `child_stuck` | `smallint[]` | no | stuck seat occupants in it |
| `child_drain_started_at` | `timestamp with time zone[]` | no | one per draining child process (state 2), in list order: when its drain clock started |
| `child_drain_deadline` | `timestamp with time zone[]` | no | the same children: when the worker kills it at the latest |
| `tasks_without_body` | `integer[]` | no | the task names whose entries it claimed and released since its start because it registered no body for them (the health read lists their names), at most MONITORING_LIST_CAP |
| `hostname` | `text` | no |  |
| `profile_name` | `text` | yes | the name of the worker, a free text with no control character; NULL: none |
| `app_databases_without_listen` | `text[]` | no | the app databases whose relay should listen and has no LISTEN now: it polls (at most MAX_APP_DATABASES) |
| `app_databases_without_listen_since` | `timestamp with time zone[]` | no | the same databases: since when the relay has no LISTEN (the start of the worker, or the lost connection) |

Indexes:

- `perennial_worker_states_identity`: unique `(worker_id, snapshot_at DESC)`
- `perennial_worker_states_snapshot_at`: `(snapshot_at)`

#### `perennial_child_process_incidents`

One incident: a shared child process died with two or more seat occupants and no certain culprit. Each occupant is a suspect.

Fillfactor: 100. CHECK constraints: 4.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `incident_id` | `bigint` | no | from perennial_child_process_incident_id |
| `at` | `timestamp with time zone` | no |  |
| `worker_id` | `integer` | no | the worker that saw the death and sent each suspect solo to ISOLATED |
| `exit_value` | `integer` | yes | exit_kind 1: the signal number; exit_kind 2, 3: the exit code |
| `execution_mode` | `smallint` | no | the mode of the child process that died: 2 shared async, 3 shared thread |
| `exit_kind` | `smallint` | no | how the child process that died ended: 1 an OS signal, 2 the core stopped (exit 80), 3 another exit code, 4 a protocol violation (the list that task run ends, superseded attempts and wake-up records use, their code 5, not seen, never names a death that opens an incident) |
| `suspect_count` | `smallint` | no | the seat occupants that died in the child process |
| `suspects` | `bytea` | no | the task runs and workflow runs that died in it, grouped, each group with already_suspects (encoded by the core; ids, codes, counts) |

Indexes:

- `perennial_child_process_incidents_at`: `(at)`

### Live queues and limits

Small rows that change and that are deleted when the work ends.

#### `perennial_attempt_queue`

One entry for the next attempt of a live task run. The claim, lease, begin, stop and park states of an attempt live here.

Fillfactor: 80. CHECK constraints: 17.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `task_run_id` | `uuid` | no | the task run |
| `workflow_run_id` | `uuid` | yes | origins 4, 5, 6: the workflow run that owns the task run (for origins 5 and 6: for retention only). Origin 7 has no owner |
| `limit_key_digest` | `uuid` | yes | the limit key of a limited task run, copied from it; never changed |
| `due_at` | `timestamp with time zone` | no | claimable from this time; a claim does not change it |
| `arrives_at` | `timestamp with time zone` | yes | state 7 only: equal to due_at; the arrival indexes read it |
| `lease_until` | `timestamp with time zone` | yes | claimed and begun: the end of the latest claim lease (database clock); the begin keeps it (the lease that the begin met) |
| `claimed_at` | `timestamp with time zone` | yes | claimed, begun and stop requested: the time of the latest claim |
| `parked_at` | `timestamp with time zone` | yes | states 4, 6 and 7: when the entry left the claim index |
| `claim_generation` | `bigint` | yes | claimed and begun: the fence, from perennial_claim_generation |
| `limit_wait_seq` | `bigint` | yes | state 6 only: the arrival number of the entry's waiter row |
| `begun_at` | `timestamp with time zone` | yes | begun and stop requested: greatest(the time of the begin, claimed_at); the time is perennial_now, and for a workflow step the run-locked time |
| `stop_requested_at` | `timestamp with time zone` | yes | state 5 only: when the stop request reached the begun attempt, greatest(perennial_clock_timestamp, begun_at) |
| `deadline` | `timestamp with time zone` | yes | the task run deadline (good_until); NULL from the begin of attempt 1 of a deadline before the first attempt (scope 1), and on its retry entries |
| `route_id` | `integer` | no | the placement: a worker claims a route only into seats of its mode |
| `worker_id` | `integer` | yes | claimed, begun and stop requested |
| `task_name_id` | `integer` | no | the claim filters the task names that the worker knows it lacks, and returns it; a worker that claims a task name it did not register releases the claim with a delay |
| `run_limit_id` | `integer` | yes | the run limit of a limited task run, with limit_key_digest; the claim returns both |
| `step_seq` | `integer` | yes | origin 4: the step of the task run, copied from it; never changed. The end of an attempt tells the workflow run which step ended |
| `priority` | `smallint` | no |  |
| `state` | `smallint` | no | 1 waiting, 2 claimed, 3 begun, 4 parked, 5 stop requested, 6 waits for a limit place, 7 arrives when due |
| `attempt` | `smallint` | no | the attempt number |
| `claims` | `smallint` | no | claims of this attempt so far, counted up to 32,767 (a lease that ended and a release leave the count; the next claim adds 1 below the bound; 32,767 reads "32,767 or more") |
| `origin` | `smallint` | no | the task run origin (1 send, 2 schedule fire, 3 rerun, 4 workflow step, 5 step hook, 6 run hook, 7 sent by a durable function, 8 sent by a task run) |
| `suspect_count` | `smallint` | no | the unexplained shared child process deaths that took an attempt of this task run (0, 1, 2). Under solo-at-once probation, at 1 the retry goes straight to the ISOLATED route of its queue (no split); at 2 the run stays on the ISOLATED route for the rest of its life. A retry entry carries it from the entry it replaces |
| `failed_begins` | `smallint` | no | the claims of this task run whose begin failed because the stored record of the run could not be read. At the max_attempts of the run the claim ends it (ended_by 9). No other release counts, and a begin that works keeps the count. A retry entry carries it from the entry it replaces |
| `stop_cause` | `smallint` | yes | state 5 only: the ended_by code of the stopper, which its task run end takes: 3 task run cancel (origins 1, 2, 3, 5, 6, 7), 4 workflow run ending (origin 4), 6 stopped by its workflow's code; 7 task run cancel by a run |
| `retention_class_id` | `smallint` | no | the retention class of the task run |
| `queue_stripe` | `smallint` | yes | the stripe of the queue permit (queue pool) this entry holds |
| `cluster_stripe` | `smallint` | yes | the stripe of the queue permit (cluster pool) this entry holds |
| `sent_alone` | `smallint` | yes | the claim moved this attempt to the ISOLATED route because of its task: 1 a test (placement 2), 2 a counted attempt (placement 3). The end of the attempt settles it on the row of the task name, and a parked attempt gives it back. A retry entry starts with NULL |

Indexes:

- `perennial_attempt_queue_arrival_by_key`: `(run_limit_id, limit_key_digest, arrives_at, task_run_id)` where `((arrives_at IS NOT NULL) AND (run_limit_id IS NOT NULL))`
- `perennial_attempt_queue_arrival_due`: `(arrives_at, task_run_id)` where `(arrives_at IS NOT NULL)`
- `perennial_attempt_queue_claim`: `(route_id, priority, due_at, task_run_id)` where `((claimed_at IS NULL) AND (parked_at IS NULL))`
- `perennial_attempt_queue_deadline`: `(deadline)` where `((deadline IS NOT NULL) AND (claimed_at IS NULL))`
- `perennial_attempt_queue_lease`: `(lease_until, task_run_id)` where `(claimed_at IS NOT NULL)`
- `perennial_attempt_queue_parked`: `(route_id)` where `(parked_at IS NOT NULL)`

#### `perennial_wake_up_queue`

One entry for the next wake-up of a live workflow run. A claimed wake-up has no lease: its claim lasts while its worker lives.

Fillfactor: 70. CHECK constraints: 11.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no | the workflow run |
| `limit_key_digest` | `uuid` | yes | the limit key of a limited workflow run; never changed |
| `due_at` | `timestamp with time zone` | no | claimable from this time; a claim does not change it |
| `arrives_at` | `timestamp with time zone` | yes | state 7 only: equal to due_at |
| `claimed_at` | `timestamp with time zone` | yes | state 2: the time of the latest claim |
| `parked_at` | `timestamp with time zone` | yes | states 6 and 7: when the entry left the claim index |
| `claim_generation` | `bigint` | yes | state 2: the claim generation, taken in the UPDATE that writes the row |
| `limit_wait_seq` | `bigint` | yes | state 6 only: the arrival number of the entry's waiter row |
| `deadline` | `timestamp with time zone` | yes | state 6 only: the next timer of the waiting workflow run |
| `route_id` | `integer` | no | the placement: the declared or the ISOLATED wake-up route of the version |
| `worker_id` | `integer` | yes | state 2 |
| `run_limit_id` | `integer` | yes | the run limit of a limited workflow run |
| `priority` | `smallint` | no |  |
| `state` | `smallint` | no | 1 waiting, 2 claimed, 6 waits for a limit place, 7 arrives when due |
| `retention_class_id` | `smallint` | no | the retention class of the workflow run |
| `queue_stripe` | `smallint` | yes | the stripe of the queue permit (queue pool) this entry holds |
| `cluster_stripe` | `smallint` | yes | the stripe of the queue permit (cluster pool) this entry holds |

Indexes:

- `perennial_wake_up_queue_arrival_by_key`: `(run_limit_id, limit_key_digest, arrives_at, workflow_run_id)` where `((arrives_at IS NOT NULL) AND (run_limit_id IS NOT NULL))`
- `perennial_wake_up_queue_arrival_due`: `(arrives_at, workflow_run_id)` where `(arrives_at IS NOT NULL)`
- `perennial_wake_up_queue_claim`: `(route_id, priority, due_at, workflow_run_id)` where `((claimed_at IS NULL) AND (parked_at IS NULL))`
- `perennial_wake_up_queue_claimed_by_worker`: `(worker_id)` where `(worker_id IS NOT NULL)`
- `perennial_wake_up_queue_deadline`: `(deadline)` where `(deadline IS NOT NULL)`

#### `perennial_queue_pauses`

One paused queue. The operator command `pause` inserts the row and `resume` deletes it. Every claim statement of the queue checks that the row is absent.

Fillfactor: 100.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `command_id` | `uuid` | no | the operator command row of the pause (kind 17) |
| `paused_at` | `timestamp with time zone` | no |  |
| `queue_id` | `smallint` | no |  |

Foreign keys: `FOREIGN KEY (queue_id) REFERENCES perennial.perennial_queues(queue_id)`.

#### `perennial_run_limit_keys`

The in-flight state of one limit key that has a holder, a waiter or a place that is not free yet.

Fillfactor: 70. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `key_digest` | `uuid` | no | the digest of the scope value; one fixed value for the whole limit |
| `idle_from` | `timestamp with time zone` | yes | exactly when no holder and no waiter: the last reuse time of its places |
| `run_limit_id` | `integer` | no |  |
| `places` | `integer` | no | the place rows of the key |
| `holders` | `integer` | no | the places that have a holder |
| `waiters` | `integer` | no | the limited runs in the wait line |

Indexes:

- `perennial_run_limit_keys_idle`: `(idle_from)` where `(idle_from IS NOT NULL)`

#### `perennial_run_limit_places`

One place of a limit key. One member holds it from its take to its end. It is free from `reuse_from`.

Fillfactor: 70. CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `key_digest` | `uuid` | no |  |
| `holder_id` | `uuid` | yes | the task run or workflow run that holds the place |
| `taken_from` | `timestamp with time zone` | yes | with a holder: the time from which the holder may run |
| `reuse_from` | `timestamp with time zone` | yes | with no holder: the time from which the place may be taken again |
| `run_limit_id` | `integer` | no |  |
| `place` | `integer` | no |  |
| `holder_kind` | `smallint` | yes | 1 task run, 2 workflow run |

Indexes:

- `perennial_run_limit_places_free`: `(run_limit_id, key_digest, reuse_from)` where `(holder_id IS NULL)`
- `perennial_run_limit_places_holder`: unique `(holder_id)` where `(holder_id IS NOT NULL)`

#### `perennial_run_limit_waiters`

One member in the wait line of a limit key, in arrival order. Only a run of a `WAIT` limit has a row; a `REFUSE` limit refuses at a full key.

Fillfactor: 100. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `subject_id` | `uuid` | no | the task run or workflow run that waits |
| `key_digest` | `uuid` | no |  |
| `arrival_seq` | `bigint` | no | perennial_run_limit_arrival_seq, taken under the limit key lock |
| `run_limit_id` | `integer` | no |  |
| `subject_kind` | `smallint` | no | 1 task run, 2 workflow run |
| `retention_class_id` | `smallint` | no |  |

Indexes:

- `perennial_run_limit_waiters_subject_key`: unique `(subject_id)`

#### `perennial_run_limit_growths`

The grow pass of one limit whose `max_open` an operator command raised.

Fillfactor: 90.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `run_limit_id` | `integer` | no |  |
| `command_id` | `uuid` | no | the operator command row of the change (kind 19) |
| `grown_below` | `uuid` | yes | the pass has grown every key below this digest; NULL: no key yet |

Foreign keys: `FOREIGN KEY (run_limit_id) REFERENCES perennial.perennial_run_limits(run_limit_id)`.

#### `perennial_idempotency_keys`

One idempotency key of a task run send or of a workflow run start. Inside its window after the end, the same request answers `AlreadySent` or `AlreadyStarted` with the first run, and another request gets the outcome `KeyConflict`.

Fillfactor: 100. CHECK constraints: 5.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `key_digest` | `uuid` | no | 128-bit digest of (subject kind, scope name, key text) |
| `subject_id` | `uuid` | no | the newest task run or workflow run of the key (a key moves to a new run after the end of its run and its keep window) |
| `request_digest` | `uuid` | no | the same request or another request |
| `expires_at` | `timestamp with time zone` | yes | set when the subject ends: end + keep, or 'infinity' when keep IS NULL |
| `keep` | `interval` | yes | post-end window (>= 0), or NULL for indefinite retention (Once.forever) |
| `subject_kind` | `smallint` | no | 1 task run, 2 workflow run |
| `state` | `smallint` | no | 1 open, 2 ended |
| `end_kind` | `smallint` | yes | state 2: the end of the key's run: 1 completed, 2 failed, 3 cancelled, 4 expired; a replay and find-run-by-key answer from the key row alone, also after the run's record was dropped by its retention |

Indexes:

- `perennial_idempotency_keys_expiry`: `(expires_at)` where `(expires_at IS NOT NULL)`

### Live workflow run state

Rows that a workflow run holds while it is open.

#### `perennial_workflow_run_inbox`

One input that waits for the next wake-up of its workflow run. The wake-up that consumes it deletes it.

Fillfactor: 100. CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `seq` | `bigint` | no | from perennial_workflow_run_inbox_seq (CACHE 1) |
| `other_run_id` | `uuid` | yes | kind 5: the run whose change a wait names; kind 6: the run that replied to a signal that this run sent |
| `signal_seq` | `bigint` | yes | kind 2; kind 6: the seq of the replied signal in the replying run |
| `step_seq` | `integer` | yes | kinds 1, 3 |
| `kind` | `smallint` | no | 1 step ended, 2 signal arrived, 3 child ended, 4 command; 5 another run changed, 6 a reply arrived |
| `outcome_kind` | `smallint` | yes | kind 1: 1 succeeded, 2 failed, 3 cancelled; kind 3: 1 succeeded, 2 failed |
| `command` | `smallint` | yes | kind 4: 1 pause, 2 resume, 3 cancel, 4 unblock, 5 fail (1 to 5: the follow-up of an operator command or, of a run's command that changed the state); 6 version move pending; 7 the parent's resume, 8 the parent's pause (a parent's cascade: the child's wake-up applies it, and keeps it as 2 or 1 until it passed it on to its own children; codes 10 and 9). |
| `fact_kind` | `smallint` | yes | kind 5: the fact that changed: 1 end, 2 state, 3 one published value (the waiter's wake-up reads the target's fact once and records it) |
| `ending_task_policy` | `smallint` | yes | commands 3 and 5 (cancel, fail: the operator gives the policy): 1 waiting or claimed only, 2 include running |

#### `perennial_workflow_run_open_waits`

One open wait of a workflow run: a sleep, a signal wait, or a durable wait step. It is a lookup; the step row keeps the fact.

Fillfactor: 100. CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `due_at` | `timestamp with time zone` | yes | the sleep end, the wait deadline or the wait's until; NULL: a wait with no time |
| `step_seq` | `integer` | no |  |
| `kind` | `smallint` | no | the step kinds: 5 sleep, 6 signal wait (graph), 13 wait for first, 14 wait for all, 15 stop steps |

Indexes:

- `perennial_workflow_run_open_waits_due`: `(workflow_run_id, due_at)` where `(due_at IS NOT NULL)`

#### `perennial_workflow_run_wait_answers`

One answered member of the open durable wait for all of a workflow run. A row exists only while the wait is open.

Fillfactor: 100. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `answered_at` | `timestamp with time zone` | no |  |
| `step_seq` | `integer` | no | the wait step (kind 14) |
| `member` | `smallint` | no | the member's position in the wait call, 0 to WAIT_MEMBER_MAXIMUM - 1 |
| `answer` | `bytea` | no | the member's recorded answer (the target's fact or its refusal) |

#### `perennial_workflow_run_quarantines`

The lookup of the current quarantines. The run row keeps the facts; this row copies the keys.

Fillfactor: 100. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `quarantined_at` | `timestamp with time zone` | no | the run-locked time of the quarantine: the order of the quarantine list, which a list call compares with its time bound |
| `quarantine_event_seq` | `bigint` | no | the quarantine id that the per-run unblock names |
| `workflow_version_id` | `integer` | no |  |
| `quarantine_reason` | `smallint` | no |  |
| `retention_class_id` | `smallint` | no |  |

#### `perennial_workflow_run_ready_steps`

One graph step whose join rule is met and that has not started, because its run is paused or quarantined or its wake-up reached its start bound.

Fillfactor: 100.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `step_seq` | `integer` | no |  |

#### `perennial_run_change_waiters`

One durable function run that waits for a change of another run: its end, its state or one published value.

Fillfactor: 100. CHECK constraints: 3.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `target_id` | `uuid` | no | the task run or workflow run whose change a durable function run waits for |
| `waiter_run_id` | `uuid` | no | the waiting durable function run |
| `waiter_step_seq` | `integer` | no | the wait step (kind 13 or 14) that registered the row last |
| `value_name_id` | `integer` | no | fact 3: the published value name (perennial_value_names); 0 for facts 1 and 2 (a key column holds no NULL) |
| `seen_state_change_seq` | `integer` | yes | fact 2: the token: the state_change_seq of the run that the waiter saw |
| `seen_publish_count` | `integer` | yes | fact 3: the token: the publish_count of the value that the waiter saw (a workflow run or a task run); 0: no publish seen |
| `waiter_retention_class_id` | `smallint` | no |  |
| `target_kind` | `smallint` | no | 1 task run, 2 workflow run |
| `fact_kind` | `smallint` | no | 1 end, 2 state, 3 one published value |

Indexes:

- `perennial_run_change_waiters_waiter`: `(waiter_run_id)`

#### `perennial_run_change_notices`

One fact of a target that changed and still owes its waiters an inbox item.

Fillfactor: 100. CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `target_id` | `uuid` | no |  |
| `noticed_at` | `timestamp with time zone` | no | the first change that the notice owes (a later change adds no row) |
| `value_name_id` | `integer` | no | fact 3: the published value name; 0 for facts 1 and 2 |
| `target_kind` | `smallint` | no | 1 task run, 2 workflow run |
| `fact_kind` | `smallint` | no | 1 end, 2 state, 3 one published value |

Indexes:

- `perennial_run_change_notices_oldest`: `(noticed_at, target_id)`

### Task run facts

Partitioned fact tables. A retention class and the time part of the run id place each row.

#### `perennial_task_runs`

One sent task run. A send, a schedule fire, a rerun, a step start or a hook start writes it once. The insert writes the feed event "task run sent".

Partitioned by LIST (retention_class_id). CHECK constraints: 23.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `id` | `uuid` | no |  |
| `workflow_run_id` | `uuid` | yes | origins 4, 5, 6: the owning workflow run |
| `sent_by_workflow_run_id` | `uuid` | yes | origin 7: the durable function run that sent it; origin 8: the task run whose attempt sent it (lineage, not ownership: its own family and class; a run's end never stops it) |
| `limit_key_digest` | `uuid` | yes | a limited task run: its limit key |
| `request_digest` | `uuid` | yes | origins 1, 2, 3, 8: the request fingerprint |
| `key_digest` | `uuid` | yes | a keyed send or rerun: its idempotency key |
| `rerun_of_task_run_id` | `uuid` | yes | the source of a rerun (the lineage) |
| `rerun_root_task_run_id` | `uuid` | yes | origin 3: the first task run of its operation chain; the operation key is made from coalesce(rerun_root_task_run_id, id). A rerun always takes the source's chain root |
| `fire_command_id` | `uuid` | yes | origin 2, fired_by 2: the `schedules.fire` command row (kind 16) |
| `trace_id` | `uuid` | yes | the 16-byte trace id of the producer span |
| `sent_at` | `timestamp with time zone` | no | the send call time, compared by an exact-id resend |
| `due_at` | `timestamp with time zone` | no | when the first attempt became claimable (a delayed send: later than sent_at); the queue wait of attempt 1 starts here |
| `deadline` | `timestamp with time zone` | yes | good_until |
| `task_name_id` | `integer` | no |  |
| `route_id` | `integer` | yes | invocation 1 only |
| `options_id` | `integer` | no |  |
| `step_seq` | `integer` | yes | origin 4: the owning step; origin 5: the step whose end started this hook |
| `sent_by_step_seq` | `integer` | yes | origin 7: the step that recorded the send (kind 18) |
| `run_limit_id` | `integer` | yes | a limited task run: its run limit |
| `schedule_name_id` | `integer` | yes | origin 2: the schedule of the fire (perennial_schedule_names) |
| `skipped_before` | `integer` | yes | origin 2: the fire times that the schedule skipped since its previous fire (the catch-up bound, a pause, a fire time before the last resume) |
| `rerun_epoch` | `integer` | yes | origin 3: the value of perennial_rerun_epoch taken by the insert of the rerun; the fencing token of an attempt is (rerun_epoch << 16) \| attempt, and NULL (no rerun) gives the attempt number |
| `priority` | `smallint` | no |  |
| `max_attempts` | `smallint` | no |  |
| `retention_class_id` | `smallint` | no |  |
| `origin` | `smallint` | no | 1 send, 2 schedule fire, 3 rerun, 4 workflow step, 5 step hook, 6 run hook, 7 sent by a durable function, 8 sent by a task run |
| `hook_index` | `smallint` | yes | origins 5 and 6: which hook of its subject (1 to HOOKS_PER_SUBJECT_MAXIMUM) |
| `fired_by` | `smallint` | yes | origin 2: 1 the scheduler, 2 a `schedules.fire` command |
| `deadline_scope` | `smallint` | yes | with deadline: 1 before the first attempt (the begin of attempt 1 clears the entry's deadline), 2 before every attempt |
| `answer_due_at` | `timestamp with time zone` | yes | the first `Sent` answer of the send that made the run: its due_at |
| `answer_limit_kind` | `smallint` | yes | the first `Sent` answer of the send that made the run: 1 unlimited, 2 holds place, 3 waiting for place, 4 arrives when due |
| `answer_limit_wait_seq` | `bigint` | yes | answer_limit_kind 3: the wait place sequence of the first answer |
| `answer_limit_arrives_at` | `timestamp with time zone` | yes | answer_limit_kind 4: the arrival time of the first answer |
| `invocation` | `smallint` | no | how the body is invoked: 1 queued (its own queue entry and seat), 2 inline (on the wake-up's seat), 3 database step (inside a wake-up transaction); |
| `input` | `bytea` | no | origins 5 and 6: the reference of the hook input (subject kind, owner run, class, step number), core-encoded; the attempt's begin reads the referenced rows by primary key |
| `trace_carrier` | `text` | yes | the carrier of the producer propagator, canonical JSON text |
| `key_text` | `bytea` | yes | the idempotency key text, set exactly with key_digest; the API's IdempotencyKey is 1 to 255 bytes of plain text; the stored bytes of the value codec (role key text), 1 to 1,024 bytes, so bytea |

Indexes:

- `perennial_task_runs_fires`: `(schedule_name_id, id)` where `(origin = 2)`
- `perennial_task_runs_reruns`: `(rerun_of_task_run_id)` where `(rerun_of_task_run_id IS NOT NULL)`

#### `perennial_task_run_ends`

One task run end. The one end function writes it once, for every end path. For an attempt that ended the run, it is also the record of that attempt.

Partitioned by LIST (retention_class_id). CHECK constraints: 20.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `task_run_id` | `uuid` | no |  |
| `xact_id` | `bigint` | no | pg_current_xact_id of the writing transaction: the end order of the run list NotCompletedTaskRuns |
| `ended_at` | `timestamp with time zone` | no |  |
| `claimed_at` | `timestamp with time zone` | yes | the latest claim of the final attempt |
| `began_at` | `timestamp with time zone` | yes | the final attempt began; NULL exactly when no attempt ended it |
| `claim_generation` | `bigint` | yes | the fence of the final attempt |
| `worker_id` | `integer` | yes | the worker of the final attempt |
| `error_code_id` | `integer` | yes | set exactly when the outcome is not completed |
| `exit_value` | `integer` | yes | exit_kind 1: the signal number; 2, 3: the exit code (any value) |
| `task_name_id` | `integer` | no | the task of the task run (from its entry or its step) |
| `final_attempt` | `smallint` | yes | the attempt that ended the task run; NULL when another path ended it |
| `claims` | `smallint` | yes | the claims of the final attempt (more than 1: a lease expired or a release) |
| `ended_how` | `smallint` | yes | how the final attempt ended on its seat: the seat end code list of the wake-up record, attempt codes 7-14, 16, 19-25, 27, 31, 32 (22: an inline step stopped by its wake-up's time limit; 23: the stored input does not decode; 24, 25: the split of code 7; 27: the end of an inline step was not written, because a database call of its wake-up failed) |
| `exit_kind` | `smallint` | yes | how the child process ended, by the list of perennial_child_process_incidents.exit_kind: 1 an OS signal, 2 the core stopped (exit 80), 3 another exit code, 4 a protocol violation; and 5 not seen (the worker killed it and saw no exit in CHILD_KILL_WAIT) |
| `outcome` | `smallint` | no | 1 completed, 2 failed, 3 cancelled, 4 expired |
| `ended_by` | `smallint` | no | 1 worker, 2 recovery (the reaper; the next wake-up for a lost inline attempt), 3 task run cancel, 4 workflow run ending, 5 deadline expiry, 6 stopped by its workflow's code, 7 task run cancel by a run, 8 refused by its run limit at its arrival, 9 its stored record could not be read: its last claim ended it before a begin. An attempt that a stop request reached (queue entry state 5) ends with the stopper's code (3, 4, 6, 7), outcome cancelled, whoever writes the end; its seat end code tells how its body ended |
| `retention_class_id` | `smallint` | no |  |
| `origin` | `smallint` | no | the task run origin (1 send, 2 schedule fire, 3 rerun, 4 workflow step, 5 step hook, 6 run hook, 7 sent by a durable function, 8 sent by a task run) |
| `error_message` | `text` | yes | an end with an error: its message, when it has one |
| `result` | `bytea` | yes | a completed end: its result. A step (origin 4) always has one here: a result of no value is the stored null |
| `error_data` | `bytea` | yes | a failed end: the encoded facts of the task error other than its message (the declared data value, retry_after, the expected and the actual type of RETURN_TYPE_MISMATCH); written by the end batch only; NULL on every other end path. Not a feed column |

Indexes:

- `perennial_task_run_ends_by_end_time`: `(task_name_id, outcome, ended_at, xact_id, task_run_id)` where `(origin <> 4)`

#### `perennial_task_run_output`

The ordered output chunks of a queued attempt.

Partitioned by LIST (retention_class_id). CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `task_run_id` | `uuid` | no |  |
| `written_at` | `timestamp with time zone` | no |  |
| `bytes_through` | `bigint` | no | cumulative bytes of this attempt's chunks up to and including this one |
| `seq` | `integer` | no | 1, 2, 3,... per attempt, with no gap |
| `attempt` | `smallint` | no |  |
| `retention_class_id` | `smallint` | no | the class of the task run |
| `kind` | `smallint` | no | 1 a chunk, 2 the end of the output |
| `data` | `bytea` | yes | kind 1: the stored chunk: at most 65536 chunk bytes and the 1 byte codec header |

#### `perennial_task_run_published_values`

The latest published value of a task run, one row for each task run and value name.

Partitioned by LIST (retention_class_id). CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `task_run_id` | `uuid` | no |  |
| `published_at` | `timestamp with time zone` | no |  |
| `claim_generation` | `bigint` | no | the fence of the attempt that wrote the value |
| `value_name_id` | `integer` | no | perennial_value_names of the task (owner kind 1) |
| `publish_count` | `integer` | no | the token: 1 at the first publish of the name, + 1 at each publish |
| `attempt` | `smallint` | no | the attempt that wrote the value |
| `retention_class_id` | `smallint` | no | the class of the task run |
| `value` | `bytea` | no | one stored value of the app |

#### `perennial_task_run_superseded_attempts`

One attempt that began and that a retry replaced. The final attempt is on the task run end.

Partitioned by LIST (retention_class_id). CHECK constraints: 7.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `task_run_id` | `uuid` | no |  |
| `claimed_at` | `timestamp with time zone` | no | the latest claim of this attempt |
| `began_at` | `timestamp with time zone` | no |  |
| `ended_at` | `timestamp with time zone` | no |  |
| `retry_due_at` | `timestamp with time zone` | no | when the next attempt became claimable (backoff applied) |
| `claim_generation` | `bigint` | no |  |
| `worker_id` | `integer` | no |  |
| `error_code_id` | `integer` | no |  |
| `exit_value` | `integer` | yes | exit_kind 1: the signal number; 2, 3: the exit code (any value) |
| `attempt` | `smallint` | no |  |
| `claims` | `smallint` | no | the claims of this attempt |
| `ended_how` | `smallint` | no | how this attempt ended on its seat: attempt codes 7-14, 16, 19, 21, 22, 24, 25, 27, 31, 32 (20 ends the task run, so it is never superseded; 23 is never retried) |
| `exit_kind` | `smallint` | yes | how the child process ended, by the list of perennial_child_process_incidents.exit_kind: 1 an OS signal, 2 the core stopped (exit 80), 3 another exit code, 4 a protocol violation; and 5 not seen (the worker killed it and saw no exit in CHILD_KILL_WAIT) |
| `ended_by` | `smallint` | no | 1 worker, 2 recovery (the reaper; the next wake-up for a lost inline attempt) |
| `retention_class_id` | `smallint` | no |  |
| `error_message` | `text` | yes |  |
| `error_data` | `bytea` | yes | the encoded data of the task error of this attempt (as on the task run end); NULL for a loss and a recovery |

#### `perennial_attempt_drain_releases`

One release of a begun attempt at a worker drain. The attempt goes back to waiting with the same attempt number and no retry.

Partitioned by LIST (retention_class_id). CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `task_run_id` | `uuid` | no |  |
| `claimed_at` | `timestamp with time zone` | no |  |
| `began_at` | `timestamp with time zone` | no |  |
| `released_at` | `timestamp with time zone` | no |  |
| `claim_generation` | `bigint` | no |  |
| `worker_id` | `integer` | no |  |
| `attempt` | `smallint` | no |  |
| `claims` | `smallint` | no |  |
| `retention_class_id` | `smallint` | no |  |

### Workflow run facts

Partitioned fact tables of workflow runs and of everything that a run owns.

#### `perennial_workflow_runs`

One workflow run, graph or durable function. The row holds the run state, its deadline, its wake-up fields and its quarantine facts.

Partitioned by LIST (retention_class_id). CHECK constraints: 37.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `id` | `uuid` | no |  |
| `root_workflow_run_id` | `uuid` | no |  |
| `parent_workflow_run_id` | `uuid` | yes |  |
| `request_digest` | `uuid` | no | workflow version + typed inputs |
| `key_digest` | `uuid` | yes | the idempotency key of the workflow run |
| `limit_key_digest` | `uuid` | yes | a limited workflow run: its limit key |
| `rerun_of_workflow_run_id` | `uuid` | yes | origin 4: the source of a rerun (the lineage) |
| `rerun_root_workflow_run_id` | `uuid` | yes | origin 4: the first run of its rerun chain |
| `started_by_workflow_run_id` | `uuid` | yes | origin 5: the durable function run that started it (a root of its own tree) |
| `fire_command_id` | `uuid` | yes | origin 2, fired_by 2: the `schedules.fire` command row (kind 16) |
| `hook_of_workflow_run_id` | `uuid` | yes | origin 6: the subject run of the end hook (this run is in the subject's tree at depth + 1, with no parent) |
| `trace_id` | `uuid` | yes | the 16-byte trace id of the caller span that started the run |
| `run_trace_id` | `uuid` | no | the trace id of this run's span tree; the caller trace id when the caller sent one, else a minted nonzero id |
| `started_at` | `timestamp with time zone` | no |  |
| `due_at` | `timestamp with time zone` | no | when the first wake-up may run (the start time with no delay); the workflow run deadline counts from it |
| `ended_at` | `timestamp with time zone` | yes |  |
| `ending_started_at` | `timestamp with time zone` | yes | set when the run entered ending; kept after the end |
| `deadline` | `timestamp with time zone` | yes | the workflow run deadline; applies in states 1, 2, 3 and 6 |
| `end_window_ends_at` | `timestamp with time zone` | yes | with an end request: the end of its end window (never shortened); a timer in states 1, 2, 3 and 6; kept after the end. durable function runs only; the request itself is the signal row of the reserved name (who, when, why in its payload) and its operator command row (kind 11, with the reason) |
| `limit_place_taken_at` | `timestamp with time zone` | yes | an ended run that held a place of its run limit: the time from which it held it. While the run is open, `perennial_run_limit_places.taken_from` has the time. NULL for an ended run that got no place, or whose place was not usable yet at its end |
| `pause_event_seq` | `bigint` | yes | states 2 and 6: the seq of the event that paused the run (an operator pause or the parent's pause), so the read of the pause facts is one primary-key probe |
| `quarantine_event_seq` | `bigint` | yes | states 3, 5 and 6: the seq of the typed "quarantined" event of the current quarantine (perennial_workflow_run_event_seq never repeats a value): the identity that a compare-and-swap unblock names. No index predicate names it |
| `quarantined_at` | `timestamp with time zone` | yes | states 3, 5 and 6: the run-locked time of the current quarantine: the order of the quarantine list |
| `ended_xact_id` | `bigint` | yes | pg_current_xact_id of the transaction that wrote the end: the end order of NotCompletedWorkflowRuns |
| `wake_up_generation` | `bigint` | yes | the claim generation of the last wake-up that began (the workflow run fence) |
| `wake_up_began_at` | `timestamp with time zone` | yes | set exactly while a wake-up runs |
| `workflow_version_id` | `integer` | no |  |
| `shape_id` | `integer` | yes | graph, once built |
| `parent_step_seq` | `integer` | yes |  |
| `open_steps` | `integer` | no | steps not ended that have no live inline attempt (released child steps count as ended). A reader adds the last step when its inline attempt is live |
| `failed_steps` | `integer` | no |  |
| `next_ended_rank` | `integer` | no | a lower bound of the rank that the next ended step gets: the end of an inline step that succeeds does not store it. The rank is the greatest of this value and the ended rank plus 1 of each of the last two steps |
| `segment` | `integer` | yes | durable: the current segment |
| `segment_first_seq` | `integer` | yes | durable: the first step_seq of the current segment |
| `wake_up_worker_id` | `integer` | yes | set exactly while a wake-up runs |
| `wake_up_span_id` | `bigint` | yes | the span id of the active wake-up, set exactly while `wake_up_state = 2` and nonzero |
| `run_span_id` | `bigint` | no | the span id of this run's own run span, nonzero |
| `pending_version_id` | `integer` | yes | a durable function run: the version that move_to_version named; the next wake-up replays the current segment with its code; a match moves the run, a mismatch clears it (kept in states 1, 2, 3 and 6; cleared by the move to ending and by every end) |
| `run_limit_id` | `integer` | yes | a limited workflow run: its run limit |
| `started_by_step_seq` | `integer` | yes | origin 5: the step that recorded the start (kind 19 or 12) |
| `hook_of_step_seq` | `integer` | yes | origin 6, a step end hook: the step; NULL for a run end hook |
| `schedule_name_id` | `integer` | yes | origin 2: the schedule of the fire (perennial_schedule_names) |
| `skipped_before` | `integer` | yes | origin 2: the fire times that the schedule skipped since its previous fire |
| `answer_due_at` | `timestamp with time zone` | yes | the first `Started` answer of the start that made the run: its due_at |
| `answer_route_id` | `integer` | yes | the first `Started` answer of the start that made the run: its route id |
| `answer_limit_kind` | `smallint` | yes | the first `Started` answer of the start that made the run: 1 unlimited, 2 holds place, 3 waiting for place, 4 arrives when due |
| `answer_limit_wait_seq` | `bigint` | yes | answer_limit_kind 3: the wait place sequence of the first answer |
| `answer_limit_arrives_at` | `timestamp with time zone` | yes | answer_limit_kind 4: the arrival time of the first answer |
| `state` | `smallint` | no | 1 active, 2 paused, 3 quarantined, 4 ending, 5 quarantined while ending, 6 quarantined while paused, 7 completed, 8 failed, 9 cancelled, 10 expired |
| `state_change_seq` | `integer` | no | 1 at the start (each insert names it); + 1 in the statement of each state change (and in no other statement): the token of a state wait |
| `pause_reason` | `smallint` | yes | states 2 and 6: 1 operator pause, 2 a run's pause, 3 the parent's pause reached this child (the pause event names the parent in its data) |
| `quarantine_reason` | `smallint` | yes | states 3, 5 and 6, by the API name: 1 WORKFLOW_CODE_RAISED (the durable function body or the graph builder raised), 2 JOURNAL_MISMATCH, 3 STEP_INPUT_CHANGED, 4 WAKE_UP_CRASH_LIMIT_REACHED, 5 STEP_NOT_IN_DEFINITIONS, 6 SEGMENT_FULL, 7 RECORD_UNREADABLE, 8 unused, 9 WAKE_UP_END_NOT_RECORDED, 10 NEW_SEGMENT_VERSION_NOT_REGISTERED, 11 GRAPH_BUILD_REFUSED, 12 DURABLE_SUSPEND_SWALLOWED, 13 END_HOOK_TARGET_NOT_IN_DEFINITIONS, 14 STEP_START_DEPLOYMENT_PROBLEM, 15 OBSERVED_RUN_NOT_IN_DEFINITIONS, 16 SENT_RUN_NOT_IN_DEFINITIONS, 17 DATABASE_STATEMENT_REFUSED (the database refused a statement of Perennial for this run, in the wake-up that reached the crash limit), 18 NEW_SEGMENT_DROPS_BUFFERED_SIGNAL, 19 NEW_SEGMENT_CHANGES_RUN_LIMIT, 20 RETURN_TYPE_MISMATCH, 21 RETURN_NOT_A_TASK_RESULT, 22 RETURN_VALUE_NOT_STORABLE, 23 RETURN_TEXT_NOT_JSON, 24 RESULT_DOES_NOT_READ_BACK, 25 RESULT_REFUSED_BY_VALUE_CODEC. States 5 and 6: 4, 7, 9 and 17 only |
| `intended_end` | `smallint` | yes | states 4, 5: 7 completed (a durable Ok that waits for its cleanup), 8 failed, 9 cancelled, 10 expired |
| `form` | `smallint` | no | 1 graph, 2 durable function |
| `depth` | `smallint` | no |  |
| `wake_up_state` | `smallint` | no | 1 idle, 2 running |
| `wake_up_crash_count` | `smallint` | no | the ends of wake-ups that count toward the crash limit (8, 9, 13, 14, 28, 29, 30, 32) since the last end that ran well (1, 2, 3, 6); at most the crash limit |
| `wake_up_suspect_count` | `smallint` | no | the unexplained shared child process deaths that took a wake-up of this workflow run (0, 1, 2). Under solo-at-once probation, at 1 the next wake-up runs once alone on the ISOLATED wake-up route; at 2 wake_up_placement becomes 2 for the rest of the run |
| `wake_up_placement` | `smallint` | no | the route of every new wake-up entry of the run, and the route that a clean wake-up end writes back: 1 the declared route of the version, 2 the ISOLATED route of the version for the rest of the run (set at the first blamed wake-up or when the suspect count reaches 2; never cleared; the placement rule). A wake-up that runs no code of the run (an ending, or the deadline of a quarantined run) takes the declared route |
| `build_stage` | `smallint` | yes | graph: 1 built (shape_id set), 2 awaiting build (no shape, no step): every graph run starts in stage 2; the first wake-up of an active run in stage 2 builds it |
| `origin` | `smallint` | no | how the run started: 1 a caller's start, 2 a schedule fire (its fixed fire id; no key), 3 a child start; 4 a rerun, 5 a start by a durable function, 6 an end hook, 7 a start by a task run |
| `hook_index` | `smallint` | yes | origin 6: which end hook of its subject (1 to HOOKS_PER_SUBJECT_MAXIMUM) |
| `fired_by` | `smallint` | yes | origin 2: 1 the scheduler, 2 a `schedules.fire` command |
| `start_priority` | `smallint` | yes | the priority that the start gave, for every wake-up of the run (NULL: the wake-up priority of the version that the wake-up runs) |
| `segment_step_limit` | `smallint` | yes | durable: the step limit that the code declared when the body of the current segment ran first (NULL: it did not run yet). A deploy with a lower limit does not cut the segment, and the count of the steps left is the same in each replay |
| `ending_task_policy` | `smallint` | yes | set with ending_started_at: 1 waiting or claimed only, 2 include running (a stop request to each running step; its late result is dropped). Every end with no caller-given policy uses 2 |
| `ending_cause` | `smallint` | yes | set with ending_started_at: the cause code of the state change event that entered ending (a run that ended with no ending: the cause of its end, 8 by default); the end event of the run carries it. It is never changed by a command on a run in ending. One of the ending causes of perennial_workflow_runs_ending_cause_shape, paired with the end |
| `retention_class_id` | `smallint` | no |  |
| `input` | `bytea` | no |  |
| `result_or_error` | `bytea` | yes | durable: the return value or the error; graph: the output value, or an error that no step holds |
| `key_text` | `bytea` | yes | the idempotency key text, set exactly with key_digest; the codec's stored bytes, 1 to 1,024 bytes |
| `quarantine_detail` | `bytea` | yes | with quarantine_reason: one variant per reason (tagged JSON, encoded by the core) |
| `trace_carrier` | `text` | yes | the carrier of that span, canonical JSON text |

Indexes:

- `perennial_workflow_runs_ended`: `(workflow_version_id, state, ((origin = 3)), ended_at, ended_xact_id, id)` where `(ended_xact_id IS NOT NULL)`
- `perennial_workflow_runs_fires`: `(schedule_name_id, id)` where `(origin = 2)`
- `perennial_workflow_runs_open`: `(workflow_version_id, id)` where `(ended_at IS NULL)`
- `perennial_workflow_runs_reruns`: `(rerun_of_workflow_run_id)` where `(rerun_of_workflow_run_id IS NOT NULL)`
- `perennial_workflow_runs_shape`: `(shape_id)` where `(shape_id IS NOT NULL)`
- `perennial_workflow_runs_stopped`: `(workflow_version_id, state, id)` where `((pause_reason IS NOT NULL) OR (quarantine_reason IS NOT NULL))`

#### `perennial_workflow_run_steps`

One step of a workflow run: a graph node, or one recorded call of a durable function.

Partitioned by LIST (retention_class_id). CHECK constraints: 34.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `task_run_id` | `uuid` | yes | task kinds: the step's task run (engine-minted) |
| `child_workflow_run_id` | `uuid` | yes | kind 4: the child workflow run (engine-minted, fixed) |
| `input_digest` | `uuid` | yes | durable: the 128-bit digest of the call input |
| `target_workflow_run_id` | `uuid` | yes | kinds 19, 16, 12: the run that the call started or signalled; kind 7: the workflow run that the command names |
| `limit_key_digest` | `uuid` | yes | graph kinds 1 and 4 whose target names a run limit keyed by an input field: the limit key of the step's run (the digest of the limit name, the key field of the limit and the plain canonical JSON of the key value that the graph gives for the node, as a send makes it); written by the build, never changed; the step's start copies it to its task run or child run |
| `due_at` | `timestamp with time zone` | yes | kinds 5, 6, 13, 14: the sleep end, the wait deadline or the wait's until |
| `started_at` | `timestamp with time zone` | yes |  |
| `ended_at` | `timestamp with time zone` | yes |  |
| `recorded_at` | `timestamp with time zone` | no | when the step row was first written: the run-locked time of the operation that recorded the step. Every insert of the engine names it; an update never changes it |
| `inline_attempt_claimed_at` | `timestamp with time zone` | yes | the claim time of the wake-up entry of the wake-up that began it |
| `inline_attempt_began_at` | `timestamp with time zone` | yes | greatest(the run-locked time, the claim time) of the begin |
| `inline_attempt_claim_generation` | `bigint` | yes | the wake-up generation that began it |
| `outcome_signal_seq` | `bigint` | yes | the value of the step is a signal: kind 6 resolved by it, or kind 13 or 14 answered by a signal arrival member; the signal row holds the payload |
| `step_seq` | `integer` | no | 1-based step number (graph: node index + 1; durable: call order) |
| `span_id` | `bigint` | no | the span id of this step or wait span, nonzero |
| `wake_up_span_id` | `bigint` | no | the span id of the wake-up that opened this step or wait, nonzero |
| `ended_rank` | `integer` | yes | the order in which the wake-up recorded the end (every ended step) |
| `outcome_error_code_id` | `integer` | yes | set exactly when the envelope holds an error |
| `input_rank_bound` | `integer` | yes | a started graph task step: its input uses only dependencies with a lower ended rank (the next_ended_rank at the start) |
| `segment` | `integer` | yes | durable: the segment of the call |
| `remaining_members` | `integer` | yes | kinds 14, 15: the work members not ended yet; kind 14 also counts its other-run members that have not answered |
| `remaining_dependencies` | `smallint` | yes | graph: dependencies not ended |
| `succeeded_dependencies` | `smallint` | yes | graph |
| `failed_dependencies` | `smallint` | yes | graph: failed or skipped on an edge that does not allow failure |
| `kind` | `smallint` | no | 1 queued task, 2 inline task, 3 database task, 4 child workflow, 5 sleep, 6 signal wait (graph only), 7 a recorded command to another run, 8 published value, 9 recorded value, 10 a reply to a received signal, 11 a recorded read of another run, 12 signal or start, 13 wait for first, 14 wait for all, 15 stop steps, 16 signal, 17 join node, 18 send, 19 start. |
| `state` | `smallint` | no | 1 pending, 2 ready, 3 started, 4 succeeded, 5 failed, 6 skipped, 7 cancelled, 8 released (a LET_CHILD_FINISH child step whose parent no longer waits for it) |
| `retention_class_id` | `smallint` | no |  |
| `static_input` | `bytea` | yes | graph: per-run static arguments of the node (one stored value of the app;) |
| `signal_name_ids` | `integer[]` | yes | kind 6 (graph): the name it waits for, from the shape; kind 13: the names of its signal arrival members; kind 14: the names of its early signal members; the reserved name of the end request is one of them when a durable wait names END_REQUEST |
| `wait_member_step_seqs` | `integer[]` | yes | kinds 13, 14, 15: the step numbers of the work members, in input order |
| `hook_target_ids` | `integer[]` | yes | a durable task or child step: its end hooks, one hook target per hook (perennial_hook_targets), in hook index order; written with the step, never changed. A graph step has none here: its node's hooks are in the shape. A task target's written deadline is in its registry row |
| `change_target_ids` | `uuid[]` | yes | kinds 13 and 14: the runs that the wait's other-run members (ChangeOf) name, in member order |
| `change_fact_kinds` | `smallint[]` | yes | the fact of each other-run member, by position: 1 end, 2 state, 3 one published value |
| `change_value_name_ids` | `integer[]` | yes | the published value name of each other-run member, by position; 0 for facts 1 and 2 |
| `signal_match_key_digests` | `uuid[]` | yes | kinds 6, 13 and 14: the match key digest of each signal member, by position of signal_name_ids; a NULL element: the member has no match key |
| `envelope` | `bytea` | yes | the value of the ended step, byte for byte: a result, an answer or an error. A step of kind 1, 2 or 3 with a task run of its own has it on the end row of that task run, and the three value columns are NULL here |

#### `perennial_workflow_run_signals`

One accepted signal. The row is the dedup record, the record of its request and the payload store.

Partitioned by LIST (retention_class_id). CHECK constraints: 5.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `dedup_digest` | `uuid` | no | 128-bit digest of the dedup key (key at most 255 bytes); with no dedup key, the digest of the request id, so every signal has one (NOT NULL). The digest input carries its domain (dedup key or request id), so a dedup key never meets a request id |
| `request_id` | `uuid` | no | the request id of the accepted send |
| `payload_digest` | `uuid` | no | the 128-bit digest of the plain canonical payload, made by the client before the value codec; a send of the same dedup digest compares it with the name and the match key digest (SignalDuplicate or SIGNAL_DEDUP_KEY_CONFLICT), never the stored bytes |
| `sent_by_workflow_run_id` | `uuid` | yes | a recorded signal: the durable function run that sent it |
| `match_key_digest` | `uuid` | yes | the digest of the signal's match key; NULL: no match key |
| `signal_seq` | `bigint` | no | from perennial_workflow_run_signal_seq (CACHE 1): the arrival order |
| `arrived_at` | `timestamp with time zone` | no |  |
| `signal_name_id` | `integer` | no |  |
| `consumed_by_step_seq` | `integer` | yes | which wait it resolved |
| `sent_by_step_seq` | `integer` | yes | a signal that a durable function sent (a recorded signal): its step; the reply frontier wakes that run (inbox kind 6) |
| `retention_class_id` | `smallint` | no |  |
| `accept_answer` | `smallint` | no | the first answer: 1 delivered, 2 buffered |
| `buffered_count` | `smallint` | yes | accept_answer 2: buffered signals of this name after this one |
| `payload` | `bytea` | no | the canonical encoding of the signal value, passed through the value codec |
| `match_key_text` | `bytea` | yes | the match key, 1 to 255 bytes of plain text; set exactly with its digest; the codec's stored bytes, 1 to 1,024 |

Indexes:

- `perennial_workflow_run_signals_buffered`: `(workflow_run_id, signal_name_id, match_key_digest, signal_seq)` where `(consumed_by_step_seq IS NULL)`
- `perennial_workflow_run_signals_dedup`: unique `(workflow_run_id, dedup_digest, retention_class_id)`

#### `perennial_workflow_run_signal_replies`

One reply to a received signal. Written once.

Partitioned by LIST (retention_class_id).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no | the run that received the signal and replied |
| `dedup_digest` | `uuid` | no | the identity of the signal (its dedup key, or its request id) |
| `signal_seq` | `bigint` | no |  |
| `replied_at` | `timestamp with time zone` | no |  |
| `step_seq` | `integer` | no | the reply step (kind 10): its outcome holds the value |
| `retention_class_id` | `smallint` | no |  |

#### `perennial_workflow_run_published_values`

The latest published value of a workflow run, one row for each run and name.

Partitioned by LIST (retention_class_id). CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `set_at` | `timestamp with time zone` | no |  |
| `value_name_id` | `integer` | no |  |
| `step_seq` | `integer` | no |  |
| `publish_count` | `integer` | no |  |
| `retention_class_id` | `smallint` | no |  |

#### `perennial_workflow_run_wake_ups`

One wake-up of a workflow run that began. It records how the wake-up ended.

Partitioned by LIST (retention_class_id). CHECK constraints: 4.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `wake_up_generation` | `bigint` | no |  |
| `began_at` | `timestamp with time zone` | no |  |
| `ended_at` | `timestamp with time zone` | no |  |
| `worker_id` | `integer` | no |  |
| `steps_recorded` | `integer` | no |  |
| `exit_value` | `integer` | yes | exit_kind 1: the signal number; 2, 3: the exit code (any value) |
| `ended_how` | `smallint` | no | 1 suspended (only an event starts the next wake-up; the deadline of the run can still end it), 2 re-armed (the next wake-up is due at a time that this one gave), 3 yielded, 4 workflow run ended, 5 quarantined its run (states 3, 5 or 6), 6 new segment, 7 ended at its worker's shutdown drain bound (not blamed; narrows it: exit 83 and a seat defect are 24, 25; exit 71 is a worker loss, 10), 8 crashed alone in a fresh child process: the child process died while it held only this seat occupant and had run no other before (blamed), 9 time limit, alone, in its own code: it stopped after its cancel (blamed), 10 worker lost (released by the reaper; not blamed), 11 lost with its shared child process: it died and named no culprit, 12 killed as a neighbour of a blocked event loop: another seat occupant held the event loop of its shared child process, which was killed (never blamed; the attempt code NEIGHBOUR_BLOCKED_LOOP), 13 held the event loop of its shared child process (blamed; the attempt code TASK_BLOCKED_EVENT_LOOP), 14 stuck: it did not stop after its cancel rounds; its child process was killed (a stuck seat occupant) (blamed; the attempt code TASK_STUCK), 15 end not recorded: a defect that the next begin reports (not blamed), 16 lost in a reused child process: it held only this seat occupant but had run another before (not blamed; the next runs alone in a fresh child process), 17 time limit on a shared seat: it stopped after its cancel, in its own code (not blamed; the next wake-up runs alone on the ISOLATED route, where a time limit is blamed), 18 time limit inside a Perennial database call: a wait for a pooled connection, a lock wait, or a Perennial statement (not blamed), 21 killed as a neighbour of a stuck seat occupant: its child process was killed at the maximum drain time (never blamed; the attempt code NEIGHBOUR_STUCK), 24 its child process's seat occupant lease expired (exit 83; not blamed), 25 a seat defect: the seat failed and the worker killed its child process (not blamed), 26 a Perennial database call of the wake-up failed for a cause that can clear: a lost connection, a deadlock, a lock timeout, a server shutdown (not blamed; the wake-up is due again at once, and after more such ends in a row 1 s to 30 s later), 28 the database refused a statement of the wake-up for a cause that stays, 29 a stored record of the run or an answer of the database broke the contract of its reader (28 and 29: the transaction that met the cause writes nothing; not blamed, but the end counts toward the crash limit; the wake-up is due again after the delay of 26; the wake-up that reaches the limit quarantines the run with the reason of the same name), 30 RESULT_REFUSED_BY_VALUE_CODEC: the value codec of the app failed on the value that ends the run (as 28 and 29, but the wake-up is due again after the longest delay of 26, from the first such end on). When the worker process is gone, the reaper writes 10 |
| `exit_kind` | `smallint` | yes | how the child process ended, by the list of perennial_child_process_incidents.exit_kind: 1 an OS signal, 2 the core stopped (exit 80), 3 another exit code, 4 a protocol violation; and 5 not seen (the worker killed it and saw no exit in CHILD_KILL_WAIT) |
| `retention_class_id` | `smallint` | no |  |
| `span_id` | `bigint` | no | the span id of this wake-up, nonzero |

#### `perennial_workflow_run_events`

One workflow run fact with no row of its own: a state change, a quarantine, a step change of a step with no task run, an operator command, a dropped duplicate, a released child step.

Partitioned by LIST (retention_class_id). CHECK constraints: 4.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `workflow_run_id` | `uuid` | no |  |
| `seq` | `bigint` | no | from perennial_workflow_run_event_seq (CACHE 1) |
| `at` | `timestamp with time zone` | no | the run-locked time of the operation that wrote the event; the event of a signal that left the buffer is at least 1 microsecond after its arrival |
| `step_seq` | `integer` | yes |  |
| `kind` | `smallint` | no | 1 state change, 2 quarantined, 3 step change of a step with no task run, 4 signal not consumed at the end, 5 inbox item dropped as a duplicate, 6 released child step, 7 operator command that changed no state, 8 version move refused, 9 version moved, 10 end hook not started, 11 signal consumed |
| `code` | `smallint` | yes | a state, reason or command code, by kind |
| `retention_class_id` | `smallint` | no |  |
| `data` | `bytea` | yes | ids, codes, numbers and times only; bounded |
| `operator_reason` | `text` | yes | at most 1,024 bytes |

### Commands



#### `perennial_caller_commands`

One command that Perennial applies after the caller's commit, or that a relay carried from a separate app database.

Fillfactor: 90. CHECK constraints: 4.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `command_id` | `uuid` | no | client-minted uuid; for a start, a send and a rerun also the id of the workflow run or task run that the command creates |
| `queued_at` | `timestamp with time zone` | no | the start of the caller's transaction (state 1; one time for all its commands, whose ids ascend in the order of the calls) or the relay's read time |
| `applied_at` | `timestamp with time zone` | yes | state 2 |
| `kind` | `smallint` | no | 1 workflow run start, 2 signal, 3 send, 4 rerun; 5 signal or start, 6 start batch, 7 send batch (one row per batch, applied in one transaction), 8 workflow run rerun; 3, 4, 7 and 8 are a keyed call of a caller's transaction or a row of the relay from a separate app database |
| `state` | `smallint` | no | 1 queued, 2 applied |
| `answer` | `smallint` | yes | state 2: the closed answer of the apply, by kind |
| `payload` | `bytea` | yes | state 1: the typed command; cleared when applied (the created rows hold it) |
| `answer_detail` | `bytea` | yes | state 2: the answer's ids and codes only; at most 32,768 bytes (a 1,000-item batch is 17,014) |

Indexes:

- `perennial_caller_commands_applied`: `(applied_at)` where `(applied_at IS NOT NULL)`
- `perennial_caller_commands_queued`: `(queued_at)` where `(applied_at IS NULL)`
- `perennial_caller_commands_refused`: `(applied_at)` where `(answer = 3)`

#### `perennial_operator_commands`

One operator command that changed a state or created a rerun. It commits with the command.

Fillfactor: 100. CHECK constraints: 5.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `command_id` | `uuid` | no | client-minted uuid |
| `subject_id` | `uuid` | yes | kinds 1-6, 11, 12: the workflow run; kinds 9, 10: the task run |
| `issued_by_run_id` | `uuid` | yes | NULL: an operator (an app call); a durable function run (with issued_by_step_seq): a recorded command; a task run (no step): a call of its body's no-wait app |
| `applied_at` | `timestamp with time zone` | no |  |
| `subject_number` | `integer` | yes | kinds 13 to 16: the worker id (13) or the schedule name id (14 to 16); the queue id (17, 18), the run limit id (19), the schedule name id (20, 7, 8) |
| `issued_by_step_seq` | `integer` | yes | a recorded command: its step (step kind 7) in the issuing run |
| `kind` | `smallint` | no | 1 pause, 2 resume, 3 unblock, 4 fail, 5 workflow run cancel, 6 version move, 7 schedule change, 8 schedule remove, 9 task run cancel, 10 rerun of a task run, 11 end request, 12 rerun of a workflow run, 13 worker drain request, 14 schedule pause, 15 schedule resume, 16 schedule fire; 17 queue pause, 18 queue resume, 19 run limit change of max_open, 20 schedule create. |
| `answer` | `smallint` | no | the closed answer, by kind: 1 applied (the compare-and-swap changed the state; a task run cancel of a waiting, claimed or parked task run; a end request recorded), 2 stop requested (a task run cancel of a running task run), 3 a run created (answer_detail names the new task run or workflow run: a rerun, a schedule fire). Answer 4 is retired, not reused |
| `answer_detail` | `bytea` | yes | the answer's ids and codes only; at most 1,024 bytes |
| `operator_reason` | `text` | no | 1 to 1,024 bytes |

Indexes:

- `perennial_operator_commands_applied`: `(applied_at)`

### Schedules



#### `perennial_schedule_state`

The state row of one schedule. It is the first row that every fire, pause, resume, create, change and remove of the schedule locks. The row of a code schedule stays when a registration no longer lists the schedule, so the pause and the counts are there when a later one lists it again.

CHECK constraints: 5.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `schedule_name_id` | `integer` | no | perennial_schedule_names |
| `next_fire_at` | `timestamp with time zone` | no |  |
| `last_fire_at` | `timestamp with time zone` | yes |  |
| `resumed_at` | `timestamp with time zone` | yes | the last resume; NULL: never resumed |
| `paused_at` | `timestamp with time zone` | yes | firing state 2: when the pause applied |
| `last_fire_subject_id` | `uuid` | yes | the task run or workflow run that the last fire created (its fixed fire id, from the schedule name and the fire time: also for a workflow target, with no idempotency key) |
| `pause_command_id` | `uuid` | yes | firing state 2: the operator command row of the pause (kind 14) |
| `fire_count` | `integer` | no |  |
| `skipped_since_fire` | `integer` | no | fire times skipped since the last fire |
| `firing_state` | `smallint` | no | 1 firing, 2 paused |
| `config_hash` | `bytea` | no |  |
| `updated_at` | `timestamp with time zone` | no |  |
| `fire_deferred` | `boolean` | no | the fire at next_fire_at was deferred: its id range is not open yet. It is tried again until it fires, is refused, or the schedule changes |

Foreign keys: `FOREIGN KEY (schedule_name_id) REFERENCES perennial.perennial_schedule_names(schedule_name_id)`.

Indexes:

- `perennial_schedule_state_due`: `(next_fire_at, schedule_name_id)`

#### `perennial_schedule_fire_refusals`

One refused fire: a fire of the scheduler that made no run.

Fillfactor: 100. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `fire_time` | `timestamp with time zone` | no |  |
| `refused_at` | `timestamp with time zone` | no |  |
| `schedule_name_id` | `integer` | no |  |
| `skipped_before` | `integer` | no | fire times skipped since the previous fire (catch-up bound, pause, a fire time before the last resume) |
| `refusal_cause` | `smallint` | no | 1 id range closed, 2 RUN_LIMIT_FULL, 3 queue not served for the task's mode, 4 value over the registered limit, 5 FIRE_TIME_TAKEN_BY_ANOTHER_RUN, 6 LIMIT_KEY_INVALID, 7 STORED_INPUT_UNREADABLE, 8 TARGET_IS_NOT_A_QUEUED_TASK (a database step task now) |

Foreign keys: `FOREIGN KEY (schedule_name_id) REFERENCES perennial.perennial_schedule_names(schedule_name_id)`.

Indexes:

- `perennial_schedule_fire_refusals_refused_at`: `(refused_at)`

### Feed

The feed is the ordered stream of facts that the monitoring reads. Writers pack events in `perennial_feed_pending`. The sequencer moves each group to `perennial_feed_events` with the next position.

#### `perennial_feed_readers`

One registered reader of the feed.

Fillfactor: 50. CHECK constraints: 2.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `reader_id` | `integer` | no |  |
| `position` | `bigint` | no | the reader's next feed position (it has processed every group below it); saved at most every FEED_POSITION_SAVE_INTERVAL |
| `moved_at` | `timestamp with time zone` | no |  |
| `max_lag` | `interval` | no | declared at registration, at least 1 minute |
| `name` | `text` | no |  |

Indexes:

- `perennial_feed_readers_name_key`: unique `(name)`

#### `perennial_feed_pending`

One group of feed events: the events that one statement of one transaction wrote, packed into one `bytea`.

Fillfactor: 100. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `xact_id` | `bigint` | no | pg_current_xact_id of the writing transaction |
| `seq` | `bigint` | no | from perennial_feed_pending_seq: the place of the row in its transaction |
| `event_count` | `smallint` | no | 1 to FEED_GROUP_EVENTS_MAXIMUM |
| `events` | `bytea` | no | packed events in the writing statement's order (58..2,106 bytes each) |

Indexes:

- `perennial_feed_pending_pages`: BRIN `((xact_id >> 13))` with `pages_per_range = 8`. The sequencer skips the pages whose rows are all moved

#### `perennial_feed_counter`

One row. `next_position` is the position of the next sequenced group. `dropped_below` is the position below which events may be gone. `pending_from` is the transaction id from which the next sequencer transaction looks for pending groups. `open_xact_ids` are the lower ids whose transactions were still open at the last one: it looks at their groups too.

Fillfactor: 50. CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `next_position` | `bigint` | no |  |
| `dropped_below` | `bigint` | no |  |
| `pending_from` | `bigint` | no |  |
| `open_xact_ids` | `bigint[]` | no |  |
| `whole_look_at` | `timestamp with time zone` | no | the last claim of a look at the whole pending table |

Indexes:

- `perennial_feed_counter_one_row`: unique `((true))`

#### `perennial_feed_events`

One sequenced group: a pending row with its position.

Partitioned by RANGE ("position").

| Column | Type | Null | Meaning |
|---|---|---|---|
| `position` | `bigint` | no | dense, from perennial_feed_counter, in sequencer order |
| `xact_id` | `bigint` | no | the writing transaction: its rows have consecutive positions |
| `sequenced_at` | `timestamp with time zone` | no | perennial_clock_timestamp of the sequencer transaction |
| `event_count` | `smallint` | no |  |
| `events` | `bytea` | no |  |

#### `perennial_feed_leaves`

One leaf partition of `perennial_feed_events`. Rows are kept after the drop.

CHECK constraints: 1.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `lower_position` | `bigint` | no |  |
| `upper_position` | `bigint` | no |  |
| `dropped_at` | `timestamp with time zone` | yes |  |
| `state` | `smallint` | no | 1 attached, 2 detaching, 3 dropped |

### Partition ranges



#### `perennial_partition_ranges`

One id range of one retention class. A range covers one leaf partition in each fact table of the class family. Rows are kept after the drop.

CHECK constraints: 3.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `lower_id` | `uuid` | no |  |
| `upper_id` | `uuid` | no |  |
| `closed_at` | `timestamp with time zone` | yes | perennial_clock_timestamp after the id range lock: no live work can write into the range while it is set. NULL again when the range opens again (state 1) |
| `purged_at` | `timestamp with time zone` | yes | set when sealed for pinned-leaf purge (state 5) or marked for purge on a long-closed range (state 2); monotonic once set |
| `dropped_at` | `timestamp with time zone` | yes | set when the last leaf of the range was dropped |
| `range_id` | `integer` | no | the second key of the id range lock |
| `retention_class_id` | `smallint` | no |  |
| `state` | `smallint` | no | 1 open, 2 closed, 3 detaching, 4 dropped, 5 pinned (admission sealed, purge active) |

Foreign keys: `FOREIGN KEY (retention_class_id) REFERENCES perennial.perennial_retention_classes(retention_class_id)`.

Indexes:

- `perennial_partition_ranges_identity`: unique `(retention_class_id, lower_id)`

## Notifications

A write calls no `pg_notify`. It calls `perennial_owe_notice(channel, payload)`, which stores one row in `perennial_notice_outbox` in the writing transaction. A drain, `perennial_send_owed_notices(limit)`, sends the rows after the commit.

One write owes no row: a send of one task by its one statement, on a direct or session-mode connection. A second statement goes to the server with it, in the same round trip. The first such send of a connection sends the two one after the other, and prepares the second after the answer of the first. The server runs the second statement after the commit of the send, in a transaction of its own that writes nothing. It calls `pg_notify` on `perennial_route_<route id>` with the payload `send` when the new entry waits. It sets `synchronous_commit` off for its own transaction, so its commit waits for no WAL flush and for no standby. The send answers when both statements have answered, and the answer is that of the first statement alone. No drain follows such a send.

Through a transaction pooler (`pooler_session_url` is set) the same send is one statement that owes its notice in the outbox. Perennial sends a pooler one statement in one network write.

| Channel | Payload | Sent when |
|---------|---------|-----------|
| `perennial_permits_cluster` | `permit` | A permit of the cluster cap is free |
| `perennial_permits_queue_<queue id>` | `permit` | A permit of the cap of the queue is free. An attempt or a wake-up of any route of the queue gave it back |
| `perennial_route_<route id>` | The run id, the route id, or the word `send`, `start` or `queue_resumed` | An entry on the route becomes claimable |
| `perennial_route_<route id>` | `held:` and the workflow run id | A wake-up that a worker holds got new work. No claim can take it |
| `task_done` | The task run id | A task run ends |
| `run_done` | The workflow run id | A workflow run ends |
| `run_change` | The workflow run id | A fact that a durable function waits for changed |
| `run_reply` | The workflow run id | A durable function replied to a signal |
| `perennial_relay` | `command` | A caller command is queued for the relay |
| `perennial_waiting_runs` | `change` | A run that a durable function waits for changed |
| `perennial_waiting_runs` | `arrival` | A run with a run limit was written in a caller transaction, or with a delay: a worker arrives it at its limit when it is due |
| `perennial_worker_<worker id>` | `declared_dead` | A reaper declared the worker dead. A worker that still runs sends a beat at once and stops |
| `perennial_feed_sequenced` | The last position of the transaction | The feed sequencer moved groups |

A notice is a wake-up signal. It is not a public schema. A listener reads the state again after it.

### Owed Notices

- The drain runs in a transaction of its own. It takes at most `limit` committed rows in id order (`FOR UPDATE SKIP LOCKED`), deletes them, calls `pg_notify` for each, and commits with `synchronous_commit` off. A drain in a transaction that already wrote is refused with `55000`. A `limit` below 1 is refused with `22023`.
- The outbox and the overflow table are `UNLOGGED`. The drain writes no WAL before its commit record. Its commit does not wait for a synchronous standby. PostgreSQL holds its server-wide notify lock for the queue insert and the commit record of the drain only.
- A write that rolls back owes nothing. Two drains never send one row twice.
- `perennial_owe_notice` refuses with `22023` what `pg_notify` refuses: a `NULL` or empty channel, a channel of 64 bytes or more, a payload of 8,000 bytes or more. It also refuses a `NULL` or empty payload, because the empty payload is the gap notice. A refusal fails the write.
- A process drains with the main pool of its handle. A drain runs when a write of the process that owes a notice ends, at each turn of the claim loop of a worker, when the handle reads the commit of a send in the caller transaction, and once at the close of a handle that wrote.
- One drain takes at most 1,048 rows (8 MiB of payloads of the largest size). A drain that takes 1,048 rows is followed by one more. At most one drain runs at a time on one handle.

### What a Listener Reads

- **After the commit.** A notice comes after the commit of its write, about one client round trip later. A write that no running process ends is sent by the next drain of any Perennial process. A worker drains at least every 5 s. On a direct or session-mode connection the notice of a send of one task comes with no round trip between: its statement is on the server when the send commits. When that statement does not run, no drain sends the notice later, and a worker finds the entry at its claim poll, at most 5 s later.
- **No order.** Two drains can send at the same time and commit in either order. Do not read an order of runs from the order of notices.
- **The empty payload is a gap.** A notice with an empty payload means that notices of this channel were not sent. Read the state again.
- **The bound.** The outbox holds at most 65,536 rows. `perennial_owe_notice` checks the bound at each id that is a multiple of 1,024, and at each id while `perennial_notice_overflow` holds a row. When the new id is 65,536 or more above the oldest owed id, the notice is not stored. The write then holds the overflow row of its channel until it ends, or adds that row. A drain sends one empty notice on each channel that has an overflow row, and deletes the rows that no open write holds. A write that is open during one drain gets the empty notice of the next.
- **A crash or a failover.** Both tables are `UNLOGGED`. A crash restart or a promoted standby starts with them empty. The owed notices are lost, and each listener reads a gap at its reconnect.

## Advisory Locks

Advisory locks are transaction-scoped, except two session locks: the install lock, and the lock of namespace 1213354833 at `DETACH PARTITION ... CONCURRENTLY` and at the index build of a purge. The first key of the two-integer form is the namespace.

| Namespace | Lock | Second key |
|-----------|------|------------|
| 1213354823 | Workflow run lock | `perennial_workflow_run_lock_key(workflow_run_id)` |
| 1213354824 | Shape lock | `shape_id` |
| 1213354825 | Id range lock | `range_id`. Creators share it. The close tries it exclusively |
| 1213354826 | Root start id lock | `perennial_workflow_run_lock_key(workflow_run_id)` |
| 1213354827 | Feed registry lock | 0 |
| 1213354828 | Limit key lock | `perennial_run_limit_lock_key(run_limit_id, key_digest)` |
| 1213354829 | Registry order lock | 0. Registration transactions only |
| 1213354830 | Call lock | `hashtext(command_id::text)`. App database only |
| 1213354831 | Feed sequencer lock | 0. The sequencer tries it. Writers never take it |
| 1213354832 | App outbox relay lock | `hashtext(app database name)`. Tried, never waited for |
| 1213354833 | Partition DDL lock | `hashtext(relation name)`. Tried, never waited for. A leaf creation takes it as a transaction lock. A concurrent detach takes it on the parent of the leaf as a session lock. The build of a purge index takes it on the leaf as a session lock |
| 1213354834 | Schema registration lock | 0. Worker registration takes it shared. A later schema migration takes it exclusive. Worker beats never take it |

A transaction takes locks in this order:

1. The first rows: one workflow run row or one schedule state row. A recorded workflow command locks two workflow run rows in ascending id order. Schedule registration locks every schedule state row in ascending order.
2. All advisory locks, in ascending namespace order and ascending second key within a namespace.
3. Live rows, in table order and key order.
4. The permit stripes that it returns a permit to, in ascending (`pool_id`, `stripe`) order. They are its last locks.

A transaction of the core with several statements owes its permit returns. It sets `perennial.permit_returns` to `owed` for the transaction. `perennial_return_permits` then keeps the returns in a list and locks nothing. The commit command calls `perennial_return_owed_permits()` and then commits. A statement in autocommit returns its permits at once.

A tried lock never waits, so it stays outside this order. One of them is the claim of an attempt: a call through `attempt.app` holds it as the last lock before its commit command.

## Functions

The schema has 204 functions. A function that a client calls is part of the install, not an API. 118 of them are the row rule functions: two for each table that has a CHECK constraint, with the names `<table>_row_rules` and `<table>_refuse_row`. The names of the other 86 are:

- `perennial_active_wake_up_span_id`
- `perennial_arm_wake_up`
- `perennial_begin_wake_up`
- `perennial_clock_timestamp`
- `perennial_commit_waits_for_replication`
- `perennial_count_failed_begin`
- `perennial_count_refused_wake_up`
- `perennial_crash_limit_detail`
- `perennial_crash_limit_event_data`
- `perennial_database_failure_delay`
- `perennial_end_task_run`
- `perennial_end_task_run_batch`
- `perennial_end_workflow_run`
- `perennial_enter_workflow_ending`
- `perennial_failed_wake_ups_in_a_row`
- `perennial_feed_claim_whole_look`
- `perennial_feed_drop_decision`
- `perennial_feed_event`
- `perennial_feed_make_leaf`
- `perennial_feed_sequence`
- `perennial_feed_summarise_pages`
- `perennial_feed_task_placement`
- `perennial_feed_waiting`
- `perennial_feed_workflow_event_data`
- `perennial_give_back_sent_alone`
- `perennial_give_back_unbegun_wake_up`
- `perennial_hold_claim_of_attempt`
- `perennial_hold_claim_of_inline_step`
- `perennial_hold_leaf`
- `perennial_id_range_admit`
- `perennial_id_range_admit_one`
- `perennial_insert_version_move_refused_at_ending`
- `perennial_keep_wake_up_for_fresh_confirmation`
- `perennial_lease_expiry_pass`
- `perennial_limit_wait_cycle`
- `perennial_mint_span_id`
- `perennial_mint_trace_id`
- `perennial_next_wake_up_route`
- `perennial_next_wake_up_runs_no_code`
- `perennial_now`
- `perennial_owe_notice`
- `perennial_owe_permit_notice`
- `perennial_owe_run_change`
- `perennial_owed_permit_returns_of`
- `perennial_park_waiting_step_tasks`
- `perennial_place_task`
- `perennial_quarantine_workflow_run`
- `perennial_registry_digest`
- `perennial_release_attempt`
- `perennial_release_attempt_to_isolated_route`
- `perennial_release_begun_attempt`
- `perennial_release_unreached_attempt`
- `perennial_release_unreached_wake_up`
- `perennial_release_wake_up`
- `perennial_renew_attempt_leases`
- `perennial_reset_installation`
- `perennial_retention_cutoff`
- `perennial_return_attempt_permits`
- `perennial_return_owed_permits`
- `perennial_return_permits`
- `perennial_return_permits_now`
- `perennial_return_permits_of_entries`
- `perennial_return_wake_up_permits`
- `perennial_run_limit_arrive_attempt_locked`
- `perennial_run_limit_arrive_locked`
- `perennial_run_limit_arrive_wake_up_locked`
- `perennial_run_limit_grow_key`
- `perennial_run_limit_lock_key`
- `perennial_run_limit_move_place_locked`
- `perennial_run_limit_next_place`
- `perennial_run_limit_remove_waiter_locked`
- `perennial_run_limit_shrink_free`
- `perennial_send_attempts_alone`
- `perennial_send_one_task_run`
- `perennial_send_owed_notices`
- `perennial_settle_sent_alone`
- `perennial_span_carrier`
- `perennial_span_id_from_text`
- `perennial_step_span_id`
- `perennial_steps_recorded_since`
- `perennial_suspect_tasks`
- `perennial_task_fact_leaf_name`
- `perennial_uuid_time`
- `perennial_wait_for_held_lock`
- `perennial_wake_up_claim_expiry_pass`
- `perennial_workflow_fact_leaf_name`
- `perennial_workflow_run_lock_key`

## Trust Boundary

Treat database write access as task-execution privilege. A role that writes the tables can create runs and read stored values. There is no authentication layer between the tables and the workers. A worker resolves a task name only against its own registry, so a row cannot load code. A worker that claims a name it did not register releases the claim with a delay.

## File Location

- `core/store/baseline/`: the baseline files.
- `core/store/src/broker/migrations.rs`: the install.
- `core/store/src/broker/migrations/chain.rs`: the rule that compares the stored chain with the chain of a build.
