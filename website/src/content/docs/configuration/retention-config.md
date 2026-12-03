---
title: Retention Config
section: shared
summary: How long records live, and how their storage is kept ahead.
related: [recovery-config, app-config, ../../tasks/sending-tasks]
tags: [configuration, retention, partitions]
---

## Overview

`AppConfig.retention` answers one question: **how long does a record
survive, and how is its storage prepared and reclaimed?**

That is a different question from recovery. Recovery is about work that
went wrong — stale claims, dead runners, the thresholds for noticing.
Retention is about work that went right and is now history. A knob that
decides when a record is deleted was never a recovery knob, so as of
this release it no longer lives on `RecoveryConfig`.

The API is on the client pages: [Retention Configuration](/horsies/configuration/app-config/#retention-configuration) (Python) and [AppConfig](/horsies/rust/configuration/app-config/#appconfig) (Rust), and [Retention](/horsies/typescript/configuration/app-config/#retention) (TypeScript).

## Retention per queue

`queue_retention` maps a queue name to how long a task sent on it keeps
its history record, or to `None` to keep it forever. It is the setting
most deployments want: retention usually varies by what the work *is*,
and the queue already says that. For example: `emails` 7 days (noisy,
short-lived), `reports` 90 days, `audit` forever. The Python example is in
[Retention per Queue](/horsies/configuration/app-config/#retention-per-queue).

A queue with no entry is unchanged: its tasks take the 30-day default
class.

A period is **whole days, from 1 to 1825** (five years). The config
refuses any other value when it loads: a fractional day such as
36 hours, zero, or more than 1825 days. History partitions
are daily, so a finer period would only make another set of partitions
with the same behaviour. It is refused, never rounded.

Any configured queue name can be mapped, whatever its length or its
characters.

### A class is its period

A retention class is identified by its period, and its key is
`standard_<days>d`:

| Period | Class key |
|---|---|
| 7 days | `standard_7d` |
| 30 days (the default) | `standard_30d` |
| 365 days | `standard_365d` |

Queues mapped to the same period share one class: `emails` and `alerts`,
both mapped to 7 days, stamp `standard_7d`. You see the key in monitoring, in the
`retention_class_key` column, and in partition names
(`horsies_task_history_standard_7d_...`).

The key is a function of the period, so a key always means one duration.
Two processes cannot disagree about it, and a changed period cannot
change a class that already holds rows.

### Which class a send gets

Highest precedence first:

1. **What the send asks for** — the retention option of the send. Choosing
   30 days explicitly is a choice and beats the mapping.
2. **The queue's mapping**, if it has one.
3. **`standard_30d`**, the 30-day default.

Omitting the argument therefore means "the queue's mapping if there is
one" — not 30 days unconditionally.

The same precedence applies wherever a task is enqueued: a send, a
delayed send, a schedule firing on its cron, and a workflow node's
backing task. A cron fire
resolves from the scheduler process's own configuration, and a workflow
node from the queue its node runs on. The class is chosen at enqueue in
every case.

For example, a send on the mapped `emails` queue keeps its record 7 days;
a send on the same queue that asks for 30 days keeps its record 30 days.
The send API is on the client pages:
[Send With a Listed Retention Period](/horsies/tasks/sending-tasks/#send-with-a-listed-retention-period)
(Python) and [Send Options](/horsies/rust/tasks/sending-tasks/#send-options) (Rust), and [Send Options](/horsies/typescript/tasks/sending-tasks/#send-options) (TypeScript).

An explicit finite period must be one this process registers: the
default, a mapped period, or one in `retention_periods`. Any other period
is refused at the send call, before anything is written. `None` keeps the
record forever.

### Editing a mapping

A changed period is another class:

| Time | `queue_retention['emails']` | New sends land in | Older records |
|---|---|---|---|
| Monday | 7 days | `standard_7d` | — |
| Friday | 14 days | `standard_14d` | still in `standard_7d`, dropped on their 7-day promise |

The class is decided **when the task is sent** and recorded on the row. A
resend replays the class its original send chose, so editing the map
governs later sends and never reaches a task already in flight.

### What each class costs

Each class has its own parent table, one daily table for each day it
keeps plus the days kept ahead (`history_leaf_horizon_days`), and two
indexes on each daily table. All of them are created ahead and checked on
every maintenance pass. At the default horizon of 3 days, a 7-day class
keeps about 11 daily tables, a 365-day class about 369, and a 1825-day
class about 1,830. Queues with one period share them, so the cost grows
with the number of distinct periods, not with the number of queues.

### Migrating from `queue_terminal_record_retention_hours`

`queue_retention` is the direct successor. The mapping is the same idea
with a duration instead of an hour count, and it now drops partitions
rather than deleting rows:

| 0.4.x | Here |
|---|---|
| `queue_terminal_record_retention_hours={'emails': 168}` | `queue_retention={'emails': timedelta(days=7)}` |
| `{'audit': None}` (no pruning) | `{'audit': None}` (forever) |
| Row delete, space returned by autovacuum | Partition drop, space returned at once |

## What ages by what

Three categories age by three mechanisms, and only one of them is a row
delete:

| Category | Mechanism | Setting |
|---|---|---|
| Terminal **task** records | **Partition drop** — records live in `horsies_task_history`, partitioned by the retention class assigned at enqueue; a partition past its class's window is dropped whole | `queue_retention` per queue, or `retention` per send |
| Heartbeats | **Partition drop** — hourly partitions drop whole | `heartbeat_leaf_horizon_hours` (the window, and the coverage ahead) |
| Terminal **workflow** records | **Row delete** in batches | `terminal_record_retention_hours` |
| Worker states | **Row delete**, same sweep | `worker_state_retention_hours` |

A partition drop returns its space to the filesystem at once. A row
delete marks tuples dead and returns nothing until autovacuum reaches
them, so the two are not interchangeable — which is why terminal task
records use the first.

## Guarantees That End with Retention

A guarantee that reads a record holds only while the record exists. The
table gives each such guarantee, the record that it reads, when the record
ends, and the setting that moves the end.

| Guarantee | Record | Ends | Setting |
|---|---|---|---|
| A repeat of a keyed send returns the first task, or a conflict that names it | The key reservation | It holds while the task is live. It ends when the key horizon has passed after the end of the task. The horizon is the key's, else the task's, else the app's, at most 1825 days and at most the period of the retention class of the task | The key horizon ([The Key Horizon](/horsies/tasks/sending-tasks/#the-key-horizon)); see [Make the Send Repeatable](/horsies/operations/atomic-enqueue-and-topology/#make-the-send-repeatable-with-an-idempotency-key) |
| A read of the answer of a send or a rerun in the caller's transaction (`command_result`): a key replay, a key conflict, or a rerun refusal (source live, absent, not eligible, input unavailable, corrupt) | The row of `horsies_command_answers` | It expires at its `recorded_at` plus the period of the retention class of the send or rerun. The reaper deletes it. It never expires for the `forever` class. After it, `command_result` answers "not recorded" | The retention of the send or rerun; see [The Answer After the Commit](/horsies/operations/atomic-enqueue-and-topology/#the-answer-after-the-commit) |
| A read of the answer of a send or a rerun in the caller's transaction that created the task: `enqueued` | The task itself: its live row, then its history record | As the history record of the task, below. After it, `command_result` answers "not recorded" | As the history record of the task, below |
| A start with the same workflow id returns the first workflow | The workflow row | At least `terminal_record_retention_hours` after the end of the workflow: 720 hours (30 days) by default. The next retention sweep deletes it. A workflow that has a live task keeps its row | `terminal_record_retention_hours`; `None` keeps the rows |
| A read of a finished task: its status, result, error and attempts. A rerun of the task | The task history record. The attempts are archived in it | At least the period of its retention class after the end of the task: 30 days by default. See [Retention classes](#retention-classes) | `queue_retention`, or the retention of the send; `None` keeps the record |
| A read of the heartbeats of a task | The hourly heartbeat partition | At least `heartbeat_leaf_horizon_hours` after the end of its UTC hour: 6 hours by default, 2 to 48. The next maintenance pass drops it | `heartbeat_leaf_horizon_hours` |

For a longer dedupe or audit horizon, raise the setting, or keep your own
record of the key or of the outcome.

The key horizon of a task is at most the period of its retention class.
A key reservation therefore ends no later than the history record of its
task. The cap is checked when the app is built (the app and task horizons)
and at the send (the key's horizon, and a send with a shorter retention
than the horizon). For the `forever` class the cap is 1825 days.

The table `horsies_command_answers` holds one row for each of three kinds: a key replay, a key conflict and a rerun refusal. The row count is the answers written per second times the period of the class in seconds. For the `forever` class no row expires, so each answer adds one row for good.

## Retention classes

Every task carries a retention class, assigned at enqueue and
snapshotted on the row; its window cannot be changed afterwards. Which
class it gets follows the precedence above: what the send asks for, then
the queue's `queue_retention` mapping, then the immutable 30-day class.
An explicit `None` keeps the record forever. See
[Sending Tasks](../../tasks/sending-tasks#keep-a-terminal-record-forever).

### Periods a send chooses

A send can choose a finite period that no queue maps. List it in
`retention_periods`, so that the maintenance owner registers its class,
for example 365 days and 2 days. The Python example is in
[Periods a Send Chooses](/horsies/configuration/app-config/#periods-a-send-chooses).

A listed period follows the same rule as a mapped one: whole days from 1
to 1825. A period listed twice is refused.

**A period is a minimum.** History partitions span one day and drop only
once the whole day is past the period, so a row survives between the
period and the period plus one day.

**Validation is per-process.** The periods a send may choose come from
this process's config, so the send-time check costs no database round
trip. A process whose config omits a period refuses it, even if another
process registered its class in the same database. The worker fleet's
config must contain every period that producers send: the maintenance
owner registers the classes of its own config, and a task whose class is
not registered has no partition to move into when it finishes.

### Classes from earlier versions

Classes made before 0.6.1 stay registered: the `q_<queue>_<duration>`
classes of `queue_retention`, and the classes declared by name in the
removed `retention_classes`. Their rows are deleted on their own
durations, and new sends never stamp them. Nothing needs to be removed.

A class declared by name before 0.6.1 can hold a key of the form
`standard_<n>d` with another duration, for example `standard_14d` with
7 days. A process that maps or lists 14 days then refuses to initialize
its broker, and the error names the key and both durations. Choose
another number of days for that period.

## Partition coverage

| Setting | Default | Controls |
|---|---|---|
| `history_leaf_horizon_days` | 3 | complete future daily history partitions kept ahead of writes (2–14) |
| `heartbeat_leaf_horizon_hours` | 6 | complete future hourly heartbeat partitions kept ahead, and the hours that a heartbeat partition is kept after its hour ends (2–48) |
| `partition_maintenance_interval_seconds` | 900 | seconds between coverage and pruning passes (60–3600) |

`history_leaf_horizon_days` decides how far **ahead** storage is
prepared, not how long records live. Raising `history_leaf_horizon_days`
does not keep tasks longer. `heartbeat_leaf_horizon_hours` decides both:
the hourly partitions kept ahead, and the hours that a heartbeat partition
is kept after its hour ends.

The same pass that creates partitions ahead also drops those past their
horizon. A refused drop — recovery evidence still pinning it, or a
reader holding the detach past its timeout — is skipped, reported with
its reason on the worker health surface, and retried each pass until the
blocker clears.

A class that cannot be served is contained to itself. Its failure is
recorded against its own key, the remaining classes still get their
partitions, and the pass reports the refusal naming every class that
failed. Two properties follow, and both are the point:

- **The failure cannot spread.** Classes are served in key order, so an
  unbounded failure would deny partitions to every class sorting after
  it — a problem with one class becoming a coverage gap across the
  deployment.
- **The health surface goes red.** A refusal is a value the pass
  returns and the health surface reports. Coverage health tells you
  whether the owner could run, so a pass that cannot do its job must
  never read the same as one that succeeded.

### A partition dropped outside the library

A history or heartbeat partition can be dropped directly: `DROP TABLE`
on a leaf, or a teardown that removes relations before their catalog
rows. The leaf catalog then records the partition as attached while
its relation is gone. The records that the relation held are gone with
it and cannot be recovered.

What the coverage pass does about it:

| Partition | What the next pass does |
|---|---|
| Inside the coverage horizon (today, the next `history_leaf_horizon_days`, and the heartbeat hours of `heartbeat_leaf_horizon_hours`) | Creates the partition again, with its indexes, and publishes the readers. Terminal writes and heartbeats of that range work again |
| Older than the horizon | Leaves out of the readers and reports under `absent_leaves`. Coverage creates nothing for it |

A partition inside the horizon is created again in one transaction:

1. The pass takes the lock of the leaf and the lock of its class
   partition.
2. The catalog row moves to `horsies_task_history_leaf_losses`, with the
   time the pass found the loss (`found_at`).
3. The partition, its new catalog row and its indexes are created.
4. A history partition is analyzed, and the readers are published.

A lock that is not granted rolls back the whole transaction. The next
pass tries again.

The pass logs a warning for each partition that it creates again. The
coverage health payload names these partitions under
`recreated_lost_leaves`.

The library never deletes or changes a row of
`horsies_task_history_leaf_losses`. Each row is the evidence of one
unexpected loss: the partition, its class, its range, when it was
created and when the loss was found. Read the table to see the losses:

```sql
SELECT leaf_name, class_key, lower_anchor, upper_anchor, leaf_created_at, found_at
FROM horsies_task_history_leaf_losses
ORDER BY found_at;
```

Delete a row after you review it.

The pass creates a lost partition again only when the catalog row
matches the partition exactly and nothing else holds one of its index
names. Every other disagreement between the catalog and the database is
reported and left for an operator:

- a relation with the partition name and no catalog row;
- a catalog row with another class, range or index version, or one that
  records a detach or a drop;
- a relation that is not attached, or has another range;
- an index name of the partition held by another relation.

The reaper runs the pass every `partition_maintenance_interval_seconds`
(900 s by default), and each worker start runs it too.

When an in-horizon partition is dropped out of band, the published
readers still name it until the next pass:

- A read of history that probes the dropped partition fails with SQLSTATE
  `55H01` (history leaf missing, class 55). Every client reads it as
  retryable. This applies to each terminal write of every class (the
  duplicate guard), a repeat send, a cancel, a send or a rerun in the
  caller's transaction, and the result and detail reads of an id that the
  live table does not hold. Nothing of the refused statement commits.
- A worker sends a refused end write again within its span. A worker with
  `database_outage_tolerance` `None` holds no end, but it also sends an end
  again within its one span when the send was refused with `55H01`.
- A worker that meets the refusal runs the coverage pass early, outside
  the reaper gate. Each reaper pass also reads
  `horsies_history_readers_current()` first. Readers that are not current
  run the coverage pass in that reaper pass, before the recovery steps.
- A worker runs at most one early pass per spacing. The spacing starts at
  5 s. It doubles after a pass that does not end `Ensured`, and after a pass
  that another refusal follows within the spacing. It stops at
  `partition_maintenance_interval_seconds`. It goes back to 5 s only after
  one spacing with no refusal.
- With N workers, up to N reaper reads per check interval and up to N
  early passes per spacing run. The per-leaf locks of the pass serialize
  the repairs.
- A send or a rerun in the caller's transaction that meets `55H01` has the
  retry rule `WHEN_CAUSE_CLEARS`: roll back, and send again in a new
  transaction after the next coverage pass.

The pass ends the refusal: it creates the partition again, or publishes
the readers without it.

To remove partitions on purpose, delete the catalog rows first, let the
readers republish, and drop the relations last. A partition removed in
that order is not a loss.

## Row-delete sweep

| Setting | Default | Controls |
|---|---|---|
| `terminal_record_retention_hours` | 720 | terminal **workflow** rows; `None` disables |
| `worker_state_retention_hours` | 168 | worker-state snapshots; `None` disables |
| `retention_sweep_interval_seconds` | 300 | seconds between sweeps (30–86400) |
| `retention_delete_batch_size` | 500 | rows per DELETE batch (50–10000), one commit each |

Deleting a workflow also removes any unconsumed crashed-worker
progression evidence still waiting in the outbox, so retention is never
held up by a stalled consumer.

A workflow batch counts the node rows and the event rows
(`horsies_workflow_events`) of its workflows against
`retention_delete_batch_size`, and deletes them with their workflows. The
first workflow of a batch always goes, so a workflow with more rows than
the batch size is deleted alone.

Deleting a terminal workflow row frees its `workflow_id`. A later start with
that id starts a new workflow, with no compare of the start command. See
[Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/).

The events of a run live as long as its workflow record, and the history
record of each task lives as long as its retention class. When a class is
shorter than `terminal_record_retention_hours`, the history record of a
moved task goes first: the `TASK_MOVED` event of the run then points to a
record that no longer exists.

## Paused-workflow expiry

| Setting | Default | Controls |
|---|---|---|
| `paused_workflow_cancel_after` | `None` | age past which a PAUSED workflow is expired by policy (`WorkflowStatus.EXPIRED`); a positive duration of at most 365,000 days |

`None` disables the sweep, so no deployment changes behaviour without
declaring the rule.

The age is at most 365,000 days (1,000 years of
365 days). The expiry selects the workflows whose last update is before
`now()` minus the age, and PostgreSQL's lowest timestamp is
4714-11-24 BC. With this bound, `now()` minus the age stays inside the
timestamp range for any `now()` from year 1 AD on, so the sweep cannot
fail on the age. A longer age is refused when the config is built, with
`CONFIG_INVALID_RETENTION` (HRS-216). This lives here rather than under recovery because
expiring a workflow that has sat paused past a declared age is a policy
about how long a record stays actionable — data lifecycle, not a
response to a crash.

## Moved from RecoveryConfig

These fields previously lived on `RecoveryConfig`. Setting one there now
fails at construction, naming its new home; there is no alias and no
deprecation shim, per the pre-1.0 posture.

```
error[HRS-204]: terminal_record_retention_hours moved to AppConfig.retention
   = note: it governs how long records live, not how stalled work is detected
   = help: set AppConfig.retention.terminal_record_retention_hours
```

Every misplaced field is reported at once, so one edit fixes the config.
