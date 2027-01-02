---
title: Retention Config
section: shared
summary: How long Perennial keeps the record of a run - Retention.days and Retention.forever, where a retention is set, how the storage drops records in leaves, and the cluster settings for repeat records, worker snapshots and incident records.
related: [app-config, ../workers/worker-architecture, ../operations/autovacuum-tuning]
tags: [configuration, retention, partitions, cluster]
---

# Retention Config

A retention says how long the record of a run is kept: its input, its attempts, its outcome and, for a workflow, its steps.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Days | `Retention.days(count)` | `Retention.days(count)` | `Retention::days(count)` |
| Forever | `Retention.forever()` | `Retention.forever()` | `Retention::forever()` |
| On a task | `@perennial.task(..., retention=)` | `retention:` in the options of the task | `.retention(retention)` on the spec of the task |
| On a durable function or graph | `retention=` | `retention:` | `.retention(retention)` |
| Default of the registry | `Definitions(..., default_retention=)` | `defaultRetention:` in `Definitions` | `Definitions::default_retention(retention)` |
| Repeat records | `Cluster(repeat_records=timedelta(days=n))` | `Definitions({ cluster: { repeatRecords } })` | `Cluster::new().repeat_records(..)` |
| Worker snapshots | `Cluster(worker_snapshots=)` | `Definitions({ cluster: { workerSnapshots } })` | `Cluster::new().worker_snapshots(..)` |
| Incident records | `Cluster(incident_records=)` | `Definitions({ cluster: { incidentRecords } })` | `Cluster::new().incident_records(..)` |
| Read the health checks | `app.ops.health()` | `app.ops.health()` | `app.ops().health()` |

The text and the code examples of this page are Python.

## Values

| Value | Meaning |
|-------|---------|
| `Retention.days(count)` | Whole days, 1 to 18,250. |
| `Retention.forever()` | The record is kept forever. It is never dropped and never purged. |

## Where It Is Set

1. The definition: `@perennial.task(..., retention=...)`, `@perennial.durable_function(..., retention=...)`, `@perennial.graph(..., retention=...)`.
2. The registry: `Definitions(..., default_retention=...)`. The default is 7 days. It is the retention of each definition that names none.

The core resolves the retention of a run. A send or start that names no retention (`retention=None` or no `retention=` argument) carries none; the core takes the class of the registered definition: its `retention`, else the `default_retention` of `Definitions`. A call that names a `retention` uses that class for the run. The class must be registered: a registration or call that names a class with no registered worker returns the deploy error `RETENTION_CLASS_NOT_REGISTERED`.

A schedule has its own `retention=`. A schedule that names none uses the retention class of its target.

A workflow run, its steps, its child runs and the runs of its end hooks are one tree. Every run of the tree has the retention of the root workflow run. The `retention` of a step task or of a child workflow applies only when that definition is sent or started on its own (`app.send`, `app.start`, `ctx.send`, `ctx.start`).

When a worker registers an existing workflow name and version with another declared `retention`, the stored class of that version becomes the new declared class for new runs. Open runs keep the class they started with.

```python
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, Retention, TaskResult


@perennial.task(
    "charge",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    retention=Retention.days(90),
)
async def charge(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"charged {input}")


DEFINITIONS = Definitions(tasks=(charge,), default_retention=Retention.days(14))
```

## How Records Are Dropped

The storage groups the records of one retention into leaves. A leaf holds the runs that were created in a window of `leaf_days` days, with

```text
leaf_days = max(1, ceil(retention_days / 16))
```

1. A leaf closes when its window has passed and no run of it is open.
2. The storage drops a closed leaf as a whole, with a `DETACH PARTITION ... CONCURRENTLY`, when the retention has passed since the leaf closed.

Both steps are part of the partition pass. The pass also creates the leaves of the days ahead. A worker runs it in every recovery turn, at the shortest of 30 s, `claim_lease` and `beat_interval`. The pass has no interval setting of its own. See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

So the record of an ended run lives at least its retention after the end of the run. When no run of its leaf stays open, it is dropped at most `leaf_days` later while workers run: a retention of 90 days keeps a record for 90 to 96 days, and a retention of 7 days keeps it for 7 to 8 days.

Retention counts only time that a worker saw go by. Each partition pass and each purge pass records the time of the database server:

- When more than one hour lies between two passes, the clock of the server stepped ahead, or no worker ran. Perennial does not count this time, so the records live longer by it.
- A step ahead of up to one hour counts as time. A record can go before its retention ends by at most that.
- A clock that is set back deletes nothing early, also when it is set ahead again after the next pass. Records then live longer by each step ahead.
- A clock that is set back and ahead again between two passes is not seen. A run that ends in that time gets an end time that is too early, so its record can go before its retention ends. The partition pass runs in every recovery turn, so this time is short while a worker runs.

The worker logs one warning for each such gap, and one when the clock steps back. The gauge `perennial.retention.clock.not_counted` shows the time that does not count now. A gap leaves it when the longest retention of the database has passed after it.

A run that stays open pins its leaf: the leaf does not close. When the retention has passed since the window of a pinned leaf, Perennial purges the leaf row by row. The ended runs go when their own retention has passed. The open run stays, and so does every run of its tree. The health check `PINNED_RANGES` of `app.ops.health()` reports the id windows that open runs pin, and the oldest open run.

## Cluster Retention

`Cluster` holds the retention of the records that do not belong to a run. It is a part of the definitions, and it holds for the whole database.

| Setting | Default | Bound | Record |
|---------|---------|-------|--------|
| `repeat_records` | 1 day | days, 1 to 1,825 | The records that answer a repeat after a lost reply: the held calls of a caller transaction, the operator commands (a cancel, a pause, a fail and the others) with their answers, and a key after its keep window. The same command within this time gives the stored answer of the first. Later, no call can tell what the first one did. |
| `worker_snapshots` | 7 days | days, 1 to 1,825 | The snapshots of workers that `app.ops.health()` reads. |
| `incident_records` | 30 days | days, 1 to 1,825 | The records of child process incidents. |

```python
from datetime import timedelta
from perennial import Cluster

cluster = Cluster(repeat_records=timedelta(days=2), worker_snapshots=timedelta(days=7), incident_records=timedelta(days=30))
```

Pass the value to the definitions: `Definitions(..., cluster=cluster)`.

`perennial check` and `AsyncPerennial.create` refuse a value outside the bound with `VALUE_OUT_OF_BOUND`. A part of a day is refused with `DURATION_NOT_WHOLE_DAYS`.

## Next Steps

- [App Configuration](/perennial/configuration/app-config/)
- [Autovacuum Tuning](/perennial/operations/autovacuum-tuning/)
