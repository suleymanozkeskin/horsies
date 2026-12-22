---
title: Retention Config
section: shared
summary: How long horsies keeps the record of a run - Retention.days and Retention.forever, where a retention is set, how the storage drops records in leaves, and the cluster settings for repeat records, worker snapshots and incident records.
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
| On a task | `@horsies.task(..., retention=)` | `retention:` in the options of the task | `.retention(retention)` on the spec of the task |
| On a durable function or graph | `retention=` | `retention:` | `.retention(retention)` |
| Default of the registry | `Definitions(..., default_retention=)` | `defaultRetention:` in `Definitions` | `Definitions::default_retention(retention)` |
| Repeat records | `Cluster(repeat_records=timedelta(days=n))` | `worker: { cluster: { repeatRecords } }` | `Cluster::new().repeat_records(..)` |
| Worker snapshots | `Cluster(worker_snapshots=)` | `worker: { cluster: { workerSnapshots } }` | `Cluster::new().worker_snapshots(..)` |
| Incident records | `Cluster(incident_records=)` | `worker: { cluster: { incidentRecords } }` | `Cluster::new().incident_records(..)` |
| Read the health checks | `app.ops.health()` | `app.ops.health()` | `app.ops().health()` |

The text and the code examples of this page are Python.

## Values

| Value | Meaning |
|-------|---------|
| `Retention.days(count)` | Whole days, 1 to 18,250. |
| `Retention.forever()` | The record is never dropped. |

## Where It Is Set

1. The definition: `@horsies.task(..., retention=...)`, `@horsies.durable_function(..., retention=...)`, `@horsies.graph(..., retention=...)`.
2. The registry: `Definitions(..., default_retention=...)`. The default is 7 days. It is the retention of each definition that names none.

The core resolves the retention of a run. A send or start that names no retention (`retention=None` or no `retention=` argument) carries none; the core takes the class of the registered definition: its `retention`, else the `default_retention` of `Definitions`. A call that names a `retention` uses that class for the run. The class must be registered: a registration or call that names a class with no registered worker returns the deploy error `RETENTION_CLASS_NOT_REGISTERED`.

A schedule has its own `retention=`. A schedule that names none uses the retention class of its target.

When a worker registers an existing workflow name and version with another declared `retention`, the stored class of that version becomes the new declared class for new runs. Open runs keep the class they started with.

```python
from datetime import timedelta

import horsies
from horsies import AsyncAttempt, Definitions, Execution, Ok, Retention, TaskResult


@horsies.task(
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

The storage drops a whole leaf, with a `DETACH PARTITION ... CONCURRENTLY`, when every run of the leaf is older than the retention. A record therefore lives at least its retention and at most its retention plus `leaf_days`. A retention of 90 days keeps a record for 90 to 96 days. A retention of 7 days keeps it for 7 to 8 days.

A leaf that holds a run that is still open is not dropped. The health check `PINNED_RANGES` of `app.ops.health()` reports the id windows that open runs pin, and the oldest open run.

## Cluster Retention

`Cluster` holds the retention of the records that do not belong to a run. A worker registers it, and it is the same for the whole database.

| Setting | Default | Bound | Record |
|---------|---------|-------|--------|
| `repeat_records` | 1 day | days, 1 to 1,825 | The request records of unkeyed sends and starts. `app.repeat` needs them to repair a lost reply. |
| `worker_snapshots` | 7 days | days, 1 to 1,825 | The snapshots of workers that `app.ops.health()` reads. |
| `incident_records` | 30 days | days, 1 to 1,825 | The records of child process incidents. |

```python
from datetime import timedelta
from horsies import Cluster

cluster = Cluster(repeat_records=timedelta(days=2), worker_snapshots=timedelta(days=7), incident_records=timedelta(days=30))
```

Pass the value to the worker: `Worker(..., cluster=cluster)`.

`AsyncHorsies.create` refuses a value outside the bound with `VALUE_OUT_OF_BOUND`. A part of a day is refused with `DURATION_NOT_WHOLE_DAYS`.

## Next Steps

- [App Configuration](/horsies/configuration/app-config/)
- [Autovacuum Tuning](/horsies/operations/autovacuum-tuning/)
