---
title: Rerun in Your Transaction
section: python
summary: rerun_task_in_async and app.rerun_task_in_async - re-execute a terminal task as a new task, in the transaction of the caller - with its command, its enqueue policy, the trace carrier of the caller, its outcomes and its errors.
related: [../monitoring/action-semantics, ../operations/atomic-enqueue-and-topology, ../configuration/retention-config, ../tasks/sending-tasks, ../observability/tracing]
tags: [operations, rerun, rerun_task_in, rerun_task_in_async, RerunCommand, RerunEnqueuePolicy, RerunOutcome, history, transaction, tracing]
---

# Rerun in Your Transaction

`rerun_task_in_async` re-executes a terminal task as a new task with a new id. It runs its statements on a SQLAlchemy `AsyncConnection` of the caller, so the new task commits or rolls back with the writes of the caller. Which tasks can be rerun, and what each outcome means, is on [Task rerun](/horsies/monitoring/action-semantics/#task-rerun). `app.rerun_task_in_async` is the same rerun with the tracing setting of the app: see [Rerun with the Trace of the Caller](#rerun-with-the-trace-of-the-caller).

## Rerun a Task

```python
from datetime import timedelta
from typing import assert_never
from uuid import UUID

from sqlalchemy.ext.asyncio import create_async_engine

from horsies import (
    RerunCommand,
    RerunEnqueued,
    RerunEnqueuePolicy,
    RerunInputCorrupt,
    RerunInputUnavailable,
    RerunKeyConflict,
    RerunKeyReplay,
    RerunNotEligible,
    RerunOutcome,
    RerunSourceAbsent,
    RerunSourceCorrupt,
    RerunSourceLive,
    TransactionNotUsable,
    rerun_task_in_async,
)

engine = create_async_engine('postgresql+psycopg://user:pass@localhost:5432/mydb')


async def rerun_failed_task(source_task_id: UUID) -> RerunOutcome:
    async with engine.begin() as connection:
        return await rerun_task_in_async(
            connection,
            RerunCommand(source_task_id=source_task_id, good_until=None),
            RerunEnqueuePolicy(
                retention=timedelta(days=30),
                retain_rerun_input=True,
                reservation_window=timedelta(hours=24),
            ),
            registered_task_codes=app.registered_task_codes(),
        )


def describe(outcome: RerunOutcome) -> str:
    match outcome:
        case RerunEnqueued(new_task_id=new_task_id):
            return f'enqueued as {new_task_id}'
        case RerunKeyReplay(existing_task_id=existing_task_id):
            return f'this rerun exists: {existing_task_id}'
        case RerunKeyConflict(owner_task_id=owner_task_id):
            return f'the key is held by {owner_task_id}'
        case RerunSourceLive(task_id=task_id):
            return f'{task_id} is still live'
        case RerunSourceAbsent(task_id=task_id, reason=reason):
            return f'{task_id} is held nowhere: {reason.value}'
        case RerunSourceCorrupt(task_id=task_id, detail=detail):
            return f'{task_id} does not decode: {detail}'
        case RerunNotEligible(task_id=task_id, reason=reason):
            return f'{task_id} is not eligible: {reason.value}'
        case RerunInputUnavailable(task_id=task_id, disposition=disposition):
            return f'{task_id} has no stored input: {disposition}'
        case RerunInputCorrupt(task_id=task_id, detail=detail):
            return f'{task_id} has a corrupt input: {detail}'
        case TransactionNotUsable(subject=subject, cause=cause):
            return f'{subject}: {cause}'
        case _ as unreachable:
            assert_never(unreachable)
```

`engine.begin()` commits when the block ends without an error. Add the writes of your application to the same block to commit them with the rerun.

## Check of the Stored Retry List

Before the write, the rerun checks the `retry_for` list that the source stores against the codes of your app. `registered_task_codes` maps the name of each task that the app registers to the codes that it declares (`error_codes`); `app.registered_task_codes()` gives it, and `app.rerun_task_in_async` and `app.rerun_task_in` pass it themselves.

- A built-in code passes for every task.
- A custom code passes when the app registers the task and the task declares the code.
- A custom code that the task does not declare raises `CorePreconditionFailed` (`RerunErrorCode.RETRY_CODE_NOT_DECLARED`): the new task would not retry on the code that the stored list names.
- A custom code of a task that the app does not register raises `CorePreconditionFailed` (`RerunErrorCode.TASK_NOT_REGISTERED`): the code cannot be checked.

Each refusal writes nothing and is not retryable. The message names the task and the code. A stored list of built-in codes only, or no retry policy, needs no registered task.

## Rerun with the Trace of the Caller

`app.rerun_task_in_async` is `rerun_task_in_async` with the tracing setting of the app. With `AppConfig(tracing=OtelTracing())`, the new task stores the trace carrier of the caller's current OpenTelemetry context, with its trace id. Each attempt of the new task is then a child of the caller's span. The rerun opens no span of its own.

```python
from datetime import timedelta
from opentelemetry import trace
from pydantic import SecretStr

from horsies import AppConfig, OutageTolerance, Horsies, OtelTracing, PostgresConfig

app = Horsies(
    AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        database=PostgresConfig(
            database_url=SecretStr('postgresql://user:pass@localhost:5432/mydb'),
        ),
        tracing=OtelTracing(),
    ),
)
tracer = trace.get_tracer('myapp.support')


async def rerun_from_support_request(source_task_id: UUID) -> RerunOutcome:
    with tracer.start_as_current_span('support rerun'):
        async with engine.begin() as connection:
            return await app.rerun_task_in_async(
                connection,
                RerunCommand(source_task_id=source_task_id, good_until=None),
                RerunEnqueuePolicy(
                    retention=timedelta(days=30),
                    retain_rerun_input=True,
                    reservation_window=timedelta(hours=24),
                ),
            )
```

- The carrier is the one that the global propagator injects, as at a send. See [Tracing Setup](/horsies/observability/tracing-setup/#set-the-propagator).
- With no valid span in the current context, the new task stores no carrier.
- With `NoTracing()` (the default), the new task stores no carrier, and the rerun imports no `opentelemetry` module.
- `rerun_task_in_async` has no app, so its new task never stores a carrier: each attempt is the root of a new trace.
- The carrier of the source task is never copied.
- `app.rerun_task_in` is the same rerun on a blocking SQLAlchemy `Connection`.

## API Reference

### `async rerun_task_in_async(connection: AsyncConnection, command: RerunCommand, policy: RerunEnqueuePolicy, *, registered_task_codes: Mapping[str, tuple[str, ...]]) -> RerunOutcome`

| Parameter | Type | Description |
|-----------|------|-------------|
| `connection` | `sqlalchemy.ext.asyncio.AsyncConnection` | The connection of the caller. Two statements run in its transaction: the read of the source, then, for a source that can be rerun, the enqueue of the new task |
| `command` | `RerunCommand` | The source task and the choices of the new task |
| `policy` | `RerunEnqueuePolicy` | The enqueue policy of the new task |
| `registered_task_codes` | `Mapping[str, tuple[str, ...]]` | The codes that each task of the app declares, by task name: `app.registered_task_codes()`. See [Check of the Stored Retry List](#check-of-the-stored-retry-list) |

**Returns:** `RerunOutcome`. Each outcome other than `RerunEnqueued` writes nothing. The new task stores no trace carrier.

**Raises:** each of these writes nothing.

| Error | When |
|-------|------|
| `ValueError` | The retention class of `policy.retention` is not registered: add the period to `queue_retention` or `retention_periods` of the maintenance owner, and rerun after its next pass. Also: `idempotency_key` breaks the key rules, the id of the new task could not be minted, or a code set of `registered_task_codes` is not a declared code set |
| `CorePreconditionFailed` (`horsies`) | The database was installed by the Rust client, or records no client. Or the stored retry list of the source names a custom code that the task does not declare, or of a task that the app does not register. `subject` is `rerun_task_in`; `retryable` is `False` |
| `ForkedAfterCoreStart`, `CoreStopped` (`horsies`) | The core of this process cannot run: see [Process-State Refusals](/horsies/tasks/error-types/#process-state-refusals) |
| A database error | A statement failed. It raises from the driver of `connection` |

### `async app.rerun_task_in_async(connection: AsyncConnection, command: RerunCommand, policy: RerunEnqueuePolicy) -> RerunOutcome`

`rerun_task_in_async` with the tracing setting of the app and its own `registered_task_codes()`: the same statements, outcomes and errors. With `OtelTracing()` the new task stores the trace carrier of the caller's current context; see [Rerun with the Trace of the Caller](#rerun-with-the-trace-of-the-caller). It does not commit.

### `app.rerun_task_in(connection: Connection, command: RerunCommand, policy: RerunEnqueuePolicy) -> RerunOutcome`

`app.rerun_task_in_async` on a blocking connection. `connection` is a `sqlalchemy.Connection`, for example of `create_engine(...).begin()`. The same statements, trace carrier, outcomes and errors. It does not commit.

### `RerunCommand`

A frozen dataclass.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `source_task_id` | `UUID` | required | The terminal task to rerun |
| `good_until` | `datetime \| None` | required | The latest start time of the new task, or `None` for no limit. It has no default, so each rerun states it |
| `idempotency_key` | `str \| None` | `None` | The idempotency key of the rerun. The key rules are on [Atomic Enqueue and Topology](/horsies/operations/atomic-enqueue-and-topology/#make-the-send-repeatable-with-an-idempotency-key) |

### `RerunEnqueuePolicy`

A frozen dataclass. The new task does not take the policy of its source.

| Field | Type | Description |
|-------|------|-------------|
| `retention` | `timedelta \| None` | The retention period of the new task, or `None` to keep its record forever. A period is whole days from 1 to 1825; see [Retention Config](/horsies/configuration/retention-config/) |
| `retain_rerun_input` | `bool` | `True` keeps the input of the new task, so that the new task can be rerun in turn |
| `reservation_window` | `timedelta` | How long `idempotency_key` stays reserved: above zero, at most 30 days |

The constructor raises `ValueError` for a period that is not whole days or is outside 1 to 1825 days, and for a window outside its range. The field `retention_class_key` (not an argument) is the class key of the period, for example `standard_30d`.

### `RerunOutcome`

`RerunOutcome` is a union of frozen dataclasses. Match every variant; `assert_never` in the last case makes a missing variant a type error.

| Variant | Fields | The outcome on [Task rerun](/horsies/monitoring/action-semantics/#task-rerun) |
|---------|--------|-----------------|
| `RerunEnqueued` | `new_task_id`, `source_task_id`, `rerun_root_task_id` | Enqueued |
| `RerunKeyReplay` | `existing_task_id` | Key replay |
| `RerunKeyConflict` | `task_id`, `owner_task_id` (the task that holds the key) | Key conflict |
| `RerunSourceLive` | `task_id` | Source live |
| `RerunSourceAbsent` | `task_id`, `reason: TaskAbsenceReason` | Source absent |
| `RerunSourceCorrupt` | `task_id`, `detail: str` | Source corrupt |
| `RerunNotEligible` | `task_id`, `reason: NotEligibleReason` (`COMPLETED_SOURCE`, `WORKFLOW_TASK`) | Not eligible |
| `RerunInputUnavailable` | `task_id`, `disposition: str`, the stored reason, for example `DECLINED_BY_POLICY` or `OVER_BOUND` | Input unavailable |
| `RerunInputCorrupt` | `task_id`, `detail: str` | Input corrupt |
| `TransactionNotUsable` | `reason: TransactionNotUsableReason` (`NO_OPEN_TRANSACTION`, `AUTOCOMMIT`, `NOT_CONNECTED`, `AUTOCOMMIT_NOT_READABLE`), `subject: str`, `cause: str` | None: no statement ran, so there is no command to record |

`TransactionNotUsable` refuses the connection before any statement runs. The rerun commits or rolls back with your own writes only in an open transaction, so it refuses a connection with no open transaction, a connection in `AUTOCOMMIT` mode, a connection with no driver connection (`NOT_CONNECTED`), and a connection whose driver connection reports no autocommit flag (`AUTOCOMMIT_NOT_READABLE`). Nothing is written. A repeat on the same connection gives the same refusal: begin a transaction (`engine.begin()`) on a connection outside `AUTOCOMMIT`.

`rerun_task_in_async`, `RerunCommand`, `RerunEnqueuePolicy`, `RerunOutcome`, its variants, `TaskAbsenceReason`, `NotEligibleReason` and `TransactionNotUsableReason` are exported from `horsies`. `rerun_task_in_async`, `rerun_task_in` and `registered_task_codes` are also methods of `Horsies`.
