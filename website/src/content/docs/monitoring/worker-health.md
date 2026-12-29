---
title: Worker & Database Health
section: shared
summary: Read the facts of each worker (state, seats, child processes, queues), ask a worker to drain, and read the health checks of the database.
related: [health-reads, broker-methods, ../workers/heartbeats-recovery, ../observability/metrics]
tags: [monitoring, workers, health, drain, seats]
---

# Worker & Database Health

`app.ops.health()` returns a `HealthReport` with `workers` and `checks`. The checks are on [Health Reads](/perennial/monitoring/health-reads/#appopshealth). This page covers the workers.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Read the workers and the checks | `app.ops.health()` | `app.ops.health()` | `app.ops().health()` |
| Ask a worker to drain | `app.ops.drain_worker(worker.id, reason=)` | `app.ops.drainWorker(worker.id, { reason })` | `app.ops().drain_worker(&worker.id, reason)` |
| Read the server settings | `perennial check <module:app> --live` | `perennial check ./setup.ts --live` | `<binary> check --live` |
| The same live check as a call | `app.ops.check_live()` | `app.ops.checkLive()` | `app.ops().check_live()` |
| The clock of the database | `app.ops.database_time()` | `app.ops.databaseTime()` | `app.ops().database_time()` |

The fields of `WorkerFacts` have the same names in each client. TypeScript writes them in camelCase (`seatsBusy`, `childProcesses`). Rust writes them in snake_case, as Python does. The reads give `Found(...)` or `NotRead(reason)` in Python and TypeScript, and `Result<_, OpsReadReason>` in Rust. The outcomes of a drain (`Applied`, `AlreadyInTargetState`, `NotApplied`, `MaybeApplied`) have the same names in each client. The code examples on this page are Python.

## Worker Facts

A worker writes its first snapshot only after its first partition coverage pass; after that it writes one snapshot every 30 seconds (an engine setting: no `Worker` option changes it), not at each beat. Its heartbeat beats continue while the coverage pass runs. `report.workers` lists the workers that no reaper finished: the live workers, the workers that were asked to drain, and the workers that were declared dead. It also lists a worker that stopped or that a reaper reaped, for the live window after its end. A read that meets more than 10,000 workers fails closed.

`workers.py`:

<!-- check: skip partial -- imports DEFINITIONS from an app.py that another page holds -->
```python title="workers.py"
import asyncio
import os

from perennial import AsyncPerennial, Database, Err, Found, Ok, WorkerFacts, WorkerWithoutSnapshot

from app import DEFINITIONS


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.ops.health():
            case Found(report):
                for worker in report.workers:
                    match worker:
                        case WorkerFacts():
                            print(
                                f"{worker.profile} {worker.state.value} pid {worker.pid}: "
                                f"seats {worker.seats_busy}/{worker.seats_total}, "
                                f"attempts running {worker.attempts_running}, "
                                f"queues {', '.join(worker.queues)}"
                            )
                            for child in worker.child_processes:
                                print(f"  child {child.execution.value} {child.state}: {child.occupants} occupants, {child.stuck} stuck")
                        case WorkerWithoutSnapshot():
                            print(f"{worker.id.to_text()} {worker.state.value}: no snapshot yet")
            case other:
                raise SystemExit(f"health not read: {other}")


asyncio.run(main())
```

With the worker of [Health Reads](/perennial/monitoring/health-reads/) running:

```text
monitored-worker LIVE pid 75902: seats 0/8, attempts running 0, queues default, reports
  child SHARED_ASYNC SERVING: 0 occupants, 0 stuck
```

A worker is a `WorkerFacts` or a `WorkerWithoutSnapshot`. A worker that has registered and has not written a snapshot yet is a `WorkerWithoutSnapshot` with `id`, `state`, `started_at` and `last_beat_at`. No field of it is filled with a made-up value. A worker in its first boot reads as not yet reported and stays a `WorkerWithoutSnapshot` until its partition coverage pass returns. `FUTURE_ID_RANGES` is the readiness check for sends: a send, a start or a fire by hand during that first boot is refused with `ID_RANGE_NOT_OPEN` (a `TransientError` with retry `LATER`). The refusal clears when the coverage pass ends; repeat the call after the check passes.

| `WorkerFacts` field | Meaning |
|---------------------|---------|
| `id`, `profile`, `hostname`, `pid` | Who the worker is. `profile` is the name of the `Worker`. |
| `state` | `LIVE`, `DRAIN_REQUESTED`, `STOPPED` or `DECLARED_DEAD`. A cleanly stopped worker reads `STOPPED` at once. |
| `started_at`, `snapshot_at`, `last_beat_at` | The start, the snapshot and the last heartbeat. |
| `memory_bytes`, `children_memory_bytes`, `cpu_millicores`, `children_cpu_millicores` | Resource use of the process and of its children. `None` where the host gives no value. |
| `attempts_running`, `attempts_claimed`, `wake_ups_running` | Work that the worker holds. |
| `seats_total`, `seats_busy`, `seats_down` | All seats, seats with a run, and seats out of service. |
| `seats_isolated`, `seats_shared_async`, `seats_shared_thread` | The seats by mode. |
| `telemetry_state` | `OFF`, `BINDING`, `SERVING` or `DOWN`: the state of the metrics port. |
| `queues` | The queues that the worker serves. |
| `tasks_without_body`, `tasks_without_body_count` | Tasks that the worker released because it holds no body for them, or no seat that runs their body (see [Choosing an Execution Mode](/perennial/workers/execution-modes/#how-a-worker-places-a-mode-that-it-has-no-group-for)). The list holds at most 64 names. The count is exact. |
| `child_processes`, `child_process_count` | The child processes: `pid`, `execution`, `state` (`SERVING`, `CLOSING`, `DRAINING`, `KILLED_EXIT_NOT_SEEN`), `occupants`, `stuck` and `drain`. `drain` is `NoDrainClock`, or `DrainClockRunning(started_at, deadline)`. The clock runs only in `DRAINING`, and the worker kills the child process at `deadline` at the latest. The list holds at most 64 entries. The count is exact. |
| `app_databases_without_listen` | One `AppDatabaseWithoutListen` for each app database whose relay should listen and has no `LISTEN`: its `name`, and `since`, the start of the worker or the time at which it lost the connection. The relay polls, and the worker tries the `LISTEN` again. |

A `DECLARED_DEAD` worker lost its liveness. A reaper declared it dead after the worker had no heartbeat for `self_stop_after` plus `liveness_margin`, and recovery took over its work. See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

## Drain a Worker

<!-- check: skip partial -- uses the worker value of the program above -->
```python
await app.ops.drain_worker(worker.id, reason="roll the fleet")
```

The worker stops claiming. It finishes its running work within its drain limits and stops. `perennial worker` then prints `worker stopped (DRAIN_REQUEST)` and exits with the code 0. The state of the worker is `DRAIN_REQUESTED` until it stops. The Rust command prints the same line. The TypeScript command prints no stop line and exits with the code 0.

| Outcome | Meaning |
|---------|---------|
| `Applied` | The drain is requested. |
| `AlreadyInTargetState` | The worker was asked before. |
| `NotApplied(WorkerNotFound)` | No such worker. |
| `NotApplied(WorkerAlreadyDeclaredDead)` | The worker is dead. |
| `MaybeApplied` | The reply was lost. The same call again is safe, and its answer shows whether the first call was applied. `app.repeat` does not take this outcome. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again). |

`operate.py` on [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/) drains each worker.

## Database Health

| Read | Use |
|------|-----|
| `app.ops.health()` checks | The state of the schema, the id ranges, the feed and the ending runs. |
| `perennial check app:app --live` | The server settings that Perennial depends on: `SYNCHRONOUS_REPLICATION_OFF`, `IDLE_TRANSACTION_TIMEOUT_OFF`, `CONNECTIONS_ABOVE_SERVER_LIMIT`, `TASK_RUNS_WITHOUT_LIVE_WORKER`, `WAITING_WORK_ON_UNSERVED_ROUTE`, and more. A problem needs a change, and a finding is advice. See [CLI Reference](/perennial/cli/#perennial-check). |
| `app.ops.check_live()` | The same live check as a call. It returns `LiveCheckPassed`, `LiveCheckReport(problems, findings)` or `NotChecked(reason)`. `short_samples` of the first two lists the tasks, workflow versions and steps whose stored values the check could not all read in its time (a large table). It does not change the exit code of `perennial check --live`. |
| `app.ops.database_time()` | The clock of the database. |
