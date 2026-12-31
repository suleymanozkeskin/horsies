---
title: Heartbeats & Recovery
section: shared
summary: How Perennial finds a dead worker and recovers its runs - the beat, the self-stop watchdog, the reaper, the claim lease, the death span and the settle span - which Worker settings set them, and what a lost run does with a retry policy.
related: [worker-architecture, execution-modes, concurrency, ../tasks/retry-policy, ../concepts/fencing-token]
tags: [workers, heartbeats, recovery, crash, reaper, lease]
---

# Heartbeats & Recovery

A worker that dies leaves claimed and running work behind. Three parts find that work and give it back: the heartbeat of each worker, a watchdog in each worker that stops it when it cannot beat, and a reaper that runs in every worker and declares silent workers dead.

## Client Forms

The beat, the watchdog, the reaper and the lease work in the same way in each client. Only the way to write the settings, the calls and the commands differs.

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Time limits | `Worker(claim_lease=, beat_interval=, self_stop_after=, liveness_margin=, shutdown_wait_limit=)` | `worker: { claimLease, beatInterval, selfStopAfter, livenessMargin, shutdownWaitLimit }` | `Worker::new(name).claim_lease(..).beat_interval(..).self_stop_after(..).liveness_margin(..).shutdown_wait_limit(..)` |
| Wake-up time limit | `WorkflowPolicy(wake_up_time_limit=)` | `worker: { workflows: { wakeUpTimeLimit } }` | `WorkflowPolicy::new(limit).wake_up_time_limit(..)` |
| Start a worker | `perennial worker <module:app>` | `perennial worker ./setup.ts` | `<binary> worker` (the binary calls `perennial::cli::run(client)`) |
| Check the server settings | `perennial check <module:app> --live` | `perennial check ./setup.ts --live` | `<binary> check --live` |
| Retry on a lost process | `Retry(..., on=PROCESS_LOSS_CODES)` | `on: [...PROCESS_LOSS_CODES]` | `.on_built_in(PROCESS_LOSS_CODES)` |
| Key for an outside system | `attempt.operation_key` | `attempt.operationKey` | `attempt.operation_key()` |
| Fencing token | `attempt.fencing_token` | `attempt.fencingToken` | `attempt.fencing_token()` |

The code examples on this page are Python.

## The Beat

Each worker writes one row in the database with a beat counter and a time. A dedicated thread with a database connection of its own writes the beat every `beat_interval` (default 30 s). The claim loop, the end writes and the user code cannot delay it.

A beat that finds no live row for the worker means that a reaper already declared the worker dead. The worker then kills its child processes and stops itself.

An end write takes its deadline from one `beat_interval`, or the end-write span that is left when that is shorter; there is no fixed end-write deadline. A shorter `beat_interval` therefore also cancels a stalled end write sooner.

## The Watchdog

A thread of the worker process, independent of its async runtime, watches the time since the send of the last confirmed beat on the monotonic clock of the machine. When that time reaches `self_stop_after` (default 120 s):

1. The worker stops claiming.
2. It kills every child process that holds work.
3. It ends the process with the exit code 5.

The worker stops in the same way when the database gave no answer about the end of an attempt for `self_stop_after`. An end that waits for a lock, or behind the ends that wait for it, does not stop the worker: the worker keeps the end and writes it once the lock is gone.

### The Outage That a Worker Rides Through

The watchdog counts from the send of the last beat that committed, not from the start of an outage. After a committed beat the next beat comes `beat_interval` later. After a failed beat the next try comes at most 5 s later. So an outage of the database that starts just before a beat leaves the least time. The worker rides through an outage that is shorter than:

`self_stop_after` − `beat_interval` − 5 s − the time of one beat to connect and commit

With the defaults that is about 85 s (120 s − 30 s − 5 s), not 120 s. A longer outage stops the worker with the exit code 5, and its supervisor starts it again: see [Restart Settings](/perennial/workers/worker-architecture/#restart-settings).

Each child process also holds a lease that each confirmed beat renews. A child that holds work and whose lease passes ends itself with exit code 83. Its runs end `ATTEMPT_LOST_SEAT_LEASE_EXPIRED`. They are never blamed. A worker that is frozen (for example by a debugger) holds its children frozen with it. When the worker resumes after the reaper declared it dead, its children resume too. They can run body code for a short window until the child's lease watch or the worker's kill ends them. Perennial refuses their writes to its own tables. A user store refuses them with the fencing token (see [Fencing Token](/perennial/concepts/fencing-token/)).

A frozen client also holds its open transaction and its locks. Set `idle_in_transaction_session_timeout` on the server below the worker's `wake_up_time_limit`, so the server ends the frozen session and frees its locks. Each start of a worker logs a warning when the value is not in this range, and the worker starts. `perennial check --live` reports a value of 0 as `IDLE_TRANSACTION_TIMEOUT_OFF` and a value at or above the wake-up time limit as `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`. See [Remote PostgreSQL](/perennial/configuration/remote-postgres/).

## The Reaper

Every worker runs the reaper in a background loop. A pass, one recovery turn, runs at the shortest of 30 s, `claim_lease` and `beat_interval`. So a shorter `claim_lease` or `beat_interval` makes recovery faster and gives the database more work. A reaper declares a worker dead when it reads the beat counter of the worker twice, at least the death span of that worker apart on its own monotonic clock, and the counter did not change.

```text
death span = self_stop_after + beat_interval + 5 s + liveness_margin
```

Each worker writes its own death span into its row when it starts, and every reaper judges the worker by it. So workers with different settings can run side by side: a worker with a `beat_interval` of 30 s is healthy beside a reaper with a `beat_interval` of 1 s.

The 5 s are the time that the worker has to kill its children. With the defaults the death span is 185 s. `perennial check` refuses a `Worker` whose `self_stop_after` is not above `beat_interval` (`SELF_STOP_NOT_ABOVE_BEAT_INTERVAL`).

Because the death span is longer than the time after which a silent worker stops itself, a worker that is still alive and can reach the database is never declared dead. A worker that is declared dead stops at its next beat. The reaper also sends it a notice, so a worker that is awake sends that beat at once. A worker whose wall clock jumps ahead of its monotonic clock sends a beat at once too.

Then the reaper settles the work of the dead worker:

| State of the work | When | What the reaper does |
|-------------------|------|----------------------|
| Claimed, not begun | At once | Gives it back to the queue. The run is `WAITING` again. This is no end and no retry, and the attempt number does not grow. |
| Running attempt | After the settle span | Ends it `ATTEMPT_LOST_WITH_WORKER`. The retry policy decides whether a new attempt follows. |
| Running attempt that was stop-requested | After the settle span | Ends it cancelled. No retry. |
| A workflow wake-up that began | After the settle span | Releases it. Another worker takes it. |

```text
settle span = beat_interval + 5 s
```

A worker that stood still, for example in a paused virtual machine, can wake up after it was declared dead. The settle span is the time that this worker needs to learn it at its next beat and to end its child processes. So the retry of a lost attempt does not begin beside the earlier attempt. The worker writes the span into its row when it starts. With the defaults it is 35 s.

The running work of a lost worker is recovered at most this long after its last beat:

```text
recovered within = death span + settle span + 3 recovery turns
```

With the defaults this is 310 s (185 s + 35 s + 3 × 30 s). `perennial check` prints the death span and this time for the `Worker` of an app.

- The first turn passes until a reaper reads the last beat, and the second one until it declares the death.
- The third turn is the time that the turns themselves take. The bound holds while one turn takes at most a third of its interval, 10 s with the defaults.
- Another worker with the same settings must run and reach the database. When no worker runs, the work is recovered after the next one starts.

A machine that stood still longer than both spans, and whose clocks did not show it, can still run the earlier attempt up to its next beat: the [fencing token](/perennial/concepts/fencing-token/) then protects your store.

A claim that a worker does not renew expires after `claim_lease` (default 60 s). The next pass of a reaper returns such a claim to the queue, so the claim is free again after about two times `claim_lease` at most. For a workflow wake-up that is claimed and not begun, the time counts from the last beat of the worker. A begun wake-up stays with its worker until the settle span after the declaration of its death. A worker that stops also gives back each run that it claimed and did not begin.

The reaper does not touch the work of a live worker. A live worker ends a running attempt that it can no longer settle itself, for example when the database refused the end of the attempt for good. It ends the attempt `ATTEMPT_LOST_WITH_WORKER` one death span after it lost sight of it. The retry policy decides whether a new attempt follows.

A failover to a standby can lose the record of an end. The new primary then shows an attempt begun that its worker does not hold any more. The worker looks for such attempts after its listener connects again, once in each death span, and at its stop. It ends an attempt that two looks find with `ATTEMPT_LOST_NOT_HELD_BY_WORKER`. An inline step that ran in a turn of this kind gets the same code. The body has normally run to its end, so `PROCESS_LOSS_CODES` does not hold this code: name it in the retry policy only when a second run of finished work is right.

## Settings

The Python names are in the first column. For the TypeScript and Rust forms, see [Client Forms](#client-forms).

| Setting of `Worker` | Default | Bounds |
|---------------------|---------|--------|
| `claim_lease` | 60 s | 1 s to 1 h |
| `beat_interval` | 30 s | 1 s to 2 min |
| `self_stop_after` | 120 s | 2 s to 1 h, above `beat_interval` |
| `liveness_margin` | 30 s | 1 s to 10 min |
| `shutdown_wait_limit` | 300 s | 1 s to 1 h |

Shorter times find a dead worker sooner and make a slow database more likely to stop a healthy worker. Set `self_stop_after` to at least the longest outage of the database that the worker must ride through, plus `beat_interval`, plus 5 s, plus the time to connect. See [The Outage That a Worker Rides Through](#the-outage-that-a-worker-rides-through).

## What a Lost Run Does with a Retry Policy

By default, a running attempt that was lost with its worker or its child process ends its run as failed. It runs again only when the retry policy of its task names the code, for example with `on=PROCESS_LOSS_CODES`. [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost) on the retry page says why, lists each code with the time when it comes, and shows the safe way to run again.

A task that is not idempotent should use `attempt.operation_key` as the equality key at the outside system and `attempt.fencing_token` where the outside system can refuse a lower token. See [Fencing Token](/perennial/concepts/fencing-token/).

## Example: A Worker Dies and Another Finishes the Run

The task `build_report` takes 8 s and retries on every code of `PROCESS_LOSS_CODES`. The worker has short times, so that a dead worker is found in seconds.

`tasks.py`:

```python title="tasks.py"
import asyncio
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, PROCESS_LOSS_CODES, Retry, TaskResult


@dataclass(frozen=True)
class Report:
    name: str


@perennial.task(
    "build_report",
    execution=Execution.SHARED,
    timeout=timedelta(minutes=5),
    retry=Retry.fixed(max_attempts=3, delay=timedelta(seconds=1), on=PROCESS_LOSS_CODES),
)
async def build_report(attempt: AsyncAttempt, input: Report) -> TaskResult[str]:
    await asyncio.sleep(8)
    return Ok(f"{input.name}: attempt {attempt.number}")


DEFINITIONS = Definitions(tasks=(build_report,))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "recovery-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
    claim_lease=timedelta(seconds=5),
    beat_interval=timedelta(seconds=1),
    self_stop_after=timedelta(seconds=3),
    liveness_margin=timedelta(seconds=1),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`send.py` sends the task and prints the run id:

```python title="send.py"
import asyncio
import os

from perennial import AsyncPerennial, Database, Err, Ok, Sent

from tasks import DEFINITIONS, Report, build_report


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(build_report, Report("monthly")):
            case Sent(run):
                print(run.id.to_text())
            case other:
                raise SystemExit(f"send did not commit: {other}")


asyncio.run(main())
```

`read.py` waits for the end of the run and prints its attempts:

```python title="read.py"
import asyncio
import os
import sys
from datetime import timedelta

from perennial import AsyncPerennial, Completed, Database, Err, Found, NotCompleted, Ok, StillOpen, TaskRunId

from tasks import DEFINITIONS, build_report


async def main(run_text: str) -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")
    match TaskRunId.parse(run_text):
        case Ok(run_id):
            run = build_report.ref(run_id)
        case Err(error):
            raise SystemExit(f"bad run id: {error.detail}")

    async with app:
        match await app.wait(run, max_wait=timedelta(seconds=150)):
            case Completed(value):
                print(f"completed: {value}")
            case NotCompleted(reason):
                print(f"not completed: {reason.code.value}")
            case StillOpen(state):
                print(f"still open: {state}")
            case other:
                raise SystemExit(f"wait gave no end: {other}")
        match await app.attempts(run):
            case Found(attempts):
                for attempt in attempts:
                    print(f"attempt {attempt.number}: {attempt}")
            case other:
                raise SystemExit(f"attempts not read: {other}")


asyncio.run(main(sys.argv[1]))
```

Run the steps in this order:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial worker app:app &          # worker 1
RUN=$(python send.py)             # the run starts on worker 1
kill -KILL %1                     # worker 1 dies: no clean stop
perennial worker app:app &          # worker 2
python read.py $RUN
```

```text
completed: monthly: attempt 2
attempt 1: ENDED BY_ENGINE ATTEMPT_LOST_WITH_WORKER
attempt 2: ENDED COMPLETED
```

Worker 2 declares worker 1 dead after one death span and at most two recovery turns. The death span of this worker is 10 s (`3 + 1 + 5 + 1`), and `beat_interval` is 1 s, so the declaration comes after about 10 s. The reaper reads the beat counter at every beat interval, and it declares the death at the first read that is a death span later. The settle span is 6 s (`1 + 5`). After it, attempt 1 ended `ATTEMPT_LOST_WITH_WORKER`, and the retry policy started attempt 2.

## Next Steps

- [Retry Policy](/perennial/tasks/retry-policy/)
- [Worker Architecture](/perennial/workers/worker-architecture/)
