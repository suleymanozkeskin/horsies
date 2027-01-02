---
title: Concurrency
section: shared
summary: The four limits on how much work runs at once in Perennial (seats, a queue cap, a cluster cap and a run limit), how each is declared, how they combine, and the operator calls that change them.
related: [worker-architecture, execution-modes, ../concepts/queue-modes, ../quick-start/running-a-worker]
tags: [workers, concurrency, queues, cap, run limit, seats, priority]
---

# Concurrency

Four settings bound the work that runs at the same time. Each one bounds a different thing. A run starts only when all four allow it.

| Limit | Declared on | Bounds | Scope |
|-------|-------------|--------|-------|
| Seats | the child process groups of `Worker` | The runs that one worker executes at once, per mode | One worker |
| Queue cap | `Queue(name, priority=, cap=Cap.at_most(n))` | The claimed or running task attempts and workflow wake-ups of one queue | All workers |
| Cluster cap | `Cluster(cluster_cap=Cap.at_most(n))` in `Definitions` | The claimed or running task attempts and workflow wake-ups of all queues together, capped or not | All workers |
| Run limit | `RunLimit(...)` on a task or a workflow | The open runs that name the limit, or the open runs per key | All workers |

Start from what you want to bound:

| You want | Use |
|----------|-----|
| At most 5 calls to one API at the same time, in all workers | A queue cap: put the tasks that call it on a queue with `cap=Cap.at_most(5)` |
| At most one open run for each customer, the waiting runs too | A run limit with a key: `run_limit=limit.per_key(...)` |
| Refuse a send while a run is open, in place of a longer line | A run limit with `when_full=WhenFull.REFUSE` |
| At most 200 running attempts and wake-ups in the whole installation, for example to protect the database | The cluster cap |
| The amount of work that one machine takes | The seats of its `Worker` |

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Queue | `Queue(name, priority=, cap=Cap.at_most(n))` | `Queue(name, { priority, cap: Cap.atMost(n) })` | `Queue::new(name, priority).cap(Cap::AtMost(n))` |
| Default queue | `Queue.DEFAULT` | `Queue.DEFAULT` | `Queue::DEFAULT` |
| No cap | `Cap.UNLIMITED` | `Cap.UNLIMITED` | `Cap::Unlimited` |
| Name the queue of a definition | `queue=` | `queue:` | `.queue(queue)` |
| Cluster cap | `Cluster(cluster_cap=Cap.at_most(n))` | `Definitions({ cluster: { clusterCap: Cap.atMost(n) } })` | `Cluster::new().cluster_cap(Cap::AtMost(n))` |
| Prefetch buffer | `Worker(prefetch_buffer=n)` | `worker: { prefetchBuffer: n }` | `Worker::new(name).prefetch_buffer(n)` |
| Run limit | `RunLimit(name, initial_max_open=, when_full=WhenFull.WAIT, place_reuse_delay=)` | `RunLimit(name, { initialMaxOpen, whenFull: "WAIT", placeReuseDelay })` | `RunLimit::new(name, initial_max_open, WhenFull::Wait).place_reuse_delay(delay)` |
| Apply one bound to all runs | `run_limit=limit` | `runLimit: limit` | `.run_limit(limit)` |
| Apply a bound per key | `limit.per_key(field="name")` | `limit.perKey({ field: "name" })` | `limit.per_key("name")` |
| Apply a bound per creating run | `limit.per_creating_run()` | `limit.perCreatingRun()` | `limit.per_creating_run()` |
| Pause a queue | `app.queues.pause(name, reason=)` | `app.queues.pause(name, { reason })` | `app.queues().pause(name, reason)` |
| Resume a queue | `app.queues.resume(name, reason=)` | `app.queues.resume(name, { reason })` | `app.queues().resume(name, reason)` |
| Read a queue | `app.queues.state(name)` | `app.queues.state(name)` | `app.queues().state(name)` |
| Read where the attempts of a task run | `app.tasks.state(name)` | `app.tasks.state(name)` | `app.tasks().state(name)` |
| Run each new attempt of a task alone | `app.tasks.run_alone(name, reason=)` | `app.tasks.runAlone(name, { reason })` | `app.tasks().run_alone(name, reason)` |
| Let the task share a process again | `app.tasks.share_again(name, reason=)` | `app.tasks.shareAgain(name, { reason })` | `app.tasks().share_again(name, reason)` |
| Set the live bound | `app.limits.set_max_open(name, max_open=, reason=)` | `app.limits.setMaxOpen(name, { maxOpen, reason })` | `app.limits().set_max_open(name, max_open, reason)` |
| Read a run limit | `app.limits.state(name)` | `app.limits.state(name)` | `app.limits().state(name)` |

The rest of the page names the Python forms. The code examples are Python.

## Seats

The seats of a mode are `count * seats_per_process` of its group. An isolated child has one seat. A worker claims only into free seats of the mode of a run. A run keeps its seat until it ends, also when its child process takes no new run any more (a recycle, or a stuck neighbour) and a new child process runs beside it. A worker with no isolated group can start one isolated child for work that must run alone; that child takes the place of one shared seat. See [Choosing an Execution Mode](/perennial/workers/execution-modes/).

`Worker(prefetch_buffer=n)` lets a worker claim `n` attempts ahead of its free seats. The default is no prefetch. A prefetch buffer and `Cluster.cluster_cap` exclude each other: `AsyncPerennial.create` and `perennial check` refuse the pair with `CLUSTER_CAP_WITH_PREFETCH`.

## Queues, Priority and Caps

A queue is a name, a priority and a cap. A definition names its queue with `queue=`. A definition with no `queue=` uses `Queue.DEFAULT`: the name `default`, the priority 50 and no cap.

- `priority` is from 1 (served first) to 100.
- `Cap.UNLIMITED` is the default cap. `Cap.at_most(limit)` takes 1 to 2,147,483,647.
- A claim takes the due runs in the order of queue priority, then run priority, then due time, then run id.
- A worker serves the queues of the definitions that it holds.
- An attempt or a wake-up takes its place in the queue cap and in the cluster cap when a worker claims it. The place is free again when the work ends or goes back to the queue.

The work of a worker that died keeps its places in both caps for a time:

| Work of the dead worker | Its places are free again | With the default times |
|-------------------------|---------------------------|------------------------|
| Claimed, not begun | When its claim has expired and a [reaper](/perennial/workers/heartbeats-recovery/#the-reaper) has given it back | About two times `claim_lease` at most, 120 s |
| Running | When a reaper has ended the attempt or released the wake-up | At most 310 s after the last beat of the worker |

## Run Limits

A `RunLimit` bounds the open runs that name it.

| Parameter | Meaning |
|-----------|---------|
| `name` | The name of the limit. |
| `initial_max_open` | The seed of the live bound, 1 to 10,000. `app.limits.set_max_open` changes the live bound later. |
| `when_full` | `WhenFull.WAIT`: a new run waits for a place, in arrival order, bounded by its start bound (a task run) or its deadline (a workflow run). `WhenFull.REFUSE`: the send gives `NotSent` with `RUN_LIMIT_FULL`, and nothing is written. A delayed or caller-transaction run that arrives at a full limit ends `Cancelled(REFUSED_BY_RUN_LIMIT)`. |
| `place_reuse_delay` | The time for which a place stays closed: `PlaceReuseDelay.from_take(delay)` or `PlaceReuseDelay.from_end(delay)`. Without it, a place is free at the end of its run. |

`PlaceReuseDelay.from_take(delay)` is a rate: the least time from the start of one run to the start of the next in the same place. For example, a run fetches a batch of variable length, and the delay is 10 s: after a batch of 4 s the next one starts 6 s later, and after a batch of 15 s the next one starts at once.

`PlaceReuseDelay.from_end(delay)` is a gap: the least time from the end of one run to the start of the next in the same place. With a delay of 10 s, the next batch starts 10 s after the end of the one before it, whatever its length. The gap also holds after a crash, a timeout or a cancel, and no worker seat waits for it.

TypeScript: `PlaceReuseDelay.fromTake(duration)` and `PlaceReuseDelay.fromEnd(duration)`. Rust: `PlaceReuseDelay::FromTake(duration)` and `PlaceReuseDelay::FromEnd(duration)`. The delay and its start are part of the definition of the limit: a registration with another value is refused (`RUN_LIMIT_DEFINITION_CONFLICT`). For a change, use a new limit name.

`run_limit=limit` applies one bound to all runs of the definition. `run_limit=limit.per_key(field="name")` applies the bound per key. The key is the value of the top-level input field `name`: a text or an integer in the signed 64-bit range. A send of an input with another value in that field is refused with `INPUT_REFUSED`. `perennial check` refuses a field that the input type does not have (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`), an optional field, and a field whose type is no text and no integer (`RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER`). `limit.per_creating_run()` applies the bound per creating run: the run whose body makes the call. Runs that no run makes (a call of the app, a fire of a schedule, a rerun) count together, as one creating run.

A workflow with a `WhenFull.WAIT` limit needs a finite `deadline` (`LIMITED_WORKFLOW_WITHOUT_DEADLINE`).

## Example

The program has two tasks. `import_rows` runs on the queue `imports`, capped at 2 runs, and allows one open run per customer. `export_report` allows one open run in the whole cluster, and it refuses a second send.

`tasks.py`:

```python title="tasks.py"
import asyncio
import time
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Cap, Definitions, Execution, Ok, Queue, RunLimit, TaskResult, WhenFull

IMPORT_QUEUE = Queue("imports", priority=10, cap=Cap.at_most(2))

PER_CUSTOMER = RunLimit("per_customer", initial_max_open=1, when_full=WhenFull.WAIT)
SINGLE_EXPORT = RunLimit("single_export", initial_max_open=1, when_full=WhenFull.REFUSE)


@dataclass(frozen=True)
class Import:
    customer: str
    seconds: float


@dataclass(frozen=True)
class Export:
    seconds: float


@perennial.task(
    "import_rows",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=IMPORT_QUEUE,
    run_limit=PER_CUSTOMER.per_key(field="customer"),
)
async def import_rows(attempt: AsyncAttempt, input: Import) -> TaskResult[float]:
    started = time.time()
    await asyncio.sleep(input.seconds)
    return Ok(started)


@perennial.task("export_report", execution=Execution.SHARED, timeout=timedelta(seconds=30), run_limit=SINGLE_EXPORT)
async def export_report(attempt: AsyncAttempt, input: Export) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    return Ok("exported")


DEFINITIONS = Definitions(tasks=(import_rows, export_report))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "limits-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=10)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`producer.py` sends four imports of one second each (three for customer `a`, one for customer `b`) and two exports:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta
from typing import Never

from perennial import AsyncPerennial, Completed, Database, Err, NotSent, Ok, Sent, TaskRunRef

from tasks import DEFINITIONS, Export, Import, export_report, import_rows


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        sent: list[tuple[str, TaskRunRef[Import, float, Never]]] = []
        for customer in ("a", "a", "a", "b"):
            match await app.send(import_rows, Import(customer, 1.0)):
                case Sent(run):
                    sent.append((customer, run))
                case other:
                    raise SystemExit(f"send did not commit: {other}")

        starts: list[tuple[str, float]] = []
        for customer, run in sent:
            match await app.wait(run, max_wait=timedelta(seconds=60)):
                case Completed(started):
                    starts.append((customer, started))
                case other:
                    raise SystemExit(f"import did not complete: {other}")
        first = min(started for _, started in starts)
        for customer, started in starts:
            print(f"customer {customer} started at +{started - first:.1f} s")

        match await app.send(export_report, Export(3.0)):
            case Sent(first_export):
                pass
            case other:
                raise SystemExit(f"the first export was not sent: {other}")
        match await app.send(export_report, Export(3.0)):
            case NotSent(reason):
                print(f"second export: {reason.code.value}")
            case other:
                raise SystemExit(f"expected a refusal: {other}")
        await app.wait(first_export, max_wait=timedelta(seconds=60))


asyncio.run(main())
```

Output:

```text
customer a started at +0.0 s
customer a started at +1.0 s
customer a started at +2.1 s
customer b started at +0.0 s
second export: RUN_LIMIT_FULL
```

The three imports of customer `a` run one after the other, because the run limit allows one open run per customer. Customer `b` runs at the same time as the first import of `a`. The queue cap of 2 does not bind here, because at most two customers run at once.

## Change a Queue or a Limit While the Fleet Runs

`app.queues.pause(name, reason=)` stops new claims from a queue. Running attempts go on. `app.queues.resume` starts the claims again. `app.limits.set_max_open(name, max_open=, reason=)` sets the live bound of a run limit, 1 to 10,000.

`operate.py`:

```python title="operate.py"
import asyncio
import os

from perennial import AsyncPerennial, Applied, Database, Err, Found, MaxOpenChanged, Ok

from tasks import DEFINITIONS


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.queues.pause("imports", reason="maintenance of the import source"):
            case Applied():
                pass
            case other:
                raise SystemExit(f"pause did not apply: {other}")
        match await app.queues.state("imports"):
            case Found(state):
                print(f"queue imports: {state.state.value}, {state.waiting} waiting, {state.claimed} claimed")
            case other:
                raise SystemExit(f"state not read: {other}")
        await app.queues.resume("imports", reason="the import source is back")

        match await app.limits.set_max_open("per_customer", max_open=2, reason="the source allows two readers"):
            case MaxOpenChanged():
                pass
            case other:
                raise SystemExit(f"max_open did not change: {other}")
        match await app.limits.state("per_customer"):
            case Found(limit):
                print(f"limit per_customer: max_open {limit.max_open}, seed {limit.initial_max_open}, {limit.when_full.value}")
            case other:
                raise SystemExit(f"limit not read: {other}")


asyncio.run(main())
```

Output:

```text
queue imports: PAUSED, 0 waiting, 0 claimed
limit per_customer: max_open 2, seed 1, WAIT
```

## Next Steps

- [Worker Architecture](/perennial/workers/worker-architecture/)
- [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/)
