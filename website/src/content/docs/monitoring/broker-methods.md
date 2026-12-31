---
title: Queues, Run Limits and the Event Feed
section: python
summary: Read and command queues and run limits, and read the sequenced event feed with a registered reader that resumes after a crash.
related: [health-reads, worker-health, action-semantics, ../observability/events]
tags: [monitoring, queues, run limits, feed, operator commands]
---

# Queues, Run Limits and the Event Feed

Three parts of the app serve operators and monitors: `app.queues`, `app.limits` and `app.feed`. The program of [Health Reads](/perennial/monitoring/health-reads/) (`tasks.py` and `app.py`) declares the queue `reports` and the run limit `exports` that this page uses.

A command takes a `reason` of 1 to 1,024 bytes. An empty or a longer reason is refused with `TEXT_SIZE_OUT_OF_RANGE`, and a reason with the character U+0000 with `TEXT_HAS_NUL`. A command whose reply was lost gives a `Maybe...` outcome with `retry` set to `SAME_CALL_READS_THE_STATE`: the same command again is safe, and its answer says which state it found. `app.repeat` does not take it. For example, a second `pause` answers `AlreadyInTargetState`. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).

## Queues

<!-- check: skip elided -- the signature of a declaration, not a program -->
```python
Queue(name, *, priority, cap=Cap.UNLIMITED)
```

`priority` is 1 to 100. 1 is the highest. `cap` is `Cap.UNLIMITED` or `Cap.at_most(n)`: at most `n` attempts and workflow wake-ups of the queue are claimed or running at once. A definition that names no queue uses `Queue.DEFAULT` (`default`, priority 50, no cap).

| Call | Does | Outcomes |
|------|------|----------|
| `app.queues.state(name)` | Reads `QueueState(state, waiting, claimed)`. `state` is `CLAIMING` or `PAUSED`. | `Found`, `NotRead` |
| `app.queues.pause(name, reason=...)` | Stops new claims from the queue. Attempts that run go on. | `Applied`, `AlreadyInTargetState`, `NotApplied`, `MaybeApplied` |
| `app.queues.resume(name, reason=...)` | Ends the pause. | The same. |

A paused queue still accepts sends. The runs wait.

## Tasks That Run Alone

| Call | Does | Outcomes |
|------|------|----------|
| `app.tasks.state(name)` | Reads where the attempts of a queued task run: `SharesProcess`, `OnTest(runs_left, since)` or `RunsAlone(cause, since, runs_without_crash)`. | `Found`, `NotRead` |
| `app.tasks.share_again(name, reason=...)` | The task shares a child process again. Use it after a repair. | `Applied`, `AlreadyInTargetState`, `NotApplied`, `MaybeApplied` |
| `app.tasks.run_alone(name, reason=...)` | Each new attempt of the task runs alone, until you call `share_again`. | The same. |

See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

## Run Limits

<!-- check: skip elided -- the signature of a declaration, not a program -->
```python
RunLimit(name, *, initial_max_open, when_full, place_reuse_delay=None)
```

A run limit bounds the open runs that name it. `when_full` is `WhenFull.WAIT` (a run beyond the bound waits for a place) or `WhenFull.REFUSE` (the send is refused with `RUN_LIMIT_FULL`). `.per_key(field=...)` and `.per_creating_run()` make a limit that counts per key or per creating run.

| Call | Does | Outcomes |
|------|------|----------|
| `app.limits.state(name)` | Reads `RunLimitState(max_open, initial_max_open, when_full)`. | `Found`, `NotRead` |
| `app.limits.set_max_open(name, max_open=..., reason=...)` | Sets the live bound, 1 to 10,000. `initial_max_open` only seeds the bound at the first registration. | `MaxOpenChanged`, `NotApplied`, `MaybeApplied` |
| `app.limits.list_runs(name, role=None, key=None, page_size=..., after=None)` | Lists the runs under the limit. `role` is `LimitPlace.HOLDS_PLACE` or `LimitPlace.WAITS_FOR_PLACE`. `key` selects one key of a per-key limit, or a creating run, or `CreatedByNoRun.NO_RUN`. | `Found(Page)`, `NotRead` |

After `set_max_open`, the live bound differs from the declared one. `perennial check --live` reports the finding `RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL`. A deploy that changes the declaration does not move the live bound.

## Commands from a Script

`operate.py`:

<!-- check: skip partial -- imports DEFINITIONS from an app.py that another page holds -->
```python title="operate.py"
import asyncio
import os

from perennial import (
    Applied,
    AlreadyInTargetState,
    AsyncPerennial,
    Database,
    Err,
    Found,
    MaxOpenChanged,
    Ok,
    WorkerFacts,
)

from app import DEFINITIONS


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.queues.pause("reports", reason="the report database is in maintenance"):
            case Applied():
                print("queue reports paused")
            case AlreadyInTargetState():
                print("queue reports was paused already")
            case other:
                raise SystemExit(f"pause refused: {other}")

        match await app.queues.state("reports"):
            case Found(queue):
                print("state:", queue.state.value)
            case other:
                raise SystemExit(f"state not read: {other}")

        match await app.queues.resume("reports", reason="maintenance is over"):
            case Applied():
                print("queue reports resumed")
            case other:
                raise SystemExit(f"resume refused: {other}")

        match await app.limits.set_max_open("exports", max_open=3, reason="the export database has room"):
            case MaxOpenChanged():
                print("exports may hold 3 open runs")
            case other:
                raise SystemExit(f"set_max_open refused: {other}")

        match await app.ops.health():
            case Found(report):
                live = [worker for worker in report.workers if isinstance(worker, WorkerFacts)]
                for worker in live:
                    match await app.ops.drain_worker(worker.id, reason="roll the fleet"):
                        case Applied():
                            print(f"drain asked for {worker.id.to_text()[:6]}...")
                        case other:
                            raise SystemExit(f"drain refused: {other}")
            case other:
                raise SystemExit(f"health not read: {other}")


asyncio.run(main())
```

```text
queue reports paused
state: PAUSED
queue reports resumed
exports may hold 3 open runs
drain asked for wk_AQQ...
```

The worker that got the drain request stops after its running work ends, and prints `worker stopped (DRAIN_REQUEST)`.

## The Event Feed

The feed is the ordered list of events of the cluster: runs sent and ended, attempts superseded, workflow wake-ups, signals, quarantines, commands, child process incidents and refused schedule fires. See [Lifecycle Events](/perennial/observability/events/) for the events.

A reader is a name that the feed keeps a place for.

| Call | Does | Outcomes |
|------|------|----------|
| `app.feed.register(name, start=..., max_lag=...)` | Registers a reader. `start` is `FeedStart.NOW`, `FeedStart.OLDEST` or a `FeedPosition` (exclusive: the reader gets the events after it). `max_lag` is at least 1 minute. No maximum. | `ReaderRegistered(position)`, `ReaderAlreadyRegistered`, `ReaderNotRegistered`, `MaybeReaderRegistered` |
| `app.feed.acknowledge_and_read(name, acknowledge_to=..., max_wait=...)` | Acknowledges the events up to `acknowledge_to`, then returns at most 1,000 events after it. Waits up to `max_wait` for one. Retention may drop every event up to `acknowledge_to`: pass only the position of the last event that you processed. | `FeedWindow(events, last_position)`, `FeedEmpty(position)`, `NotRead` (`FeedGap`, `FeedReaderNotRegistered`, `FeedPositionAheadOfReader`, ...), `MaybeAcknowledged` |
| `app.feed.unregister(name)` | Removes the reader. | `ReaderRemoved`, `ReaderAlreadyAbsent`, `ReaderNotRemoved`, `MaybeReaderRemoved` |
| `app.feed.current_position()` | The position of the end of the feed. | `Found(FeedPosition)` |

- Each event has its own `position` (`EventAtPosition.position`). A reader that saves the position of the last event that it handled, and crashes, resumes with `acknowledge_to=` that position and gets the next event.
- The feed keeps the unread events of a reader for `max_lag`. After that, retention may drop them. A read then gives `NotRead(FeedGap)`. `gap.lowest_position` is the oldest position that is still there. The health check `FEED_READER_LAG` fails at 80 percent of `max_lag`.
- The feed takes disk space also with no reader. Its events go in whole parts: a part goes when it is full and all its events are older than 7 days. A part holds 67,108,864 event groups. With groups of one small event (140 bytes each on the disk) that is 9.4 GB.
- An old open transaction makes the pending table of the feed larger, and does not stop the feed. See [Autovacuum Tuning](/perennial/operations/autovacuum-tuning/#the-event-feed).
- `app.ops.on_notice(handler)` is a best-effort callback for the events of the worker process. It is not durable. Use the feed for durable delivery.

`feed_reader.py`:

<!-- check: skip partial -- imports DEFINITIONS and tasks from files that another page holds -->
```python title="feed_reader.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    FeedEmpty,
    FeedGap,
    FeedPosition,
    FeedStart,
    FeedWindow,
    NotRead,
    Ok,
    ReaderRegistered,
    Sent,
    TaskRunEndedEvent,
)

from app import DEFINITIONS
from tasks import Job, build_report

READER = "docs-reader"


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.feed.register(READER, start=FeedStart.NOW, max_lag=timedelta(hours=1)):
            case ReaderRegistered(position):
                after: FeedPosition = position
            case other:
                raise SystemExit(f"register refused: {other}")

        match await app.send(build_report, Job(name="feed", seconds=0.2)):
            case Sent():
                pass
            case other:
                raise SystemExit(f"send refused: {other}")

        ended = 0
        while ended == 0:
            match await app.feed.acknowledge_and_read(READER, acknowledge_to=after, max_wait=timedelta(seconds=5)):
                case FeedWindow(events, last_position):
                    for item in events:
                        if isinstance(item.event, TaskRunEndedEvent):
                            ended += 1
                    after = last_position
                case FeedEmpty(position):
                    after = position
                case NotRead(FeedGap() as gap):
                    after = gap.lowest_position
                case other:
                    raise SystemExit(f"feed not read: {other}")
        print("a task run ended; the reader is at", type(after).__name__)

        await app.feed.unregister(READER)


asyncio.run(main())
```

```text
a task run ended; the reader is at FeedPosition
```
