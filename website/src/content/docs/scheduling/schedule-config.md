---
title: Schedule Config
section: python
summary: Declare a code schedule with Schedule and Scheduler, read its state and fires, and make, change, pause, fire and remove a data schedule.
related: [scheduler-overview, schedule-patterns, ../quick-start/running-a-worker, ../monitoring/health-reads]
tags: [scheduling, configuration, Schedule, Scheduler, schedules]
---

# Schedule Config

A `Schedule` names a target, an input and a pattern. The scheduler of a worker makes a run of the target at each fire time. See [Scheduler Overview](/perennial/scheduling/scheduler-overview/) for the rules of a fire.

## A Program with Two Code Schedules

The target of a schedule is a task, a durable function or a graph. This program has one schedule for a task and one for a graph.

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Execution, GraphBuilder, GraphEnd, Ok, TaskResult


@dataclass(frozen=True)
class DigestInput:
    audience: str


@dataclass(frozen=True)
class RollupInput:
    day_offset: int


@perennial.task("send_digest", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def send_digest(attempt: AsyncAttempt, input: DigestInput) -> TaskResult[str]:
    return Ok(f"digest for {input.audience}")


@perennial.task("rollup_step", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def rollup_step(attempt: AsyncAttempt, input: RollupInput) -> TaskResult[int]:
    return Ok(input.day_offset)


@perennial.graph(
    "nightly_rollup",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    check_inputs=(RollupInput(day_offset=0),),
)
def nightly_rollup(g: GraphBuilder, input: RollupInput) -> GraphEnd[int]:
    step = g.task("step", rollup_step, input)
    return g.end(output=step, completes_when=perennial.AllOf(step))


TASKS = (send_digest, rollup_step)
WORKFLOWS = (nightly_rollup,)
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta
from zoneinfo import ZoneInfo

from perennial import (
    AsyncPerennial,
    Database,
    Definitions,
    Err,
    Ok,
    Schedule,
    SchedulePattern,
    ScheduleSet,
    Scheduler,
    SharedAsyncProcesses,
    Worker,
    WorkflowPolicy,
)

from tasks import TASKS, WORKFLOWS, DigestInput, RollupInput, nightly_rollup, send_digest

UTC = ZoneInfo("UTC")

DEFINITIONS = Definitions(
    tasks=TASKS,
    workflows=WORKFLOWS,
    schedules=ScheduleSet(
        "scheduling-docs",
        (
            Schedule(
                "digest_every_2s",
                send_digest,
                DigestInput(audience="all"),
                pattern=SchedulePattern.interval(timedelta(seconds=2)),
                timezone=UTC,
                catch_up=1,
            ),
            Schedule(
                "rollup_daily",
                nightly_rollup,
                RollupInput(day_offset=1),
                pattern=SchedulePattern.daily(hour=2, minute=30),
                timezone=ZoneInfo("Europe/Berlin"),
                catch_up=3,
            ),
        ),
    ),
)

WORKER = Worker(
    "scheduling-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    workflows=WorkflowPolicy(wake_up_crash_limit=2),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
        scheduler=Scheduler(),
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

Run it:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial check app:app
perennial worker app:app
```

```text
check passed: 5 definitions, 1 builders
[DEFAULT] queue (task send_digest): default (priority 50)
[DEFAULT] retry (task send_digest): none (at most one attempt)
[DEFAULT] retention (task send_digest): 7 days
[DEFAULT] cancel_grace (task send_digest): 5 s
[DEFAULT] output_limit (task send_digest): 1 GiB
[DEFAULT] queue (task rollup_step): default (priority 50)
[DEFAULT] retry (task rollup_step): none (at most one attempt)
[DEFAULT] retention (task rollup_step): 7 days
[DEFAULT] cancel_grace (task rollup_step): 5 s
[DEFAULT] output_limit (task rollup_step): 1 GiB
[DEFAULT] queue (workflow nightly_rollup version 1): default (priority 50)
[DEFAULT] retention (workflow nightly_rollup version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

The worker installs the schedules in the database, then fires `digest_every_2s` every 2 seconds. `rollup_daily` fires at 02:30 in `Europe/Berlin`.

## `Schedule`

<!-- check: skip elided -- the signature of a declaration, not a program -->
```python
Schedule(name, target, input, *, pattern, timezone, catch_up, retention=None, priority=None, start_within=None)
```

| Parameter | Meaning |
|-----------|---------|
| `name` | The name of the schedule. It is unique across code and data schedules. 1 to 255 bytes. |
| `target` | A task, a durable function or a graph of the same `Definitions`. A target that `Definitions` does not list gives the check problem `DEFINITION_REFERENCED_NOT_LISTED`. |
| `input` | The one input value of every run. The type checker holds it to the input type of the target. It is stored once, with the schedule. |
| `pattern` | A [`SchedulePattern`](/perennial/scheduling/schedule-patterns/). |
| `timezone` | A `ZoneInfo`. The pattern is read in this zone. |
| `catch_up` | The number of the newest missed fire times that fire after downtime or a pause. At least 1. See [`catch_up`](/perennial/scheduling/scheduler-overview/#after-downtime-catch_up). |
| `retention` | The retention of the runs. The default is the retention of the target. |
| `priority` | The priority of the task run. A task target only. The default is the priority of the queue. |
| `start_within` | The length after the fire time in which every attempt, retries too, must begin. A task target only. The default is no bound. |

A schedule has no timeout, retry or execution of its own. The run takes them from its target. A schedule of a workflow starts the version of the target that it names.

## `ScheduleSet`

<!-- check: skip elided -- the signature of a declaration, not a program -->
```python
ScheduleSet(name, schedules)
```

`Definitions(schedules=ScheduleSet("billing", (a, b)))` gives the code schedules of an app. `name` is 1 to 255 bytes. It names the service that owns the schedules. `schedules` is a tuple of up to 10,000 schedules.

Two services on one database have two set names. A worker that starts deletes only schedules of its own set. See [One Schedule Set for Each Service](/perennial/scheduling/scheduler-overview/#one-schedule-set-for-each-service).

## `Scheduler`

<!-- check: skip elided -- the signature of a declaration, not a program -->
```python
Scheduler(*, check_interval=timedelta(seconds=1))
```

`check_interval` is 1 to 60 seconds. `AsyncPerennial.create(..., scheduler=Scheduler())` with a `Worker` is the only switch that makes a worker fire schedules: the code schedules of its definitions and the data schedules of the database. `app.serve()` and `perennial worker` run the scheduler loop in that worker. Any number of workers can run a scheduler. Each fire time still makes one run.

A worker with no `Scheduler` can still list schedules: its start deletes each schedule of its set that it does not list, so every worker of a service lists all of them. It fires none. `perennial check` gives the finding `WORKER_HAS_NO_SCHEDULER` for it, and `create` does not refuse it. The start of such a worker logs the same finding as a warning. When another worker fires the schedules, nothing is wrong.

An app with no `Worker` fires nothing, but it can still read and change schedules.

## Read a Schedule

`read_schedules.py`:

```python title="read_schedules.py"
import asyncio
import os

from perennial import AsyncPerennial, Database, Err, FiredRun, Found, Ok

from app import DEFINITIONS


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.schedules.state("digest_every_2s"):
            case Found(state):
                print(state.state.value, state.owner.value, state.target, state.next_fire_at is not None)
            case other:
                raise SystemExit(f"state not read: {other}")

        match await app.schedules.fires("digest_every_2s", page_size=100):
            case Found(page):
                made_runs = [fire for fire in page.items if isinstance(fire, FiredRun)]
                print("fires that made a run:", len(made_runs) > 0)
            case other:
                raise SystemExit(f"fires not read: {other}")


asyncio.run(main())
```

```text
FIRING CODE send_digest True
fires that made a run: True
```

| Call | Returns |
|------|---------|
| `app.schedules.state(name)` | `Found(ScheduleState)` with `state` (`FIRING` or `PAUSED`), `owner` (`CODE` or `DATA`), `target` and `next_fire_at`. `NotRead` when no schedule has the name or the schedule was removed. |
| `app.schedules.fires(name, page_size=..., after=None, from_at=None, to_at=None)` | `Found(Page[Fire])`. A `Fire` is `FiredRun(fire_time, run_id, skipped_before)` or `FireRefused(fire_time, code, skipped_before)`. The `code` is a `FireRefusalCode`, a closed list of [eight causes](/perennial/scheduling/scheduler-overview/#refused-fire-times). `page_size` is 1 to 1,000. `from_at` and `to_at` bound the list in UTC. |

## Data Schedules

A data schedule is a schedule that a call makes. It needs no deploy.

`manage.py`:

```python title="manage.py"
import asyncio
import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from perennial import (
    AlreadyFired,
    AlreadyInTargetState,
    Applied,
    AsyncPerennial,
    Database,
    Err,
    Fired,
    NotApplied,
    Ok,
    ScheduleAlreadyCreated,
    ScheduleCreated,
    ScheduleNameTaken,
    SchedulePattern,
)

from app import DEFINITIONS
from tasks import DigestInput, send_digest

UTC = ZoneInfo("UTC")


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.schedules.create(
            "digest_hourly",
            send_digest,
            DigestInput(audience="ops"),
            pattern=SchedulePattern.hourly(minute=15),
            timezone=UTC,
            catch_up=1,
            reason="ops asked for an hourly digest",
        ):
            case ScheduleCreated(name, first_fire_at):
                print(f"created {name}, first fire {first_fire_at.isoformat()}")
            case ScheduleAlreadyCreated(name, _):
                print(f"{name} exists already")
            case ScheduleNameTaken():
                print("another schedule has the name digest_hourly")
            case other:
                raise SystemExit(f"create refused: {other}")

        match await app.schedules.change(
            "digest_hourly",
            send_digest,
            DigestInput(audience="ops"),
            pattern=SchedulePattern.hourly(minute=45),
            timezone=UTC,
            catch_up=2,
            reason="move the digest to minute 45",
        ):
            case Applied():
                print("changed to minute 45")
            case other:
                raise SystemExit(f"change refused: {other}")

        match await app.schedules.pause("digest_hourly", reason="holiday"):
            case Applied():
                print("paused")
            case AlreadyInTargetState():
                print("was paused already")
            case other:
                raise SystemExit(f"pause refused: {other}")

        match await app.schedules.resume("digest_hourly", reason="holiday is over"):
            case Applied():
                print("resumed")
            case other:
                raise SystemExit(f"resume refused: {other}")

        fire_time = datetime.now(timezone.utc).replace(minute=45, second=0, microsecond=0) + timedelta(hours=1)
        match await app.schedules.fire("digest_hourly", fire_time=fire_time, reason="send it now"):
            case Fired(run, at):
                print(f"fired {at.isoformat()} as {run.id.to_text()}")
            case AlreadyFired(run, at):
                print(f"fire time {at.isoformat()} had fired already as {run.id.to_text()}")
            case other:
                raise SystemExit(f"fire refused: {other}")

        match await app.schedules.remove("digest_every_2s", reason="try to remove a code schedule"):
            case NotApplied(reason):
                print(f"refused: {reason.code.value}")
            case other:
                raise SystemExit(f"unexpected: {other}")

        match await app.schedules.remove("digest_hourly", reason="done"):
            case Applied():
                print("removed")
            case other:
                raise SystemExit(f"remove refused: {other}")


asyncio.run(main())
```

```text
created digest_hourly, first fire 2026-12-18T14:15:00+00:00
changed to minute 45
paused
resumed
fired 2026-12-18T14:45:00+00:00 as tr_...
refused: SCHEDULE_OWNED_BY_CODE
removed
```

Each call takes a `reason` of 1 to 1,024 bytes. An empty or a longer reason is refused with `TEXT_SIZE_OUT_OF_RANGE`, and a reason with the character U+0000 with `TEXT_HAS_NUL`. A call whose reply was lost gives a `Maybe...` outcome with `retry` set to `SAME_CALL_READS_THE_STATE`: the same call again is safe, and its answer says which state it found. `app.repeat` does not take it. The same `create` again answers `ScheduleAlreadyCreated` with the next fire time, and a name that has another definition answers `ScheduleNameTaken`. A second `fire` answers `AlreadyFired` with the run of the first fire. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).

| Call | Outcomes |
|------|----------|
| `schedules.create(name, target, input, *, pattern, timezone, catch_up, reason, ...)` | `ScheduleCreated(name, first_fire_at)`, `ScheduleAlreadyCreated(name, next_fire_at)`, `ScheduleNameTaken`, `ScheduleNotCreated`, `MaybeScheduleCreated`. |
| `schedules.change(name, target, input, *, pattern, timezone, catch_up, reason, ...)` | `Applied`, `NotApplied` (`ScheduleOwnedByCode`, `ScheduleWasRemoved`, ...), `MaybeApplied`. |
| `schedules.remove(name, *, reason)` | The same as `change`. |
| `schedules.pause(name, *, reason)`, `schedules.resume(name, *, reason)` | `Applied`, `AlreadyInTargetState`, `NotApplied`, `MaybeApplied`. Both work on a code schedule. |
| `schedules.fire(name, *, fire_time, reason)` | `Fired(run, fire_time)`, `AlreadyFired(run, fire_time)`, `NotFired`, `MaybeFired`. |

- `create` compares the target, the input, the pattern, the time zone, `catch_up`, the retention, `priority` and `start_within` with the stored schedule. All the same gives `ScheduleAlreadyCreated`; its `next_fire_at` is `None` while the schedule is paused. A difference, or a code schedule with the name, gives `ScheduleNameTaken`. Both write nothing.
- `fire_time` must be a fire time of the pattern in the time zone of the schedule, with a time zone of its own. A `fire_time` with no time zone gives `TIME_ZONE_MISSING`. A time that is not a fire time of the pattern gives `NOT_A_FIRE_TIME_OF_PATTERN`.
- `fire` for a fire time that the scheduler fired already gives `AlreadyFired` with the same run, with the same target, the same input and the same run options (priority, `start_within`, retention), while that run is stored. A difference gives `FIRE_TIME_TAKEN_BY_ANOTHER_RUN`.
- The target of a data schedule must be registered in the database by a worker that has started. A target that no worker registered gives `SCHEDULE_TARGET_NOT_REGISTERED`.
- A refused fire by hand gives `NotFired` with `FIRE_TIME_TAKEN_BY_ANOTHER_RUN`, `RUN_LIMIT_FULL` or `ID_RANGE_CLOSED` (retention deletes the day of the fire time, or deleted it), and `TransientError` `ID_RANGE_NOT_OPEN` while the id range of the fire time is not provisioned yet. When the storage of a day that is over could not be made, the answer has the code of that failure, for example `DATABASE_CONNECTION_LOST`. Give the same command again. The refusal writes no fire record, so the scheduler can still fire that fire time.

## Closed Codes

| Where | Code | Cause |
|-------|------|-------|
| `perennial check`, `AsyncPerennial.create` | `DEFINITION_REFERENCED_NOT_LISTED` | The target is not in `Definitions`. |
| `perennial check`, `AsyncPerennial.create` | `SCHEDULE_NAME_REPEATED` | Two code schedules have one name. |
| `perennial check`, `AsyncPerennial.create` | `SCHEDULE_INPUT_DOES_NOT_FIT`, `SCHEDULE_INPUT_TOO_LARGE` | The input does not fit the input type of the target, or its stored form (one header byte and the JSON text) is larger than the stored value limit. |
| `perennial check`, `AsyncPerennial.create` | `SCHEDULE_LIMIT_KEY_INVALID` | The run limit of the target has a key (`per_key`), and the schedule input lacks the key field, holds a key text that is not in its canonical form, is not valid UTF-8, or is not strict JSON. |
| `perennial check`, `AsyncPerennial.create` | `TIME_ZONE_UNKNOWN` | The time zone is not an IANA name in its exact form. |
| `perennial check`, `AsyncPerennial.create` | `CRON_EXPRESSION_MALFORMED` | A cron expression has a wrong number of fields, an empty term, or a term that is not a number, a range or a step. |
| `perennial check`, `AsyncPerennial.create` | `DURATION_NOT_WHOLE_SECONDS` | The interval is not a whole number of seconds. |
| `perennial check`, `AsyncPerennial.create` | `VALUE_OUT_OF_BOUND` | A value of the pattern is out of its bound, such as a cron minute, hour or day of the month outside its range. |
| `schedules.create`, `schedules.change` | `TEXT_FORM_MALFORMED` | The pattern text does not parse. |
| `app.serve()` | `SCHEDULE_NAME_OWNED_BY_DATA` | A data schedule has the name of a code schedule. Remove the data schedule or rename the code schedule. |
| `app.serve()` | `SCHEDULE_NAME_OWNED_BY_OTHER_SET` | Another schedule set has the name. Rename the schedule, or deploy the other set without it first. |
| `app.serve()` | `VALUE_OVER_REGISTERED_LIMIT` | The value codec made the stored input of a code schedule larger than the stored value limit. Make the input smaller, or raise the limit. |
| `schedules.change`, `schedules.remove` | `SCHEDULE_OWNED_BY_CODE` | The schedule is a code schedule. Change the definition and deploy. |
| `schedules.*` except `create` | `SCHEDULE_WAS_REMOVED` | The schedule existed and is removed. `create` with the name of a removed schedule makes a new schedule. |
| `schedules.fire` | `NOT_A_FIRE_TIME_OF_PATTERN` | `fire_time` is not a fire time of the pattern. |
| `pattern.fire_times` | `WINDOW_ENDS_BEFORE_START` | `end` is before `start`. |
| Scheduled fire (refused fire row) | `LIMIT_KEY_INVALID` | The run limit of the target has a key (`per_key`), and the stored schedule input lacks the key field or holds a key text that is not in its canonical form. The fire row is recorded and the schedule advances. |
| Scheduled fire (refused fire row) | `STORED_INPUT_UNREADABLE` | The target has a run limit keyed by an input field (`per_key`), and the stored schedule input cannot be read to get the key (codec decode refused, invalid UTF-8, invalid strict JSON, or not a JSON object). The fire row is recorded and the schedule advances. |
| Scheduled fire (refused fire row) | `TARGET_IS_NOT_A_QUEUED_TASK` | A later deploy made the target task a database step task. Remove the schedule, or give it a queued task. The fire row is recorded and the schedule advances. |
| Scheduled fire (refused fire row) | `ID_RANGE_CLOSED` | The day of the fire time has no storage: retention deletes it or deleted it. See [After Downtime](/perennial/scheduling/scheduler-overview/#after-downtime-catch_up). The fire row is recorded and the schedule advances. |
