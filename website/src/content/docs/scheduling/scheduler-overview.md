---
title: Scheduler Overview
section: shared
summary: How a schedule makes one run for each fire time, which process fires it, and what happens after downtime, a pause, a change and a refusal.
related: [schedule-config, schedule-patterns, ../concepts/task-lifecycle, ../monitoring/health-reads]
tags: [scheduling, scheduler, fire time, catch up, pause]
---

# Scheduler Overview

A schedule makes a run of a task, a durable function or a graph at each fire time of a pattern. The run is a normal run. It has a normal task row or workflow row, the retry rules and the timeouts of its target, and its own origin.

## The Parts

| Part | What it is |
|------|------------|
| Schedule | A name, a target, one input value, a [pattern](/perennial/scheduling/schedule-patterns/), a time zone and a `catch_up` count. |
| Fire time | One moment that the pattern gives in the time zone of the schedule. |
| Scheduler | The loop in a worker process that makes the runs of the fire times that are due. |
| Fire record | One row for a fire time that the scheduler made a run for, or refused to make a run for. |

There is no separate scheduler process and no `perennial scheduler` command. A worker whose app has a `Scheduler` runs the loop beside its child processes. It is the only switch: a worker that lists schedules and has no `Scheduler` fires none of them, and `perennial check` gives the finding `WORKER_HAS_NO_SCHEDULER`. See [Schedule Config](/perennial/scheduling/schedule-config/) for the code.

## Two Owners

| Owner | Made by | Changed by |
|-------|---------|------------|
| Code | `Definitions(schedules=ScheduleSet(name, ...))` | A deploy of new definitions. |
| Data | `app.schedules.create` | `app.schedules.change` and `app.schedules.remove`, without a deploy. |

A schedule has one owner for its whole life. The name of a schedule is unique across both owners.

- A data call that changes or removes a code schedule gives `ScheduleOwnedByCode`.
- A worker that starts with a code schedule whose name a data schedule has already gives `SCHEDULE_NAME_OWNED_BY_DATA` and does not start. The same worker gives `SCHEDULE_NAME_OWNED_BY_OTHER_SET` for a name that another schedule set has.
- `pause` and `resume` work on both owners, because a pause is an operator fact and not a definition.
- A code schedule that a deploy removes and a later deploy adds again keeps its pause. The fire times between the two deploys do not fire.

### One Schedule Set for Each Service

The code schedules of an app are a `ScheduleSet`: a name and a list of schedules. The name says which service owns them. Give all workers of one service the same set, and give each service on the database a set name of its own.

A worker that starts writes the schedules of its set. It deletes each schedule of the same set that its list does not name. It never writes or deletes a schedule of another set, and never a data schedule. A worker does this with or without a `Scheduler`, so every worker of a service lists every schedule of its set, also a worker that fires none.

| `Definitions` of the worker | What its start deletes |
|-----------------------------|------------------------|
| No `schedules` | Nothing. |
| `ScheduleSet("billing", (a, b))` | The schedules of the set `billing` other than `a` and `b`. |
| `ScheduleSet("billing", ())` | Every schedule of the set `billing`. |

- **To remove all code schedules of a service:** deploy its set with an empty list. When you remove the `schedules` argument instead, the schedules stay in the database and go on firing.
- **To move a schedule to another set, or to rename a set:** first deploy the old set without the schedule, then deploy the new set. A schedule name belongs to one set at a time.
- **A rolling deploy that adds a schedule:** a worker of the old build that starts during the deploy deletes the new schedule, because both builds have the same set. The list of the worker that started last counts while that worker lives. When it stops, a live worker of the new build writes its own list again, with no restart. The schedule comes back with its pause and its counts.
- **Another set takes a name while a worker of the old set runs:** a live worker that writes its set again is refused for the whole set. It logs a warning with the name and the two sets each 10 seconds, and still writes its tasks, queues and `Cluster` settings. When the name is free again, the worker writes the set.
- **Two live workers of one set with different lists:** `perennial check --live` compares the list of its build with the list that a live worker registered. It reports a difference as the finding `WORKERS_DISAGREE_ON_SCHEDULES`.
- **A deleted schedule keeps its pause and its counts.** They come back when a later deploy lists the name again.

## One Run for Each Fire Time

The run id of a fire is a UUIDv7 that the schedule name and the fire time decide. The same fire time of the same schedule always has the same run id. The consequences:

- Two schedulers on two workers cannot make two runs for one fire time. The second fire finds the run of the first and writes nothing.
- A scheduler that crashes during a fire and starts again does not make a second run.
- A fire by hand with `app.schedules.fire` for a fire time that the scheduler already fired gives `AlreadyFired` with the run of the first fire, with the same target, the same input and the same run options (priority, `start_within`, retention), while that run is stored. A difference gives `FIRE_TIME_TAKEN_BY_ANOTHER_RUN`.
- A schedule that is removed and made again under the same name finds the run of an earlier fire time of the same name. When the target, the input and the run options are the same as at that fire, and its run is still stored, the result is `AlreadyFired`, not a second run. Another definition gives `FIRE_TIME_TAKEN_BY_ANOTHER_RUN`.

The origin of the run is `ScheduledFire(schedule, fire_time)`. A task reads it with `attempt.origin` (Python and TypeScript) or `attempt.origin()` (Rust). A durable function reads it with `ctx.origin()`. A graph builder reads it with `g.origin()`.

## The Tick

The scheduler wakes at each `check_interval` and reads the schedules whose next fire time is not after the database time.

| Setting | Value |
|---------|-------|
| `check_interval` | 1 to 60 seconds. The default is 1 second. |
| Schedules read in one tick | At most 500. |
| Fire times that one schedule fires in one transaction | At most 32. A larger backlog drains over several transactions. |

The scheduler goes through the due schedules from the oldest next fire time to the newest. When more schedules are due than one tick reads, the next tick goes on after them. Each due schedule has one turn before any schedule has a second one, so a schedule that cannot fire and a schedule with a long backlog do not hold back the others.

The clock is the database clock. A worker host whose clock is ahead or behind does not move a fire time. A fire time fires at the first tick after it is due. When few schedules are due at once, the delay is at most `check_interval` plus the time of one tick. One tick fires up to 500 due schedules, so a larger set, or a deferred fire, waits longer.

Each fire is one transaction. It locks the state row of the schedule, plans the due fire times, writes the runs and moves the next fire time. A committed fire time never fires again.

## After Downtime: `catch_up`

When more fire times are due than one tick expects, the scheduler fires the newest `catch_up` of them, oldest first. It counts the older ones as skipped and moves on. `skipped_before` in the fire record holds that count.

| Fire times missed | `catch_up` | Fired | Skipped |
|-------------------|-----------|-------|---------|
| 5 | 1 | the newest 1 | 4 |
| 5 | 3 | the newest 3 | 2 |
| 2 | 3 | 2 | 0 |

`catch_up` is at least 1 and has no named upper bound below 2,147,483,647. A value of 1 makes the schedule fire at most the newest missed fire time after a long stop. A schedule that must not lose a fire time sets a count above the most that it can miss.

Each run is stored in the UTC day of its fire time. With a retention of more than 16 days, [several days are stored together](/perennial/configuration/retention-config/#how-records-are-dropped). A few minutes after the end of a day, a worker closes the day when no run of it is open. A missed fire time of such a day opens the day again for its run, and a day that no worker opened gets its storage then. When the worker cannot make the storage of the day, for example after a lost connection, or when another worker makes it at that moment, the fire waits: the schedule stays due at that fire time, and a later tick fires it. A day that retention already deletes stays closed. A missed fire time of such a day does not fire: it counts as one of the `catch_up` fire times, its fire record is a refusal with `ID_RANGE_CLOSED`, and the scheduler goes on with the newer fire times. A run with `Retention.forever()` is not stored by day, so this refusal does not apply to it.

Example: a schedule fires each day at 20:00 UTC. It is paused at 19:00 and resumed at 08:00 of the next day. A worker closed the day at night. The fire time of 20:00 fires at the resume, in the day of its fire time.

## Pause and Resume

`app.schedules.pause(name, reason=...)` stops the fires. A paused schedule makes no run. The fire times that pass during the pause are due fire times like any other. `app.schedules.resume(name, reason=...)` ends the pause, and `catch_up` then decides which of the missed fire times fire and which are skipped. A missed fire time of a day that is over fires too, as [after downtime](#after-downtime-catch_up).

`fire` by hand works on a paused schedule. It is an explicit command for one fire time.

## Change of a Definition

The core stores a digest of the pattern and the time zone of each schedule.

- A change of the pattern or of the time zone, by a deploy of a code schedule or by `schedules.change` of a data schedule, computes the next fire time again from the database time. The fire times between the old next fire time and now do not fire.
- A change of the target, the input or the `catch_up` count does not move the next fire time. The next fire uses the new values.

## Refused Fire Times

A due fire time can produce no run. The fire record then holds the cause.

| Cause | Meaning |
|-------|---------|
| `ID_RANGE_CLOSED` | The day of the fire time has no storage: retention deletes it, or deleted it, and the scheduler reached the fire time too late. See [After Downtime](#after-downtime-catch_up). |
| `RUN_LIMIT_FULL` | The target task has a run limit that refuses when it is full, and the limit has no free place. |
| `QUEUE_NOT_SERVED_FOR_TASK_MODE` | A worker that serves the queue of the task has no seat for the mode of the task. |
| `VALUE_OVER_REGISTERED_LIMIT` | The stored input is larger than the limit that the cluster registered. |
| `FIRE_TIME_TAKEN_BY_ANOTHER_RUN` | Another run holds the id of this fire time with different content. |
| `LIMIT_KEY_INVALID` | The stored input lacks the run limit key field of the target, or holds a key text that is not in its canonical form. |
| `STORED_INPUT_UNREADABLE` | The target has a run limit keyed by an input field (`per_key`), and the stored input cannot be read to get the key. |
| `TARGET_IS_NOT_A_QUEUED_TASK` | A later deploy made the target task a database step task. A schedule can fire only a queued task or a workflow. |

### Deferred Fire Times

A fire time can wait. No refused row is written, the worker logs one warning, the schedule stays due at this fire time, and a later tick fires it. No later fire time of the schedule runs before it. So a failure that stays, such as a missing right of the database role, holds the schedule at that fire time until you repair it. The alert [`PerennialScheduleFireDeferred`](/perennial/observability/dashboards-and-alerts/) tells you after 10 minutes. The metric `perennial_schedule_fires_deferred_total` counts each tick that deferred a fire time, by schedule and cause:

| Cause | Meaning |
|-------|---------|
| `ID_RANGE_NOT_OPEN` | The day of the fire time is not over, and its storage is not open yet, for example at the first start of a worker. A worker opens each day ahead of time. |
| `DAY_STORAGE_NOT_MADE` | The day of the fire time is over and has no storage, and the worker could not make it: a statement failed, or the connection was lost. The log has the failure. |
| `DAY_STORAGE_MADE_BY_ANOTHER_WORKER` | Another worker makes the storage of that day at this moment. |

### Where a Refusal Is Visible

A refused fire time is not fired again later. The schedule moves to its next fire time. The refusal is visible in three places:

- `app.schedules.fires(name, page_size=...)` (Python form) lists it as `FireRefused`. Its `code` is a `FireRefusalCode`: one of the causes above.
- The feed gets a `ScheduleFireRefusedEvent`.
- The metric `perennial_schedule_fires_refused_total` counts it by cause, and by schedule name for a code schedule. All data schedules count under the label value `(data_schedule)`.

## Start-up Checks

`perennial check` validates the schedules without a database: the target is listed in `Definitions`, the name is not repeated, the input has the type of the target and fits the stored value limit, and `catch_up` is in range. A schedule that fails gives a problem, and the create call of the app refuses the definitions (Python: `AsyncPerennial.create`; Rust: `Client::create`). See [CLI Reference](/perennial/cli/).

## Stop

A worker that gets `SIGTERM` or `SIGINT` stops its scheduler loop with the rest of the worker. A fire is one transaction. A fire that did not commit leaves its fire time due, and the next scheduler fires it.
