---
title: Schedule Config
summary: Declare a code schedule with Schedule and a scheduler, read its state and fires, and create, change, pause, fire and remove a data schedule.
related: [../configuration/app-config, ../workers/worker-setup, ../monitoring/health-reads, ../../scheduling/scheduler-overview, ../../scheduling/schedule-patterns]
tags: [typescript, scheduling, Schedule, SchedulePattern, scheduler, schedules]
---

# Schedule Config

A `Schedule` names a target, an input and a pattern. The scheduler of a worker makes a run of the target at each fire time. See [Scheduler Overview](/perennial/scheduling/scheduler-overview/) for the rules of a fire. The rules are the same in every client.

## A Program with Two Code Schedules

The target of a schedule is a task, a durable function or a graph. This program has one schedule for a task and one for a graph.

`tasks.ts`:

```ts title="tasks.ts"
import { AllOf, defineGraph, defineTask, Duration, h, implement, ok, Retention, RunDeadline, type TaskResult } from "perennial-engine";

export const sendDigest = defineTask({
  name: "send_digest",
  input: h.object({ audience: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const rollupStep = defineTask({
  name: "rollup_step",
  input: h.object({ dayOffset: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const nightlyRollup = defineGraph({
  name: "nightly_rollup",
  version: 1,
  input: h.object({ dayOffset: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

export const sendDigestBody = implement(sendDigest, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`digest for ${input.audience}`);
});

export const rollupStepBody = implement(rollupStep, async (_attempt, input): Promise<TaskResult<number>> => {
  return ok(input.dayOffset);
});

export const nightlyRollupBody = implement(nightlyRollup, {
  checkInputs: [{ dayOffset: 0 }],
  build(g, input) {
    const step = g.task("step", rollupStep, { dayOffset: input.dayOffset });
    return g.end({ output: step, completesWhen: AllOf([step]) });
  },
});
```

`app.ts`:

```ts title="app.ts"
import { Definitions, Duration, Perennial, Schedule, SchedulePattern, ScheduleSet } from "perennial-engine";
import { nightlyRollup, nightlyRollupBody, rollupStepBody, sendDigest, sendDigestBody } from "./tasks.ts";

export const definitions = Definitions({
  tasks: [sendDigestBody, rollupStepBody],
  workflows: [nightlyRollupBody],
  schedules: ScheduleSet({
    name: "scheduling-docs",
    schedules: [
      Schedule({
        name: "digest_every_2s",
        target: sendDigest,
        input: { audience: "all" },
        pattern: SchedulePattern.interval(Duration.seconds(2)),
        timezone: "UTC",
        catchUp: 1,
      }),
      Schedule({
        name: "rollup_daily",
        target: nightlyRollup,
        input: { dayOffset: 1 },
        pattern: SchedulePattern.daily({ hour: 2, minute: 30 }),
        timezone: "Europe/Berlin",
        catchUp: 3,
      }),
    ],
  }),
});

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "scheduling-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    workflows: { wakeUpCrashLimit: 2 },
  },
  scheduler: {},
});
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}

export const app = created.value;
```

Run it:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial check app.ts
perennial worker app.ts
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
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

The worker installs the schedules in the database. Then it fires `digest_every_2s` every 2 seconds. `rollup_daily` fires at 02:30 in `Europe/Berlin`.

## `Schedule`

`Schedule(declaration)` takes one object.

| Field | Meaning |
|-------|---------|
| `name` | The name of the schedule. It is unique across code and data schedules. |
| `target` | A task, a durable function or a graph definition. The `Definitions` of the app must list its body. A target that `Definitions` does not list gives the check problem `DEFINITION_REFERENCED_NOT_LISTED`. |
| `input` | The one input value of every run. The type checker holds it to the input type of the target. It is stored once, with the schedule. |
| `pattern` | A `SchedulePattern`. |
| `timezone` | An IANA time zone name, such as `"UTC"` or `"Europe/Berlin"`. The pattern is read in this zone. |
| `catchUp` | The number of the newest missed fire times that fire after downtime or a pause. At least 1, at most 2,147,483,647. See [After Downtime](/perennial/scheduling/scheduler-overview/#after-downtime-catch_up). |
| `retention` | The retention of the runs. The default is the retention of the target. |
| `priority` | The priority of the task run, 1 to 100. A task target only. |
| `startWithin` | The length after the fire time in which every attempt, retries too, must begin. A task target only. |

A workflow target takes neither `priority` nor `startWithin`. The type checker refuses them.

A schedule has no timeout, retry or execution of its own. The run takes them from its target. A schedule of a workflow starts the version of the target that it names.

## `ScheduleSet`

`ScheduleSet({ name, schedules })` gives the code schedules of an app: `Definitions({ schedules: ScheduleSet({ name: "billing", schedules: [a, b] }) })`. `name` is 1 to 255 bytes. It names the service that owns the schedules. `schedules` has up to 10,000 schedules.

Two services on one database have two set names. A worker that starts deletes only schedules of its own set. See [One Schedule Set for Each Service](/perennial/scheduling/scheduler-overview/#one-schedule-set-for-each-service).

## `SchedulePattern`

| Constructor | Fires |
|-------------|-------|
| `SchedulePattern.interval(every)` | Every `every` (at least 1 second, whole seconds), counted from the first registration, the last change of the pattern or the time zone, or the deploy that lists a removed code schedule again. |
| `SchedulePattern.hourly({ minute, second })` | Once an hour. `second` is optional, 0 by default. |
| `SchedulePattern.daily({ hour, minute })` | Once a day. |
| `SchedulePattern.weekly({ days, hour, minute })` | On each listed weekday. `days` is a non-empty list of `"MONDAY"` to `"SUNDAY"`. |
| `SchedulePattern.monthly({ day, hour, minute })` | Once a month. A month with fewer days has no fire time for `day`. |
| `SchedulePattern.cron(expression)` | By a five-field cron expression, at most 255 bytes. |

`pattern.fireTimes({ timezone, start, end, limit })` lists the fire times in `[start, end)`. It reads no clock and no database. `limit` is 1 to 10,000. `start` and `end` are each a `Date` or an `Instant`. The answer is `OK` with a list of [`Instant`](/perennial/typescript/tasks/wire-types/#times) values, or `ERR` with an `InvalidCall` and a closed code. For an `interval` pattern the list starts at `start`: it shows the distance, not the fire times of a stored schedule. Read `nextFireAt` of `app.schedules.state(name)` for those.

`preview.ts`:

```ts title="preview.ts"
import { SchedulePattern } from "perennial-engine";

const dailyBerlin = SchedulePattern.daily({ hour: 2, minute: 30 });

// 02:30 does not exist on 2027-03-28 (summer time starts) and exists twice on 2027-10-31 (winter time starts).
for (const [label, start, end] of [
  ["summer time starts", "2027-03-27T00:00:00Z", "2027-03-30T00:00:00Z"],
  ["winter time starts", "2027-10-30T00:00:00Z", "2027-11-02T00:00:00Z"],
] as const) {
  const times = dailyBerlin.fireTimes({
    timezone: "Europe/Berlin",
    start: new Date(start),
    end: new Date(end),
    limit: 10,
  });
  if (times.kind === "ERR") {
    throw new Error(`${times.error.code}: ${times.error.detail}`);
  }
  console.log(label);
  for (const moment of times.value) {
    console.log("  ", String(moment));
  }
}

const weekly = SchedulePattern.weekly({ days: ["MONDAY", "FRIDAY"], hour: 9, minute: 0 }).fireTimes({
  timezone: "UTC",
  start: new Date("2026-12-18T00:00:00Z"),
  end: new Date("2026-12-29T00:00:00Z"),
  limit: 10,
});
console.log("weekly:", weekly.kind === "OK" ? weekly.value.map(String).join(" ") : weekly.error.code);

const bad = SchedulePattern.cron("0 0 31 2 *").fireTimes({
  timezone: "UTC",
  start: new Date("2026-01-01T00:00:00Z"),
  end: new Date("2027-01-01T00:00:00Z"),
  limit: 10,
});
console.log("cron that never fires:", bad.kind === "ERR" ? bad.error.code : bad.kind);
const zone = SchedulePattern.daily({ hour: 1, minute: 0 }).fireTimes({
  timezone: "Mars/Olympus",
  start: new Date("2026-01-01T00:00:00Z"),
  end: new Date("2026-01-02T00:00:00Z"),
  limit: 10,
});
console.log("unknown zone:", zone.kind === "ERR" ? zone.error.code : zone.kind);
```

```text
summer time starts
   2027-03-27T01:30:00Z
   2027-03-29T00:30:00Z
winter time starts
   2027-10-30T00:30:00Z
   2027-10-31T00:30:00Z
   2027-11-01T01:30:00Z
weekly: 2026-12-18T09:00:00Z 2026-12-21T09:00:00Z 2026-12-25T09:00:00Z 2026-12-28T09:00:00Z
cron that never fires: TEXT_FORM_MALFORMED
unknown zone: TIME_ZONE_MISSING
```

- A local time that does not exist (the hour that summer time skips) has no fire time on that day. The first block shows no fire time on 2027-03-28.
- A local time that exists twice (the hour that winter time repeats) has one fire time, at the first occurrence.
- A cron expression that can never fire, such as `0 0 31 2 *`, gives `TEXT_FORM_MALFORMED`.

## The Scheduler

`scheduler: {}` of `Perennial.create`, with a `worker`, is the only switch that makes a worker fire schedules: the code schedules of its definitions and the data schedules of the database. `app.serve()` and `perennial worker` run the scheduler loop in that worker. `scheduler: { checkInterval }` sets the interval: 1 to 60 whole seconds. The default is 1 second.

Any number of workers can run a scheduler. Each fire time still makes one run: the run id of a fire is a function of the schedule name and the fire time.

A worker with no `scheduler` can still list schedules: its start deletes each schedule of its set that it does not list, so every worker of a service lists all of them. It fires none. `perennial check` gives the finding `WORKER_HAS_NO_SCHEDULER` for it, and `create` does not refuse it. The start of such a worker logs the same finding as a warning. When another worker fires the schedules, nothing is wrong.

An app with no `worker` fires nothing, but it can still read and change schedules.

## Read a Schedule

`read_schedules.ts`:

```ts title="read_schedules.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions } from "./app.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}
const app = created.value;

try {
  const state = await app.schedules.state("digest_every_2s");
  if (state.kind !== "FOUND") {
    throw new Error(`state not read: ${state.kind}`);
  }
  console.log(state.value.state, state.value.owner, state.value.target, state.value.nextFireAt !== undefined);

  const fires = await app.schedules.fires("digest_every_2s", { pageSize: 100 });
  if (fires.kind !== "FOUND") {
    throw new Error(`fires not read: ${fires.kind}`);
  }
  const made = fires.value.items.filter((fire) => fire.kind === "FIRED_RUN");
  console.log("fires that made a run:", made.length > 0);
} finally {
  await app.close();
}
```

```text
FIRING CODE send_digest true
fires that made a run: true
```

| Call | Returns |
|------|---------|
| `app.schedules.state(name)` | `FOUND` with `state` (`"FIRING"` or `"PAUSED"`), `owner` (`"CODE"` or `"DATA"`), `target` and `nextFireAt`. `NOT_READ` when no schedule has the name or the schedule was removed. |
| `app.schedules.fires(name, { pageSize, after, from, to })` | `FOUND` with a page of `Fire` values. A `Fire` is `FIRED_RUN` (`fireTime`, `runId`, `skippedBefore`) or `FIRE_REFUSED` (`fireTime`, `code`, `skippedBefore`). The `code` is a `FireRefusalCode`, a closed union of [eight causes](/perennial/scheduling/scheduler-overview/#refused-fire-times). `pageSize` is 1 to 1,000. `from` and `to` bound the list. |

## Data Schedules

A data schedule is a schedule that a call makes. It needs no deploy. Its target must be registered in the database by a worker that has started.

`manage.ts`:

```ts title="manage.ts"
import { Duration, Perennial, SchedulePattern } from "perennial-engine";
import { definitions } from "./app.ts";
import { sendDigest } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}
const app = created.value;

const hourly = (minute: number, catchUp: number) => ({
  name: "digest_hourly",
  target: sendDigest,
  input: { audience: "ops" },
  pattern: SchedulePattern.hourly({ minute }),
  timezone: "UTC",
  catchUp,
});

try {
  const made = await app.schedules.create({ ...hourly(15, 1), reason: "ops asked for an hourly digest" });
  switch (made.kind) {
    case "SCHEDULE_CREATED":
      console.log(`created ${made.name}, first fire ${made.firstFireAt}`);
      break;
    case "SCHEDULE_ALREADY_CREATED":
      console.log(`${made.name} exists already`);
      break;
    case "SCHEDULE_NAME_TAKEN":
      console.log("another schedule has the name digest_hourly");
      break;
    case "SCHEDULE_NOT_CREATED":
    case "MAYBE_SCHEDULE_CREATED":
      throw new Error(`create refused: ${made.kind}`);
    default:
      made satisfies never;
  }

  const changed = await app.schedules.change({ ...hourly(45, 2), reason: "move the digest to minute 45" });
  console.log("change:", changed.kind);

  const paused = await app.schedules.pause("digest_hourly", { reason: "holiday" });
  console.log("pause:", paused.kind);

  const resumed = await app.schedules.resume("digest_hourly", { reason: "holiday is over" });
  console.log("resume:", resumed.kind);

  const nextHour = new Date();
  nextHour.setUTCMinutes(45, 0, 0);
  nextHour.setUTCHours(nextHour.getUTCHours() + 1);
  const fired = await app.schedules.fire("digest_hourly", { fireTime: nextHour, reason: "send it now" });
  switch (fired.kind) {
    case "FIRED":
      console.log(`fired ${fired.fireTime} as ${fired.run.id.toText()}`);
      break;
    case "ALREADY_FIRED":
      console.log(`fire time ${fired.fireTime} had fired already as ${fired.run.id.toText()}`);
      break;
    case "NOT_FIRED":
    case "MAYBE_FIRED":
      throw new Error(`fire refused: ${fired.kind}`);
    default:
      fired satisfies never;
  }

  const codeOwned = await app.schedules.remove("digest_every_2s", { reason: "try to remove a code schedule" });
  if (codeOwned.kind === "NOT_APPLIED") {
    console.log(`refused: ${codeOwned.reason.code}`);
  }

  const removed = await app.schedules.remove("digest_hourly", { reason: "done" });
  console.log("remove:", removed.kind);
} finally {
  await app.close();
}
```

```text
created digest_hourly, first fire 2026-12-18T14:15:00Z
change: APPLIED
pause: APPLIED
resume: APPLIED
fired 2026-12-18T14:45:00Z as tr_AQEBoomdCeB5LpkpIwAH12sxNnbYww
refused: SCHEDULE_OWNED_BY_CODE
remove: APPLIED
```

Each call takes a `reason` of 1 to 1,024 bytes. A call whose reply was lost gives a `MAYBE_...` outcome with `reason.retry` set to `SAME_CALL_READS_THE_STATE`: the same call again is safe, and its answer says which state it found. `app.repeat` does not take it. The same `create` again answers `SCHEDULE_ALREADY_CREATED` with the next fire time, and a name that has another definition answers `SCHEDULE_NAME_TAKEN`. A second `fire` answers `ALREADY_FIRED` with the run of the first fire. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).

| Call | Outcomes |
|------|----------|
| `schedules.create({ ...declaration, reason })` | `SCHEDULE_CREATED`, `SCHEDULE_ALREADY_CREATED`, `SCHEDULE_NAME_TAKEN`, `SCHEDULE_NOT_CREATED`, `MAYBE_SCHEDULE_CREATED`. |
| `schedules.change({ ...declaration, reason })` | `APPLIED`, `NOT_APPLIED` (`SCHEDULE_OWNED_BY_CODE`, `SCHEDULE_WAS_REMOVED`, ...), `MAYBE_APPLIED`. |
| `schedules.remove(name, { reason })` | The same as `change`. |
| `schedules.pause(name, { reason })`, `schedules.resume(name, { reason })` | `APPLIED`, `ALREADY_IN_TARGET_STATE`, `NOT_APPLIED`, `MAYBE_APPLIED`. Both work on a code schedule. |
| `schedules.fire(name, { fireTime, reason })` | `FIRED`, `ALREADY_FIRED`, `NOT_FIRED`, `MAYBE_FIRED`. |

- `fireTime` must be a fire time of the pattern in the time zone of the schedule. Any other time gives `NOT_A_FIRE_TIME_OF_PATTERN`.
- `create` compares the target, the input, the pattern, the time zone, `catchUp`, the retention, `priority` and `startWithin` with the stored schedule. All the same gives `SCHEDULE_ALREADY_CREATED`; it has no `nextFireAt` while the schedule is paused. A difference, or a code schedule with the name, gives `SCHEDULE_NAME_TAKEN`. Both write nothing.
- `fire` for a fire time that the scheduler fired already gives `ALREADY_FIRED` with the same run, with the same target, the same input and the same run options (priority, `start_within`, retention), while that run is stored. A difference gives `FIRE_TIME_TAKEN_BY_ANOTHER_RUN`.
- A refused fire by hand gives `NOT_FIRED` with `FIRE_TIME_TAKEN_BY_ANOTHER_RUN`, `RUN_LIMIT_FULL` or `ID_RANGE_CLOSED` (retention deletes the day of the fire time, or deleted it), and `TRANSIENT_ERROR` `ID_RANGE_NOT_OPEN` while the id range of the fire time is not provisioned yet. When the storage of a day that is over could not be made, the answer has the code of that failure, for example `DATABASE_CONNECTION_LOST`. Give the same command again. The refusal writes no fire record, so the scheduler can still fire that fire time.
- A target that no worker registered gives `SCHEDULE_TARGET_NOT_REGISTERED`.
- A scheduled fire whose id range is not open yet is deferred. The scheduler writes no refusal row for it. A scheduled fire of a day that is over opens the day again. When the worker cannot make the storage of that day, the fire is deferred too. When retention deletes that day, or deleted it, the fire is refused with `ID_RANGE_CLOSED`. See [After Downtime](/perennial/scheduling/scheduler-overview/#after-downtime-catch_up).

## Closed Codes

| Where | Code | Cause |
|-------|------|-------|
| `perennial check`, `Perennial.create` | `DEFINITION_REFERENCED_NOT_LISTED` | The target is not in `Definitions`. |
| `perennial check`, `Perennial.create` | `SCHEDULE_INPUT_DOES_NOT_FIT` | The input does not fit the input type of the target. |
| `perennial check`, `Perennial.create` | `SCHEDULE_LIMIT_KEY_INVALID` | The schedule input lacks the field that `RunLimit.perKey({ field })` of the target names, holds a non-canonical key value, is not valid UTF-8, or is not strict JSON. |
| `Perennial.create` | `TIME_ZONE_UNKNOWN` | The time zone is not an IANA name. |
| `Perennial.create` | `CRON_EXPRESSION_MALFORMED` | The cron expression does not parse. |
| `Perennial.create` | `DURATION_NOT_WHOLE_SECONDS` | The interval is not a whole number of seconds. |
| `Perennial.create` | `VALUE_OUT_OF_BOUND` | The pattern breaks another rule. The `detail` names the cause and the subject names the schedule. |
| `perennial check --live` | `SCHEDULE_STORED_INPUT_DOES_NOT_FIT` | The stored input of a data schedule does not fit the input type of its target in this build. |
| `perennial check` | `SCHEDULE_INPUT_TOO_LARGE` | The stored form of the input (one header byte and the JSON text) is larger than the stored value limit. |
| `app.serve()` | `SCHEDULE_NAME_OWNED_BY_DATA` | A data schedule has the name of a code schedule. Remove the data schedule or rename the code schedule. |
| `app.serve()` | `SCHEDULE_NAME_OWNED_BY_OTHER_SET` | Another schedule set has the name. Rename the schedule, or deploy the other set without it first. |
| `app.serve()` | `VALUE_OVER_REGISTERED_LIMIT` | The value codec made the stored input of a code schedule larger than the stored value limit. Make the input smaller, or raise the limit. |
| `schedules.change`, `schedules.remove` | `SCHEDULE_OWNED_BY_CODE` | The schedule is a code schedule. Change the definition and deploy. |
| `schedules.*` except `create` | `SCHEDULE_WAS_REMOVED` | The schedule existed and is removed. `create` with the name of a removed schedule makes a new schedule. |
| `schedules.fire` | `NOT_A_FIRE_TIME_OF_PATTERN` | `fireTime` is not a fire time of the pattern. |
| Scheduled fire (refused fire row) | `LIMIT_KEY_INVALID` | The stored schedule input lacks the field that `RunLimit.perKey({ field })` of the target names, or holds a non-canonical key text. The fire row is recorded and the schedule advances. |
| Scheduled fire (refused fire row) | `STORED_INPUT_UNREADABLE` | The target has a run limit keyed by an input field (`per_key`), and the stored schedule input cannot be read to get the key (codec decode refused, invalid UTF-8, invalid strict JSON, or not a JSON object). The fire row is recorded and the schedule advances. |
| Scheduled fire (refused fire row) | `TARGET_IS_NOT_A_QUEUED_TASK` | A later deploy made the target task a database step task. Remove the schedule, or give it a queued task. The fire row is recorded and the schedule advances. |
| Scheduled fire (refused fire row) | `ID_RANGE_CLOSED` | The day of the fire time has no storage: retention deletes it or deleted it. The fire row is recorded and the schedule advances. |
