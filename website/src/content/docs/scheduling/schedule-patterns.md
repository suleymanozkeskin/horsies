---
title: Schedule Patterns
section: python
summary: The six SchedulePattern constructors, their bounds, how a time zone and a change of clock time act on a fire time, and how to preview fire times.
related: [scheduler-overview, schedule-config]
tags: [scheduling, patterns, interval, cron, time zone]
---

# Schedule Patterns

A `SchedulePattern` says when a schedule fires. The pattern is read in the time zone of the schedule. A pattern is a value. It opens no connection and reads no clock.

## Patterns

| Constructor | Fires | Bounds |
|-------------|-------|--------|
| `SchedulePattern.interval(every)` | Every `every`. | `every` is a `timedelta` of at least 1 second, in whole seconds. A part of a second is refused with `DURATION_NOT_WHOLE_SECONDS` at `perennial check` and `create`, and with `TEXT_FORM_MALFORMED` by `schedules.create`, `schedules.change` and `fire_times`. No maximum. |
| `SchedulePattern.hourly(minute=, second=0)` | Once an hour. | `minute` 0 to 59. `second` 0 to 59. |
| `SchedulePattern.daily(hour=, minute=)` | Once a day. | `hour` 0 to 23. `minute` 0 to 59. |
| `SchedulePattern.weekly(days=, hour=, minute=)` | On each listed weekday. | `days` is a non-empty `frozenset[Weekday]`. |
| `SchedulePattern.monthly(day=, hour=, minute=)` | Once a month. | `day` 1 to 31. A month with fewer days has no fire time. |
| `SchedulePattern.cron(expression)` | By a five-field cron expression. | At most 255 bytes. |

## Cron

The five fields are minute, hour, day of month, month and weekday.

| Field | Values | Also accepted |
|-------|--------|---------------|
| Minute | 0 to 59 | |
| Hour | 0 to 23 | |
| Day of month | 1 to 31 | |
| Month | 1 to 12 | The names `jan` to `dec`. |
| Weekday | 0 to 6, 0 is Sunday | `7` for Sunday. The names `sun` to `sat`. |

Each field takes `*`, a number, a range (`9-17`), a list (`1,15`) and a step (`*/10`, `9-17/2`). A step counts from the first value of its range or of the field: `*/2` in the weekday field is Sunday, Tuesday, Thursday and Saturday.

- When both the day of month and the weekday are restricted, a time fires when it matches either of them. This is the rule of classic cron. `0 0 13 * 5` fires on every 13th and on every Friday.
- An expression that can never fire, such as `0 0 31 2 *`, is refused: with `VALUE_OUT_OF_BOUND` at `perennial check` and `AsyncPerennial.create`, and with `TEXT_FORM_MALFORMED` by `schedules.create`, `schedules.change` and `fire_times`.
- An expression with a wrong number of fields, an empty term, or a term that is not a number, a range or a step is refused with `CRON_EXPRESSION_MALFORMED` at `perennial check` and `AsyncPerennial.create`. A minute, an hour or a day of the month outside its range is refused with `VALUE_OUT_OF_BOUND`. A month or a weekday that is no value of its field is refused with `CRON_EXPRESSION_MALFORMED`.
- A cron expression has a resolution of one minute.

## Time Zones

A pattern fires at a local time of its time zone. The time zone is an IANA name (`ZoneInfo("Europe/Berlin")`). A name that is not an IANA time zone name in its exact form is refused with `TIME_ZONE_UNKNOWN` at `perennial check` and `AsyncPerennial.create`, and with `TIME_ZONE_MISSING` by `schedules.create`, `schedules.change` and `fire_times`.

| Local time | Result |
|------------|--------|
| A time that does not exist (the hour that a change to summer time skips) | No fire time at that local time. The fire does not move to the next hour. A `daily` pattern has no fire on that day. |
| A time that exists twice (the hour that a change to winter time repeats) | One fire time, at the first occurrence. An `hourly` or a `cron` pattern does not fire in the second pass of the hour. Use `interval` for a fixed distance. |

A schedule that must fire every day takes a local time outside the hour of the change in its zone, or the pattern `interval`. The example below shows both rows for 02:30 in `Europe/Berlin`: there is no fire time on 2027-03-28, and one fire time on 2027-10-31.

An `interval` pattern counts from the first registration of the schedule, from the last change of its pattern or time zone, or from the deploy that lists a removed code schedule again. A restart of a worker does not move the fire times. See [Change of a Definition](/perennial/scheduling/scheduler-overview/#change-of-a-definition).

## Preview Fire Times

`pattern.fire_times(timezone, start, end, limit)` returns the fire times in `[start, end)`. It computes and returns. It reads nothing from the database.

- `start` and `end` carry a time zone. A naive `datetime` gives `TIME_ZONE_MISSING`.
- `end` before `start` gives `WINDOW_ENDS_BEFORE_START`.
- `limit` is 1 to 10,000. A value out of range gives `COUNT_OUT_OF_RANGE`.
- The result is `Ok(list[datetime])` in UTC, or `Err(InvalidCall)` with a closed code. A pattern that does not parse gives `TEXT_FORM_MALFORMED`.
- For an `interval` the preview counts from `start`. A schedule counts from its first registration or from the last change of its pattern.

`preview.py`:

```python title="preview.py"
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from perennial import Err, Ok, SchedulePattern, Weekday


def show(label: str, pattern: SchedulePattern, zone: str, start: datetime, end: datetime, limit: int) -> None:
    tz = ZoneInfo(zone)
    match pattern.fire_times(tz, start, end, limit):
        case Ok(times):
            print(label)
            for moment in times:
                print("  ", moment.astimezone(tz).strftime("%a %Y-%m-%d %H:%M:%S %z"))
        case Err(error):
            raise SystemExit(f"{label}: {error.code.value}: {error.detail}")


UTC = timezone.utc

show(
    "daily 02:30 in Europe/Berlin, across the change to summer time",
    SchedulePattern.daily(hour=2, minute=30),
    "Europe/Berlin",
    datetime(2027, 3, 27, tzinfo=UTC),
    datetime(2027, 3, 31, tzinfo=UTC),
    10,
)
show(
    "daily 02:30 in Europe/Berlin, across the change to winter time",
    SchedulePattern.daily(hour=2, minute=30),
    "Europe/Berlin",
    datetime(2027, 10, 30, tzinfo=UTC),
    datetime(2027, 11, 2, tzinfo=UTC),
    10,
)
show(
    "monthly on day 31 at 09:00",
    SchedulePattern.monthly(day=31, hour=9, minute=0),
    "UTC",
    datetime(2027, 1, 1, tzinfo=UTC),
    datetime(2027, 7, 1, tzinfo=UTC),
    10,
)
show(
    "weekly on Monday and Friday at 08:00",
    SchedulePattern.weekly(days=frozenset({Weekday.MONDAY, Weekday.FRIDAY}), hour=8, minute=0),
    "UTC",
    datetime(2027, 1, 1, tzinfo=UTC),
    datetime(2027, 1, 12, tzinfo=UTC),
    10,
)
show(
    "cron: every 20 minutes from 09:00 to 10:59 on weekdays",
    SchedulePattern.cron("*/20 9-10 * * 1-5"),
    "UTC",
    datetime(2027, 1, 1, tzinfo=UTC),
    datetime(2027, 1, 5, tzinfo=UTC),
    5,
)
show(
    "interval of 7 hours, counted from the start of the preview",
    SchedulePattern.interval(timedelta(hours=7)),
    "UTC",
    datetime(2027, 1, 1, 3, 10, 5, tzinfo=UTC),
    datetime(2027, 1, 3, tzinfo=UTC),
    4,
)
show(
    "hourly at minute 5 and second 30",
    SchedulePattern.hourly(minute=5, second=30),
    "UTC",
    datetime(2027, 1, 1, tzinfo=UTC),
    datetime(2027, 1, 1, 3, tzinfo=UTC),
    10,
)
```

```text
daily 02:30 in Europe/Berlin, across the change to summer time
   Sat 2027-03-27 02:30:00 +0100
   Mon 2027-03-29 02:30:00 +0200
   Tue 2027-03-30 02:30:00 +0200
daily 02:30 in Europe/Berlin, across the change to winter time
   Sat 2027-10-30 02:30:00 +0200
   Sun 2027-10-31 02:30:00 +0200
   Mon 2027-11-01 02:30:00 +0100
monthly on day 31 at 09:00
   Sun 2027-01-31 09:00:00 +0000
   Wed 2027-03-31 09:00:00 +0000
   Mon 2027-05-31 09:00:00 +0000
weekly on Monday and Friday at 08:00
   Fri 2027-01-01 08:00:00 +0000
   Mon 2027-01-04 08:00:00 +0000
   Fri 2027-01-08 08:00:00 +0000
   Mon 2027-01-11 08:00:00 +0000
cron: every 20 minutes from 09:00 to 10:59 on weekdays
   Fri 2027-01-01 09:00:00 +0000
   Fri 2027-01-01 09:20:00 +0000
   Fri 2027-01-01 09:40:00 +0000
   Fri 2027-01-01 10:00:00 +0000
   Fri 2027-01-01 10:20:00 +0000
interval of 7 hours, counted from the start of the preview
   Fri 2027-01-01 03:10:05 +0000
   Fri 2027-01-01 10:10:05 +0000
   Fri 2027-01-01 17:10:05 +0000
   Sat 2027-01-02 00:10:05 +0000
hourly at minute 5 and second 30
   Fri 2027-01-01 00:05:30 +0000
   Fri 2027-01-01 01:05:30 +0000
   Fri 2027-01-01 02:05:30 +0000
```
