---
title: Scheduling Tasks
section: python
summary: Run tasks on recurring schedules.
related: [03-defining-workflows]
tags: [quickstart, scheduling]
---

For full scheduler documentation, see [Scheduler Overview](/horsies/scheduling/scheduler-overview/).

## Scheduled Tasks

<!-- check: skip partial -- imports a placeholder module -->
```python
from horsies import Ok, Result, TaskError, JsonValue
from .config import app

@app.task("sync_inventory", queue="low")
def sync_inventory() -> Result[dict[str, JsonValue], TaskError]:
    return Ok({
        "synced_items": 150,
        "status": "completed",
    })

@app.task("generate_shipping_report", queue="low")
def generate_shipping_report() -> Result[dict[str, JsonValue], TaskError]:
    return Ok({
        "report_id": "RPT-2024-001",
        "orders_shipped": 42,
    })

@app.task("cleanup_completed_orders", queue="low")
def cleanup_completed_orders() -> Result[dict[str, JsonValue], TaskError]:
    return Ok({
        "archived_count": 100,
    })
```

## Schedule Configuration

```python
from pydantic import SecretStr
from datetime import time as datetime_time, timedelta
from horsies import AppConfig, OutageTolerance, PostgresConfig, QueueMode, CustomQueueConfig
from horsies import (
    ScheduleConfig,
    TaskSchedule,
    IntervalSchedule,
    DailySchedule,
    WeeklySchedule,
    Weekday,
)

schedule_config = ScheduleConfig(
    enabled=True,
    schedules=[
        TaskSchedule(
            name="inventory_sync",
            task_name="sync_inventory",
            pattern=IntervalSchedule(every=timedelta(minutes=30)),
        ),
        TaskSchedule(
            name="daily_shipping_report",
            task_name="generate_shipping_report",
            pattern=DailySchedule(time=datetime_time(2, 0, 0)),
        ),
        TaskSchedule(
            name="weekly_cleanup",
            task_name="cleanup_completed_orders",
            pattern=WeeklySchedule(
                weekdays=[Weekday.SUNDAY],
                time=datetime_time(3, 0, 0),
            ),
        ),
    ],
    check_interval_seconds=30,
)

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.CUSTOM,
    custom_queues=[
        CustomQueueConfig(name="urgent", priority=1, max_concurrency=10),
        CustomQueueConfig(name="standard", priority=50, max_concurrency=20),
        CustomQueueConfig(name="low", priority=100, max_concurrency=5),
    ],
    database=PostgresConfig(
        database_url=SecretStr("postgresql://user:password@localhost:5432/shipping_db"),
    ),
    schedule=schedule_config,
)
```

## Schedule Patterns

| Pattern | Example | Use Case |
|---------|---------|----------|
| `IntervalSchedule` | `every=timedelta(minutes=30)` | Frequent syncs |
| `HourlySchedule` | `minute=0` | Hourly reports |
| `DailySchedule` | `time=02:00` | Nightly jobs |
| `WeeklySchedule` | `SUNDAY 03:00` | Weekly cleanup |
| `MonthlySchedule` | `day_of_month=1` | Monthly reports |

## Running the Scheduler

```bash
horsies scheduler myapp.config:app --log-level=INFO
```
