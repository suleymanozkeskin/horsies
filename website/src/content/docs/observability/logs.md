---
title: Logs
section: python
summary: How the log records of the core reach Python logging - the loggers, the level rule, the record fields as LogRecord attributes, the bounds of the log channel - and the context of a task body.
related: [log-setup, tracing, events, metrics]
tags: [observability, logging, python logging, correlation]
---

# Logs

The core writes its log records as `tracing` events. The Python client hands each event to Python `logging`. Python `logging` is the only place where you configure these records: handlers, formats and levels.

`Telemetry(logs=LogFormat.JSON)` has no effect in this release. The Python client checks the value and stores it, and no code of the worker reads it. See [Log Setup](/horsies/observability/log-setup/) for a JSON format of your own.

## The Path of a Record

1. A core event passes its level check against the effective level of its Python logger.
2. The event enters a channel of 8,192 records. A forwarder thread takes the records, and hands them to Python `logging` with the time and the thread name of the core.
3. The record reaches the handlers of its logger.

| Rule | Value |
|------|-------|
| Level source | `getEffectiveLevel()` of the Python logger. The forwarder reads it at its start, every 5 seconds, and when `refresh_core_log_levels()` of `horsies.core.logging` runs |
| Channel full | A DEBUG or INFO record is dropped and counted. A WARNING or ERROR record waits up to 100 ms, then goes to stderr with the drop counts |
| Waiting for the GIL | A core thread never waits for the GIL to log |
| Size of a record | The message and the text values of its fields together hold at most 16 KiB. A longer text is cut at a character boundary and ends with ` [message cut]` or ` [value cut]` |
| Fields of a record | At most 32 fields besides the message. The first 32 stay, the others are left out |

## The Loggers

A record goes to the logger of its component. The loggers are `horsies.app`, `horsies.bridge`, `horsies.broker`, `horsies.cli`, `horsies.codec`, `horsies.core`, `horsies.db`, `horsies.lifecycle`, `horsies.listener`, `horsies.monitoring`, `horsies.scheduler`, `horsies.scheduler.state`, `horsies.sql`, `horsies.web`, `horsies.worker`, `horsies.workflow.engine`, `horsies.workflow.handle` and `horsies.workflow.recovery`.

- A level set on `horsies` applies to all of them. A level set on one of them applies to its records.
- `horsies.sql` logs one record per statement with its name and SQL text, never its bound values.

## The Fields of a Record

The message of the `LogRecord` is the message of the event. Every other field of the event is an attribute of the `LogRecord`, as the keys of `extra` are:

- A bool, an integer or a float is a Python `bool`, `int` or `float`. Any other value is a `str`.
- A field whose name the `LogRecord` already uses gets the prefix `field_`. The field `name` becomes `field_name`.

The core names these fields to find a record again:

| Field | Value |
|-------|-------|
| `workflow_run_id` | The workflow run that the record is about |
| `step_seq` | The step of that run |
| `wake_up_generation` | The wake-up of that run |
| `task_run_id` | The task run |
| `attempt` | The attempt of the task run |
| `worker_id` | The worker that the record is about |
| `trace_id`, `span_id` | The trace of the task row, when the row has one |

- A record sets only the fields that it is about. Read a field that may be absent with `getattr(record, "name", None)`.
- No log call of the core that the Python worker runs sets `step_seq`, `wake_up_generation` or `span_id` in this release. A record has `workflow_run_id`, `task_run_id`, `attempt`, `worker_id` and `trace_id` when its call sets them.
- A log call of the core names ids, counts and codes.
- Every core log call that names a task run uses `task_run_id`.

## The Context of a Task Body

The Python client adds no run id to the records that your task body writes. A record of the body has the fields that you give in `extra`. `attempt.run` is the id of the task run and `attempt.number` is the attempt number:

```text
{"ts": "2026-12-18 15:26:05,529", "level": "INFO", "logger": "billing", "message": "charging invoice 7", "process": 54567, "workflow_run_id": null, "step_seq": null, "wake_up_generation": null, "task_run_id": "tr_AQEBoomLujVwAJySBpDMJO7hmq4M-A", "attempt": 1, "worker_id": null, "trace_id": null, "span_id": null}
```

The program is on [Log Setup](/horsies/observability/log-setup/).

## Things to Avoid

**Don't parse a value out of the message text.** Read the attribute of the record.
