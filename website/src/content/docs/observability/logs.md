---
title: Logs
section: shared
summary: How the log records of the core reach you - as text or JSON lines, and in Python as Python logging records - the loggers, the level rule, the record fields, the bounds of the log channel, and the context of a task body.
related: [log-setup, tracing, events, metrics]
tags: [observability, logging, python logging, correlation]
---

# Logs

The core writes its log records as `tracing` events. The `logs` field of `Telemetry` sets the format of the lines: `LogFormat.TEXT` (default) or `LogFormat.JSON`. In TypeScript and Rust, `TEXT` writes one line of text for each record. In Python, `TEXT` hands each record to Python `logging`. `JSON` writes one JSON line on stderr for each record in all three clients.

| Client | Form |
|--------|------|
| Python | `Telemetry(logs=LogFormat.JSON)` |
| TypeScript | `telemetry: { logs: "JSON" }` |
| Rust | `Telemetry::new().logs(LogFormat::Json)` |

## The Lines of the Worker

The worker and its child processes write one line to stderr for each core record that passes the level rule of the client:

| Client | Records that are written |
|--------|--------------------------|
| Python | The records at or above the effective level of their Python logger. With no level set, that is WARNING. `TEXT` hands the records to Python `logging` in place of stderr. |
| TypeScript | With no setting: the worker process and its child processes write INFO, WARNING and ERROR, and a process that only sends writes WARNING and ERROR. `configureLogging` sets other thresholds. |
| Rust | The levels INFO, WARNING and ERROR. A process that has a global `tracing` subscriber of its own keeps it, and the worker installs none. |

A `TEXT` line is the time, the level, the logger, the message, and then ` name=value` for the fields of the record. Rust writes the correlation fields that the record sets. TypeScript writes every field of the record. The time is RFC 3339 with microseconds.

A `JSON` line is one JSON object. Its keys are `ts`, `level`, `logger`, `message`, `process`, the correlation keys of [The Fields of a Record](#the-fields-of-a-record), and `exc`. A correlation key that the record does not set is `null`. `exc` is `null` in every core line. A formatter of your own can use the key for the text of an exception.

```text
{"ts":"2026-12-18T15:25:56.765123+00:00","level":"INFO","logger":"perennial.worker","message":"serving the worker metrics on http://[::1]:9464/metrics, /livez and /readyz","process":54475,"workflow_run_id":null,"step_seq":null,"wake_up_generation":null,"task_run_id":null,"attempt":null,"worker_id":null,"trace_id":null,"span_id":null,"exc":null}
```

The `logger` of a line is one of the names of [The Loggers](#the-loggers).

The worker and its child processes share one stderr. Each process writes a line and its line break with one write call, so two lines do not come into one another:

- **In a file that is opened for append**, this holds for a line of any length.
- **In a pipe**, for example to a container runtime or a log shipper, the system guarantees it for a line of up to 4,096 bytes on Linux (`PIPE_BUF`). A longer line can be split by a line of another process.

In a measurement, only lines of the statement log (`perennial.sql`), which is off by default, passed 4,096 bytes. With a Python worker, JSON lines and the statement log on, 60 of 3,938 statement lines were longer, all of one statement. The longest of 192 lines of `perennial.worker` had 533 bytes.

In Python, `JSON` makes the worker and its child processes write the core records as JSON lines on stderr, as the Rust worker does. Python `logging` then gets no core record, and the effective level of each `perennial.*` Python logger still decides which records are written. The records of your own code stay with your own `logging` setup.

In Python, `TEXT` hands each record to Python `logging`, and Python `logging` is the place where you configure it: handlers, formats and levels. The next section describes that path. See [Log Setup](/perennial/observability/log-setup/) for a JSON format of your own for the records of your task bodies.

In TypeScript, `configureLogging` sets the thresholds and the sink of one process. Call it where your program loads, so that the worker and each child process run it. A threshold that you set stays in a worker and in its children. A key of `levels.loggers` is a logger or a dotted parent such as `perennial.workflow`, and the longest key that applies wins.

```typescript
import { configureLogging } from "perennial-engine";

configureLogging({
  levels: { default: "INFO", loggers: { "perennial.sql": "WARNING" } },
  sink: {
    kind: "FUNCTION",
    sink: (records) => {
      for (const record of records) process.stdout.write(`${record.logger} ${record.message}\n`);
    },
  },
});
```

A sink is a sync function. It gets one batch of records at a time. A batch that it throws on goes to stderr. `{ kind: "STDERR" }` puts the default sink back.

## The Path of a Record

1. A core event passes its level check against the effective level of its Python logger.
2. The event enters a channel of 8,192 records. A forwarder thread takes the records, and hands them to Python `logging` with the time and the thread name of the core.
3. The record reaches the handlers of its logger.

| Rule | Value |
|------|-------|
| Level source | `getEffectiveLevel()` of the Python logger. The forwarder reads it at its start, every 5 seconds, and when `refresh_core_log_levels()` of `perennial.core.logging` runs |
| Channel full | A DEBUG or INFO record is dropped and counted. A WARNING or ERROR record waits up to 100 ms, then goes to stderr with the drop counts |
| Waiting for the GIL | A core thread never waits for the GIL to log |
| End of the process | The last records reach their handlers first: the process waits for the forwarder, at most 2 seconds, when the interpreter exits, when a child process ends and when the worker stops itself |
| Size of a record | The message and the text values of its fields together hold at most 16 KiB. A longer text is cut at a character boundary and ends with ` [message cut]` or ` [value cut]` |
| Fields of a record | At most 32 fields besides the message. The first 32 stay, the others are left out |

## The Loggers

A record goes to the logger of its component. The loggers are `perennial.app`, `perennial.bridge`, `perennial.broker`, `perennial.cli`, `perennial.codec`, `perennial.core`, `perennial.db`, `perennial.lifecycle`, `perennial.listener`, `perennial.monitoring`, `perennial.scheduler`, `perennial.scheduler.state`, `perennial.sql`, `perennial.web`, `perennial.worker`, `perennial.workflow.engine`, `perennial.workflow.handle` and `perennial.workflow.recovery`. The TypeScript client has one more, `perennial.telemetry`, for a span that it could not make.

- In Python, a level set on `perennial` applies to all of them. A level set on one of them applies to its records.
- `perennial.worker` has the records of the start of a worker: one INFO record for each step, and one WARNING record for an app database that the worker cannot read.
- `perennial.sql` logs one INFO record per statement with its name and SQL text, never its bound values. A worker logs its own statements and those of its child processes. The statements that a database step body runs on its connection are among them. It is off by default. Turn it on with `Database(log_statements=True)` (TypeScript `logStatements`, Rust `.log_statements(true)`). Python also needs the level INFO on the logger. In TypeScript, a process that only sends needs the threshold INFO on the logger (`configureLogging`).

## The Fields of a Record

The message of the `LogRecord` is the message of the event. Every other field of the event is an attribute of the `LogRecord`, as the keys of `extra` are:

- A bool, an integer or a float is a Python `bool`, `int` or `float`. Any other value is a `str`.
- A field whose name the `LogRecord` already uses gets the prefix `field_`. The field `name` becomes `field_name`.

The core names these fields to find a record again:

| Field | Value |
|-------|-------|
| `workflow_run_id` | The workflow run that the record is about |
| `step_seq` | The position of the step in that run |
| `wake_up_generation` | The generation of the wake-up of that run, the `generation` of its event in the history of the run |
| `task_run_id` | The task run |
| `attempt` | The attempt of the task run |
| `worker_id` | The worker that the record is about (`wk_...`) |
| `trace_id`, `span_id` | The trace of the task row, when the row has one |

- An id field holds the text form of the id of the API, the same text as `to_text()` of the id: a workflow run id reads `wr_...`, a task run id `tr_...`, and a worker id `wk_...`. In Python, the attribute of the record holds the same text. A log query on `task_run_id` finds the records of the core and the records of your task body that use `attempt.run_id.to_text()`.
- A record sets only the fields that it is about. Read a field that may be absent with `getattr(record, "name", None)`.
- A record about an attempt sets `task_run_id` and `attempt`. When the attempt runs a step, the record also sets `workflow_run_id` and `step_seq`. Three kinds of records name a task run without its step:
  - the WARNING record of a claim that the worker could not give back
  - the WARNING record of a call from a child process for a run that the worker does not hold
  - the DEBUG record of a child process that gets a stop for a run that ended before it
- A record about a wake-up sets `workflow_run_id` and `wake_up_generation`.
- One DEBUG call sets `span_id`: the one for a span of an attempt that the worker ended itself. A record has `worker_id` and `trace_id` when its call sets them.
- A log call of the core names ids, counts and codes.
- Every core log call that names a task run uses `task_run_id`.

## A Body That Raises

In Python, a body that raises writes one ERROR record to the logger `perennial.worker`, in the process that ran it. The record names the body and its run, and it holds the traceback. The stored end of the run holds only the type and the text of the exception, so this record is the place that shows the line that failed.

```text
the body of the task 'explode' (task run tr_AQEBoomLujVwAJySBpDMJO7haVe6yg, attempt 1) raised ValueError
Traceback (most recent call last):
  File "/srv/app/tasks.py", line 35, in explode
    raise ValueError("bad input: " + input)
ValueError: bad input: x
```

- The bodies are the body of a task, of a database step task and of a durable function, and the builder of a graph. Each attempt that raises writes its own record.
- The record sets the fields `task_run_id` and `attempt`, or `workflow_run_id`.
- The record shows the exceptions that led to the last one, and the exceptions of an exception group. A pydantic `ValidationError` shows its fields and its rules, and no refused value.
- The record goes to Python `logging` with each format of `Telemetry`. A process with no `logging` setup writes it to stderr.

In TypeScript, a body that throws writes the same facts to stderr of its process, as text with each format of `telemetry`:

```text
perennial: the body of the task "explode" (task run tr_AQEBoomLujVwAJySBpDMJO7haVe6yg, attempt 1) threw Error: bad input: x
    at explode (/srv/app/tasks.ts:35:9)
```

It shows the stack, the `cause` of the error and the errors of an `AggregateError`.

## The Context of a Task Body

The Python client adds no run id to the records that your task body writes. A record of the body has the fields that you give in `extra`. `attempt.run_id` is the id of the task run and `attempt.number` is the attempt number:

```text
{"ts": "2026-12-18 15:26:05,529", "level": "INFO", "logger": "billing", "message": "charging invoice 7", "process": 54567, "workflow_run_id": null, "step_seq": null, "wake_up_generation": null, "task_run_id": "tr_AQEBoomLujVwAJySBpDMJO7haVe6yg", "attempt": 1, "worker_id": null, "trace_id": null, "span_id": null}
```

The program is on [Log Setup](/perennial/observability/log-setup/).

## Things to Avoid

**Don't parse a value out of the message text.** Read the attribute of the record.
