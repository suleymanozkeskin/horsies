---
title: Tracing
section: shared
summary: The OpenTelemetry spans of a workflow run, its wake-ups, steps, waits and task attempts, their parent links, signal events and export rules.
related: [tracing-setup, logs, events, metrics]
tags: [observability, tracing, opentelemetry, spans]
---

# Tracing

With an OTLP trace endpoint configured, the core exports OpenTelemetry spans over OTLP/HTTP with binary protobuf. One workflow run is one trace with one root span.

A run with no caller trace starts a new trace. Its public `trace_id` stays empty.

## The Spans

| Span | Name | Kind | Parent |
|------|------|------|--------|
| Run | `horsies.workflow.<workflow name>` | `INTERNAL` | The caller span or the parent step span. A run with no caller trace has no parent |
| Wake-up | `horsies.wake_up.<workflow name>` | `INTERNAL` | The run span |
| Step | `horsies.step.<step kind>` | `INTERNAL` | The wake-up span that opened the step |
| Wait | `horsies.wait.<wait kind>` | `INTERNAL` | The wake-up span that opened the wait |
| Attempt | `horsies.task.<task name>` | `CONSUMER` | The caller span or the parent step span, from the task row carrier |

Every wake-up of a run has one wake-up span. A later wake-up uses the run span as its parent, also on another worker.

A step has one step span. A wait has one wait span in place of its step span. A wait that a later wake-up ends keeps the wake-up span that opened it as its parent.

A queued step writes the step span carrier to its task run row. Every attempt of the step, including retries, is a child of the step span. A graph task node, a graph child node, a durable queued step, `run_child` and `start_child` use this rule.

A child run has the parent step span as its parent. Its own run span is a new span id in the same trace. Each depth of the child tree stays in one trace.

An attempt that the worker ends itself has one span. The child is gone, so the worker hands the facts to the handler child, and the handler child makes and ends the span.

An inline or database step has no separate attempt span. Its step span covers it.

## Attributes and Events

Span attributes carry names, ids, codes and times only. They carry no user payload.

An id attribute holds the text form of the id of the API, the same text as `to_text()` of the id and as the [log fields](/horsies/observability/logs/): `horsies.workflow.id` and `horsies.workflow.root_id` read `wr_...`, `horsies.task.id` reads `tr_...`, and `horsies.worker.id` reads `wk_...`.

Run span attributes: `horsies.workflow.id`, `horsies.workflow.name`, `horsies.workflow.form`, `horsies.workflow.version`, `horsies.workflow.root_id`, `horsies.workflow.depth`, `horsies.workflow.origin`, `horsies.workflow.end`.

`horsies.workflow.version` holds the registry row id of the workflow version, not the version that the definition declares. `horsies.workflow.origin` is an integer: 1 caller start, 2 schedule fire, 3 child start, 4 rerun, 5 durable start, 6 end hook, 7 started by a task run.

Wake-up span attributes: `horsies.workflow.id`, `horsies.workflow.root_id`, `horsies.wake_up.generation`, `horsies.worker.id`, `horsies.wake_up.end`, `horsies.wake_up.steps_recorded`.

Step span attributes: `horsies.workflow.id`, `horsies.workflow.root_id`, `horsies.step.seq`, `horsies.step.kind`, `horsies.step.end`.

Wait span attributes: `horsies.workflow.id`, `horsies.workflow.root_id`, `horsies.step.seq`, `horsies.wait.kind`, `horsies.wait.outcome`.

Attempt span attributes: `horsies.task.id`, `horsies.task.name`, `horsies.queue.name`, `horsies.attempt`, `horsies.worker.id`, `horsies.execution`, `horsies.seat_end`, `horsies.attempt.end`, `error.type`, and `horsies.workflow.id`, `horsies.step.seq`, `horsies.workflow.root_id` when the task belongs to a workflow node. `horsies.step.seq` counts from 1: it is the step number of `app.steps`, of the log field `step_seq` and of the step span above the attempt span.

A failed, cancelled or expired run, wake-up, step or wait has status `ERROR` with its end code. It has the attribute `error.type` with the same code.

`horsies.seat_end` is on a span that the worker ends itself. `horsies.attempt.end` is on a span that the child ends: `returned`, `failed`, `timed_out`, `stopped_at_drain`, `cancelled` or `claim_lost`. `error.type` is on an attempt span only when the attempt ended in an error.

Signal span events carry no signal payload, match key or sender text:

| Event | Span | Attributes |
|-------|------|------------|
| `horsies.signal.accepted` | Run | `horsies.signal.name`, `horsies.signal.seq`, `horsies.signal.delivery` |
| `horsies.signal.consumed` | Run | `horsies.signal.name`, `horsies.signal.seq`, `horsies.step.seq` |
| `horsies.signal.not_consumed` | Run | `horsies.signal.name`, `horsies.signal.seq` |
| `horsies.signal.consumed` | Wait | `horsies.signal.name`, `horsies.signal.seq`, `horsies.step.seq` |

One span carries at most 128 events. When a run has more signal events than this bound, the span keeps the first 128 and logs one warning. The signal facts stay in the database.

## Export

- The endpoint is `otlp_trace_endpoint` in `Telemetry`. Give the full URL, for example `http://localhost:4318/v1/traces`.
- A span record is built from stored rows and exported after the transaction that writes the end fact commits.
- Export is best effort. A failed export never changes a run outcome.
- The end of an attempt never waits for the export of its span. A child process that stops waits at most 2 seconds for its last spans.
- The export queue holds 1,024 span records. A full queue drops the record. The first drop in a process logs one warning, and later drops are not logged.
- The stored run facts are `run_trace_id` and `run_span_id` on the workflow run row, `span_id` on each step or wait row, the opening `wake_up_span_id` on each step or wait row, the active `wake_up_span_id` on the run row, and `span_id` on each wake-up fact row. The W3C `traceparent` text is built when a span is exported.

## Clients

The core makes the attempt span. It is not the active span of the OpenTelemetry API in the task body: a span that your body starts begins a trace of its own.

The Python, TypeScript and Rust clients capture the active OpenTelemetry span on sends, starts, reruns and durable context calls. They send its trace id and the carrier that the global propagator injects. The Python client uses the OpenTelemetry API when it is installed. A trace never stops a call. When the carrier is above 4,096 bytes, or when the propagator raises, the call goes on with no trace. The core logs the first carrier above the bound of each process as a warning: with the logger `horsies.core` in Python and TypeScript, and with the target `horsies_core::telemetry::trace_carrier` in Rust. For a propagator that raises, the Python client logs the error with the logger `horsies`, and the TypeScript client gives a process warning of the type `HorsiesWarning`, at the first failure and then once for each 1,000 failures.
