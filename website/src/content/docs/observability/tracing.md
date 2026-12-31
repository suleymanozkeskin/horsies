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
| Run | `perennial.workflow.<workflow name>` | `INTERNAL` | The caller span or the parent step span. A run with no caller trace has no parent |
| Wake-up | `perennial.wake_up.<workflow name>` | `INTERNAL` | The run span |
| Step | `perennial.step.<step kind>` | `INTERNAL` | The wake-up span that opened the step |
| Wait | `perennial.wait.<wait kind>` | `INTERNAL` | The wake-up span that opened the wait |
| Attempt | `perennial.task.<task name>` | `CONSUMER` | The caller span or the parent step span, from the task row carrier |

Every wake-up of a run has one wake-up span. A later wake-up uses the run span as its parent, also on another worker.

A step has one step span. A wait has one wait span in place of its step span. A wait that a later wake-up ends keeps the wake-up span that opened it as its parent.

A queued step writes the step span carrier to its task run row. Every attempt of the step, including retries, is a child of the step span. A graph task node, a graph child node, a durable queued step, `run_child` and `start_child` use this rule.

A child run has the parent step span as its parent. Its own run span is a new span id in the same trace. Each depth of the child tree stays in one trace.

An attempt that the worker ends itself has one span. The child is gone, so the worker hands the facts to the handler child, and the handler child makes and ends the span.

An inline or database step has no separate attempt span. Its step span covers it.

## Attributes and Events

Span attributes carry names, ids, codes and times only. They carry no user payload.

An id attribute holds the text form of the id of the API, the same text as `to_text()` of the id and as the [log fields](/perennial/observability/logs/): `perennial.workflow.id` and `perennial.workflow.root_id` read `wr_...`, `perennial.task.id` reads `tr_...`, and `perennial.worker.id` reads `wk_...`.

Run span attributes: `perennial.workflow.id`, `perennial.workflow.name`, `perennial.workflow.form`, `perennial.workflow.version`, `perennial.workflow.root_id`, `perennial.workflow.depth`, `perennial.workflow.origin`, `perennial.workflow.end`.

`perennial.workflow.version` holds the registry row id of the workflow version, not the version that the definition declares. `perennial.workflow.origin` is an integer: 1 caller start, 2 schedule fire, 3 child start, 4 rerun, 5 durable start, 6 end hook, 7 started by a task run.

Wake-up span attributes: `perennial.workflow.id`, `perennial.workflow.root_id`, `perennial.wake_up.generation`, `perennial.worker.id`, `perennial.wake_up.end`, `perennial.wake_up.steps_recorded`.

Step span attributes: `perennial.workflow.id`, `perennial.workflow.root_id`, `perennial.step.seq`, `perennial.step.kind`, `perennial.step.end`.

Wait span attributes: `perennial.workflow.id`, `perennial.workflow.root_id`, `perennial.step.seq`, `perennial.wait.kind`, `perennial.wait.outcome`.

Attempt span attributes: `perennial.task.id`, `perennial.task.name`, `perennial.queue.name`, `perennial.attempt`, `perennial.worker.id`, `perennial.execution`, `perennial.seat_end`, `perennial.attempt.end`, `error.type`, and `perennial.workflow.id`, `perennial.step.seq`, `perennial.workflow.root_id` when the task belongs to a workflow node. `perennial.step.seq` counts from 1: it is the step number of `app.steps`, of the log field `step_seq` and of the step span above the attempt span.

A failed, cancelled or expired run, wake-up, step or wait has status `ERROR` with its end code. It has the attribute `error.type` with the same code.

`perennial.seat_end` is on a span that the worker ends itself. `perennial.attempt.end` is on a span that the child ends: `returned`, `failed`, `timed_out`, `stopped_at_drain`, `cancelled` or `claim_lost`. `error.type` is on an attempt span only when the attempt ended in an error.

Signal span events carry no signal payload, match key or sender text:

| Event | Span | Attributes |
|-------|------|------------|
| `perennial.signal.accepted` | Run | `perennial.signal.name`, `perennial.signal.seq`, `perennial.signal.delivery` |
| `perennial.signal.consumed` | Run | `perennial.signal.name`, `perennial.signal.seq`, `perennial.step.seq` |
| `perennial.signal.not_consumed` | Run | `perennial.signal.name`, `perennial.signal.seq` |
| `perennial.signal.consumed` | Wait | `perennial.signal.name`, `perennial.signal.seq`, `perennial.step.seq` |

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

The Python, TypeScript and Rust clients capture the active OpenTelemetry span on sends, starts, reruns and durable context calls. They send its trace id and the carrier that the global propagator injects. The Python client uses the OpenTelemetry API when it is installed. A trace never stops a call. When the carrier is above 4,096 bytes, when the propagator raises, or when the propagator writes nothing, the call goes on with no trace. The default global propagator of the Rust crate `opentelemetry`, and of `@opentelemetry/api` with no SDK, writes nothing, so set one in the process. In Rust: `opentelemetry::global::set_text_map_propagator(opentelemetry_sdk::propagation::TraceContextPropagator::new())`. In TypeScript: an SDK that registers one, for example `NodeSDK`. The core logs the first carrier above the bound of each process as a warning: with the logger `perennial.core` in Python and TypeScript, and with the target `perennial_core_model::core::trace_carrier` in Rust. For a propagator that raises, the Python client logs the error with the logger `perennial`, and the TypeScript client gives a process warning of the type `PerennialWarning`, at the first failure and then once for each 1,000 failures.
