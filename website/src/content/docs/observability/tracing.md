---
title: Tracing
section: shared
summary: The OpenTelemetry span that the worker exports for an attempt that it ended itself - its name, attributes, status and parent - and where the Python client stands in this release.
related: [tracing-setup, logs, events, metrics]
tags: [observability, tracing, opentelemetry, spans]
---

# Tracing

`Telemetry(otlp_trace_endpoint=...)` turns on the export of spans. The worker makes the span of an attempt that it ended itself, and its handler child exports the span over OTLP/HTTP.

## Why and When

A client that traces opens the span of an attempt in the task child, around the task body. A span is exported only when it ends. When the worker ends an attempt with no result of the child, the child is gone and its span never ends. The worker then hands the facts of the attempt to the handler child, and the handler child makes the span in its place.

## The Attempts

The worker ends an attempt itself when:

- an isolated task is killed at its `timeout`;
- a shared child is killed for a blocked event loop, or past its deadlines;
- a child is lost before it reports the end, and the worker saw its exit.

An attempt that its child reported has the span of the child. The worker sends no frame for it, so one attempt has one span.

## The Span

| Item | Value |
|------|-------|
| Name | `horsies.task.<task name>` |
| Kind | `CONSUMER` |
| Start and end | The placement of the attempt on its child, and the end that the worker saw. Both are wall-clock times of the worker |
| Status | `ERROR`, with the error code of the attempt as its message |
| Parent | The span from the trace carrier that the task row stores. A row with no carrier gives a root span |
| Resource | `service.name` = `horsies` |
| Scope | `horsies.worker` |

| Attribute | Value |
|-----------|-------|
| `horsies.task.id` | The id of the task run |
| `horsies.task.name` | The name of the task |
| `horsies.queue.name` | The queue of the task |
| `horsies.attempt` | The attempt number, from 1 |
| `horsies.worker.id` | The id of the worker |
| `horsies.execution` | The execution class of the child |
| `horsies.seat_end` | The seat end code that tells how the worker ended the attempt |
| `error.type` | The error code of the attempt |
| `horsies.workflow.id`, `horsies.workflow.node_index`, `horsies.workflow.root_id` | The workflow, the node and the root workflow. They are set only when the worker knows that the task belongs to a workflow node. The worker knows no node of a graph step, so a graph step has none of them |

## Export

- The exporter sends OTLP over HTTP with binary protobuf, to the URL in `otlp_trace_endpoint`. Give the full URL, for example `http://localhost:4318/v1/traces`.
- A batch processor exports the spans in the background. The handler child makes each span on the task that reads the frames of the worker.
- A frame for a span waits in a queue of 1,024 frames. A frame that does not fit is dropped and counted. A handler child that is down for good drops the frame too.

## Status in This Release

The Python client of this release does not export these spans. The handler child that it starts has no span scope, and it makes no span. Reproduction: a worker with `otlp_trace_endpoint` set to a local OTLP receiver, and a task with `execution=Execution.ISOLATED` and `timeout=timedelta(seconds=2)` whose body sleeps 30 seconds. The task ends `FAILED` with `TASK_TIMEOUT`, and the receiver gets no request.

The Python client sends tasks with no trace carrier. A span would be a root span.
