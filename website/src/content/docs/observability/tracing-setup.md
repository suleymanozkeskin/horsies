---
title: Tracing Setup
section: python
summary: Set Telemetry(otlp_trace_endpoint=...) to export spans, start the handler child, and check the setting.
related: [tracing, overview, events, metrics]
tags: [observability, tracing, opentelemetry, otlp, setup]
---

# Tracing Setup

`Telemetry(otlp_trace_endpoint=...)` is the setting of tracing in the Python client. The worker and the core export run, wake-up, step, wait and attempt spans to this endpoint. The Python client uses the OpenTelemetry API of your process, when it is installed, to capture the trace of the active caller span.

## How To

Give the full URL of the OTLP/HTTP traces route of your Collector or backend. `app.py` below is the app of the [Overview](/perennial/observability/overview/) with the setting added. It uses `tasks.py` of the Overview.

`app.py`:

<!-- check: skip partial -- uses tasks.py of the Overview -->
```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, MetricsEndpoint, Ok, SharedAsyncProcesses, Telemetry, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "obs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
)

TELEMETRY = Telemetry(
    metrics=MetricsEndpoint(port=9464),
    otlp_trace_endpoint="http://localhost:4318/v1/traces",
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
        telemetry=TELEMETRY,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

- `otlp_trace_endpoint` is an absolute `http` or `https` URL of 1 to 2,048 bytes. `None` is the default: no span is exported. `AsyncPerennial.create` and `perennial check` refuse another text, such as a URL with a line end after it, with `VALUE_OUT_OF_BOUND`.
- The worker starts one handler child when this field is set, or when the app has an `on_notice` handler. The handler child is a process apart from the task children. `perennial.worker.memory.rss{process="handler_child"}` shows it.
- A failure to export a span never changes a task outcome and never stops the worker. The same holds for an exporter that a child process cannot build, for example on a host with no CA certificates: the child logs one warning and runs its tasks without spans.

Check the setting:

```bash
perennial check app:app
perennial worker app:app
curl -s http://localhost:9464/metrics | grep handler_child
```

```text
check passed: 2 definitions, 0 builders
[DEFAULT] queue (task charge): default (priority 50)
[DEFAULT] retry (task charge): none (at most one attempt)
[DEFAULT] retention (task charge): 7 days
[DEFAULT] cancel_grace (task charge): 5 s
[DEFAULT] output_limit (task charge): 1 GiB
[DEFAULT] queue (task explode): default (priority 50)
[DEFAULT] retry (task explode): none (at most one attempt)
[DEFAULT] retention (task explode): 7 days
[DEFAULT] cancel_grace (task explode): 5 s
[DEFAULT] output_limit (task explode): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
perennial_worker_memory_rss_bytes{process="handler_child"} 82608128
```

The last line is the value of one run. Its size differs between hosts. With `otlp_trace_endpoint` set, the line shows that the handler child runs.

## The Spans

The span contract is on [Tracing](/perennial/observability/tracing/). It lists the run, wake-up, step, wait and attempt spans, their parent rules and the signal span events.
