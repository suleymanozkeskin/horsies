---
title: Tracing Setup
section: python
summary: Set Telemetry(otlp_trace_endpoint=...) to start the handler child for worker spans, and check the setting. The Python client of this release exports no span.
related: [tracing, overview, events, metrics]
tags: [observability, tracing, opentelemetry, otlp, setup]
---

# Tracing Setup

`Telemetry(otlp_trace_endpoint=...)` is the only setting of tracing in the Python client. The extra `horsies[otel]` and the OpenTelemetry SDK of your process are not needed for the worker spans.

The Python client of this release exports no span, with or without the setting. See [Status in This Release](/horsies/observability/tracing/#status-in-this-release).

## How To

Give the full URL of the OTLP/HTTP traces route of your Collector or backend. `app.py` below is the app of the [Overview](/horsies/observability/overview/) with the setting added. It uses `tasks.py` of the Overview.

`app.py`:

<!-- check: skip partial -- uses tasks.py of the Overview -->
```python title="app.py"
import os
from datetime import timedelta

from horsies import AsyncHorsies, Database, Err, Ok, SharedAsyncProcesses, Telemetry, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "obs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
)

TELEMETRY = Telemetry(
    metrics_port=9464,
    otlp_trace_endpoint="http://localhost:4318/v1/traces",
)


def build_app() -> AsyncHorsies:
    match AsyncHorsies.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
        telemetry=TELEMETRY,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid horsies config: {error.problems}")


app = build_app()
```

- `otlp_trace_endpoint` is a text of 1 to 2,048 bytes. `None` is the default: no span is exported.
- The worker starts one handler child when this field is set, or when the app has an `on_notice` handler. The handler child is a process apart from the task children. `horsies.worker.memory.rss{process="handler_child"}` shows it.
- A failure to export a span never changes a task outcome and never stops the worker.

Check the setting:

```bash
horsies check app:app
horsies worker app:app
curl -s http://localhost:9464/metrics | grep handler_child
```

```text
check passed: 2 definitions, 0 builders
horsies_worker_memory_rss_bytes{process="handler_child"} 82608128
```

The second line is the value of one run. Its size differs between hosts. With `otlp_trace_endpoint` set, the line shows that the handler child runs. It does not show that a span is exported.

## The Spans

The span contract is on [Tracing](/horsies/observability/tracing/). The Python client of this release exports none of these spans: see its section "Status in This Release".
