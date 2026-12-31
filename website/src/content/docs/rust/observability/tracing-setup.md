---
title: Tracing Setup
summary: Configure logs, the Prometheus metrics endpoint and OTLP traces with Telemetry on Config, and run the worker from your binary with serve.
related: [../configuration/app-config, ../workers/worker-setup, ../../observability/overview, ../../observability/metrics]
tags: [rust, observability, Telemetry, LogFormat, metrics, OTLP tracing]
---

# Tracing Setup

Observability settings are on `Config::telemetry(telemetry)`. `Telemetry::new()` has text logs, no metrics endpoint and no traces.
Turn on the parts that the process needs with builder calls on `Telemetry`.

```rust
use perennial::{Client, Config, Database, Definitions, LogFormat, MetricsEndpoint, Telemetry};

pub fn build_app(database_url: &str) -> Result<Client, perennial::InvalidConfig> {
    let telemetry = Telemetry::new()
        .logs(LogFormat::Json)
        .metrics(MetricsEndpoint::new(9464))
        .otlp_trace_endpoint("http://collector:4318/v1/traces");
    let config = Config::new(Database::new(database_url)).telemetry(telemetry);
    Client::create(Definitions::new(), config)
}
```

- `.logs(format)` selects `LogFormat::Text` (the default) or `LogFormat::Json`. The worker installs the core log subscriber with that format when it serves. It writes the records of the levels INFO, WARNING and ERROR to stderr. A process with a global `tracing` subscriber of its own keeps it, and the worker installs none.
- `.metrics(endpoint)` turns on the endpoint of the Prometheus metrics and of the health probes. `MetricsEndpoint::new(port)` listens on `localhost`. `.host("0.0.0.0")` listens on every IPv4 address, for a scraper or a Kubernetes `httpGet` probe that comes from outside. The endpoint has no authentication. See [Where a Worker Binds](/perennial/observability/deployment/#where-a-worker-binds). The metrics and their meaning are on [Metrics](/perennial/observability/metrics/) and [Metric Reference](/perennial/observability/metric-reference/).
- `.otlp_trace_endpoint(url)` sends spans over OTLP to that collector. Give the full URL with its path, `/v1/traces`. The core exports one span for each task attempt. That span is not the active OpenTelemetry span in the task body: a span that the body starts begins a trace of its own. The client reads the trace of a run from the current OpenTelemetry context (`opentelemetry::Context::current()`) at the send. A send inside an attached OpenTelemetry span carries that trace into the attempt, when the process has a global text map propagator. A span of the crate `tracing` is not that context, so it alone carries no trace.
- `app.serve().await` runs the worker and installs its telemetry. `app.close().await` closes the client when the process ends.
- `app.ops().on_notice(handler)` gives the events that a worker writes to your handler, best effort, in a child process of the worker; `app.feed()` is the durable event stream. See [Event Handlers](/perennial/rust/monitoring/event-handlers/).

The shared [Logs](/perennial/observability/logs/), [Tracing](/perennial/observability/tracing/) and
[OpenTelemetry Collector](/perennial/observability/opentelemetry-collector/) pages describe the span shape, the log
fields and the collector setup. The client settings are on [App Config](/perennial/rust/configuration/app-config/).
