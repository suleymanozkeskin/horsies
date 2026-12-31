---
title: Telemetry Setup
summary: Turn on the Prometheus metrics endpoint, JSON logs and OTLP trace export of a TypeScript worker with the telemetry field of Perennial.create, scrape the endpoint, and read the refusal of a port that is not a TCP port.
related: [../configuration/app-config, ../monitoring/event-handlers, ../monitoring/health-reads, ../../observability/metrics, ../../observability/metric-reference, ../../observability/tracing]
tags: [typescript, observability, telemetry, metrics, MetricsEndpoint, prometheus, logs, otlpTraceEndpoint, tracing]
---

# Telemetry Setup

`Perennial.create` takes a `telemetry` field. `telemetry.metrics` makes the worker serve its metrics in the Prometheus text format, on a TCP port and a host. The metrics are the series of [Metric Reference](/perennial/observability/metric-reference/). The client needs no OpenTelemetry package for them.

`telemetry` has three fields: `metrics`, `logs` and `otlpTraceEndpoint`. See [Logs and Traces](#logs-and-traces).

Without `telemetry.metrics`, the worker serves no metrics endpoint.

## The Program

`tasks.ts` has one task. `app.ts` is the module that `perennial worker` loads. It sets the port:

```ts title="tasks.ts"
import { Cap, defineTask, Definitions, Duration, h, implement, ok, Queue, Retention, type TaskResult } from "perennial-engine";

export const REPORTS = Queue("reports", { priority: 40, cap: Cap.atMost(2) });

export const buildReport = defineTask({
  name: "build_report",
  input: h.object({ name: h.string(), seconds: h.int() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(60),
  queue: REPORTS,
  retention: Retention.days(1),
});

export const buildReportBody = implement(buildReport, async (_attempt, input): Promise<TaskResult<string>> => {
  await new Promise((resolve) => setTimeout(resolve, input.seconds * 1000));
  return ok(`report ${input.name}`);
});

export const definitions = Definitions({ tasks: [buildReportBody] });
```

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "metrics-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(30) },
  },
  telemetry: { metrics: { port: 39464 } },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export { definitions };
export const app = created.value;
```

`scrape.ts` sends one run, waits for it, and scrapes the endpoint:

```ts title="scrape.ts"
import { Duration, Perennial } from "perennial-engine";

import { buildReport, definitions } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  const sent = await app.send(buildReport, { name: "metered", seconds: 1 });
  if (sent.kind !== "SENT") throw new Error(`send did not commit: ${sent.kind}`);
  const waited = await app.wait(sent.run, { maxWait: Duration.seconds(20) });
  console.log(`run: ${waited.kind}`);

  // The endpoint of the worker listens on localhost.
  const response = await fetch("http://localhost:39464/metrics");
  const text = await response.text();
  console.log(`scrape: ${response.status} ${response.headers.get("content-type")}`);
  for (const line of text.split("\n")) {
    if (line.startsWith("perennial_task_attempts_total") || line.startsWith("perennial_task_run_duration_seconds_count")) {
      console.log(line);
    }
  }
} finally {
  await app.close();
}
```

Start the worker, then run the script:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial worker app.ts
```

```bash
bun scrape.ts
```

```text
run: COMPLETED
scrape: 200 text/plain; version=0.0.4; charset=utf-8
perennial_task_attempts_total{task="build_report",execution="SHARED_ASYNC",outcome="COMPLETED",error_code=""} 1
perennial_task_run_duration_seconds_count{task="build_report",execution="SHARED_ASYNC",outcome="COMPLETED"} 1
```

- The worker binds the port when it starts. The scrape answers 200 with the content type `text/plain; version=0.0.4`.
- `metrics.host` is `"localhost"` when it is absent. The endpoint then binds the first address that `localhost` resolves to: `127.0.0.1` or `::1`. A scraper on another host and a Kubernetes `httpGet` probe do not reach it.
- `metrics: { port: 39464, host: "0.0.0.0" }` listens on every IPv4 address. See [Where a Worker Binds](/perennial/observability/deployment/#where-a-worker-binds).
- The endpoint has no authentication.
- The `telemetryState` of each worker in `app.ops.health()` is `OFF` (no port), `BINDING`, `SERVING` or `DOWN`. See [Health Reads](/perennial/typescript/monitoring/health-reads/).
- A port that does not bind never stops the worker. The worker claims tasks, and the endpoint binds again later.
- Two workers on one host need two ports.

## Logs and Traces

- `telemetry.logs` is `"TEXT"` (the default) or `"JSON"`. `"JSON"` writes one JSON object per line. The core log fields write run ids in the text form of the API (`tr_...`). The levels that a process writes are on [Logs](/perennial/observability/logs/#the-lines-of-the-worker).
- `telemetry.otlpTraceEndpoint` is the full URL of the trace path of an OTLP collector, for example `http://localhost:4318/v1/traces`. Each process whose app sets it sends spans to it: a worker, and a process with no worker for the workflow spans that its own calls end. The core exports one span for each task attempt. That span is not the active OpenTelemetry span in the task body: a span that the body starts begins a trace of its own. See [Tracing](/perennial/observability/tracing/) and [OpenTelemetry Collector](/perennial/observability/opentelemetry-collector/).
- A producer (a process that sends or starts runs) records the producer metrics `perennial.task.sent`, `perennial.task.send.duration`, `perennial.workflow.started` and `perennial.workflow.start.duration` through the optional peer package `@opentelemetry/api`. It also reads the trace context of the caller from that package. A process without the package records nothing and has no error.

## A Port That Is Not Valid

`metrics.port` is a TCP port from 1 to 65535, and `metrics.host` is 1 to 253 bytes. `Perennial.create` refuses another value with `INVALID_CONFIG`, before any connection:

```ts title="refused.ts"
import { Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: "postgresql://postgres:postgres@localhost:5432/perennial" },
  telemetry: { metrics: { port: 70000 } },
});
if (created.kind === "ERR") {
  for (const problem of created.error.problems) {
    console.log(`${problem.severity} ${problem.code}: ${problem.detail}`);
  }
}
```

```text
PROBLEM VALUE_OUT_OF_BOUND: telemetry.metrics.port 70000 is not a TCP port from 1 to 65535
```
