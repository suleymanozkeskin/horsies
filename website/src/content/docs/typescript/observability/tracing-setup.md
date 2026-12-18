---
title: Telemetry Setup
summary: Turn on the Prometheus metrics endpoint of a TypeScript worker with the telemetry field of Horsies.create, scrape it, and read the refusal of a port that is not a TCP port.
related: [../configuration/app-config, event-handlers, health-reads, ../../observability/metrics, ../../observability/metric-reference, ../../observability/tracing]
tags: [typescript, observability, telemetry, metrics, metricsPort, prometheus]
---

# Telemetry Setup

`Horsies.create` takes a `telemetry` field. `telemetry.metricsPort` makes the worker serve its metrics in the Prometheus text format on a TCP port. The metrics are the series of [Metric Reference](/horsies/observability/metric-reference/). The client needs no OpenTelemetry package for them.

Without `telemetry.metricsPort`, the worker serves no metrics endpoint.

## The Program

`tasks.ts` has one task. `app.ts` is the module that `horsies worker` loads. It sets the port:

```ts title="tasks.ts"
import { Cap, defineTask, Definitions, Duration, h, implement, ok, Queue, Retention, type TaskResult } from "horsies";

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
import { Duration, Horsies } from "horsies";

import { definitions } from "./tasks.ts";

const created = Horsies.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "metrics-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(30) },
  },
  telemetry: { metricsPort: 39464 },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export { definitions };
export const app = created.value;
```

`scrape.ts` sends one run, waits for it, and scrapes the endpoint:

```ts title="scrape.ts"
import { Duration, Horsies } from "horsies";

import { buildReport, definitions } from "./tasks.ts";

const created = Horsies.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  const sent = await app.send(buildReport, { name: "metered", seconds: 1 });
  if (sent.kind !== "SENT") throw new Error(`send did not commit: ${sent.kind}`);
  const waited = await app.wait(sent.run, { maxWait: Duration.seconds(20) });
  console.log(`run: ${waited.kind}`);

  // The endpoint of the worker listens on the loopback address of its host.
  const response = await fetch("http://[::1]:39464/metrics");
  const text = await response.text();
  console.log(`scrape: ${response.status} ${response.headers.get("content-type")}`);
  for (const line of text.split("\n")) {
    if (line.startsWith("horsies_task_attempts_total") || line.startsWith("horsies_task_run_duration_seconds_count")) {
      console.log(line);
    }
  }
} finally {
  await app.close();
}
```

Start the worker, then run the script:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/horsies
horsies worker app.ts
```

```bash
bun scrape.ts
```

```text
run: COMPLETED
scrape: 200 text/plain; version=0.0.4; charset=utf-8
horsies_task_attempts_total{task="build_report",execution="SHARED_ASYNC",outcome="COMPLETED",error_code=""} 1
horsies_task_run_duration_seconds_count{task="build_report",execution="SHARED_ASYNC",outcome="COMPLETED"} 1
```

- The worker binds the port when it starts. The scrape answers 200 with the content type `text/plain; version=0.0.4`.
- The endpoint listens on the loopback address of the host (`[::1]`). A scraper on another host does not reach it.
- The endpoint has no authentication.
- The `telemetryState` of each worker in `app.ops.health()` is `OFF` (no port), `BINDING`, `SERVING` or `DOWN`. See [Health Reads](/horsies/typescript/monitoring/health-reads/).
- A port that does not bind never stops the worker. The worker claims tasks, and the endpoint binds again later.
- Two workers on one host need two ports.

## A Port That Is Not Valid

`metricsPort` is a TCP port from 1 to 65535. `Horsies.create` refuses another value with `INVALID_CONFIG`, before any connection:

```ts title="refused.ts"
import { Horsies } from "horsies";

import { definitions } from "./tasks.ts";

const created = Horsies.create(definitions, {
  database: { url: "postgresql://postgres:postgres@localhost:5432/horsies" },
  telemetry: { metricsPort: 70000 },
});
if (created.kind === "ERR") {
  for (const problem of created.error.problems) {
    console.log(`${problem.severity} ${problem.code}: ${problem.detail}`);
  }
}
```

```text
PROBLEM VALUE_OUT_OF_BOUND: telemetry.metricsPort 70000 is not a TCP port from 1 to 65535
```
