// Scenario OBS-01: the worker metrics endpoint compared with the history of one composed CMP-01 run, and the series of
// open waits, signals and end hooks compared with one run that takes one of two signals.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { get as httpGet, type IncomingMessage } from "node:http";
import { createServer as createNetServer } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { test } from "bun:test";
import { createNoopMeter, metrics as otelMetrics, type MeterProvider } from "@opentelemetry/api";
import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { Approved, PACK_GATE, PackFailed, UNIT_PRICE_CENTS, type Batch, type BatchReport } from "./programs/fulfilment.ts";
import { Letter, METRICS_PORT_VARIABLE, program as observedMetricsProgram, receiverProgram } from "./programs/observed_metrics.ts";

const LOCATOR = "observed_metrics:shared_async";
const RECEIVER_LOCATOR = "observed_metrics:isolated";
const APPROVER = "obs01metricsapprover";
const ORDER_ID = "o1";

const BATCH: Batch = {
  batchId: "obs01m-batch",
  orders: [{ orderId: ORDER_ID, items: ["a"], damagedItem: undefined }],
};

const REPORT: BatchReport = { batchId: BATCH.batchId, shipped: [ORDER_ID], failed: [] };
const LABEL_RE = /([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"/gu;

interface Sample {
  readonly labels: Record<string, string>;
  readonly value: number;
}

type Metrics = Map<string, Sample[]>;

type WebUi = ReturnType<H.Perennial["ops"]["webUi"]>;

function parseMetrics(text: string): Metrics {
  const series: Metrics = new Map();

  for (const line of text.split(/\r?\n/u)) {
    if (line.length === 0 || line.startsWith("#")) {
      continue;
    }

    const split = line.lastIndexOf(" ");

    if (split < 0) {
      continue;
    }

    const namePart = line.slice(0, split);
    const value = Number(line.slice(split + 1));

    if (Number.isNaN(value)) {
      continue;
    }

    let name = namePart;
    let labels: Record<string, string> = {};
    const brace = namePart.indexOf("{");

    if (brace >= 0) {
      name = namePart.slice(0, brace);
      const rest = namePart.slice(brace + 1).replace(/\}$/u, "");
      labels = {};

      for (const match of rest.matchAll(LABEL_RE)) {
        const key = match[1];
        const labelValue = match[2];

        if (key !== undefined && labelValue !== undefined) {
          labels[key] = labelValue;
        }
      }
    }

    const list = series.get(name) ?? [];

    list.push({ labels, value });
    series.set(name, list);
  }

  return series;
}

function metricTotal(series: Metrics, name: string, wanted: Record<string, string> = {}): number {
  let total = 0;

  for (const sample of series.get(name) ?? []) {
    if (Object.entries(wanted).every(([key, expected]) => sample.labels[key] === expected)) {
      total += sample.value;
    }
  }

  return total;
}

interface HttpAnswer {
  readonly status: number;
  readonly body: string;
}

function httpGetPort(port: number, pathName: string): Promise<HttpAnswer | undefined> {
  return new Promise((resolve) => {
    const request = httpGet(`http://localhost:${String(port)}${pathName}`, (response: IncomingMessage) => {
      const chunks: Buffer[] = [];

      response.on("data", (chunk: Buffer) => chunks.push(chunk));
      response.on("end", () => {
        resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString("utf8") });
      });
    });

    request.setTimeout(5_000, () => {
      request.destroy(new Error("the request timed out"));
    });
    request.on("error", () => resolve(undefined));
  });
}

async function freePort(): Promise<number> {
  const server = createNetServer();

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();

  await new Promise<void>((resolve) => server.close(() => resolve()));

  if (address === null || typeof address === "string") {
    throw new Error("the free port probe has no address");
  }

  return address.port;
}

async function scrape(port: number): Promise<Metrics> {
  const parsed = await harness.waitUntil(
    async () => {
      const answer = await httpGetPort(port, "/metrics");

      if (answer === undefined || answer.status !== 200) {
        return undefined;
      }

      const metrics = parseMetrics(answer.body);

      return metrics.has("perennial_worker_info") ? metrics : undefined;
    },
    { bound: harness.STEP_BOUND, what: "the worker metrics endpoint serving" },
  );

  assert.ok(parsed !== undefined, "no metrics");

  return parsed;
}

/** The open waits by kind that the metrics route of the web UI gives. The route reads the database at the first
 * request, and then at most once in 15 seconds. */
async function openWaits(web: WebUi): Promise<Record<string, number>> {
  const response = await web.handle({
    method: "GET",
    path: "/metrics",
    headers: new Map<string, string>(),
    body: new Uint8Array(),
  });

  const body = new TextDecoder().decode(response.body);

  assert.equal(response.status, 200, body.slice(0, 500));

  const samples = parseMetrics(body).get("perennial_workflow_open_waits") ?? [];

  return Object.fromEntries(samples.map((sample) => [sample.labels["kind"] ?? "", sample.value]));
}

async function withClient<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

interface CatalogMetric {
  readonly labels: Set<string>;
  /** The values of each label whose list in the catalog is closed. */
  readonly closedValues: Map<string, Set<string>>;
}

const CATALOG = new URL("../../../../../core/telemetry/src/telemetry/catalog_snapshot.txt", import.meta.url);
const CATALOG_LABEL_RE = /^ {2}label ([a-z_]+) \([^)]*\): (.*)$/u;
const ID_RE = /(?:tr|wr|wk)_[A-Za-z0-9_-]{8,}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/u;

/** The metrics of the catalog snapshot, by their Prometheus name. */
function metricCatalog(): Map<string, CatalogMetric> {
  const catalog = new Map<string, CatalogMetric>();
  let current: CatalogMetric | undefined;

  for (const line of readFileSync(CATALOG, "utf8").split(/\r?\n/u)) {
    if (line.startsWith("  prometheus: ")) {
      current = { labels: new Set(), closedValues: new Map() };
      catalog.set(line.slice("  prometheus: ".length), current);
      continue;
    }

    const matched = CATALOG_LABEL_RE.exec(line);
    const label = matched?.[1];
    const listed = matched?.[2];

    if (current === undefined || label === undefined || listed === undefined) {
      continue;
    }

    current.labels.add(label);

    if (listed.startsWith('"') && !listed.includes("declared")) {
      current.closedValues.set(label, new Set([...listed.matchAll(/"([^"]*)"/gu)].map((found) => found[1] ?? "")));
    }
  }

  return catalog;
}

/** The catalog name of a served series: a histogram serves `_bucket`, `_sum` and `_count` series. */
function familyOf(served: string, catalog: Map<string, CatalogMetric>): string {
  for (const suffix of ["_bucket", "_sum", "_count"]) {
    const base = served.endsWith(suffix) ? served.slice(0, -suffix.length) : undefined;

    if (base !== undefined && catalog.has(base)) {
      return base;
    }
  }

  return served;
}

interface Point {
  readonly name: string;
  readonly value: number;
  readonly attributes: unknown;
}

/** Makes a meter provider of this process that keeps each counter point in `points`. */
function recordingProvider(points: Point[]): MeterProvider {
  const meter = createNoopMeter();

  meter.createCounter = (name) => ({
    add: (value, attributes) => {
      points.push({ name, value, attributes });
    },
  });

  return { getMeter: () => meter };
}

test("obs_01_the_worker_metrics_match_the_history_of_a_composed_run", async () => {
  // This process is the producer of the scenario: its own meter records the start call below.
  const points: Point[] = [];

  otelMetrics.disable();
  assert.ok(otelMetrics.setGlobalMeterProvider(recordingProvider(points)));

  await harness.withScenario("obs01_metrics", async ({ url, workers }) => {
    const prog = observedMetricsProgram();
    const port = await freePort();
    const worker = workers.start(LOCATOR, { name: "w1", env: { [METRICS_PORT_VARIABLE]: String(port) } });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      await ledger.openGate(url, PACK_GATE);
      const started = await harness.whenRangeOpen(() => app.start(prog.fulfilBatch, BATCH));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      const root = started.run;

      // guarantee: E10p
      assert.deepEqual(
        points.filter((point) => point.name === "perennial.workflow.started"),
        [
          {
            name: "perennial.workflow.started",
            value: 1,
            attributes: { "perennial.workflow.name": "cmp01_fulfil_batch", "perennial.result": "ok" },
          },
        ],
        "producer count of the workflow start",
      );

      const order = await harness.waitUntil(
        async () => {
          const made = await invariants.stepRunId(app, root, `order_${ORDER_ID}`, prog.fulfilOrder);

          return made === undefined ? undefined : prog.fulfilOrder.ref(made as H.WorkflowRunId);
        },
        { bound: harness.STEP_BOUND, what: "the order durable run" },
      );

      await harness.waitUntil(
        async () => {
          const steps = await invariants.steps(app, order);

          const open = steps.some(
            (step) =>
              step.kind === "WAIT_FOR_FIRST"
              && (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED"),
          );

          return open ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the approval wait open" },
      );
      const sent = await app.signal(order, Approved, { approver: APPROVER }, { matchKey: ORDER_ID });

      assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));

      const end = await helpers.waitForEnd(app, root, {
        bound: H.Duration.milliseconds(harness.durationMs(harness.STEP_BOUND) + 10_000),
      });

      assert.deepEqual(end, { kind: "COMPLETED", value: REPORT }, JSON.stringify(end));

      await harness.waitUntil(
        async () => {
          const parsed = await scrape(port);

          const ready = metricTotal(parsed, "perennial_runs_ended_total") >= 9
            && metricTotal(parsed, "perennial_feed_pending_groups") === 0;

          return ready ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the metrics counters of the run" },
      );
      const metrics = await scrape(port);

      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_task_attempts_total", {
          task: "cmp01_price_batch",
          outcome: "FAILED",
          error_code: "PRICING_BUSY",
        }),
        1,
        JSON.stringify(metrics.get("perennial_task_attempts_total")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_task_attempts_total", { task: "cmp01_price_batch", outcome: "COMPLETED" }),
        1,
        JSON.stringify(metrics.get("perennial_task_attempts_total")),
      );

      for (const taskName of [
        "cmp01_reserve_stock",
        "cmp01_pack_item",
        "cmp01_seal_box",
        "cmp01_ship_order",
        "cmp01_summarize",
      ]) {
        // guarantee: E10p
        assert.equal(
          metricTotal(metrics, "perennial_task_attempts_total", { task: taskName, outcome: "COMPLETED" }),
          1,
          `${taskName}: ${JSON.stringify(metrics.get("perennial_task_attempts_total"))}`,
        );
      }

      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_task_retries_total", {
          task: "cmp01_price_batch",
          error_code: "PRICING_BUSY",
        }),
        1,
        JSON.stringify(metrics.get("perennial_task_retries_total")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_runs_ended_total", { family: "workflow", end: "COMPLETED" }),
        3,
        JSON.stringify(metrics.get("perennial_runs_ended_total")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_runs_ended_total", { family: "task", end: "COMPLETED" }),
        6,
        JSON.stringify(metrics.get("perennial_runs_ended_total")),
      );

      const db = await withClient(url, async (client) => {
        const wakeUps = await client.query(
          "SELECT count(*)::int AS n, coalesce(sum(steps_recorded), 0)::bigint AS steps FROM perennial.perennial_workflow_run_wake_ups",
        );

        const feedEvents = await client.query("SELECT count(*)::int AS n FROM perennial.perennial_feed_events");
        const wakeRow = wakeUps.rows[0] as { readonly n: unknown; readonly steps: unknown };
        const feedRow = feedEvents.rows[0] as { readonly n: unknown };

        return { wakeCount: Number(wakeRow.n), wakeSteps: Number(wakeRow.steps), feedCount: Number(feedRow.n) };
      });

      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_workflow_wake_ups_total"),
        db.wakeCount,
        `${String(metricTotal(metrics, "perennial_workflow_wake_ups_total"))} != ${String(db.wakeCount)}`,
      );
      const stepsRecorded = metricTotal(metrics, "perennial_workflow_steps_recorded_total");

      // guarantee: E10p
      assert.ok(
        stepsRecorded > 0 && stepsRecorded <= db.wakeSteps,
        `${String(stepsRecorded)} not in (0, ${String(db.wakeSteps)}]`,
      );
      // guarantee: E10p
      assert.ok(
        metricTotal(metrics, "perennial_workflow_wake_up_duration_seconds_count") >= 1,
        JSON.stringify(metrics.get("perennial_workflow_wake_up_duration_seconds_count")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_feed_events_total"),
        db.feedCount,
        `${String(metricTotal(metrics, "perennial_feed_events_total"))} != ${String(db.feedCount)}`,
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_workflow_quarantines_total"),
        0,
        JSON.stringify(metrics.get("perennial_workflow_quarantines_total")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_workflow_hooks_not_started_total"),
        0,
        JSON.stringify(metrics.get("perennial_workflow_hooks_not_started_total")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_feed_pending_groups"),
        0,
        JSON.stringify(metrics.get("perennial_feed_pending_groups")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_retention_pinned_ranges"),
        0,
        JSON.stringify(metrics.get("perennial_retention_pinned_ranges")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_worker_info"),
        1,
        JSON.stringify(metrics.get("perennial_worker_info")),
      );
      // guarantee: E10p
      assert.equal(
        metricTotal(metrics, "perennial_task_run_duration_seconds_count", { task: "cmp01_summarize" }),
        1,
        JSON.stringify(metrics.get("perennial_task_run_duration_seconds_count")),
      );

      // One catalog: every served metric and label is in it, and a closed label has only its listed values.
      const catalog = metricCatalog();

      const taskNames = new Set([
        "cmp01_price_batch",
        "cmp01_reserve_stock",
        "cmp01_pack_item",
        "cmp01_seal_box",
        "cmp01_ship_order",
        "cmp01_summarize",
        "(unregistered)",
      ]);

      for (const [served, samples] of metrics) {
        const family = familyOf(served, catalog);
        const known = catalog.get(family);

        // guarantee: O14
        assert.ok(known !== undefined, `${served} is not in the metric catalog`);

        for (const sample of samples) {
          for (const [label, value] of Object.entries(sample.labels)) {
            const bucketBound = label === "le" && served.endsWith("_bucket");

            // guarantee: O14
            assert.ok(known.labels.has(label) || bucketBound, `${served}: ${label} is not a label of ${family} in the catalog`);
            // Labels are names, never ids.
            // guarantee: O14
            assert.ok(!ID_RE.test(value), `${served}: the label ${label} holds an id: ${value}`);
            const closed = known.closedValues.get(label);

            // guarantee: O14
            assert.ok(closed === undefined || closed.has(value), `${served}: ${label}=${value} is not a listed value`);
            // guarantee: O14
            assert.ok(label !== "task" || taskNames.has(value), `${served}: task=${value} is not a task name of the program`);
          }
        }
      }

      const exitCode = await worker.terminate();

      assert.equal(exitCode, 0, `${String(exitCode)}: ${worker.logTail()}`);
      assert.deepEqual(await worker.leakedChildren(), [], `w1 left child processes: ${JSON.stringify(await worker.leakedChildren())}`);
    });
  });
}, 240_000);

test("obs_01_ended_runs_are_counted_by_their_end", async () => {
  await harness.withScenario("obs01_ends", async ({ url, workers }) => {
    const prog = observedMetricsProgram();
    const port = await freePort();
    const worker = workers.start(LOCATOR, { name: "w1", env: { [METRICS_PORT_VARIABLE]: String(port) } });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      await ledger.openGate(url, PACK_GATE);
      const prices = { batchId: BATCH.batchId, unitCents: UNIT_PRICE_CENTS };

      // A damaged item fails the pack graph, and the order returns its error: two workflow runs end FAILED.
      const damaged = { orderId: "damaged", items: ["a", "b"], damagedItem: "b" };
      const failed = await harness.whenRangeOpen(() => app.start(prog.fulfilOrder, { order: damaged, prices }));

      assert.ok(failed.kind === "STARTED", JSON.stringify(failed));
      const failedEnd = await helpers.waitForEnd(app, failed.run, { bound: harness.STEP_BOUND });

      assert.deepEqual(failedEnd, PackFailed({ orderId: "damaged" }), JSON.stringify(failedEnd));

      // The second order is cancelled while it waits for its approval: its pack graph has completed, so only the order
      // itself ends CANCELLED.
      const sound = { orderId: "cancelled", items: ["a"], damagedItem: undefined };
      const waiting = await app.start(prog.fulfilOrder, { order: sound, prices });

      assert.ok(waiting.kind === "STARTED", JSON.stringify(waiting));
      await harness.waitUntil(
        async () =>
          (await invariants.steps(app, waiting.run)).some(
            (step) =>
              step.kind === "WAIT_FOR_FIRST"
              && (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED"),
          )
            ? true
            : undefined,
        { bound: harness.STEP_BOUND, what: "the approval wait open" },
      );
      const cancelled = await app.cancel(waiting.run, { runningSteps: "STOP_RUNNING_STEPS", reason: "e10p" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
      const cancelledEnd = await helpers.waitForEnd(app, waiting.run, { bound: harness.STEP_BOUND });

      assert.equal((cancelledEnd as { readonly kind: string }).kind, "NOT_COMPLETED", JSON.stringify(cancelledEnd));

      const counted = await harness.waitUntil(
        async () => {
          const parsed = await scrape(port);

          const ready = metricTotal(parsed, "perennial_runs_ended_total", { family: "workflow" }) >= 4
            && metricTotal(parsed, "perennial_feed_pending_groups") === 0;

          return ready ? parsed : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the four ended workflow runs counted" },
      );

      for (const [end, count] of [["FAILED", 2], ["CANCELLED", 1], ["COMPLETED", 1]] as const) {
        // guarantee: E10p
        assert.equal(
          metricTotal(counted, "perennial_runs_ended_total", { family: "workflow", end }),
          count,
          `ended runs by their end: ${end}: ${JSON.stringify(counted.get("perennial_runs_ended_total"))}`,
        );
      }
    });
  });
}, 240_000);

test("obs_01_the_metrics_count_the_open_waits_the_signals_and_the_end_hooks_of_a_run", async () => {
  await harness.withScenario("obs01_receiver", async ({ url, workers }) => {
    const prog = receiverProgram();
    const port = await freePort();
    const worker = workers.start(RECEIVER_LOCATOR, { name: "w1", env: { [METRICS_PORT_VARIABLE]: String(port) } });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const web = app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false });
      const noWait = { SLEEP: 0, SIGNAL_WAIT: 0, WAIT_FOR_FIRST: 0, WAIT_FOR_ALL: 0, STOP_STEPS: 0 };
      const started = await harness.whenRangeOpen(() => app.start(prog.receiver, { awaited: "second" }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      const run = started.run;

      await harness.waitUntil(
        async () => {
          const steps = await invariants.steps(app, run);

          const open = steps.some(
            (step) =>
              step.kind === "WAIT_FOR_FIRST"
              && (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED"),
          );

          return open ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the wait for a letter open" },
      );
      // guarantee: E10p
      assert.deepEqual(await openWaits(web), { ...noWait, WAIT_FOR_FIRST: 1 });

      // No wait of the run takes the first letter; the second one ends the run.
      for (const matchKey of ["first", "second"]) {
        const sent = await app.signal(run, Letter, { text: matchKey }, { matchKey });

        assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
      }

      const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

      assert.deepEqual(end, { kind: "COMPLETED", value: { text: "second" } }, JSON.stringify(end));

      // The run and the task run of its end hook.
      await harness.waitUntil(
        async () => {
          const parsed = await scrape(port);

          const ready = metricTotal(parsed, "perennial_runs_ended_total") >= 2
            && metricTotal(parsed, "perennial_feed_pending_groups") === 0;

          return ready ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the metrics counters of the run and its end hook" },
      );
      const metrics = await scrape(port);
      const signals = JSON.stringify(metrics.get("perennial_workflow_signals_total"));

      // guarantee: E10p
      assert.equal(metricTotal(metrics, "perennial_workflow_signals_total", { outcome: "CONSUMED" }), 1, signals);
      // guarantee: E10p
      assert.equal(metricTotal(metrics, "perennial_workflow_signals_total", { outcome: "NOT_CONSUMED_AT_END" }), 1, signals);

      const hooks = JSON.stringify(metrics.get("perennial_workflow_hooks_started_total"));

      // guarantee: E10p
      assert.equal(metricTotal(metrics, "perennial_workflow_hooks_started_total", { family: "task" }), 1, hooks);
      // guarantee: E10p
      assert.equal(metricTotal(metrics, "perennial_workflow_hooks_started_total", { family: "workflow" }), 0, hooks);
      // guarantee: E10p
      assert.equal(metricTotal(metrics, "perennial_workflow_hooks_not_started_total"), 0);
      await harness.waitUntil(
        async () => (isDeepStrictEqual(await openWaits(web), noWait) ? true : undefined),
        { bound: harness.STEP_BOUND, what: "the metrics route giving no open wait of any kind" },
      );
      // guarantee: E10p
      assert.deepEqual(await openWaits(web), noWait);

      const exitCode = await worker.terminate();

      assert.equal(exitCode, 0, `${String(exitCode)}: ${worker.logTail()}`);
      assert.deepEqual(await worker.leakedChildren(), [], `w1 left child processes: ${JSON.stringify(await worker.leakedChildren())}`);
    });
  });
}, 240_000);
