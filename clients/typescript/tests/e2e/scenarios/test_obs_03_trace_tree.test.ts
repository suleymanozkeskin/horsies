// Scenario OBS-03: the CMP-01 programme exports its attempt spans to a local collector, with no payload attribute;
// the full run, wake-up and step trace tree with child links.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as otel from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";

import * as H from "../../../horsies/src/index.ts";
import { startSpanCollector } from "../../support/otlp_spans.ts";
import type { SpanCollector, SpanFacts } from "../../support/otlp_spans.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  Approved,
  PACK_GATE,
  PACK_FAILED,
  type Batch,
  type BatchReport,
  type OrderIn,
  type OrderError,
  type Program,
  type Shipment,
} from "./programs/fulfilment.ts";
import { OTLP_ENDPOINT_VARIABLE, program } from "./programs/observed_fulfilment.ts";
import { workflowRunIdToUuid } from "../../../horsies/src/v9/ids.ts";

const APPROVER = "obs03approver7f3a";

const BATCH: Batch = {
  batchId: "obs03batch7f3a",
  orders: [
    { orderId: "obs03order1", items: ["obs03itema", "obs03itemb", "obs03itemc"], damagedItem: undefined },
    { orderId: "obs03order2", items: ["obs03itemd", "obs03iteme"], damagedItem: undefined },
    { orderId: "obs03order3", items: ["obs03itemf", "obs03itemg", "obs03itemh"], damagedItem: "obs03itemg" },
  ],
};

const APPROVED_ORDERS = ["obs03order1", "obs03order2"] as const;

const SENTINELS: readonly string[] = [
  BATCH.batchId,
  APPROVER,
  ...BATCH.orders.map((order) => order.orderId),
  ...BATCH.orders.flatMap((order) => [...order.items]),
];

const EXPECTED_SPAN_COUNTS: Readonly<Record<string, number>> = {
  cmp01_price_batch: 2,
  cmp01_reserve_stock: 3,
  cmp01_pack_item: 8,
  cmp01_seal_box: 2,
  cmp01_ship_order: 2,
  cmp01_summarize: 1,
};

const EXPECTED_SPAN_COUNT = Object.values(EXPECTED_SPAN_COUNTS).reduce((left, right) => left + right, 0);

const ALLOWED_ATTRIBUTE_KEYS: ReadonlySet<string> = new Set([
  "horsies.task.id",
  "horsies.task.name",
  "horsies.queue.name",
  "horsies.attempt",
  "horsies.worker.id",
  "horsies.execution",
  "horsies.workflow.id",
  "horsies.workflow.node_index",
  "horsies.workflow.root_id",
  "horsies.seat_end",
  "error.type",
  "horsies.attempt.end",
]);

const PAYLOAD_LIKE_KEYS: readonly string[] = ["input", "output", "result", "payload", "value", "approver"];
/** Attribute key words that would carry user data: a span carries only ids, names, numbers and codes. */

function expectedReport(batch: Batch): BatchReport {
  const shipped = batch.orders.filter((order) => order.damagedItem === undefined).map((order) => order.orderId);

  const failed = batch.orders
    .filter((order) => order.damagedItem !== undefined)
    .map((order) => [order.orderId, PACK_FAILED] as const);

  return { batchId: batch.batchId, shipped, failed };
}

function expectedEffects(batch: Batch): Readonly<Record<string, ReadonlySet<string>>> {
  const sound = batch.orders.filter((order) => order.damagedItem === undefined);

  return {
    price: new Set([batch.batchId]),
    reserve: new Set(batch.orders.map((order) => order.orderId)),
    pack: new Set(
      batch.orders.flatMap((order) =>
        order.items
          .filter((item) => item !== order.damagedItem)
          .map((item) => `${order.orderId}:${item}`)
      ),
    ),
    seal: new Set(sound.map((order) => order.orderId)),
    ship: new Set(sound.map((order) => order.orderId)),
    summary: new Set([batch.batchId]),
  };
}

function isOpenWaitStep(step: H.StepFacts): boolean {
  return (
    step.kind === "WAIT_FOR_FIRST"
    && (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED")
  );
}

async function waitOrderOpen(
  app: H.Horsies,
  run: H.DurableRunRef<OrderIn, Shipment, OrderError>,
  orderId: string,
): Promise<void> {
  await harness.waitUntil(
    async () => ((await invariants.steps(app, run)).some(isOpenWaitStep) ? true : undefined),
    { bound: harness.STEP_BOUND, what: `the approval wait of ${orderId}` },
  );
}

async function orderRuns(
  app: H.Horsies,
  prog: Program,
  root: H.GraphRunRef<Batch, BatchReport>,
): Promise<Map<string, H.DurableRunRef<OrderIn, Shipment, OrderError>>> {
  const found = new Map<string, H.DurableRunRef<OrderIn, Shipment, OrderError>>();

  for (const order of BATCH.orders) {
    const node = `order_${order.orderId}`;

    const runId = await harness.waitUntil(
      async () => await invariants.stepRunId(app, root, node, prog.fulfilOrder),
      { bound: harness.STEP_BOUND, what: `the durable run of node ${node}` },
    );

    found.set(order.orderId, prog.fulfilOrder.ref(runId as H.WorkflowRunId));
  }

  return found;
}

async function signalOrder(
  app: H.Horsies,
  run: H.DurableRunRef<OrderIn, Shipment, OrderError>,
  orderId: string,
): Promise<void> {
  const sent = await app.signal(run, Approved, { approver: APPROVER }, { matchKey: orderId });

  assert.equal(sent.kind, "SIGNALED", `signal to ${orderId}: ${JSON.stringify(sent)}`);
}

async function waitForSpans(
  collector: SpanCollector,
  count: number,
  bound: H.Duration,
): Promise<readonly SpanFacts[]> {
  return await harness.waitUntil(
    async () => {
      const spans = collector.spans();

      return spans.length >= count ? spans : undefined;
    },
    { bound, what: `${String(count)} exported spans at the collector` },
  );
}

function checkNoPayloadAttributes(spans: readonly SpanFacts[], sentinels: readonly string[]): void {
  /** No span attribute has a payload-like key or carries a sentinel text of the scenario input. */
  for (const span of spans) {
    for (const [key, value] of span.attributes) {
      assert.ok(
        !PAYLOAD_LIKE_KEYS.some((word) => key.toLowerCase().includes(word)),
        `${span.name} ${key} ${String(value)}`,
      );
      const text = String(value);

      for (const sentinel of sentinels) {
        assert.ok(!text.includes(sentinel), `${span.name} ${key} ${text}`);
      }
    }

    for (const sentinel of sentinels) {
      assert.ok(!span.name.includes(sentinel), span.name);
    }
  }
}

const TREE_ATTRIBUTE_KEYS: ReadonlySet<string> = new Set([
  "horsies.workflow.id",
  "horsies.workflow.name",
  "horsies.workflow.form",
  "horsies.workflow.version",
  "horsies.workflow.root_id",
  "horsies.workflow.depth",
  "horsies.workflow.origin",
  "horsies.workflow.end",
  "horsies.wake_up.generation",
  "horsies.worker.id",
  "horsies.wake_up.end",
  "horsies.wake_up.steps_recorded",
  "horsies.step.seq",
  "horsies.step.kind",
  "horsies.step.end",
  "horsies.workflow.node_index",
  "horsies.wait.kind",
  "horsies.wait.outcome",
  "error.type",
]);

function checkTraceTree(spans: readonly SpanFacts[], rootTrace: string, rootSpanId: string, rootRunText: string): void {
  const tree = spans.filter((span) => !span.attributes.has("horsies.task.name"));

  assert.ok(
    tree.length > 0,
    `the collector has only ${String(spans.length)} task attempt spans and no run span, wake-up span or step span; `
      + `span names: ${JSON.stringify([...new Set(spans.map((span) => span.name))].sort())}`,
  );
  const strays = spans.filter((span) => span.traceId !== rootTrace);

  assert.ok(
    strays.length === 0,
    `${String(strays.length)} spans are outside the trace of the root start, for example ${strays[0]?.name ?? ""}`,
  );
  const byId = new Map(tree.map((span) => [span.spanId, span]));

  assert.equal(byId.size, tree.length, "duplicate span ids in the tree");
  const attempts = spans.filter((span) => span.attributes.has("horsies.task.name"));
  const runSpans = tree.filter((span) => span.name.startsWith("horsies.workflow."));
  const wakeSpans = tree.filter((span) => span.name.startsWith("horsies.wake_up."));
  const stepSpans = tree.filter((span) => span.name.startsWith("horsies.step."));
  const waitSpans = tree.filter((span) => span.name.startsWith("horsies.wait."));

  assert.ok(runSpans.length > 0 && wakeSpans.length > 0 && stepSpans.length > 0 && waitSpans.length > 0);
  const roots = runSpans.filter((span) => !byId.has(span.parentSpanId));

  assert.equal(roots.length, 1, `${String(roots.length)} root spans in the tree, expected one run span`);
  const root = roots[0];

  assert.ok(root !== undefined);
  assert.equal(root.name, "horsies.workflow.cmp01_fulfil_batch");
  assert.equal(root.parentSpanId, rootSpanId);
  assert.equal(root.attributes.get("horsies.workflow.id"), rootRunText);
  for (const span of tree) {
    const unknown = [...span.attributes.keys()].filter((key) => !TREE_ATTRIBUTE_KEYS.has(key));

    assert.equal(unknown.length, 0, `${span.name}: unexpected attributes ${JSON.stringify(unknown.sort())}`);
  }
  for (const span of runSpans) {
    if (span === root) {
      continue;
    }
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("horsies.step."), `child run ${span.name} under a step span`);
  }
  for (const span of wakeSpans) {
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("horsies.workflow."), `wake-up ${span.name} under a run span`);
    assert.equal(parent.attributes.get("horsies.workflow.id"), span.attributes.get("horsies.workflow.id"));
  }
  for (const span of stepSpans.concat(waitSpans)) {
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("horsies.wake_up."), `step ${span.name} under a wake-up span`);
    assert.equal(parent.attributes.get("horsies.workflow.id"), span.attributes.get("horsies.workflow.id"));
  }
  for (const span of attempts) {
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("horsies.step."), `attempt ${span.name} under a step span`);
    assert.equal(parent.attributes.get("horsies.workflow.id"), span.attributes.get("horsies.workflow.id"));
  }
  const price = attempts.filter((span) => span.attributes.get("horsies.task.name") === "cmp01_price_batch");

  assert.equal(price.length, 2);
  assert.equal(new Set(price.map((span) => span.parentSpanId)).size, 1, "the price retry moved to another step span");
  const waitsWithSignal = waitSpans.filter((span) => span.events.some((event) => event.name === "horsies.signal.consumed"));

  assert.equal(waitsWithSignal.length, 2);
  const runsWithSignal = runSpans.filter((span) => span.events.some((event) => event.name === "horsies.signal.accepted"));

  assert.equal(runsWithSignal.length, 2);
  for (const span of runsWithSignal) {
    const names = span.events.map((event) => event.name);

    assert.equal(names.filter((name) => name === "horsies.signal.accepted").length, 1);
    assert.equal(names.filter((name) => name === "horsies.signal.consumed").length, 1);
  }
  const attemptKeys = attempts.map(
    (span) => `${String(span.attributes.get("horsies.task.id"))}:${String(span.attributes.get("horsies.attempt"))}:${span.parentSpanId}`,
  );

  assert.equal(new Set(attemptKeys).size, attemptKeys.length, "duplicate attempt span");
  const wakeKeys = wakeSpans.map(
    (span) => `${String(span.attributes.get("horsies.workflow.id"))}:${String(span.attributes.get("horsies.wake_up.generation"))}`,
  );

  assert.equal(new Set(wakeKeys).size, wakeKeys.length, "duplicate wake-up span");
  checkNoPayloadAttributes(spans, SENTINELS);
  for (const span of spans) {
    for (const event of span.events) {
      for (const [key, value] of event.attributes) {
        assert.ok(!PAYLOAD_LIKE_KEYS.some((word) => key.toLowerCase().includes(word)), `${event.name} ${key}`);
        for (const sentinel of SENTINELS) {
          assert.ok(!String(value).includes(sentinel), `${event.name} ${key}`);
        }
      }
    }
  }
}

interface RunResult {
  readonly spans: readonly SpanFacts[];
  readonly rootTrace: string;
  readonly rootSpanId: string;
  readonly rootRunText: string;
  readonly stateTraceId: string | undefined;
}

async function closeCollector(collector: SpanCollector): Promise<void> {
  await new Promise<void>((resolve) => {
    collector.server.close(() => {
      resolve();
    });
  });
}

async function withTracer<T>(body: (tracer: otel.Tracer) => Promise<T>): Promise<T> {
  const provider = new TracerProvider({
    spanProcessors: [new SimpleSpanProcessor({ exporter: new InMemorySpanExporter() })],
  });

  otel.context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  otel.propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  otel.trace.setGlobalTracerProvider(provider);

  try {
    return await body(otel.trace.getTracer("obs03-test"));
  } finally {
    otel.trace.disable();
    otel.context.disable();
    otel.propagation.disable();
  }
}

async function runScenario(scenario: harness.Scenario): Promise<RunResult> {
  const { url, workers } = scenario;
  const prog = program();
  const collector = await startSpanCollector();

  try {
    const worker = workers.start("observed_fulfilment:shared_async", {
      name: "w1",
      env: { [OTLP_ENDPOINT_VARIABLE]: collector.endpoint },
    });

    let result: RunResult | undefined;

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.waitForWorkers(app, 1);
      await ledger.openGate(url, PACK_GATE);

      result = await withTracer(async (innerTracer) => {
        const { started, rootTrace, rootSpanId } = await (async () => {
          const rootSpan = innerTracer.startSpan("obs03-start");

          try {
            const answer = await otel.context.with(
              otel.trace.setSpan(otel.context.active(), rootSpan),
              async () => await harness.whenRangeOpen(() => app.start(prog.fulfilBatch, BATCH)),
            );

            return {
              started: answer,
              rootTrace: rootSpan.spanContext().traceId,
              rootSpanId: rootSpan.spanContext().spanId,
            };
          } finally {
            rootSpan.end();
          }
        })();

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          throw new Error(JSON.stringify(started));
        }

        const root = started.run;
        const state = await app.state(root);

        assert.equal(state.kind, "FOUND", JSON.stringify(state));
        const stateTraceId = state.kind === "FOUND" ? state.value.traceId : undefined;
        const orders = await orderRuns(app, prog, root);

        for (const orderId of APPROVED_ORDERS) {
          const order = orders.get(orderId);

          assert.ok(order !== undefined, `missing order ${orderId}`);

          if (order === undefined) {
            continue;
          }

          await waitOrderOpen(app, order, orderId);
          await signalOrder(app, order, orderId);
        }

        const end = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: expectedReport(BATCH) }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        await helpers.checkFreshAppReads(prog.definitions, url, [[root, end]]);
        await invariants.checkEffectsOnce(url, expectedEffects(BATCH));
        await invariants.checkNoStuckRun(app);

        const rootRunText = workflowRunIdToUuid(root.id);

        await harness.waitUntil(
          async () => (collector.spans().some(
            (span) => span.name.startsWith("horsies.workflow.") && span.attributes.get("horsies.workflow.id") === rootRunText,
          ) ? true : undefined),
          { bound: harness.STEP_BOUND, what: "the root workflow run span" },
        );
        const exitCode = await worker.terminate();

        assert.equal(exitCode, 0, `${String(exitCode)}: ${worker.logTail()}`);
        assert.deepEqual(await worker.leakedChildren(), []);
        const spans = collector.spans();

        return { spans: [...spans], rootTrace, rootSpanId, rootRunText, stateTraceId };
      });
    });

    assert.ok(result !== undefined, "runScenario made no result");

    if (result === undefined) {
      throw new Error("runScenario made no result");
    }

    return result;
  } finally {
    await closeCollector(collector);
  }
}

describe("OBS-03 trace tree", () => {
  test("obs_03_exports_attempt_spans_without_payloads", async () => {
    await harness.withScenario("obs03_spans", async (scenario) => {
      const result = await runScenario(scenario);
      const spans = result.spans.filter((span) => span.attributes.has("horsies.task.name"));

      assert.equal(spans.length, EXPECTED_SPAN_COUNT, `${String(spans.length)} spans, expected ${String(EXPECTED_SPAN_COUNT)}`);
      const names: Record<string, number> = {};

      for (const span of spans) {
        const taskName = span.attributes.get("horsies.task.name");
        const key = String(taskName);

        names[key] = (names[key] ?? 0) + 1;
      }

      assert.deepEqual(names, EXPECTED_SPAN_COUNTS, `${JSON.stringify(names)}, expected ${JSON.stringify(EXPECTED_SPAN_COUNTS)}`);

      for (const span of spans) {
        const taskName = span.attributes.get("horsies.task.name");

        assert.equal(typeof taskName, "string", `${span.name}: no horsies.task.name ${JSON.stringify(taskName)}`);
        assert.equal(span.name, `horsies.task.${String(taskName)}`, `${span.name} ${String(taskName)}`);
        assert.match(span.traceId, /^[0-9a-f]{32}$/u, span.traceId);
        assert.match(span.spanId, /^[0-9a-f]{16}$/u, span.spanId);
        const unknown = [...span.attributes.keys()].filter((key) => !ALLOWED_ATTRIBUTE_KEYS.has(key));

        assert.equal(unknown.length, 0, `${span.name}: unexpected attributes ${JSON.stringify(unknown.sort())}`);
      }

      checkNoPayloadAttributes(spans, SENTINELS);

      // The run carries the trace id of the caller's active root span.
      assert.ok(
        result.stateTraceId !== undefined && result.stateTraceId.length > 0,
        `the root run has no trace id; expected the trace of the caller's span ${result.rootTrace}`,
      );
      const normalized = result.stateTraceId.replaceAll("-", "").toLowerCase();

      assert.match(normalized, /^[0-9a-f]{32}$/u, result.stateTraceId);
      assert.equal(normalized, result.rootTrace, `${result.stateTraceId} != ${result.rootTrace}`);
    });
  }, 180_000);

  test("obs_03_collector_has_one_trace_tree_of_run_wake_up_and_step_spans", async () => {
    await harness.withScenario("obs03_tree", async (scenario) => {
      const result = await runScenario(scenario);

      checkTraceTree(result.spans, result.rootTrace, result.rootSpanId, result.rootRunText);
    });
  }, 180_000);
});
