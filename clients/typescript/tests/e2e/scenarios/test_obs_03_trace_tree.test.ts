// Scenario OBS-03: the CMP-01 programme exports its attempt spans to a local collector, with no payload attribute;
// the full run, wake-up and step trace tree with child links.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as otel from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";

import * as H from "../../../perennial/src/index.ts";
import { startSpanCollector } from "../../support/otlp_spans.ts";
import type { SpanCollector, SpanFacts } from "../../support/otlp_spans.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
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
  UNIT_PRICE_CENTS,
} from "./programs/fulfilment.ts";
import { OTLP_ENDPOINT_VARIABLE, program } from "./programs/observed_fulfilment.ts";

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
  "perennial.task.id",
  "perennial.task.name",
  "perennial.queue.name",
  "perennial.attempt",
  "perennial.worker.id",
  "perennial.execution",
  "perennial.workflow.id",
  "perennial.step.seq",
  "perennial.workflow.root_id",
  "perennial.seat_end",
  "error.type",
  "perennial.attempt.end",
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
  app: H.Perennial,
  run: H.DurableRunRef<OrderIn, Shipment, OrderError>,
  orderId: string,
): Promise<void> {
  await harness.waitUntil(
    async () => ((await invariants.steps(app, run)).some(isOpenWaitStep) ? true : undefined),
    { bound: harness.STEP_BOUND, what: `the approval wait of ${orderId}` },
  );
}

async function orderRuns(
  app: H.Perennial,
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
  app: H.Perennial,
  run: H.DurableRunRef<OrderIn, Shipment, OrderError>,
  orderId: string,
): Promise<void> {
  const sent = await app.signal(run, Approved, { approver: APPROVER }, { matchKey: orderId });

  // guarantee: E09p
  assert.equal(sent.kind, "SIGNALED", `signal to ${orderId}: ${JSON.stringify(sent)}`);
}

function checkNoPayloadAttributes(spans: readonly SpanFacts[], sentinels: readonly string[]): void {
  /** No span attribute has a payload-like key or carries a sentinel text of the scenario input. */
  for (const span of spans) {
    for (const [key, value] of span.attributes) {
      // guarantee: O16
      assert.ok(
        !PAYLOAD_LIKE_KEYS.some((word) => key.toLowerCase().includes(word)),
        `${span.name} ${key} ${String(value)}`,
      );
      const text = String(value);

      for (const sentinel of sentinels) {
        // guarantee: O5
        assert.ok(!text.includes(sentinel), `${span.name} ${key} ${text}`);
      }
    }

    for (const sentinel of sentinels) {
      // guarantee: E15
      assert.ok(!span.name.includes(sentinel), span.name);
    }
  }
}

const TREE_ATTRIBUTE_KEYS: ReadonlySet<string> = new Set([
  "perennial.workflow.id",
  "perennial.workflow.name",
  "perennial.workflow.form",
  "perennial.workflow.version",
  "perennial.workflow.root_id",
  "perennial.workflow.depth",
  "perennial.workflow.origin",
  "perennial.workflow.end",
  "perennial.wake_up.generation",
  "perennial.worker.id",
  "perennial.wake_up.end",
  "perennial.wake_up.steps_recorded",
  "perennial.step.seq",
  "perennial.step.kind",
  "perennial.step.end",
  "perennial.wait.kind",
  "perennial.wait.outcome",
  "error.type",
]);

function checkTraceTree(spans: readonly SpanFacts[], rootTrace: string, rootSpanId: string, rootRunText: string): void {
  const tree = spans.filter((span) => !span.attributes.has("perennial.task.name"));

  // guarantee: E14p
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
  const attempts = spans.filter((span) => span.attributes.has("perennial.task.name"));
  const runSpans = tree.filter((span) => span.name.startsWith("perennial.workflow."));
  const wakeSpans = tree.filter((span) => span.name.startsWith("perennial.wake_up."));
  const stepSpans = tree.filter((span) => span.name.startsWith("perennial.step."));
  const waitSpans = tree.filter((span) => span.name.startsWith("perennial.wait."));

  assert.ok(runSpans.length > 0 && wakeSpans.length > 0 && stepSpans.length > 0 && waitSpans.length > 0);
  const roots = runSpans.filter((span) => !byId.has(span.parentSpanId));

  assert.equal(roots.length, 1, `${String(roots.length)} root spans in the tree, expected one run span`);
  const root = roots[0];

  assert.ok(root !== undefined);
  assert.equal(root.name, "perennial.workflow.cmp01_fulfil_batch");
  assert.equal(root.parentSpanId, rootSpanId);
  assert.equal(root.attributes.get("perennial.workflow.id"), rootRunText);

  for (const span of tree) {
    const unknown = [...span.attributes.keys()].filter((key) => !TREE_ATTRIBUTE_KEYS.has(key));

    assert.equal(unknown.length, 0, `${span.name}: unexpected attributes ${JSON.stringify(unknown.sort())}`);
  }

  for (const span of runSpans) {
    if (span === root) {
      continue;
    }

    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("perennial.step."), `child run ${span.name} under a step span`);
  }

  for (const span of wakeSpans) {
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("perennial.workflow."), `wake-up ${span.name} under a run span`);
    assert.equal(parent.attributes.get("perennial.workflow.id"), span.attributes.get("perennial.workflow.id"));
  }

  for (const span of stepSpans.concat(waitSpans)) {
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("perennial.wake_up."), `step ${span.name} under a wake-up span`);
    assert.equal(parent.attributes.get("perennial.workflow.id"), span.attributes.get("perennial.workflow.id"));
  }

  for (const span of attempts) {
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined && parent.name.startsWith("perennial.step."), `attempt ${span.name} under a step span`);
    assert.equal(parent.attributes.get("perennial.workflow.id"), span.attributes.get("perennial.workflow.id"));
  }

  const price = attempts.filter((span) => span.attributes.get("perennial.task.name") === "cmp01_price_batch");

  assert.equal(price.length, 2);
  assert.equal(new Set(price.map((span) => span.parentSpanId)).size, 1, "the price retry moved to another step span");
  const waitsWithSignal = waitSpans.filter((span) => span.events.some((event) => event.name === "perennial.signal.consumed"));

  assert.equal(waitsWithSignal.length, 2);
  const runsWithSignal = runSpans.filter((span) => span.events.some((event) => event.name === "perennial.signal.accepted"));

  assert.equal(runsWithSignal.length, 2);

  for (const span of runsWithSignal) {
    const names = span.events.map((event) => event.name);

    assert.equal(names.filter((name) => name === "perennial.signal.accepted").length, 1);
    assert.equal(names.filter((name) => name === "perennial.signal.consumed").length, 1);
  }

  const attemptKeys = attempts.map(
    (span) => `${String(span.attributes.get("perennial.task.id"))}:${String(span.attributes.get("perennial.attempt"))}:${span.parentSpanId}`,
  );

  assert.equal(new Set(attemptKeys).size, attemptKeys.length, "duplicate attempt span");

  const wakeKeys = wakeSpans.map(
    (span) => `${String(span.attributes.get("perennial.workflow.id"))}:${String(span.attributes.get("perennial.wake_up.generation"))}`,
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

/** One step: the uuid of its workflow run and its 1-based number. */
interface StepOfRun {
  readonly run: string;
  readonly seq: number;
}

/** Which step made each task run and each child run, by the uuid of the run that the step made. */
interface StepsOfRuns {
  readonly ofTaskRun: ReadonlyMap<string, StepOfRun>;
  readonly ofChildRun: ReadonlyMap<string, StepOfRun>;
}

/** The task run or child run that `step` made: each step form by its state. `undefined`: the step made no run. */
function runMadeBy(step: H.StepFacts): H.TaskRunId | H.WorkflowRunId | undefined {
  switch (step.state) {
    case "PENDING":
    case "READY":
    case "STARTED":
    case "ENDED":
      return step.run.kind === "RUN" ? step.run.runId : undefined;
    case "KEPT_RUNNING":
      return step.child;
    case "SKIPPED":
      return undefined;
    default:
      return step satisfies never;
  }
}

async function stepsOfRuns(
  app: H.Perennial,
  root: invariants.AnyWorkflowRunRef,
  refs: ReadonlyMap<string, invariants.AnyWorkflowRunRef>,
): Promise<StepsOfRuns> {
  const ofTaskRun = new Map<string, StepOfRun>();
  const ofChildRun = new Map<string, StepOfRun>();
  const unread: invariants.AnyWorkflowRunRef[] = [root];

  // Ends: each run is made by one step, so it is read once.
  for (let run = unread.pop(); run !== undefined; run = unread.pop()) {
    for (const step of await invariants.steps(app, run)) {
      const made = runMadeBy(step);

      if (made === undefined) {
        continue;
      }

      const at = { run: run.id.toText(), seq: step.number };

      if (made.toText().startsWith("wr_")) {
        const uuid = made.toText();
        const ref = refs.get(uuid);

        assert.ok(ref !== undefined, `no ref for the child run ${made.toText()}`);
        ofChildRun.set(uuid, at);
        unread.push(ref);
      } else {
        ofTaskRun.set(made.toText(), at);
      }
    }
  }

  return { ofTaskRun, ofChildRun };
}

/** The generation of the last wake-up of `run`, once it left the run waiting. */
async function suspendedGeneration(app: H.Perennial, run: invariants.AnyWorkflowRunRef, what: string): Promise<number> {
  return await harness.waitUntil(
    async () => {
      const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");
      const last = [...wakeUps].sort((left, right) => left.generation - right.generation).at(-1);

      return last !== undefined && (last.endedHow === "SUSPENDED" || last.endedHow === "RE_ARMED") ? last.generation : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

/** The generations of the wake-ups of the ended `run` during which its one wait for a signal was recorded: the wake-up
 * that opened the wait. It can stay on its seat while the wait is open, so the history has it only after its end. A
 * `Date` holds milliseconds, so two wake-ups can fit when one ended in the millisecond in which the next one recorded
 * the wait. */
async function openingGenerations(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<readonly number[]> {
  const waits = (await invariants.steps(app, run)).filter((step) => step.kind === "WAIT_FOR_FIRST" && step.state === "ENDED");
  const [wait] = waits;

  assert.ok(wait !== undefined && waits.length === 1, `one ended wait: ${JSON.stringify(waits)}`);

  const recordedAt = wait.recordedAt.toDate().getTime();

  return invariants
    .eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT")
    .filter((wakeUp) => wakeUp.beganAt.toDate().getTime() <= recordedAt && recordedAt <= wakeUp.endedAt.toDate().getTime())
    .map((wakeUp) => wakeUp.generation);
}

/** An attempt is under the span of its own step, a child run under the step span that started it, and a wait span
 * under the wake-up span that opened it. */
function checkTreeLinks(result: RunResult): void {
  const tree = result.spans.filter((span) => !span.attributes.has("perennial.task.name"));
  const byId = new Map(tree.map((span) => [span.spanId, span]));

  const parentOf = (span: SpanFacts): SpanFacts => {
    const parent = byId.get(span.parentSpanId);

    assert.ok(parent !== undefined, `${span.name} has no parent span`);

    return parent;
  };

  const stepOf = (span: SpanFacts): string =>
    `${String(span.attributes.get("perennial.workflow.id"))} ${String(span.attributes.get("perennial.step.seq"))}`;

  // Every id on a span is in the API text form, as `toText()` of the id gives it.
  for (const span of result.spans) {
    if (span.attributes.has("perennial.workflow.root_id")) {
      // guarantee: E09p
      assert.equal(span.attributes.get("perennial.workflow.root_id"), result.rootRunText, span.name);
    }

    if (span.attributes.has("perennial.worker.id")) {
      // guarantee: E09p
      assert.equal(span.attributes.get("perennial.worker.id"), result.worker, `worker of the wake-up span: ${span.name}`);
    }
  }

  for (const span of result.spans.filter((found) => found.attributes.has("perennial.task.name"))) {
    const stepSpan = parentOf(span);
    const made = result.steps.ofTaskRun.get(String(span.attributes.get("perennial.task.id")));

    // guarantee: E09p
    assert.equal(stepOf(stepSpan), `${String(made?.run)} ${String(made?.seq)}`, `step of the step span: ${span.name}`);
    // guarantee: E09p
    assert.equal(
      span.attributes.get("perennial.step.seq"),
      stepSpan.attributes.get("perennial.step.seq"),
      `step number of the attempt span: ${span.name}`,
    );
  }

  for (const span of tree.filter((found) => found.name.startsWith("perennial.workflow."))) {
    const uuid = String(span.attributes.get("perennial.workflow.id"));

    if (uuid === result.rootRunText) {
      continue;
    }

    const made = result.steps.ofChildRun.get(uuid);

    // guarantee: E09p
    assert.equal(stepOf(parentOf(span)), `${String(made?.run)} ${String(made?.seq)}`, `step of the step span: ${span.name}`);
  }

  for (const span of tree.filter((found) => found.name.startsWith("perennial.wait."))) {
    if (!span.events.some((event) => event.name === "perennial.signal.consumed")) {
      continue;
    }

    const opener = parentOf(span);
    const openedIn = result.waitOpenedIn.get(String(opener.attributes.get("perennial.workflow.id"))) ?? [];
    const generation = Number(opener.attributes.get("perennial.wake_up.generation"));

    // guarantee: E09p
    assert.ok(openedIn.includes(generation), `the wake-up that opened the wait ${span.name}: ${String(generation)}, not ${openedIn.join(" or ")}`);
  }
}

interface RunResult {
  readonly steps: StepsOfRuns;
  /** Per order run that waited for a signal: the generation of the wake-up that opened that wait (`openingGenerations`). */
  readonly waitOpenedIn: ReadonlyMap<string, readonly number[]>;
  readonly spans: readonly SpanFacts[];
  readonly rootTrace: string;
  readonly rootSpanId: string;
  readonly rootRunText: string;
  /** The id text of the one worker. */
  readonly worker: string;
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
      const workerText = (await helpersH.liveWorkerId(app, worker.pid)).toText();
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

        const waitOpenedIn = new Map<string, readonly number[]>();

        for (const orderId of APPROVED_ORDERS) {
          const order = orders.get(orderId);

          assert.ok(order !== undefined, `missing order ${orderId}`);
          waitOpenedIn.set(order.id.toText(), await openingGenerations(app, order));
        }

        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        await helpers.checkFreshAppReads(prog.definitions, url, [[root, end]]);
        await invariants.checkEffectsOnce(url, expectedEffects(BATCH));
        await invariants.checkNoStuckRun(app);

        const refs = new Map<string, invariants.AnyWorkflowRunRef>(
          [...orders.values()].map((ref) => [ref.id.toText(), ref]),
        );

        for (const order of orders.values()) {
          const pack = await invariants.stepRunId(app, order, 2, prog.packOrder);

          assert.ok(pack !== undefined, `no pack run of ${order.id.toText()}`);
          refs.set(pack.toText(), prog.packOrder.ref(pack as H.WorkflowRunId));
        }

        const madeBy = await stepsOfRuns(app, root, refs);

        const rootRunText = root.id.toText();

        await harness.waitUntil(
          async () => (collector.spans().some(
            (span) => span.name.startsWith("perennial.workflow.") && span.attributes.get("perennial.workflow.id") === rootRunText,
          ) ? true : undefined),
          { bound: harness.STEP_BOUND, what: "the root workflow run span" },
        );
        const exitCode = await worker.terminate();

        assert.equal(exitCode, 0, `${String(exitCode)}: ${worker.logTail()}`);
        assert.deepEqual(await worker.leakedChildren(), []);
        const spans = collector.spans();

        return { spans: [...spans], rootTrace, rootSpanId, rootRunText, stateTraceId, steps: madeBy, waitOpenedIn, worker: workerText };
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
      const spans = result.spans.filter((span) => span.attributes.has("perennial.task.name"));

      assert.equal(spans.length, EXPECTED_SPAN_COUNT, `${String(spans.length)} spans, expected ${String(EXPECTED_SPAN_COUNT)}`);
      const names: Record<string, number> = {};

      for (const span of spans) {
        const taskName = span.attributes.get("perennial.task.name");
        const key = String(taskName);

        names[key] = (names[key] ?? 0) + 1;
      }

      assert.deepEqual(names, EXPECTED_SPAN_COUNTS, `${JSON.stringify(names)}, expected ${JSON.stringify(EXPECTED_SPAN_COUNTS)}`);

      for (const span of spans) {
        const taskName = span.attributes.get("perennial.task.name");

        assert.equal(typeof taskName, "string", `${span.name}: no perennial.task.name ${JSON.stringify(taskName)}`);
        assert.equal(span.name, `perennial.task.${String(taskName)}`, `${span.name} ${String(taskName)}`);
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
      checkTreeLinks(result);
    });
  }, 180_000);

  test("obs_03_a_wake_up_on_a_second_worker_is_under_the_span_of_the_same_run", async () => {
    await harness.withScenario("obs03_move", async ({ url, workers }) => {
      const prog = program();
      const collector = await startSpanCollector();
      const orderId = "obs03moved";
      const order = { orderId, items: ["obs03itemz"], damagedItem: undefined };
      const prices = { batchId: orderId, unitCents: UNIT_PRICE_CENTS };
      const env = { [OTLP_ENDPOINT_VARIABLE]: collector.endpoint };

      try {
        const first = workers.start("observed_fulfilment:shared_async", { name: "w1", env });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, first.pid);
          await ledger.openGate(url, PACK_GATE);
          await withTracer(async (tracer) => {
            const rootSpan = tracer.startSpan("obs03-move");

            const started = await otel.context.with(
              otel.trace.setSpan(otel.context.active(), rootSpan),
              async () => await harness.whenRangeOpen(() => app.start(prog.fulfilOrder, { order, prices })),
            );

            rootSpan.end();
            assert.ok(started.kind === "STARTED", JSON.stringify(started));
            const run = started.run;

            // The first worker suspends the run at its wait and stops; only then does the signal arrive, so the second
            // worker runs the wake-up that consumes it, and it has the run span only from what the run stores.
            await waitOrderOpen(app, run, orderId);
            await suspendedGeneration(app, run, "the order suspended at its approval wait");
            const second = workers.start("observed_fulfilment:shared_async", { name: "w2", env });
            const secondId = await helpersH.liveWorkerId(app, second.pid);
            const exitCode = await first.terminate();

            assert.equal(exitCode, 0, `${String(exitCode)}: ${first.logTail()}`);
            await signalOrder(app, run, orderId);
            const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

            assert.equal((end as { readonly kind: string }).kind, "COMPLETED", JSON.stringify(end));
            const uuid = run.id.toText();

            const ofTheRun = (prefix: string): SpanFacts[] =>
              collector.spans().filter(
                (span) => span.name.startsWith(prefix) && span.attributes.get("perennial.workflow.id") === uuid,
              );

            const moved = (): SpanFacts[] =>
              ofTheRun("perennial.wake_up.").filter(
                (span) => span.attributes.get("perennial.worker.id") === secondId.toText(),
              );

            await harness.waitUntil(
              async () => (moved().length > 0 && ofTheRun("perennial.workflow.").length > 0 ? true : undefined),
              { bound: harness.STEP_BOUND, what: "the run span and a wake-up span of the second worker" },
            );
            const runSpans = ofTheRun("perennial.workflow.");

            assert.equal(runSpans.length, 1);
            const runSpan = runSpans[0] as SpanFacts;
            const root = rootSpan.spanContext();

            // guarantee: E09p
            assert.deepEqual([runSpan.traceId, runSpan.parentSpanId], [root.traceId, root.spanId], "span of the wake-up on the second worker");

            for (const span of moved()) {
              // guarantee: E09p
              assert.deepEqual([span.traceId, span.parentSpanId], [root.traceId, runSpan.spanId], `span of the wake-up on the second worker: ${span.name}`);
            }

            assert.equal(await second.terminate(), 0, second.logTail());
          });
        });
      } finally {
        await closeCollector(collector);
      }
    });
  }, 180_000);
});
