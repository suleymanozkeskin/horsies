// Scenario CMP-01 (composition): a graph of durable orders packing through child graphs survives a worker kill.
// Plans: isolated and shared_async. The Python plans shared_thread and mixed (durable child on a thread seat) are
// listed, not ported: they need SHARED_THREAD workflow wake-ups, which the TypeScript client refuses.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  Approved,
  ItemDamaged,
  PACK_FAILED,
  PACK_GATE,
  program,
  uniform,
  type Batch,
  type BatchReport,
  type OrderError,
  type OrderIn,
  type PackIn,
  type PackItemIn,
  type Packed,
  type PackedItem,
  type Program,
  type Shipment,
} from "./programs/fulfilment.ts";

const STEP_BOUND = harness.STEP_BOUND;
const APPROVER = "ops";
const GATED_BODIES_AT_KILL = 3;

/** Pack bodies that must stand at the gate before the kill: one more than any single order's, so the kill hits more
 * than one child graph. */
const BATCH: Batch = {
  batchId: "b1",
  orders: [
    { orderId: "o1", items: ["a", "b", "c"], damagedItem: undefined },
    { orderId: "o2", items: ["d", "e"], damagedItem: undefined },
    { orderId: "o3", items: ["f", "g", "h"], damagedItem: "g" },
  ],
};

const PLANS = MODES.map((mode) => uniform(mode));

function expectedReport(batch: Batch): BatchReport {
  const shipped = batch.orders.filter((order) => order.damagedItem === undefined).map((order) => order.orderId);

  const failed = batch.orders
    .filter((order) => order.damagedItem !== undefined)
    .map((order) => [order.orderId, PACK_FAILED] as const);

  return { batchId: batch.batchId, shipped, failed };
}

function expectedEffects(batch: Batch): Record<string, Set<string>> {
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

type OrderRunRef = H.DurableRunRef<OrderIn, Shipment, OrderError>;

async function orderRuns(
  app: H.Perennial,
  prog: Program,
  root: H.GraphRunRef<Batch, BatchReport>,
): Promise<Map<string, OrderRunRef>> {
  const found = new Map<string, OrderRunRef>();

  for (const order of BATCH.orders) {
    const node = `order_${order.orderId}`;

    const runId = await harness.waitUntil(
      async () => await invariants.stepRunId(app, root, node, prog.fulfilOrder),
      { bound: STEP_BOUND, what: `the run of node ${node}` },
    );

    found.set(order.orderId, prog.fulfilOrder.ref(runId as H.WorkflowRunId));
  }

  return found;
}

function isOpenStep(step: H.StepFacts): boolean {
  return step.state === "PENDING" || step.state === "READY" || step.state === "STARTED";
}

async function suspendedInChildStep(app: H.Perennial, run: OrderRunRef): Promise<boolean> {
  const steps = await invariants.steps(app, run);
  const childOpen = steps.some((step) => step.number === 2 && isOpenStep(step));
  const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");
  const last = wakeUps[wakeUps.length - 1];

  return childOpen && last !== undefined && last.endedHow === "SUSPENDED";
}

async function waitOpen(app: H.Perennial, run: OrderRunRef): Promise<boolean> {
  return (await invariants.steps(app, run)).some((step) => step.kind === "WAIT_FOR_FIRST" && isOpenStep(step));
}

async function signal(app: H.Perennial, run: OrderRunRef, orderId: string): Promise<void> {
  const sent = await app.signal(run, Approved, { approver: APPROVER }, { matchKey: orderId });

  // guarantee: W2
  assert.equal(sent.kind, "SIGNALED", `signal to ${orderId}: ${JSON.stringify(sent)}`);
}

async function packTaskRuns(
  app: H.Perennial,
  prog: Program,
  orders: ReadonlyMap<string, OrderRunRef>,
): Promise<Map<string, H.TaskRunRef<PackItemIn, PackedItem, ReturnType<typeof ItemDamaged>>>> {
  const runs = new Map<string, H.TaskRunRef<PackItemIn, PackedItem, ReturnType<typeof ItemDamaged>>>();

  for (const order of BATCH.orders) {
    const orderRun = helpersH.must(orders.get(order.orderId), `missing order run ${order.orderId}`);
    const graphId = await invariants.stepRunId(app, orderRun, 2, prog.packOrder);

    // guarantee: W8
    assert.ok(graphId !== undefined, `${order.orderId} made no child graph`);

    if (graphId === undefined) {
      throw new Error(`${order.orderId} made no child graph`);
    }

    const graph = prog.packOrder.ref(graphId as H.WorkflowRunId);

    for (const item of order.items) {
      const taskId = await invariants.stepRunId(app, graph, `pack_${item}`, prog.packItem);

      // guarantee: D01p
      assert.ok(taskId !== undefined, `pack_${item} of ${order.orderId} made no run`);

      if (taskId === undefined) {
        throw new Error(`pack_${item} of ${order.orderId} made no run`);
      }

      runs.set(`${order.orderId}:${item}`, prog.packItem.ref(taskId as H.TaskRunId));
    }
  }

  return runs;
}

// fulfil_order reads the EndJoinNotMet reason of the pack child graph whose end join is not met, and returns it; the
// order ends FAILED (regression tests: test_ts_bug_child_graph_end_join.test.ts and
// test_ts_bug_returned_failed_outcome.test.ts).
describe("CMP-01 a graph of durable orders packing through child graphs survives a worker kill", () => {
  for (const plan of PLANS) {
    test(`cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill [${plan.label}]`, async () => {
      await harness.withScenario(`cmp01_${plan.label}`, async ({ url, workers }) => {
        const prog = program(plan);
        const locator = `fulfilment:${plan.label}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await helpersH.liveWorkerId(app, first.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.fulfilBatch, BATCH));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            throw new Error(JSON.stringify(started));
          }

          const root = started.run;
          const orders = await orderRuns(app, prog, root);

          await harness.waitUntil(
            async () => {
              const gated = (await ledger.bodyStarts(url, "pack")).length;

              if (gated < GATED_BODIES_AT_KILL) {
                return undefined;
              }

              for (const run of orders.values()) {
                if (!await suspendedInChildStep(app, run)) {
                  return undefined;
                }
              }

              return true;
            },
            { bound: STEP_BOUND, what: "pack bodies at the gate and every order suspended" },
          );

          const killedPids = new Set<number>([first.pid, ...first.descendants()]);
          const gatedBeforeKill = (await ledger.bodyStarts(url, "pack")).filter((start) => killedPids.has(start.pid));

          // guarantee: G06p
          assert.ok(
            gatedBeforeKill.length >= GATED_BODIES_AT_KILL,
            `${String(gatedBeforeKill.length)} pack bodies are in the killed tree, expected at least ${String(GATED_BODIES_AT_KILL)}: ${JSON.stringify(gatedBeforeKill)}`,
          );
          await first.killTree();

          // A free seat of the first worker can start one more pack body between the read above and the kill. The read
          // after the kill holds every body that started in the killed tree.
          const startedAtKill = new Set(
            (await ledger.bodyStarts(url, "pack")).filter((start) => killedPids.has(start.pid)).map((start) => start.key),
          );

          const second = workers.start(locator, { name: "w2" });

          await helpersH.liveWorkerId(app, second.pid);
          await signal(app, helpersH.must(orders.get("o2"), "missing order o2"), "o2"); // o2 waits in its child step: the signal is buffered
          await ledger.openGate(url, PACK_GATE);
          await harness.waitUntil(
            async () => (await waitOpen(app, helpersH.must(orders.get("o1"), "missing order o1"))) ? true : undefined,
            { bound: harness.RECOVERY_BOUND, what: "o1 waiting for its approval" },
          );
          await signal(app, helpersH.must(orders.get("o1"), "missing order o1"), "o1"); // o1 waits: the signal is delivered
          const end = await helpers.waitForEnd(app, root, { bound: harness.RECOVERY_BOUND });
          const report = expectedReport(BATCH);

          // outcome_everywhere: the root, each order, and o3's child graph.
          // guarantee: G07p
          assert.deepEqual(end, { kind: "COMPLETED", value: report }, JSON.stringify(end));
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          for (const orderId of ["o1", "o2"] as const) {
            const orderRun = helpersH.must(orders.get(orderId), `missing order ${orderId}`);
            const shipped = { kind: "COMPLETED", value: { orderId, approver: APPROVER } } as const;

            await invariants.checkWorkflowEnd(app, orderRun, "COMPLETED", shipped);
            const node = await app.step(root, `order_${orderId}`, prog.fulfilOrder);

            // guarantee: G17
            assert.equal(node.kind, "FOUND", JSON.stringify(node));

            if (node.kind === "FOUND") {
              // guarantee: W1
              assert.deepEqual(node.value.outcome, shipped, JSON.stringify(node));
            }
          }

          const o3Run = helpersH.must(orders.get("o3"), "missing order o3");
          const failed = { kind: PACK_FAILED, orderId: "o3" } as const;

          await invariants.checkWorkflowEnd(app, o3Run, "FAILED", failed);
          const nodeO3 = await app.step(root, "order_o3", prog.fulfilOrder);

          // guarantee: RR1
          assert.equal(nodeO3.kind, "FOUND", JSON.stringify(nodeO3));

          if (nodeO3.kind === "FOUND") {
            // guarantee: RR4
            assert.deepEqual(nodeO3.value.outcome, failed, JSON.stringify(nodeO3));
          }

          const packGraphs = new Map<string, H.GraphRunRef<PackIn, Packed>>();

          for (const order of BATCH.orders) {
            const orderRun = helpersH.must(orders.get(order.orderId), `missing order run ${order.orderId}`);
            const graphId = await invariants.stepRunId(app, orderRun, 2, prog.packOrder);

            // guarantee: D62p
            assert.ok(graphId !== undefined, `${order.orderId} made no child graph`);

            if (graphId === undefined) {
              throw new Error(`${order.orderId} made no child graph`);
            }

            packGraphs.set(order.orderId, prog.packOrder.ref(graphId as H.WorkflowRunId));
          }

          for (const order of BATCH.orders) {
            if (order.damagedItem !== undefined) {
              continue;
            }

            const graph = helpersH.must(packGraphs.get(order.orderId), `missing pack graph of ${order.orderId}`);

            const packed: Packed = {
              orderId: order.orderId,
              items: order.items.filter((item) => item !== order.damagedItem),
            };

            await invariants.checkWorkflowEnd(app, graph, "COMPLETED", { kind: "COMPLETED", value: packed });
          }

          const o3Graph = helpersH.must(packGraphs.get("o3"), "missing pack graph of o3");

          await invariants.checkEndReads(
            app,
            o3Graph,
            "FAILED",
            (outcome) => {
              const value = outcome as {
                readonly kind?: string;
                readonly reason?: { readonly kind?: string; readonly code?: string };
              };

              return value.kind === "NOT_COMPLETED"
                && value.reason?.kind === "END_JOIN_NOT_MET"
                && value.reason.code === "END_JOIN_NOT_MET";
            },
            { subject: "pack_order(o3)" },
          );
          const o3Event = await invariants.endEvent(app, o3Graph);

          // guarantee: D64p
          assert.equal(
            (o3Event.ended as { readonly cause?: unknown }).cause,
            "END_JOIN_NOT_MET",
            JSON.stringify(o3Event),
          );

          const packG = await app.step(o3Graph, "pack_g", prog.packItem);

          assert.equal(packG.kind, "FOUND", JSON.stringify(packG));

          if (packG.kind !== "FOUND") {
            throw new Error(JSON.stringify(packG));
          }

          assert.deepEqual(packG.value.outcome, { kind: "ITEM_DAMAGED", item: "g" }, JSON.stringify(packG));
          const packGFacts = packG.value.facts;

          assert.equal(packGFacts.state, "ENDED", JSON.stringify(packG));

          if (packGFacts.state !== "ENDED") {
            throw new Error(JSON.stringify(packGFacts));
          }

          assert.equal(packGFacts.end, "FAILED", JSON.stringify(packG));
          assert.equal(packGFacts.run.kind, "RUN", JSON.stringify(packGFacts));

          if (packGFacts.run.kind !== "RUN") {
            throw new Error(JSON.stringify(packGFacts));
          }

          const packGAttempts = await invariants.attempts(
            app,
            prog.packItem.ref(packGFacts.run.runId as H.TaskRunId),
          );

          assert.equal(packGAttempts.length, 1, JSON.stringify(packGAttempts));
          const packGAttempt = helpersH.must(packGAttempts[0], "missing pack_g attempt");

          assert.equal(packGAttempt.kind, "ENDED", JSON.stringify(packGAttempt));

          if (packGAttempt.kind !== "ENDED") {
            throw new Error(JSON.stringify(packGAttempt));
          }

          assert.equal(packGAttempt.end.kind, "ATTEMPT_FAILED", JSON.stringify(packGAttempt));

          if (packGAttempt.end.kind !== "ATTEMPT_FAILED") {
            throw new Error(JSON.stringify(packGAttempt));
          }

          assert.equal(packGAttempt.end.error.code, "ITEM_DAMAGED", JSON.stringify(packGAttempt));

          const seal = await app.step(o3Graph, "seal", prog.sealBox);

          assert.equal(seal.kind, "FOUND", JSON.stringify(seal));

          if (seal.kind === "FOUND") {
            assert.equal(seal.value.facts.state, "SKIPPED", JSON.stringify(seal));
          }

          const priceRefId = await invariants.stepRunId(app, root, "price", prog.priceBatch);

          assert.ok(priceRefId !== undefined, "price made no run");

          if (priceRefId === undefined) {
            throw new Error("price made no run");
          }

          const priceAttempts = await invariants.attempts(app, prog.priceBatch.ref(priceRefId as H.TaskRunId));

          assert.equal(priceAttempts.length, 2, JSON.stringify(priceAttempts));
          const firstAttempt = helpersH.must(priceAttempts[0], "missing first price attempt");
          const secondAttempt = helpersH.must(priceAttempts[1], "missing second price attempt");

          assert.equal(firstAttempt.kind, "ENDED", JSON.stringify(firstAttempt));

          if (firstAttempt.kind === "ENDED") {
            assert.equal(firstAttempt.end.kind, "ATTEMPT_FAILED", JSON.stringify(firstAttempt));

            if (firstAttempt.end.kind === "ATTEMPT_FAILED") {
              assert.equal(firstAttempt.end.error.code, "PRICING_BUSY", JSON.stringify(firstAttempt));
            }
          }

          assert.equal(secondAttempt.kind, "ENDED", JSON.stringify(secondAttempt));

          if (secondAttempt.kind === "ENDED") {
            assert.equal(secondAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(secondAttempt));
          }

          // effects_once, bodies_bounded, no_overlap.
          await invariants.checkEffectsOnce(url, expectedEffects(BATCH));
          const packs = await packTaskRuns(app, prog, orders);

          const starts: Record<string, number> = {
            [invariants.pairKey("price", BATCH.batchId)]: 2,
            [invariants.pairKey("summary", BATCH.batchId)]: 1,
          };

          for (const order of BATCH.orders) {
            starts[invariants.pairKey("reserve", order.orderId)] = 1;

            if (order.damagedItem === undefined) {
              starts[invariants.pairKey("seal", order.orderId)] = 1;
              starts[invariants.pairKey("ship", order.orderId)] = 1;
            }
          }

          const damagedItem = BATCH.orders.find((order) => order.damagedItem !== undefined)?.damagedItem;

          assert.ok(damagedItem !== undefined, "BATCH has no damaged order");

          if (damagedItem === undefined) {
            throw new Error("BATCH has no damaged order");
          }

          for (const [key, run] of packs) {
            const facts = await invariants.attempts(app, run);
            const damaged = key === `o3:${damagedItem}`;

            const lost = invariants.checkLostThenRetried(facts, {
              worker: killedWorker,
              subject: `pack ${key}`,
              lastCompleted: !damaged,
            });

            const started = startedAtKill.has(key);

            // A claim of the killed worker whose body did not start yet is lost too, and its body starts once.
            assert.ok(
              lost === 1 || (lost === 0 && !started),
              `pack ${key}: ${String(lost)} lost attempts, body started before the kill: ${String(started)}: ${JSON.stringify(facts)}`,
            );

            starts[invariants.pairKey("pack", key)] = 1 + (started ? 1 : 0);
          }

          await invariants.checkBodyStarts(url, starts);
          await invariants.checkTokensGrow(url, "pack");

          // signals_once, crash_traceable for wake-ups, lineage, no_stuck_run.
          const consumed = invariants.SignalResolution.CONSUMED;

          await invariants.checkSignalsOnce(
            app,
            helpersH.must(orders.get("o1"), "missing o1"),
            [["DELIVERED", consumed]],
          );
          await invariants.checkSignalsOnce(
            app,
            helpersH.must(orders.get("o2"), "missing o2"),
            [["BUFFERED", consumed]],
          );
          await invariants.checkSignalsOnce(app, helpersH.must(orders.get("o3"), "missing o3"), []);

          for (const run of [root, ...orders.values()]) {
            await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });
          }

          for (const [orderId, run] of orders) {
            const nodeStep = await app.step(root, `order_${orderId}`, prog.fulfilOrder);

            assert.equal(nodeStep.kind, "FOUND", JSON.stringify(nodeStep));

            if (nodeStep.kind === "FOUND") {
              await invariants.checkOrigin(app, run, {
                kind: "SENT_BY_RUN",
                runId: root.id,
                step: nodeStep.value.facts.number,
              });
            }
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});
