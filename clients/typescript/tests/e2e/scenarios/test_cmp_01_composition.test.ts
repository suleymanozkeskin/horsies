// Scenario CMP-01 (composition): a graph of durable orders packing through child graphs survives a worker kill.
// Plans: isolated and shared_async. The Python plans shared_thread and mixed (durable child on a thread seat) are
// omitted: the TypeScript client has no SHARED_THREAD seat.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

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
  type PackItemIn,
  type PackedItem,
  type Program,
  type Shipment,
} from "./programs/fulfilment.ts";

const STEP_BOUND = harness.STEP_BOUND;
const APPROVER = "ops";
const GATED_BODIES_AT_KILL = 3;
/** Pack bodies that must stand at the gate before the kill: one more than any single order's, so the kill hits more
 * than one child graph. */
const ZERO_WAIT = H.Duration.microseconds(0);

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
  app: H.Horsies,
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

async function suspendedInChildStep(app: H.Horsies, run: OrderRunRef): Promise<boolean> {
  const steps = await invariants.steps(app, run);
  const childOpen = steps.some((step) => step.number === 2 && isOpenStep(step));
  const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");
  const last = wakeUps[wakeUps.length - 1];

  return childOpen && last !== undefined && last.endedHow === "SUSPENDED";
}

async function waitOpen(app: H.Horsies, run: OrderRunRef): Promise<boolean> {
  return (await invariants.steps(app, run)).some((step) => step.kind === "WAIT_FOR_FIRST" && isOpenStep(step));
}

async function signal(app: H.Horsies, run: OrderRunRef, orderId: string): Promise<void> {
  const sent = await app.signal(run, Approved, { approver: APPROVER }, { matchKey: orderId });

  assert.equal(sent.kind, "SIGNALED", `signal to ${orderId}: ${JSON.stringify(sent)}`);
}

async function packTaskRuns(
  app: H.Horsies,
  prog: Program,
  orders: ReadonlyMap<string, OrderRunRef>,
): Promise<Map<string, H.TaskRunRef<PackItemIn, PackedItem, ReturnType<typeof ItemDamaged>>>> {
  const runs = new Map<string, H.TaskRunRef<PackItemIn, PackedItem, ReturnType<typeof ItemDamaged>>>();

  for (const order of BATCH.orders) {
    const orderRun = helpersH.must(orders.get(order.orderId), `missing order run ${order.orderId}`);
    const graphId = await invariants.stepRunId(app, orderRun, 2, prog.packOrder);

    assert.ok(graphId !== undefined, `${order.orderId} made no child graph`);

    if (graphId === undefined) {
      throw new Error(`${order.orderId} made no child graph`);
    }

    const graph = prog.packOrder.ref(graphId as H.WorkflowRunId);

    for (const item of order.items) {
      const taskId = await invariants.stepRunId(app, graph, `pack_${item}`, prog.packItem);

      assert.ok(taskId !== undefined, `pack_${item} of ${order.orderId} made no run`);

      if (taskId === undefined) {
        throw new Error(`pack_${item} of ${order.orderId} made no run`);
      }

      runs.set(`${order.orderId}:${item}`, prog.packItem.ref(taskId as H.TaskRunId));
    }
  }

  return runs;
}

// TypeScript finding: ctx.runChild of the pack child graph whose end join is not met gives NOT_COMPLETED with reason
// SystemFailure (code END_JOIN_NOT_MET), not the EndJoinNotMet reason that GraphChildOutcome declares; fulfil_order
// then returns that failed outcome, which the client encodes as RAISED and quarantines the order, so the batch root
// waits forever. Smallest reproduction: test_ts_bug_child_graph_end_join.test.ts.
describe("CMP-01 a graph of durable orders packing through child graphs survives a worker kill", () => {
  for (const plan of PLANS) {
    test.failing(`cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill [${plan.label}]`, async () => {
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

          assert.ok(
            gatedBeforeKill.length >= GATED_BODIES_AT_KILL,
            `${String(gatedBeforeKill.length)} pack bodies are in the killed tree, expected at least ${String(GATED_BODIES_AT_KILL)}: ${JSON.stringify(gatedBeforeKill)}`,
          );
          await first.killTree();
          const gatedAtKill = new Set(gatedBeforeKill.map((start) => start.key));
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
          assert.deepEqual(end, { kind: "COMPLETED", value: report }, JSON.stringify(end));
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          for (const orderId of ["o1", "o2"] as const) {
            const orderRun = helpersH.must(orders.get(orderId), `missing order ${orderId}`);
            const shipped = { kind: "COMPLETED", value: { orderId, approver: APPROVER } } as const;

            await invariants.checkWorkflowEnd(app, orderRun, "COMPLETED", shipped);
            const node = await app.step(root, `order_${orderId}`, prog.fulfilOrder);

            assert.equal(node.kind, "FOUND", JSON.stringify(node));

            if (node.kind === "FOUND") {
              assert.deepEqual(node.value.outcome, shipped, JSON.stringify(node));
            }
          }

          const o3Run = helpersH.must(orders.get("o3"), "missing order o3");
          const failed = { kind: PACK_FAILED, orderId: "o3" } as const;

          await invariants.checkWorkflowEnd(app, o3Run, "FAILED", failed);
          const nodeO3 = await app.step(root, "order_o3", prog.fulfilOrder);

          assert.equal(nodeO3.kind, "FOUND", JSON.stringify(nodeO3));

          if (nodeO3.kind === "FOUND") {
            assert.deepEqual(nodeO3.value.outcome, failed, JSON.stringify(nodeO3));
          }

          const o3GraphId = await invariants.stepRunId(app, o3Run, 2, prog.packOrder);

          assert.ok(o3GraphId !== undefined, "o3 made no child graph");

          if (o3GraphId === undefined) {
            throw new Error("o3 made no child graph");
          }

          const o3Graph = prog.packOrder.ref(o3GraphId as H.WorkflowRunId);
          const o3End = await invariants.waitWorkflow(app, o3Graph, ZERO_WAIT);

          assert.equal((o3End as { readonly kind: string }).kind, "NOT_COMPLETED", JSON.stringify(o3End));
          assert.equal(
            (o3End as { readonly reason?: { readonly kind?: string } }).reason?.kind,
            "END_JOIN_NOT_MET",
            JSON.stringify(o3End),
          );

          const packG = await app.step(o3Graph, "pack_g", prog.packItem);

          assert.equal(packG.kind, "FOUND", JSON.stringify(packG));

          if (packG.kind === "FOUND") {
            assert.deepEqual(packG.value.outcome, { kind: "ITEM_DAMAGED", item: "g" }, JSON.stringify(packG));
            assert.equal(packG.value.facts.state, "ENDED", JSON.stringify(packG));
            assert.equal(packG.value.facts.end, "FAILED", JSON.stringify(packG));
          }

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
            [`price:${BATCH.batchId}`]: 2,
            [`summary:${BATCH.batchId}`]: 1,
          };

          for (const order of BATCH.orders) {
            starts[`reserve:${order.orderId}`] = 1;

            if (order.damagedItem === undefined) {
              starts[`seal:${order.orderId}`] = 1;
              starts[`ship:${order.orderId}`] = 1;
            }
          }

          for (const [key, run] of packs) {
            const facts = await invariants.attempts(app, run);
            const lost = invariants.checkLostThenRetried(facts, {
              worker: killedWorker,
              subject: `pack ${key}`,
            });

            if (gatedAtKill.has(key)) {
              assert.equal(lost, 1, `pack ${key} stood at the gate at the kill and lost ${String(lost)} attempts`);
            }

            starts[`pack:${key}`] = 1 + (gatedAtKill.has(key) ? 1 : 0);
          }

          await invariants.checkBodyStarts(url, starts);
          await invariants.checkTokensGrow(url, "pack");

          // signals_once, crash_traceable for wake-ups, lineage, no_stuck_run.
          await invariants.checkSignalsOnce(app, helpersH.must(orders.get("o1"), "missing o1"), ["DELIVERED"]);
          await invariants.checkSignalsOnce(app, helpersH.must(orders.get("o2"), "missing o2"), ["BUFFERED"]);
          await invariants.checkSignalsOnce(app, helpersH.must(orders.get("o3"), "missing o3"), []);

          for (const run of [root, ...orders.values()]) {
            await invariants.checkLostWakeUps(app, run, killedWorker);
          }

          for (const [orderId, run] of orders) {
            const nodeStep = await app.step(root, `order_${orderId}`, prog.fulfilOrder);

            assert.equal(nodeStep.kind, "FOUND", JSON.stringify(nodeStep));

            if (nodeStep.kind === "FOUND") {
              await invariants.checkOrigin(app, run, {
                kind: "SENT_BY_RUN",
                run: root.id,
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
