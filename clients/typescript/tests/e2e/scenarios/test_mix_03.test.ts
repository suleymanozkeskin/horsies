// Scenario MIX-03: a dispatch across the two seat kinds that this TypeScript port can use (no thread wake-up).
// Ported: isolated pack child kill (the durable waits on its child graph), blocked shared loop (costs only its own
// child and the durable goes on, names culprit and neighbour).
// The blocked-loop tests run their worker on Node: Node's Promise hooks mark the run at each continuation, so the
// host-loop watch names the run whose code blocks the loop after an await (TASK_BLOCKED_EVENT_LOOP) and its neighbours
// (NEIGHBOUR_BLOCKED_LOOP). Bun has no Promise hooks; there only a block before the first await of a body is named
// (perennial/src/engine/loop_marks.ts). Regression test: test_ts_bug_blocked_loop_culprit.test.ts.
// Not ported: their point is a shared_thread wake-up that cannot be interrupted, and the TypeScript client refuses
// SHARED_THREAD workflow wake-ups (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`); this scenario stays listed, not ported.
// - mix_03_a_cancel_of_the_root_waits_for_the_inline_step_of_the_thread_wake_up
// - mix_03_a_deadline_of_the_root_waits_for_the_inline_step_of_the_thread_wake_up
// - mix_03_a_run_ending_by_its_deadline_has_no_idle_wake_ups (also a strict xfail in Python)

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersM from "./helpers_m.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import {
  APPROVER,
  Approved,
  PACK_GATE,
  QUOTE_GATE,
  SEAL_GATE,
  program,
  type ApprovalExpiredType,
  type Dispatch,
  type OrderIn,
  type PackIn,
  type Packed,
  type PackedItem,
  type PackItemIn,
  type Report,
  type Shipment,
} from "./programs/stops.ts";

const STOPS_LOCATOR = "mix_stops:shared_async";
const DISPATCH_ITEMS = ["a", "b"] as const;
const BLOCK_SECONDS = 30.0;

function expectedReport(dispatchId: string): Report {
  return { dispatchId, shipped: true };
}

function expectedStopsEffects(dispatchId: string): Record<string, Set<string>> {
  return {
    quote: new Set([dispatchId]),
    pack: new Set(DISPATCH_ITEMS.map((item) => `${dispatchId}:${item}`)),
    seal: new Set([dispatchId]),
    ship: new Set([dispatchId]),
    summary: new Set([dispatchId]),
  };
}

async function dispatchAtTheQuote(
  url: string,
  app: H.Perennial,
  dispatchId: string,
  options: { readonly holdSeal?: boolean } = {},
): Promise<{
  readonly root: H.GraphRunRef<Dispatch, Report>;
  readonly order: H.DurableRunRef<OrderIn, Shipment, ApprovalExpiredType>;
}> {
  const prog = program();

  const root = await helpersH.startWorkflow(app, prog.dispatch, {
    dispatchId,
    items: [...DISPATCH_ITEMS],
    holdSeal: options.holdSeal ?? false,
  });

  const order = await helpersM.workflowRunOf(
    app,
    root,
    "order",
    prog.fulfil,
    "the run of node order",
  );

  await mix.waitBodyStarts(url, "quote", dispatchId, 1);

  return { root, order };
}

async function waitForApproval(
  app: H.Perennial,
  order: invariants.AnyWorkflowRunRef,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      for (const step of await invariants.steps(app, order)) {
        if (
          step.kind === "WAIT_FOR_FIRST"
          && (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED")
        ) {
          return true;
        }
      }

      return undefined;
    },
    { bound: harness.STEP_BOUND, what: "fulfil waiting for its approval" },
  );
}

async function approve(
  app: H.Perennial,
  order: H.DurableRunRef<OrderIn, Shipment, ApprovalExpiredType>,
  dispatchId: string,
): Promise<void> {
  const sent = await app.signal(order, Approved, { approver: APPROVER }, { matchKey: dispatchId });

  // guarantee: X1
  assert.equal(sent.kind, "SIGNALED", `signal to ${dispatchId}: ${JSON.stringify(sent)}`);
}

async function packRuns(
  app: H.Perennial,
  order: invariants.AnyWorkflowRunRef,
): Promise<{
  readonly graph: H.GraphRunRef<PackIn, Packed>;
  readonly runs: Record<string, H.TaskRunRef<PackItemIn, PackedItem, never>>;
}> {
  const prog = program();

  const graph = await helpersM.workflowRunOf(
    app,
    order,
    2,
    prog.packOrder,
    "the child graph pack_order",
  );

  const runs: Record<string, H.TaskRunRef<PackItemIn, PackedItem, never>> = {};

  for (const item of DISPATCH_ITEMS) {
    runs[item] = await helpersM.taskRunOf(
      app,
      graph,
      `pack_${item}`,
      prog.packItem,
      `node pack_${item}`,
    );
  }

  return { graph, runs };
}

async function checkCompletedDispatch(
  app: H.Perennial,
  root: H.GraphRunRef<Dispatch, Report>,
  order: H.DurableRunRef<OrderIn, Shipment, ApprovalExpiredType>,
  dispatchId: string,
  end: unknown,
): Promise<H.GraphRunRef<PackIn, Packed>> {
  const prog = program();

  // guarantee: X7
  assert.deepEqual(end, { kind: "COMPLETED", value: expectedReport(dispatchId) }, JSON.stringify(end));
  await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
  const shipment = { kind: "COMPLETED", value: { orderId: dispatchId, approver: APPROVER } };

  await invariants.checkWorkflowEnd(app, order, "COMPLETED", shipment);
  const node = await app.step(root, "order", prog.fulfil);

  // guarantee: W3
  assert.equal(node.kind, "FOUND", JSON.stringify(node));

  if (node.kind !== "FOUND") {
    throw new Error(JSON.stringify(node));
  }

  // guarantee: R32p
  assert.deepEqual(node.value.outcome, shipment, JSON.stringify(node.value));
  const { graph } = await packRuns(app, order);
  const packed = { kind: "COMPLETED", value: { orderId: dispatchId, items: [...DISPATCH_ITEMS] } };

  await invariants.checkWorkflowEnd(app, graph, "COMPLETED", packed);
  await invariants.checkSignalsOnce(app, order, [["DELIVERED", invariants.SignalResolution.CONSUMED]]);
  await invariants.checkOrigin(app, order, {
    kind: "SENT_BY_RUN",
    runId: root.id,
    step: node.value.facts.number,
  });
  await invariants.checkNoStuckRun(app);

  return graph;
}

interface BlockedDispatchRun {
  readonly culpritFirstAttempt: H.AttemptEnded;
  readonly neighbourFirstAttempt: H.AttemptEnded;
  readonly packOrderWakeUpLosses: readonly H.WakeUpEndCode[];
}

async function runBlockedDispatchEvent(
  url: string,
  workers: harness.Workers,
  dispatchId: string,
): Promise<BlockedDispatchRun> {
  const prog = program();
  const worker = workers.start(STOPS_LOCATOR, { name: "w1", runtime: "NODE" });

  return await harness.openApp(prog.definitions, url, async (app) => {
    await helpersH.liveWorkerId(app, worker.pid);
    const { root, order } = await dispatchAtTheQuote(url, app, dispatchId, { holdSeal: true });

    await ledger.openGate(url, QUOTE_GATE);

    for (const item of DISPATCH_ITEMS) {
      await mix.waitBodyStarts(url, "pack", `${dispatchId}:${item}`, 1);
    }

    await ledger.openGate(url, PACK_GATE);
    await mix.waitBodyStarts(url, "seal", dispatchId, 1); // the neighbour holds its seat in the shared child

    const culprit = await mix.sendTask(app, prog.blocker, {
      orderId: dispatchId,
      seconds: BLOCK_SECONDS,
    });

    await mix.waitBodyStarts(url, "block", dispatchId, 1);
    await mix.waitBodyStarts(url, "seal", dispatchId, 2); // the neighbour was lost, its retry stands at the gate
    await ledger.openGate(url, SEAL_GATE);
    await waitForApproval(app, order);
    await approve(app, order, dispatchId);

    const end = await helpersH.waitForEnd(app, root, { bound: mix.LOOP_BLOCK_BOUND });
    const culpritEnd = await helpersH.waitForEnd(app, culprit, { bound: mix.LOOP_BLOCK_BOUND });

    const graph = await checkCompletedDispatch(app, root, order, dispatchId, end);

    // guarantee: C16
    assert.deepEqual(
      culpritEnd,
      { kind: "COMPLETED", value: { orderId: dispatchId } },
      JSON.stringify(culpritEnd),
    );
    const { runs } = await packRuns(app, order);
    const sealRun = await helpersM.taskRunOf(app, graph, "seal", prog.sealBox, "node seal");

    await invariants.checkEffectsOnce(url, {
      ...expectedStopsEffects(dispatchId),
      block: new Set([dispatchId]),
    });
    await invariants.checkBodyStarts(url, {
      [invariants.pairKey("quote", dispatchId)]: 1,
      [invariants.pairKey("pack", `${dispatchId}:a`)]: 1,
      [invariants.pairKey("pack", `${dispatchId}:b`)]: 1,
      [invariants.pairKey("seal", dispatchId)]: 2,
      [invariants.pairKey("ship", dispatchId)]: 1,
      [invariants.pairKey("summary", dispatchId)]: 1,
      [invariants.pairKey("block", dispatchId)]: 2,
    });

    for (const item of DISPATCH_ITEMS) {
      const run = runs[item];

      // guarantee: D60p
      assert.ok(run !== undefined, `missing pack ${item} run`);
      // guarantee: RR4
      assert.equal(
        (await invariants.attempts(app, run)).length,
        1,
        `pack ${item} of another mode lost an attempt`,
      );
    }

    assert.deepEqual(
      mix.lostWakeUpCodes(await invariants.history(app, order)),
      [],
      "a wake-up of the thread durable was lost",
    );
    assert.deepEqual(
      mix.lostWakeUpCodes(await invariants.history(app, root)),
      [],
      "a wake-up of the graph was lost",
    );

    const culpritAttempts = await invariants.attempts(app, culprit);
    const sealAttempts = await invariants.attempts(app, sealRun);

    for (const [name, attempts] of [
      ["culprit", culpritAttempts],
      ["seal", sealAttempts],
    ] as const) {
      assert.equal(attempts.length, 2, `${name}: ${JSON.stringify(attempts)}`);
      helpersM.endedAttempt(attempts, 0, `${name} first`);
      const second = helpersM.endedAttempt(attempts, 1, `${name} second`);

      assert.equal(second.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(second));
    }

    return {
      culpritFirstAttempt: helpersM.endedAttempt(culpritAttempts, 0, "culprit"),
      neighbourFirstAttempt: helpersM.endedAttempt(sealAttempts, 0, "seal"),
      packOrderWakeUpLosses: mix.lostWakeUpCodes(await invariants.history(app, graph)),
    };
  });
}

describe("MIX-03 dispatch across two seat kinds under stops", () => {
  test("mix_03_the_kill_of_an_isolated_pack_child_leaves_the_thread_durable_waiting_on_its_child_graph", async () => {
    await harness.withScenario("mix03_pack_child_kill", async ({ url, workers }) => {
      const prog = program();
      const dispatchId = "d-kill";
      const worker = workers.start(STOPS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const workerId = await helpersH.liveWorkerId(app, worker.pid);
        const { root, order } = await dispatchAtTheQuote(url, app, dispatchId);

        await ledger.openGate(url, QUOTE_GATE);

        for (const item of DISPATCH_ITEMS) {
          await mix.waitBodyStarts(url, "pack", `${dispatchId}:${item}`, 1);
        }

        const victim = await helpersM.startPid(url, "pack", `${dispatchId}:a`, 1);
        const other = await helpersM.startPid(url, "pack", `${dispatchId}:b`, 1);

        assert.notEqual(victim, other, "two isolated pack bodies ran in one process");
        mix.killChild(worker, victim);
        await mix.waitBodyStarts(url, "pack", `${dispatchId}:a`, 2); // the retry stands at the gate
        await ledger.openGate(url, PACK_GATE);
        await waitForApproval(app, order);
        await approve(app, order, dispatchId);
        const end = await helpersH.waitForEnd(app, root, { bound: harness.STEP_BOUND });

        const { graph, runs } = await packRuns(app, order);

        await checkCompletedDispatch(app, root, order, dispatchId, end);
        await invariants.checkEffectsOnce(url, expectedStopsEffects(dispatchId));
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("quote", dispatchId)]: 1,
          [invariants.pairKey("pack", `${dispatchId}:a`)]: 2,
          [invariants.pairKey("pack", `${dispatchId}:b`)]: 1,
          [invariants.pairKey("seal", dispatchId)]: 1,
          [invariants.pairKey("ship", dispatchId)]: 1,
          [invariants.pairKey("summary", dispatchId)]: 1,
        });

        const runA = runs["a"];

        assert.ok(runA !== undefined, "missing pack a run");
        const attempts = await invariants.attempts(app, runA);

        assert.equal(attempts.length, 2, JSON.stringify(attempts));
        const lost = helpersM.endedAttempt(attempts, 0, "pack a");

        assert.equal(lost.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(lost));

        if (lost.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
          assert.equal(lost.end.code, "ATTEMPT_CRASHED_ITS_CHILD_PROCESS", JSON.stringify(lost));
        }

        assert.ok(invariants.isSameId(lost.worker, workerId), JSON.stringify(lost));
        const runB = runs["b"];

        assert.ok(runB !== undefined, "missing pack b run");
        assert.equal(
          (await invariants.attempts(app, runB)).length,
          1,
          "the other pack lost an attempt",
        );

        for (const run of [root, order, graph] as const) {
          assert.deepEqual(
            mix.lostWakeUpCodes(await invariants.history(app, run)),
            [],
            `a wake-up of ${run.id.toText()} was lost`,
          );
        }
      });
    });
  }, 180_000);

  test("mix_03_a_blocked_shared_loop_costs_only_its_own_child_and_the_thread_durable_goes_on", async () => {
    await harness.withScenario("mix03_blocked_loop_costs", async ({ url, workers }) => {
      const found = await runBlockedDispatchEvent(url, workers, "d-block");
      const culpritEnd = found.culpritFirstAttempt.end;

      assert.equal(culpritEnd.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(found.culpritFirstAttempt));

      if (culpritEnd.kind === "ATTEMPT_ENDED_BY_ENGINE") {
        assert.equal(culpritEnd.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(culpritEnd));
      }

      const neighbourEnd = found.neighbourFirstAttempt.end;

      assert.equal(neighbourEnd.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(found.neighbourFirstAttempt));

      if (neighbourEnd.kind === "ATTEMPT_ENDED_BY_ENGINE") {
        assert.equal(neighbourEnd.code, "NEIGHBOUR_BLOCKED_LOOP", JSON.stringify(neighbourEnd));
      }

      // Whether the wake-up of pack_order was in that child when the worker saw the block depends on timing: if it was,
      // it was lost as a neighbour, once, and the child graph went on.
      for (const code of found.packOrderWakeUpLosses) {
        assert.equal(code, "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP", JSON.stringify(found.packOrderWakeUpLosses));
      }

      assert.ok(found.packOrderWakeUpLosses.length <= 1, JSON.stringify(found.packOrderWakeUpLosses));
    });
  }, 240_000);

  test("mix_03_a_blocked_shared_loop_names_the_culprit_and_the_neighbour", async () => {
    await harness.withScenario("mix03_blocked_loop_names", async ({ url, workers }) => {
      const found = await runBlockedDispatchEvent(url, workers, "d-name");
      const culpritEnd = found.culpritFirstAttempt.end;

      assert.equal(culpritEnd.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(found.culpritFirstAttempt));

      if (culpritEnd.kind === "ATTEMPT_ENDED_BY_ENGINE") {
        assert.equal(culpritEnd.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(culpritEnd));
      }

      const neighbourEnd = found.neighbourFirstAttempt.end;

      assert.equal(neighbourEnd.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(found.neighbourFirstAttempt));

      if (neighbourEnd.kind === "ATTEMPT_ENDED_BY_ENGINE") {
        assert.equal(neighbourEnd.code, "NEIGHBOUR_BLOCKED_LOOP", JSON.stringify(neighbourEnd));
      }
    });
  }, 240_000);
});
