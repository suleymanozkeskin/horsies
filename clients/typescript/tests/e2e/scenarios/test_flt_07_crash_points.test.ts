// Scenario FLT-07: the crash-point sweep on the TypeScript test runtime (the Python `test_faults.py`).
//
// The program of CMP-01 writes a row in a database step right after its reservation and retries a process loss on every
// task. At each crash point the engine dies, a fresh worker takes over, the test drives the clock and the signals, and
// the batch ends with the same report and the effects of the point.
//
// At the database step commit point the armed crash fires inside the wake-up: its body runs again in the replaced
// wake-up and past its commit a second time, while the step row is committed once.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { CrashPoint as CrashPointValues } from "../../../perennial/src/_catalog/catalog.ts";

import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { DB_ROWS_SCHEMA, DB_ROWS_TABLE, program, type Program } from "./programs/sweep.ts";
import {
  Approved,
  PACK_FAILED,
  type Batch,
  type BatchReport,
  type OrderError,
  type OrderIn,
  type Shipment,
} from "./programs/fulfilment.ts";

const IDLE_STEPS = 5_000;
/** The most engine steps of one `run_until_idle`: far above the steps of the program (about 150); a run that needs
 * more is a defect that the call reports as `ItemLimitReached`. */

const DRIVE_ROUNDS = 12;
/** The most rounds of the drive loop (run until idle, send due signals, advance the clock). One crash needs one
 * advance past the death span and one past the retry delay, and the signals need one round: 12 is far above that, so a
 * run that is not ended after 12 rounds is stuck. */

const RECOVERY_ADVANCE = H.Duration.seconds(60);
/** One advance of the test clock between two rounds: above the death span of a worker and the retry delay of a task
 * (1 s) and far below the approval window (1 h). */

const ZERO_WAIT = H.Duration.microseconds(0);

interface Effect {
  readonly workerReplaced: boolean;
  /** Task attempts that a loss code ended: the attempt that was begun or running when the engine died. */
  readonly lostAttempts: number;
  /** Wake-ups of workflow runs that ended WORKER_LOST: the wake-up that was begun when the engine died. */
  readonly lostWakeUps: number;
  /** The caller's `start` committed and its reply was lost: the outcome is `MaybeStarted`. */
  readonly startReplyLost?: boolean;
  /** Starts of the database step body beyond one per order: the step that died before its commit runs again. */
  readonly extraDatabaseSteps: number;
}

/** The program never does the work of the point. A test that arms it gets the defect of an armed fault that never
 * happened, so the sweep leaves it out. */
const NOT_REACHED = "NOT_REACHED";

const EFFECT_OF_POINT: Readonly<Record<H.CrashPoint, Effect | typeof NOT_REACHED>> = {
  // The start of the batch commits; the engine dies before the caller reads the reply.
  AFTER_SEND_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 0, startReplyLost: true, extraDatabaseSteps: 0 },
  // A claim is released and made again; nothing ran.
  AFTER_CLAIM_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 0, extraDatabaseSteps: 0 },
  // An attempt that began and never ran is lost.
  AFTER_BEGIN_COMMIT: { workerReplaced: true, lostAttempts: 1, lostWakeUps: 0, extraDatabaseSteps: 0 },
  // The child process of the body dies: the attempt is lost, the worker lives on.
  CHILD_PROCESS_DIES_IN_BODY: { workerReplaced: false, lostAttempts: 1, lostWakeUps: 0, extraDatabaseSteps: 0 },
  // The body ran; its end was not written: the attempt is lost.
  BEFORE_END_COMMIT: { workerReplaced: true, lostAttempts: 1, lostWakeUps: 0, extraDatabaseSteps: 0 },
  // The end is written: nothing is lost.
  AFTER_END_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 0, extraDatabaseSteps: 0 },
  // A claimed wake-up is released and made again; it never began.
  AFTER_WAKE_UP_CLAIM_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 0, extraDatabaseSteps: 0 },
  // A wake-up that began dies: it ends WORKER_LOST.
  AFTER_WAKE_UP_BEGIN_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 1, extraDatabaseSteps: 0 },
  // The child process of a wake-up dies: the wake-up ends as a crash of its run, and the worker lives on.
  CHILD_PROCESS_DIES_IN_WAKE_UP: { workerReplaced: false, lostAttempts: 0, lostWakeUps: 0, extraDatabaseSteps: 0 },
  BEFORE_WAKE_UP_SLICE_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 1, extraDatabaseSteps: 0 },
  // The slice and its wake-up end are written: nothing is lost.
  AFTER_WAKE_UP_SLICE_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 0, extraDatabaseSteps: 0 },
  // The frontier of a wake-up is written; its wake-up did not end.
  AFTER_FRONTIER_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 1, extraDatabaseSteps: 0 },
  // The database step dies before its commit: its wake-up is lost, the body runs again, and its row is committed once.
  BEFORE_DATABASE_STEP_COMMIT: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 1, extraDatabaseSteps: 1 },
  // No run of the program is quarantined, calls another run, or starts a new segment.
  AFTER_QUARANTINE_COMMIT: NOT_REACHED,
  AFTER_RECORDED_CALL_COMMIT: NOT_REACHED,
  AFTER_SEGMENT_COMMIT: NOT_REACHED,
  // The end of a run is written; the engine dies before it tells anyone: the end stands.
  AFTER_RUN_END_BEFORE_NOTICE: { workerReplaced: true, lostAttempts: 0, lostWakeUps: 0, extraDatabaseSteps: 0 },
};

const APPROVER = "ops";

const BATCH: Batch = {
  batchId: "b1",
  orders: [
    { orderId: "o1", items: ["a", "b", "c"], damagedItem: undefined },
    { orderId: "o2", items: ["d", "e"], damagedItem: undefined },
    { orderId: "o3", items: ["f", "g", "h"], damagedItem: "g" },
  ],
};

const EXPECTED_REPORT: BatchReport = { batchId: "b1", shipped: ["o1", "o2"], failed: [["o3", "PACK_FAILED"]] };

const EXPECTED_EFFECTS: Readonly<Record<string, ReadonlySet<string>>> = {
  price: new Set(["b1"]),
  reserve: new Set(["o1", "o2", "o3"]),
  pack: new Set(["o1:a", "o1:b", "o1:c", "o2:d", "o2:e", "o3:f", "o3:h"]),
  seal: new Set(["o1", "o2"]),
  ship: new Set(["o1", "o2"]),
  summary: new Set(["b1"]),
};

const NORMAL_STARTS_ENTRIES: readonly (readonly [string, string, number])[] = [
  ["price", "b1", 2],
  ["reserve", "o1", 1],
  ["reserve", "o2", 1],
  ["reserve", "o3", 1],
  ["dbstep", "o1", 1],
  ["dbstep", "o2", 1],
  ["dbstep", "o3", 1],
  ["pack", "o1:a", 1],
  ["pack", "o1:b", 1],
  ["pack", "o1:c", 1],
  ["pack", "o2:d", 1],
  ["pack", "o2:e", 1],
  ["pack", "o3:f", 1],
  ["pack", "o3:g", 1],
  ["pack", "o3:h", 1],
  ["seal", "o1", 1],
  ["seal", "o2", 1],
  ["ship", "o1", 1],
  ["ship", "o2", 1],
  ["summary", "b1", 1],
];

function normalStarts(): Record<string, number> {
  const record: Record<string, number> = {};

  for (const [body, key, count] of NORMAL_STARTS_ENTRIES) {
    record[invariants.pairKey(body, key)] = count;
  }

  return record;
}

const ORDER_STEP_RESERVE = 1;
const ORDER_STEP_PACK_CHILD = 3;
const ORDER_STEP_SHIP = 5;

interface LabeledRun {
  readonly body: string;
  readonly key: string;
  readonly run: invariants.AnyTaskRunRef;
}

function pairLabel(body: string, key: string, separator = ":"): string {
  return `${body}${separator}${key}`;
}

async function orderRef(
  app: H.Perennial,
  prog: Program,
  root: H.GraphRunRef<Batch, BatchReport>,
  orderId: string,
): Promise<H.DurableRunRef<OrderIn, Shipment, OrderError> | undefined> {
  const runId = await invariants.stepRunId(app, root, `order_${orderId}`, prog.fulfilOrder);

  return runId === undefined ? undefined : prog.fulfilOrder.ref(runId as H.WorkflowRunId);
}

function requireOrder(
  app: H.Perennial,
  prog: Program,
  root: H.GraphRunRef<Batch, BatchReport>,
  orderId: string,
): Promise<H.DurableRunRef<OrderIn, Shipment, OrderError>> {
  return orderRef(app, prog, root, orderId).then((ref) => {
    // guarantee: P8-11
    assert.ok(ref !== undefined, `order ${orderId} made no run`);

    if (ref === undefined) {
      throw new Error(`order ${orderId} made no run`);
    }

    return ref;
  });
}

async function drive(
  rt: H.TestRuntime,
  prog: Program,
  root: H.GraphRunRef<Batch, BatchReport>,
): Promise<invariants.WaitLike> {
  /** Run the engine until idle, send each sound order its approval once its run exists, and advance the clock past
   * the death span, until the batch ends. Gives the end of the batch. */
  const signaled = new Set<string>();

  for (let round = 0; round < DRIVE_ROUNDS; round += 1) {
    const idle = await rt.runUntilIdle({ maxItems: IDLE_STEPS });

    // guarantee: D04p
    assert.equal(idle.kind, "OK", JSON.stringify(idle));

    for (const order of BATCH.orders) {
      if (order.damagedItem !== undefined || signaled.has(order.orderId)) {
        continue;
      }

      const ref = await orderRef(rt.app, prog, root, order.orderId);

      if (ref === undefined) {
        continue;
      }

      const sent = await rt.app.signal(ref, Approved, { approver: APPROVER }, { matchKey: order.orderId });

      // guarantee: D56p
      assert.equal(sent.kind, "SIGNALED", `signal to ${order.orderId}: ${JSON.stringify(sent)}`);
      signaled.add(order.orderId);
    }

    const end = await invariants.waitWorkflow(rt.app, root, ZERO_WAIT);

    if (end.kind !== "STILL_OPEN") {
      return end;
    }

    const advanced = await rt.clock.advance(RECOVERY_ADVANCE);

    // guarantee: W8
    assert.equal(advanced.kind, "OK", JSON.stringify(advanced));
  }

  assert.fail(`the batch is not ended after ${String(DRIVE_ROUNDS)} rounds`);
  throw new Error("unreachable");
}

async function taskRunsOf(
  app: H.Perennial,
  prog: Program,
  root: H.GraphRunRef<Batch, BatchReport>,
): Promise<LabeledRun[]> {
  /** The task run of every body of the program, by `<body>:<key>`. */
  const runs: LabeledRun[] = [];

  async function addTask(label: { readonly body: string; readonly key: string }, runId: H.TaskRunId | H.WorkflowRunId | undefined, definition: { ref(id: never): invariants.AnyTaskRunRef }): Promise<void> {
    // guarantee: RR1
    assert.ok(runId !== undefined, `${pairLabel(label.body, label.key)}: no run`);

    if (runId === undefined) {
      throw new Error(`${pairLabel(label.body, label.key)}: no run`);
    }

    runs.push({ body: label.body, key: label.key, run: definition.ref(runId as never) });
  }

  await addTask(
    { body: "price", key: "b1" },
    await invariants.stepRunId(app, root, "price", prog.priceBatch),
    prog.priceBatch,
  );
  await addTask(
    { body: "summary", key: "b1" },
    await invariants.stepRunId(app, root, "report", prog.summarize),
    prog.summarize,
  );

  for (const order of BATCH.orders) {
    const ref = await requireOrder(app, prog, root, order.orderId);

    await addTask(
      { body: "reserve", key: order.orderId },
      await invariants.stepRunId(app, ref, ORDER_STEP_RESERVE, prog.reserveStock),
      prog.reserveStock,
    );
    const graphId = await invariants.stepRunId(app, ref, ORDER_STEP_PACK_CHILD, prog.packOrder);

    assert.ok(graphId !== undefined, `order ${order.orderId}: no pack graph run`);

    if (graphId === undefined) {
      throw new Error(`order ${order.orderId}: no pack graph run`);
    }

    const graph = prog.packOrder.ref(graphId as H.WorkflowRunId);

    for (const item of order.items) {
      await addTask(
        { body: "pack", key: `${order.orderId}:${item}` },
        await invariants.stepRunId(app, graph, `pack_${item}`, prog.packItem),
        prog.packItem,
      );
    }

    if (order.damagedItem === undefined) {
      await addTask(
        { body: "seal", key: order.orderId },
        await invariants.stepRunId(app, graph, "seal", prog.sealBox),
        prog.sealBox,
      );
      await addTask(
        { body: "ship", key: order.orderId },
        await invariants.stepRunId(app, ref, ORDER_STEP_SHIP, prog.shipOrder),
        prog.shipOrder,
      );
    }
  }

  return runs;
}

async function countLostAttempts(
  app: H.Perennial,
  runs: readonly LabeledRun[],
  options: { readonly expectedCode: H.BuiltInCode; readonly expectedEndedBy: H.EndedBy },
): Promise<{ readonly lost: number; readonly lostByLabel: Map<string, Set<number>> }> {
  /** history_matches_effects: every attempt before the last of a run ended by the exact expected loss code and
   * ended_by (or is the declared pricing error of attempt 1); the last attempt completed (or is the damaged item's
   * declared error). Gives the number of attempts that a loss ended and the lost attempt numbers by `<body>:<key>`. */
  let lost = 0;
  const lostByLabel = new Map<string, Set<number>>();

  for (const labeled of runs) {
    const label = pairLabel(labeled.body, labeled.key);
    const facts = await invariants.attempts(app, labeled.run);

    for (const attempt of facts) {
      assert.equal(attempt.kind, "ENDED", `${label}: ${JSON.stringify(facts)}`);
    }

    const ended = facts as H.AttemptEnded[];

    for (const attempt of ended.slice(0, -1)) {
      const end = attempt.end;

      if (end.kind === "ATTEMPT_FAILED") {
        assert.ok(label === "price:b1" && attempt.number === 1, `${label}: attempt ${String(attempt.number)} failed before the last`);
      } else {
        assert.equal(end.kind, "ATTEMPT_ENDED_BY_ENGINE", `${label}: ${JSON.stringify(attempt)}`);

        if (end.kind !== "ATTEMPT_ENDED_BY_ENGINE") {
          throw new Error(`${label}: ${JSON.stringify(attempt)}`);
        }

        assert.equal(end.code, options.expectedCode, `${label}: ${JSON.stringify(attempt)}`);
        assert.equal(end.endedBy, options.expectedEndedBy, `${label}: ${JSON.stringify(attempt)}`);
        lost += 1;
        const mapKey = invariants.pairKey(labeled.body, labeled.key);
        const numbers = lostByLabel.get(mapKey) ?? new Set<number>();

        numbers.add(attempt.number);
        lostByLabel.set(mapKey, numbers);
      }
    }

    const lastFact = ended[ended.length - 1];

    assert.ok(lastFact !== undefined, `${label}: no attempt`);

    if (lastFact === undefined) {
      throw new Error(`${label}: no attempt`);
    }

    const last = lastFact.end;

    if (label === "pack:o3:g") {
      assert.equal(last.kind, "ATTEMPT_FAILED", `${label}: ${JSON.stringify(lastFact)}`);
    } else {
      assert.equal(last.kind, "ATTEMPT_COMPLETED", `${label}: ${JSON.stringify(lastFact)}`);
    }
  }

  return { lost, lostByLabel };
}

async function dbRows(url: string): Promise<Readonly<Record<string, number>>> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const picked = await client.query(`SELECT key, count(*)::int AS count FROM ${DB_ROWS_TABLE} GROUP BY key`);
    const rows: Record<string, number> = {};

    for (const row of picked.rows) {
      rows[String(row.key)] = Number(row.count);
    }

    return rows;
  } finally {
    await client.end();
  }
}

async function liveWorkerIds(app: H.Perennial): Promise<H.WorkerId[]> {
  const health = await app.ops.health();

  assert.equal(health.kind, "FOUND", JSON.stringify(health));

  if (health.kind !== "FOUND") {
    throw new Error(JSON.stringify(health));
  }

  return health.value.workers.filter((worker) => worker.state === "LIVE").map((worker) => worker.id);
}

function sameWorkerList(left: readonly H.WorkerId[], right: readonly H.WorkerId[]): boolean {
  return invariants.sameIdSet(left, right);
}

async function workflowRunsOf(
  app: H.Perennial,
  prog: Program,
  root: H.GraphRunRef<Batch, BatchReport>,
): Promise<invariants.AnyWorkflowRunRef[]> {
  /** The batch, each order, and each order's child graph. */
  const runs: invariants.AnyWorkflowRunRef[] = [root];

  for (const order of BATCH.orders) {
    const ref = await requireOrder(app, prog, root, order.orderId);

    runs.push(ref);
    const graphId = await invariants.stepRunId(app, ref, ORDER_STEP_PACK_CHILD, prog.packOrder);

    assert.ok(graphId !== undefined, `order ${order.orderId}: no pack graph run`);

    if (graphId === undefined) {
      throw new Error(`order ${order.orderId}: no pack graph run`);
    }

    runs.push(prog.packOrder.ref(graphId as H.WorkflowRunId));
  }

  return runs;
}

async function runPoint(point: H.CrashPoint, effect: Effect): Promise<void> {
  const prog = program();

  await harness.withScenario(`flt07_${point.toLowerCase()}`, async ({ url }) => {
    const previous = process.env["DATABASE_URL"];

    process.env["DATABASE_URL"] = url;
    const schemaClient = new Client({ connectionString: url });

    await schemaClient.connect();
    await schemaClient.query(DB_ROWS_SCHEMA);
    await schemaClient.end();

    const created = await H.TestRuntime.create(prog.definitions, { url });

    assert.equal(created.kind, "OK", JSON.stringify(created));

    if (created.kind !== "OK") {
      throw new Error(JSON.stringify(created));
    }

    const rt = created.value;

    try {
      const workersBefore = await liveWorkerIds(rt.app);

      rt.crashAt(point);
      const started = await rt.app.start(prog.fulfilBatch, BATCH);
      let root: H.GraphRunRef<Batch, BatchReport>;

      if (started.kind === "STARTED") {
        assert.ok(!(effect.startReplyLost === true), `${point}: the reply of the start was not lost: ${JSON.stringify(started)}`);
        root = started.run;
      } else if (started.kind === "MAYBE_STARTED") {
        assert.equal(started.reason.kind, "LOST_REPLY", `${point}: the reply of the start was lost: ${JSON.stringify(started)}`);
        assert.ok(effect.startReplyLost === true, `${point}: the reply of the start was lost: ${JSON.stringify(started)}`);
        root = started.run;
      } else {
        assert.fail(`${point}: start answered ${JSON.stringify(started)}`);
        throw new Error(`${point}: start answered ${JSON.stringify(started)}`);
      }

      const end = await drive(rt, prog, root);
      const workersAfter = await liveWorkerIds(rt.app);

      // outcome_everywhere: the batch and each order read their specified end on every surface.
      assert.deepEqual(end, { kind: "COMPLETED", value: EXPECTED_REPORT }, JSON.stringify(end));
      await invariants.checkWorkflowEnd(rt.app, root, "COMPLETED", end);

      for (const orderId of ["o1", "o2"] as const) {
        const ref = await requireOrder(rt.app, prog, root, orderId);

        await invariants.checkWorkflowEnd(
          rt.app,
          ref,
          "COMPLETED",
          { kind: "COMPLETED", value: { orderId, approver: APPROVER } },
        );
      }

      const o3 = await requireOrder(rt.app, prog, root, "o3");

      await invariants.checkWorkflowEnd(rt.app, o3, "FAILED", { kind: PACK_FAILED, orderId: "o3" });

      // The crash fired where the point says: a fresh worker took over (or the child process died).
      const replaced = !sameWorkerList(workersAfter, workersBefore);

      assert.equal(replaced, effect.workerReplaced, `${point}: worker replaced ${String(replaced)}, expected ${String(effect.workerReplaced)}`);

      // history_matches_effects: the attempts that a loss ended.
      const runs = await taskRunsOf(rt.app, prog, root);

      const expectedLossCode: H.BuiltInCode = effect.workerReplaced
        ? "ATTEMPT_LOST_WITH_WORKER"
        : "ATTEMPT_CRASHED_ITS_CHILD_PROCESS";

      const expectedEndedBy: H.EndedBy = effect.workerReplaced ? "RECOVERY" : "WORKER";

      const { lost, lostByLabel } = await countLostAttempts(rt.app, runs, {
        expectedCode: expectedLossCode,
        expectedEndedBy,
      });

      assert.equal(lost, effect.lostAttempts, `${point}: ${String(lost)} lost attempts, expected ${String(effect.lostAttempts)}`);

      // effects_once, bodies_bounded: the specified effects once; each repeated effect and each extra body start
      // belongs to a lost attempt of its own key.
      const repeats = await invariants.checkEffectsOnceAfterCrash(url, EXPECTED_EFFECTS, { lostByLabel });

      const extra = await invariants.checkBodyStartsAfterCrash(url, normalStarts(), {
        lostByLabel,
        mayStartFewer: new Set([invariants.pairKey("price", "b1")]),
        fixedAttemptBodies: new Set(["dbstep"]),
      });

      const dbCounts = new Map<string, number>();

      for (const start of await ledger.bodyStarts(url, "dbstep")) {
        dbCounts.set(start.key, (dbCounts.get(start.key) ?? 0) + 1);
      }

      let dbExtra = 0;

      for (const count of dbCounts.values()) {
        dbExtra += count - 1;
      }

      assert.equal(dbExtra, effect.extraDatabaseSteps, `${point}: ${String(dbExtra)} extra database step starts, expected ${String(effect.extraDatabaseSteps)}`);
      assert.ok(repeats <= extra, `${String(repeats)} repeated effects but ${String(extra)} extra body starts`);

      // The workers of the lost attempts.
      assert.ok(
        extra - dbExtra <= lost,
        `${String(extra - dbExtra)} extra task body starts but ${String(lost)} lost attempts`,
      );

      for (const labeled of runs) {
        const facts = await invariants.attempts(rt.app, labeled.run);
        const label = pairLabel(labeled.body, labeled.key);

        for (const attempt of facts.slice(0, -1)) {
          assert.equal(attempt.kind, "ENDED", `${label}: ${JSON.stringify(attempt)}`);

          if (attempt.kind !== "ENDED") {
            continue;
          }

          if (attempt.end.kind === "ATTEMPT_FAILED") {
            continue;
          }

          if (effect.workerReplaced) {
            assert.ok(
              workersBefore.some((worker) => invariants.isSameId(attempt.worker, worker))
                && !workersAfter.some((worker) => invariants.isSameId(attempt.worker, worker)),
              `${point}: ${label} lost on worker ${attempt.worker.toText()}, before ${JSON.stringify(workersBefore)}, after ${JSON.stringify(workersAfter)}`,
            );
          } else {
            assert.ok(
              workersAfter.some((worker) => invariants.isSameId(attempt.worker, worker)),
              `${point}: ${label} lost on worker ${attempt.worker.toText()}, live ${JSON.stringify(workersAfter)}`,
            );
          }
        }
      }

      // Each extra body start belongs to the exact task run key and attempt whose earlier attempt a loss ended at
      // this crash point; a retry after a lost body start starts that same key; a missing price start is attempt 1.
      const starts = await ledger.bodyStarts(url);

      for (const labeled of runs) {
        const label = pairLabel(labeled.body, labeled.key);
        const facts = await invariants.attempts(rt.app, labeled.run);
        const attemptNumbers = new Set(facts.map((attempt) => attempt.number));
        const startsHere = starts.filter((start) => start.body === labeled.body && start.key === labeled.key);

        if (labeled.body === "dbstep") {
          // A database step body has no attempt facts: every start carries the fixed attempt 0, and the count of its
          // extra starts is checked by the database step count above.
          continue;
        }

        assert.equal(
          new Set(startsHere.map((start) => start.attempt)).size,
          startsHere.length,
          `${point}: ${label} started twice in one attempt: ${JSON.stringify(startsHere)}`,
        );
        assert.ok(
          startsHere.every((start) => attemptNumbers.has(start.attempt)),
          `${point}: ${label} start attempt not in attempts: ${JSON.stringify(startsHere)}`,
        );

        const lostHere = lostByLabel.get(invariants.pairKey(labeled.body, labeled.key)) ?? new Set<number>();

        for (const lostNumber of lostHere) {
          if (startsHere.some((start) => start.attempt === lostNumber)) {
            assert.ok(
              startsHere.some((start) => start.attempt === lostNumber + 1),
              `${point}: ${label} attempt ${String(lostNumber)} started its body and was lost, but attempt ${String(lostNumber + 1)} has no body start: ${JSON.stringify(startsHere)}`,
            );
          }
        }

        const normal = normalStarts()[invariants.pairKey(labeled.body, labeled.key)];

        assert.ok(normal !== undefined, `no normal start count for ${label}`);

        if (normal === undefined) {
          throw new Error(`no normal start count for ${label}`);
        }

        if (startsHere.length < normal) {
          assert.ok(
            invariants.pairKey(labeled.body, labeled.key) === invariants.pairKey("price", "b1")
              && startsHere.length === normal - 1,
            `${point}: ${label} started ${String(startsHere.length)}, expected ${String(normal)}: ${JSON.stringify(startsHere)}`,
          );
          assert.ok(
            startsHere.length === 1 && startsHere[0]?.attempt === 2,
            `${point}: ${label} missing start is attempt 1: ${JSON.stringify(startsHere)}`,
          );
        } else if (startsHere.length > normal) {
          const explained = [...lostHere].filter((num) => startsHere.some((start) => start.attempt === num));

          assert.equal(
            startsHere.length - normal,
            explained.length,
            `${point}: ${label} has ${String(startsHere.length - normal)} extra starts without a lost body attempt: ${JSON.stringify(startsHere)}, lost ${JSON.stringify([...lostHere])}`,
          );
        }
      }

      const firstEffects = new Map<string, ledger.Effect>();

      for (const effectRow of await ledger.effects(url)) {
        firstEffects.set(invariants.pairKey(effectRow.effect, effectRow.key), effectRow);
      }

      for (const repeat of await ledger.repeats(url)) {
        const label = pairLabel(repeat.effect, repeat.key);
        const lostHere = lostByLabel.get(invariants.pairKey(repeat.effect, repeat.key)) ?? new Set<number>();

        assert.ok(
          lostHere.has(repeat.attempt - 1),
          `${point}: repeat of ${label} in attempt ${String(repeat.attempt)} does not repeat a lost attempt`,
        );
        const original = firstEffects.get(invariants.pairKey(repeat.effect, repeat.key));

        assert.ok(original !== undefined, `${point}: repeat of ${label} has no first apply`);

        if (original !== undefined) {
          assert.equal(
            original.attempt,
            repeat.attempt - 1,
            `${point}: repeat of ${label} in attempt ${String(repeat.attempt)}, first apply in attempt ${String(original.attempt)}`,
          );
        }
      }

      // The wake-ups that WORKER_LOST ended, and the ones whose child process died on a worker that lives on.
      let lostWakeUps = 0;
      let crashedWakeUps = 0;

      for (const run of await workflowRunsOf(rt.app, prog, root)) {
        const wakeUps = invariants.eventsOf(await invariants.history(rt.app, run), "WAKE_UP_ENDED_EVENT");

        for (const event of wakeUps) {
          if (!invariants.WAKE_UP_LOSS_CODES.has(event.endedHow)) {
            continue;
          }

          if (point === "CHILD_PROCESS_DIES_IN_WAKE_UP") {
            assert.equal(event.endedHow, "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS", `${point}: ${JSON.stringify(event)}`);
            assert.ok(
              workersAfter.some((worker) => invariants.isSameId(event.worker, worker)),
              `${point}: the worker ${event.worker.toText()} of the dead child lives on, after ${JSON.stringify(workersAfter)}`,
            );
            crashedWakeUps += 1;
            continue;
          }

          assert.equal(event.endedHow, "WORKER_LOST", `${point}: ${JSON.stringify(event)}`);
          assert.ok(
            workersBefore.some((worker) => invariants.isSameId(event.worker, worker))
              && !workersAfter.some((worker) => invariants.isSameId(event.worker, worker)),
            `${point}: wake-up lost on ${event.worker.toText()}, before ${JSON.stringify(workersBefore)}, after ${JSON.stringify(workersAfter)}`,
          );
          assert.ok(
            event.beganAt.toDate().getTime() <= event.endedAt.toDate().getTime(),
            `${point}: ${JSON.stringify(event)}`,
          );
          lostWakeUps += 1;
        }
      }

      assert.equal(lostWakeUps, effect.lostWakeUps, `${point}: ${String(lostWakeUps)} lost wake-ups, expected ${String(effect.lostWakeUps)}`);
      assert.equal(crashedWakeUps, point === "CHILD_PROCESS_DIES_IN_WAKE_UP" ? 1 : 0, `${point}: ${String(crashedWakeUps)} crashed wake-ups`);

      // The database step committed once for every order.
      assert.deepEqual(await dbRows(url), { o1: 1, o2: 1, o3: 1 }, JSON.stringify(await dbRows(url)));

      // signals_once: each sound order accepted and consumed its one signal; the damaged order got none.
      for (const orderId of ["o1", "o2", "o3"] as const) {
        const ref = await requireOrder(rt.app, prog, root, orderId);
        const events = await invariants.history(rt.app, ref);
        const accepted = invariants.eventsOf(events, "SIGNAL_ACCEPTED_EVENT");
        const consumed = invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT");

        assert.deepEqual(
          [accepted.length, consumed.length],
          orderId === "o3" ? [0, 0] : [1, 1],
          `${orderId}: accepted ${JSON.stringify(accepted)}, consumed ${JSON.stringify(consumed)}`,
        );
      }

      await invariants.checkNoStuckRun(rt.app);
    } finally {
      await rt.close();

      if (previous === undefined) {
        delete process.env["DATABASE_URL"];
      } else {
        process.env["DATABASE_URL"] = previous;
      }
    }
  });
}

describe("FLT-07 crash-point sweep on the test runtime", () => {
  test("flt_07_the_specification_names_every_crash_point", () => {
    assert.deepEqual(
      new Set(Object.values(CrashPointValues)),
      new Set(Object.keys(EFFECT_OF_POINT)),
    );
  });

  const points = Object.values(CrashPointValues);

  for (const point of points) {
    const effect = EFFECT_OF_POINT[point];

    if (effect === NOT_REACHED) {
      continue;
    }

    const name = `flt_07_the_engine_dies_at_each_commit_point_and_the_batch_ends_the_same [${point}]`;

    const body = async (): Promise<void> => {
      await runPoint(point, effect);
    };

    test(name, body, 180_000);
  }
});
