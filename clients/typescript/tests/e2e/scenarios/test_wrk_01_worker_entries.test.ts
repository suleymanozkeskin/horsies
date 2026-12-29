// Scenario WRK-01: one CMP-01 batch program served by every TypeScript worker entry, with interpreter options, on
// every seat kind.
//
// The TypeScript client is async-only: it has the CLI entry (`perennial worker <module>`) and the user-program entry
// (`app.serve()`, `scenario_serve.ts`); it has no blocking entry (`serve_blocking`). Its shared_thread mode is listed,
// not ported: it needs blocking entries and SHARED_THREAD workflow wake-ups, which the TypeScript client refuses. Its
// entries pass runtime flags (`--no-warnings`, `--no-deprecation`), which every task body sees in `process.execArgv`
// (the Python original checks `sys.flags.dev_mode` and `sys.warnoptions` from `-X dev` and `-W default`).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersN from "./helpers_n.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { MODES, type Mode } from "./programs/common.ts";
import {
  Approved,
  PACK_FAILED,
  type Batch,
  type BatchReport,
  type OrderError,
  type OrderIn,
  type PackIn,
  type Packed,
  type Shipment,
} from "./programs/fulfilment.ts";
import { ISOLATED_PROCESSES, program, type Program } from "./programs/worker_batch.ts";
import { program as workerOptionsProbe } from "./programs/worker_options_probe.ts";

const ENTRY_PARAMS: readonly harness.WorkerEntry[] = ["CLI", "SERVE_ASYNC"];

const OPTION_PARAMS: readonly (readonly [string, readonly string[]])[] = [
  ["plain", []],
  ["options", helpersN.INTERPRETER_OPTION_FLAGS],
];

const BATCH: Batch = {
  batchId: "b1",
  orders: [
    { orderId: "o1", items: ["a", "b", "c"], damagedItem: undefined },
    { orderId: "o2", items: ["d", "e"], damagedItem: undefined },
    { orderId: "o3", items: ["f", "g", "h"], damagedItem: "g" },
  ],
};

const APPROVER = "ops";
const WORKER_CHILD_PROCESSES = ISOLATED_PROCESSES + 1;

/** Configured child processes of the TypeScript worker profile: isolated processes and one shared async process (the
 * port runs the isolated and shared_async modes; its shared_thread mode is listed, not ported). */
const WORKER_SEATS = { isolated: ISOLATED_PROCESSES, sharedAsync: 8, sharedThread: 0 };

/** Seats of the worker profile of the two ported modes: isolated and shared async. */
const ZERO_WAIT = H.Duration.microseconds(0);

function expectedReport(batch: Batch): BatchReport {
  /** The specification of CMP-01: a damaged item fails PACK_FAILED; every other order ships. */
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

function expectedBodyStarts(batch: Batch): readonly invariants.ExpectedBodyStart[] {
  const sound = batch.orders.filter((order) => order.damagedItem === undefined);

  const starts: invariants.ExpectedBodyStart[] = [
    { body: "price", key: batch.batchId, count: 2 },
    { body: "summary", key: batch.batchId, count: 1 },
  ];

  for (const order of batch.orders) {
    starts.push({ body: "reserve", key: order.orderId, count: 1 });

    for (const item of order.items) {
      starts.push({ body: "pack", key: `${order.orderId}:${item}`, count: 1 });
    }
  }

  for (const order of sound) {
    starts.push({ body: "seal", key: order.orderId, count: 1 });
    starts.push({ body: "ship", key: order.orderId, count: 1 });
  }

  return starts;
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
      { bound: harness.STEP_BOUND, what: `the run of node ${node}` },
    );

    found.set(order.orderId, prog.fulfilOrder.ref(runId as H.WorkflowRunId));
  }

  return found;
}

function locatorFor(mode: Mode): string {
  return `worker_batch:${mode}`;
}

function isEndJoinNotMet(outcome: unknown): boolean {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string } };

  return value.kind === "NOT_COMPLETED" && value.reason?.kind === "END_JOIN_NOT_MET";
}

function taskRunRef<T>(definition: { ref(id: H.TaskRunId): T }, runId: H.TaskRunId | H.WorkflowRunId | undefined, subject: string): T {
  // guarantee: X13
  assert.ok(runId !== undefined, subject);

  if (runId === undefined) {
    throw new Error(subject);
  }

  return definition.ref(runId as H.TaskRunId);
}

function countsOf(facts: readonly helpersN.ProcessFact[]): Record<string, number> {
  const counted: Record<string, number> = {};

  for (const fact of facts) {
    const label = invariants.pairKey(fact.body, fact.key);

    counted[label] = (counted[label] ?? 0) + 1;
  }

  return counted;
}

function sortedRecord(record: Readonly<Record<string, number>>): Record<string, number> {
  return Object.fromEntries(Object.entries(record).sort(([left], [right]) => left.localeCompare(right)));
}

function expectedCountRecord(starts: readonly invariants.ExpectedBodyStart[]): Record<string, number> {
  const wanted: Record<string, number> = {};

  for (const start of starts) {
    wanted[invariants.pairKey(start.body, start.key)] = start.count;
  }

  return wanted;
}

async function runWorkerCase(
  scenario: harness.Scenario,
  mode: Mode,
  entry: harness.WorkerEntry,
  interpreterOptions: readonly string[],
): Promise<void> {
  const { url, workers } = scenario;
  const prog = program(mode);
  const locator = locatorFor(mode);

  await helpersN.installProcessTable(url);

  const worker = workers.start(locator, {
    name: `${entry.toLowerCase()}-${mode}`,
    entry,
    interpreterOptions,
  });

  await harness.openApp(prog.definitions, url, async (app) => {
    const workerId = await helpersH.liveWorkerId(app, worker.pid);

    // The first snapshot of a worker declares its seats before any child process runs.
    const facts = await harness.waitUntil(
      async () => {
        const health = await app.ops.health();

        // guarantee: L14
        assert.equal(health.kind, "FOUND", JSON.stringify(health));

        if (health.kind !== "FOUND") {
          return undefined;
        }

        const live = harness.liveWorkerFacts(health.value).filter((candidate) => candidate.state === "LIVE");

        // guarantee: D62p
        assert.equal(live.length, 1, JSON.stringify(health));

        const found = live[0];

        return found !== undefined && found.childProcessCount === WORKER_CHILD_PROCESSES ? found : undefined;
      },
      {
        bound: harness.WORKER_BOOT_BOUND,
        what: `the live worker of pid ${String(worker.pid)} reporting ${String(WORKER_CHILD_PROCESSES)} child processes`,
      },
    );

    // guarantee: D64p
    assert.equal(facts.pid, worker.pid, JSON.stringify(facts));
    assert.ok(invariants.isSameId(facts.id, workerId), JSON.stringify(facts));
    assert.equal(facts.profile, `wrk01-${mode}`, JSON.stringify(facts));
    assert.deepEqual(
      [facts.seatsIsolated, facts.seatsSharedAsync, facts.seatsSharedThread],
      [WORKER_SEATS.isolated, WORKER_SEATS.sharedAsync, WORKER_SEATS.sharedThread],
      JSON.stringify(facts),
    );
    assert.equal(facts.childProcessCount, WORKER_CHILD_PROCESSES, JSON.stringify(facts));
    const directChildren = await helpersN.directChildPids(worker.pid);

    assert.equal(directChildren.size, WORKER_CHILD_PROCESSES, JSON.stringify([...directChildren]));

    const started = await harness.whenRangeOpen(() => app.start(prog.fulfilBatch, BATCH));

    assert.equal(started.kind, "STARTED", JSON.stringify(started));

    if (started.kind !== "STARTED") {
      throw new Error(JSON.stringify(started));
    }

    const root = started.run;
    const orders = await orderRuns(app, prog, root);

    for (const orderId of ["o1", "o2"] as const) {
      const order = helpersH.must(orders.get(orderId), `missing order ${orderId}`);

      await helpers.waitForOpenStep(app, order, "WAIT_FOR_FIRST", { what: `order ${orderId} waiting for approval` });
      const sent = await app.signal(order, Approved, { approver: APPROVER }, { matchKey: orderId });

      assert.equal(sent.kind, "SIGNALED", `signal to ${orderId}: ${JSON.stringify(sent)}`);
    }

    const end = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

    assert.deepEqual(end, { kind: "COMPLETED", value: expectedReport(BATCH) }, JSON.stringify(end));
    await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

    const orderEnds = new Map<string, unknown>();

    for (const orderId of ["o1", "o2"] as const) {
      const order = helpersH.must(orders.get(orderId), `missing order ${orderId}`);
      const expected = { kind: "COMPLETED", value: { orderId, approver: APPROVER } };
      const orderEnd = await helpers.waitForEnd(app, order, { bound: harness.STEP_BOUND });

      assert.deepEqual(orderEnd, expected, `${orderId}: ${JSON.stringify(orderEnd)}`);
      await invariants.checkWorkflowEnd(app, order, "COMPLETED", orderEnd);
      const node = await app.step(root, `order_${orderId}`, prog.fulfilOrder);

      assert.equal(node.kind, "FOUND", JSON.stringify(node));

      if (node.kind === "FOUND") {
        assert.deepEqual(node.value.outcome, expected, JSON.stringify(node));
      }

      orderEnds.set(orderId, orderEnd);
    }

    const failed = { kind: PACK_FAILED, orderId: "o3" };
    const o3 = helpersH.must(orders.get("o3"), "missing order o3");
    const o3End = await helpers.waitForEnd(app, o3, { bound: harness.STEP_BOUND });

    assert.deepEqual(o3End, failed, JSON.stringify(o3End));
    await invariants.checkWorkflowEnd(app, o3, "FAILED", o3End);
    const o3Node = await app.step(root, "order_o3", prog.fulfilOrder);

    assert.equal(o3Node.kind, "FOUND", JSON.stringify(o3Node));

    if (o3Node.kind === "FOUND") {
      assert.deepEqual(o3Node.value.outcome, failed, JSON.stringify(o3Node));
    }

    orderEnds.set("o3", o3End);

    const childGraphs = new Map<string, H.GraphRunRef<PackIn, Packed>>();

    for (const order of BATCH.orders) {
      const orderRun = helpersH.must(orders.get(order.orderId), `missing order ${order.orderId}`);
      const graphId = await invariants.stepRunId(app, orderRun, 2, prog.packOrder);

      assert.ok(graphId !== undefined, `${order.orderId} made no child graph`);

      if (graphId === undefined) {
        throw new Error(`${order.orderId} made no child graph`);
      }

      const graph = prog.packOrder.ref(graphId as H.WorkflowRunId);

      childGraphs.set(order.orderId, graph);

      if (order.damagedItem === undefined) {
        const graphEnd = await helpers.waitForEnd(app, graph, { bound: ZERO_WAIT });

        const expected = {
          kind: "COMPLETED",
          value: { orderId: order.orderId, items: [...order.items] },
        };

        assert.deepEqual(graphEnd, expected, `${order.orderId}: ${JSON.stringify(graphEnd)}`);
        await invariants.checkWorkflowEnd(app, graph, "COMPLETED", graphEnd);
      } else {
        const graphEnd = await invariants.waitWorkflow(app, graph, ZERO_WAIT);

        assert.equal(isEndJoinNotMet(graphEnd), true, `${order.orderId}: ${JSON.stringify(graphEnd)}`);
        await invariants.checkEndReads(app, graph, "FAILED", isEndJoinNotMet, {
          subject: `${order.orderId} pack_order`,
        });
      }
    }

    const outcomes: (readonly [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown])[] = [[root, end]];

    for (const [orderId, orderEnd] of orderEnds) {
      outcomes.push([helpersH.must(orders.get(orderId), `missing order ${orderId}`), orderEnd] as const);
    }

    for (const order of BATCH.orders) {
      const graph = helpersH.must(childGraphs.get(order.orderId), `missing graph ${order.orderId}`);

      outcomes.push([graph, await invariants.waitWorkflow(app, graph, ZERO_WAIT)] as const);
    }

    await helpers.checkFreshAppReads(prog.definitions, url, outcomes);
    await invariants.checkEffectsOnce(url, expectedEffects(BATCH));
    await invariants.checkBodyStarts(url, expectedBodyStarts(BATCH));

    // history_matches_effects: every task run, by body and key.
    const taskRuns: helpers.ExpectedAttemptRun[] = [];
    const priceId = await invariants.stepRunId(app, root, "price", prog.priceBatch);

    taskRuns.push({
      body: "price",
      key: BATCH.batchId,
      run: taskRunRef(prog.priceBatch, priceId, "price made no run"),
    });
    const summaryId = await invariants.stepRunId(app, root, "report", prog.summarize);

    taskRuns.push({
      body: "summary",
      key: BATCH.batchId,
      run: taskRunRef(prog.summarize, summaryId, "report made no run"),
    });

    for (const order of BATCH.orders) {
      const orderRun = helpersH.must(orders.get(order.orderId), `missing order ${order.orderId}`);
      const reserveId = await invariants.stepRunId(app, orderRun, 1, prog.reserveStock);

      taskRuns.push({
        body: "reserve",
        key: order.orderId,
        run: taskRunRef(prog.reserveStock, reserveId, `${order.orderId} reserve made no run`),
      });
      const graph = helpersH.must(childGraphs.get(order.orderId), `missing graph ${order.orderId}`);

      for (const item of order.items) {
        const packId = await invariants.stepRunId(app, graph, `pack_${item}`, prog.packItem);

        taskRuns.push({
          body: "pack",
          key: `${order.orderId}:${item}`,
          run: taskRunRef(prog.packItem, packId, `${order.orderId}:${item} pack made no run`),
        });
      }

      if (order.damagedItem === undefined) {
        const sealId = await invariants.stepRunId(app, graph, "seal", prog.sealBox);

        taskRuns.push({
          body: "seal",
          key: order.orderId,
          run: taskRunRef(prog.sealBox, sealId, `${order.orderId} seal made no run`),
        });
        const shipId = await invariants.stepRunId(app, orderRun, 4, prog.shipOrder);

        taskRuns.push({
          body: "ship",
          key: order.orderId,
          run: taskRunRef(prog.shipOrder, shipId, `${order.orderId} ship made no run`),
        });
      }
    }

    await helpers.checkAttemptsMatchLedger(app, url, taskRuns);

    // signals_once, lineage and no_stuck_run.
    await invariants.checkSignalsOnce(
      app,
      helpersH.must(orders.get("o1"), "missing o1"),
      [["DELIVERED", invariants.SignalResolution.CONSUMED]],
    );
    await invariants.checkSignalsOnce(
      app,
      helpersH.must(orders.get("o2"), "missing o2"),
      [["DELIVERED", invariants.SignalResolution.CONSUMED]],
    );
    await invariants.checkSignalsOnce(app, helpersH.must(orders.get("o3"), "missing o3"), []);
    await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });

    for (const order of BATCH.orders) {
      const orderRun = helpersH.must(orders.get(order.orderId), `missing order ${order.orderId}`);
      const node = await app.step(root, `order_${order.orderId}`, prog.fulfilOrder);

      assert.equal(node.kind, "FOUND", JSON.stringify(node));

      if (node.kind === "FOUND") {
        await invariants.checkOrigin(app, orderRun, {
          kind: "SENT_BY_RUN",
          runId: root.id,
          step: node.value.facts.number,
        });
      }

      await invariants.checkOrigin(app, helpersH.must(childGraphs.get(order.orderId), `missing graph ${order.orderId}`), {
        kind: "SENT_BY_RUN",
        runId: orderRun.id,
        step: 2,
      });
    }

    await invariants.checkNoStuckRun(app);

    // Every task body ran in a direct child of the worker, and saw the interpreter options of the entry.
    const processFacts = await helpersN.processFacts(url);
    const expected = expectedBodyStarts(BATCH);

    assert.deepEqual(
      sortedRecord(countsOf(processFacts)),
      sortedRecord(expectedCountRecord(expected)),
      JSON.stringify([countsOf(processFacts), expectedCountRecord(expected)]),
    );
    const expectsOptions = interpreterOptions.length > 0;

    for (const fact of processFacts) {
      assert.notEqual(fact.pid, worker.pid, JSON.stringify(fact));
      assert.equal(fact.ppid, worker.pid, JSON.stringify([fact, worker.pid]));
      assert.ok(directChildren.has(fact.pid), JSON.stringify([fact, [...directChildren]]));

      for (const flag of helpersN.INTERPRETER_OPTION_FLAGS) {
        assert.equal(
          fact.execArgv.includes(flag),
          expectsOptions,
          `${fact.body} ${fact.key}: execArgv ${JSON.stringify(fact.execArgv)} for options ${JSON.stringify(interpreterOptions)}`,
        );
      }
    }

    // The worker stops cleanly with SIGTERM and leaves no child.
    const exitCode = await worker.terminate();

    assert.equal(exitCode, 0, `${String(exitCode)}: ${worker.logTail()}`);
    assert.deepEqual(await worker.leakedChildren(), []);
    const healthAfter = await app.ops.health();

    assert.equal(healthAfter.kind, "FOUND", JSON.stringify(healthAfter));

    if (healthAfter.kind === "FOUND") {
      for (const facts of healthAfter.value.workers) {
        if ("pid" in facts) {
          assert.equal(facts.pid, worker.pid, JSON.stringify(facts));
        }
      }
    }
  });
}

describe("WRK-01 worker entries", () => {
  for (const entry of ENTRY_PARAMS) {
    for (const mode of MODES) {
      for (const [optionLabel, interpreterOptions] of OPTION_PARAMS) {
        test(`wrk_01_every_worker_entry_serves_the_batch_with_interpreter_options_on_every_seat_kind [${entry}-${mode}-${optionLabel}]`, async () => {
          await harness.withScenario(`wrk01_${entry}_${mode}_${optionLabel}`.toLowerCase(), async (scenario) => {
            await runWorkerCase(scenario, mode, entry, interpreterOptions);
          });
        }, 240_000);
      }
    }
  }

  test("wrk_01_repro_cli_children_keep_interpreter_options", async () => {
    await harness.withScenario("wrk01_repro", async (scenario) => {
      const prog = workerOptionsProbe();
      const options = [...helpersN.INTERPRETER_OPTION_FLAGS];

      const worker = scenario.workers.start("worker_options_probe:shared_async", {
        name: "cli-options",
        entry: "CLI",
        interpreterOptions: options,
      });

      await harness.openApp(prog.definitions, scenario.url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const sent = await harness.whenRangeOpen(() => app.send(prog.optionsProbe, { label: "probe" }));

        assert.equal(sent.kind, "SENT", JSON.stringify(sent));

        if (sent.kind !== "SENT") {
          throw new Error(JSON.stringify(sent));
        }

        const end = await helpers.waitForEnd(app, sent.run, { bound: harness.STEP_BOUND });

        assert.deepEqual(
          end,
          { kind: "COMPLETED", value: { noWarnings: true, noDeprecation: true } },
          JSON.stringify(end),
        );
        assert.equal(await worker.terminate(), 0, worker.logTail());
        assert.deepEqual(await worker.leakedChildren(), []);
      });
    });
  }, 240_000);
});
