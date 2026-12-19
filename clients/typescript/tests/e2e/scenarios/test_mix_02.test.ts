// Scenario MIX-02: the nightly ledger graph across the three seat kinds.
// Ported: worker kill, shared async child kill (costs only its node), cancel and deadline while the thread node runs,
// blocked shared loop (costs only the node that blocks it, names the node).
// The blocked-loop tests run their worker on Node: Node's Promise hooks mark the run at each continuation, so the
// host-loop watch names the run whose code blocks the loop after an await (TASK_BLOCKED_EVENT_LOOP) and its neighbours
// (NEIGHBOUR_BLOCKED_LOOP). Bun has no Promise hooks; there only a block before the first await of a body is named
// (horsies/src/v9/loop_marks.ts). Regression test: test_ts_bug_blocked_loop_culprit.test.ts.

// Every test here is `test.failing` for the TypeScript defect `BUG_TS_CLI_THREAD_SEAT_ENTRY`: its program has a
// SHARED_THREAD task (`score_claim` / `load_warehouse`), and under the CLI worker entry (`horsies worker <module>`) the
// thread seat starts the CLI entry script itself with no `worker <module>` arguments, prints usage and exits, so the
// thread task never runs. Smallest reproduction: `test_ts_bug_cli_thread_seat.test.ts`. With the `SERVE_ASYNC` entry
// all checks pass on Bun and Node workers (`HORSIES_SCENARIO_WORKER_ENTRY=SERVE_ASYNC`).
import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as helpersM from "./helpers_m.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import {
  EXTRACT_GATE,
  LOAD_GATE,
  ROWS_DROPPED,
  ROWS_EXTRACTED,
  ROWS_LOADED_PER_ROW,
  TRANSFORM_GATE,
  program,
  type Closed,
} from "./programs/books.ts";

const BOOKS_LOCATOR = "mix_books:shared_async";
const BOOKS_NODES = ["extract", "transform", "load"] as const;
const BLOCK_SECONDS = 30.0;
const BOOKS_DEADLINE = H.Duration.seconds(6);
/** The deadline of the deadline event of MIX-02: the nodes start together, so it passes while `load` stands at its
 * gate. */

const SHARED_CHILD_DEATH_CODES: ReadonlySet<H.BuiltInCode> = new Set([
  "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
  "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS",
]);

function expectedClosed(period: string): Closed {
  return { period, rowsKept: (ROWS_EXTRACTED - ROWS_DROPPED) * ROWS_LOADED_PER_ROW };
}

function allBooksEffects(period: string): Record<string, Set<string>> {
  return {
    extract: new Set([period]),
    transform: new Set([period]),
    load: new Set([period]),
    reconcile: new Set([period]),
  };
}

async function booksNodeRuns(
  app: H.Horsies,
  root: invariants.AnyWorkflowRunRef,
): Promise<Record<string, invariants.AnyTaskRunRef>> {
  const prog = program();

  const tasks: readonly (readonly [string, invariants.AnyTaskDefinition])[] = [
    ["extract", prog.extractLedger],
    ["transform", prog.transformEntries],
    ["load", prog.loadWarehouse],
  ];

  const runs: Record<string, invariants.AnyTaskRunRef> = {};

  for (const [node, task] of tasks) {
    runs[node] = await helpersM.taskRunOf(app, root, node, task, `node ${node}`);
  }

  return runs;
}

async function booksAtTheirGates(
  url: string,
  app: H.Horsies,
  period: string,
  options: { readonly blockSeconds?: number; readonly deadline?: H.Duration | undefined } = {},
): Promise<{
  readonly root: invariants.AnyWorkflowRunRef;
  readonly runs: Record<string, invariants.AnyTaskRunRef>;
}> {
  const prog = program();

  const root = await helpersH.startWorkflow(
    app,
    prog.closeBooks,
    { period, blockSeconds: options.blockSeconds ?? 0 },
    options.deadline === undefined ? undefined : { deadline: options.deadline },
  );

  const runs = await booksNodeRuns(app, root);

  for (const node of BOOKS_NODES) {
    await mix.waitBodyStarts(url, node, period, 1);
  }

  return { root, runs };
}

interface BlockedBooksRun {
  readonly culpritFirstAttempt: H.AttemptEnded;
}

async function runBlockedBooksEvent(
  url: string,
  workers: harness.Workers,
  period: string,
): Promise<BlockedBooksRun> {
  const prog = program();
  const worker = workers.start(BOOKS_LOCATOR, { name: "w1", runtime: "NODE" });

  return await harness.openApp(prog.definitions, url, async (app) => {
    await helpersH.liveWorkerId(app, worker.pid);
    const root = await helpersH.startWorkflow(app, prog.closeBooks, { period, blockSeconds: BLOCK_SECONDS });
    const runs = await booksNodeRuns(app, root);

    for (const node of BOOKS_NODES) {
      await mix.waitBodyStarts(url, node, period, 1);
    }

    await ledger.openGate(url, EXTRACT_GATE);
    await ledger.openGate(url, TRANSFORM_GATE);
    await ledger.openGate(url, LOAD_GATE);
    const end = await helpersH.waitForEnd(app, root, { bound: mix.LOOP_BLOCK_BOUND });

    assert.deepEqual(end, { kind: "COMPLETED", value: expectedClosed(period) }, JSON.stringify(end));
    await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
    await invariants.checkEffectsOnce(url, allBooksEffects(period));
    await invariants.checkBodyStarts(url, {
      [invariants.pairKey("extract", period)]: 1,
      [invariants.pairKey("transform", period)]: 2,
      [invariants.pairKey("load", period)]: 1,
      [invariants.pairKey("reconcile", period)]: 1,
    });
    await invariants.checkTokensGrow(url, "transform");
    const transformRun = runs["transform"];

    assert.ok(transformRun !== undefined, "missing transform run");
    const attempts = await invariants.attempts(app, transformRun);

    assert.equal(attempts.length, 2, JSON.stringify(attempts));
    helpersM.endedAttempt(attempts, 0, "transform first");
    const second = helpersM.endedAttempt(attempts, 1, "transform second");

    assert.equal(second.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(second));

    for (const node of ["extract", "load"] as const) {
      const run = runs[node];

      assert.ok(run !== undefined, `missing ${node} run`);
      assert.equal((await invariants.attempts(app, run)).length, 1, `${node} of another mode lost an attempt`);
    }

    const transformStarts = (await ledger.bodyStarts(url, "transform")).filter((start) => start.key === period);

    assert.equal(transformStarts.length, 2, JSON.stringify(transformStarts));
    await helpersJ.waitChildModes(
      app,
      worker.pid,
      new Set([helpersH.must(transformStarts[transformStarts.length - 1], "missing transform retry start").pid]),
      "ISOLATED",
      { what: "MIX-02: the transform retry runs on an isolated seat" },
    );
    assert.deepEqual(
      mix.lostWakeUpCodes(await invariants.history(app, root)),
      [],
      "a wake-up of the graph was lost",
    );
    await invariants.checkNoStuckRun(app);

    return { culpritFirstAttempt: helpersM.endedAttempt(attempts, 0, "transform") };
  });
}

async function checkUnstartedReconcile(
  app: H.Horsies,
  url: string,
  root: invariants.AnyWorkflowRunRef,
  period: string,
): Promise<void> {
  /** The node `reconcile` of a run that ended before its three nodes: SKIPPED, no run, no body start. */
  const skipped = (await invariants.steps(app, root)).filter((step) => step.node === "reconcile");

  assert.equal(skipped.length, 1, JSON.stringify(skipped));
  assert.equal(skipped[0]?.state, "SKIPPED", JSON.stringify(skipped));
  const starts = (await ledger.bodyStarts(url, "reconcile")).filter((start) => start.key === period);

  assert.equal(starts.length, 0, `reconcile ran: ${JSON.stringify(starts)}`);
}

describe("MIX-02 nightly ledger graph across three seat kinds", () => {
  test.failing("mix_02_the_ledger_graph_with_nodes_on_three_seat_kinds_survives_a_worker_kill", async () => {
    await harness.withScenario("mix02_worker_kill", async ({ url, workers }) => {
      const prog = program();
      const period = "2026-11";
      const first = workers.start(BOOKS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const killed = await helpersH.liveWorkerId(app, first.pid);
        const { root, runs } = await booksAtTheirGates(url, app, period);

        await first.killTree();
        const second = workers.start(BOOKS_LOCATOR, { name: "w2" });

        await helpersH.liveWorkerId(app, second.pid);

        for (const gate of [EXTRACT_GATE, TRANSFORM_GATE, LOAD_GATE]) {
          await ledger.openGate(url, gate);
        }

        const end = await helpersH.waitForEnd(app, root, { bound: mix.RECOVERY_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: expectedClosed(period) }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        await invariants.checkEffectsOnce(url, allBooksEffects(period));
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("extract", period)]: 2,
          [invariants.pairKey("transform", period)]: 2,
          [invariants.pairKey("load", period)]: 2,
          [invariants.pairKey("reconcile", period)]: 1,
        });

        for (const node of BOOKS_NODES) {
          const run = runs[node];

          assert.ok(run !== undefined, `missing ${node} run`);

          const lost = invariants.checkLostThenRetried(await invariants.attempts(app, run), {
            worker: killed,
            subject: node,
          });

          assert.equal(lost, 1, `${node} stood at its gate at the kill and lost ${String(lost)} attempts`);
          await invariants.checkTokensGrow(url, node);
        }

        await invariants.checkLostWakeUps(app, root, killed, { requireLoss: false });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);

  test.failing("mix_02_the_kill_of_the_shared_async_child_costs_only_its_node", async () => {
    await harness.withScenario("mix02_child_kill", async ({ url, workers }) => {
      const prog = program();
      const period = "2026-10";
      const worker = workers.start(BOOKS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const workerId = await helpersH.liveWorkerId(app, worker.pid);
        const { root, runs } = await booksAtTheirGates(url, app, period);
        const pids: Record<string, number> = {};

        for (const node of BOOKS_NODES) {
          pids[node] = await helpersM.startPid(url, node, period, 1);
        }

        assert.equal(
          new Set(Object.values(pids)).size,
          BOOKS_NODES.length,
          `two nodes ran in one process: ${JSON.stringify(pids)}`,
        );
        const transformPid = pids["transform"];

        if (transformPid === undefined) {
          throw new Error("missing transform pid");
        }

        mix.killChild(worker, transformPid);
        await mix.waitBodyStarts(url, "transform", period, 2); // the retry stands at the gate

        for (const gate of [EXTRACT_GATE, TRANSFORM_GATE, LOAD_GATE]) {
          await ledger.openGate(url, gate);
        }

        const end = await helpersH.waitForEnd(app, root, { bound: harness.STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: expectedClosed(period) }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        await invariants.checkEffectsOnce(url, allBooksEffects(period));
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("extract", period)]: 1,
          [invariants.pairKey("transform", period)]: 2,
          [invariants.pairKey("load", period)]: 1,
          [invariants.pairKey("reconcile", period)]: 1,
        });
        await invariants.checkTokensGrow(url, "transform");
        const transformRun = runs["transform"];

        assert.ok(transformRun !== undefined, "missing transform run");
        const attempts = await invariants.attempts(app, transformRun);

        assert.equal(attempts.length, 2, JSON.stringify(attempts));
        const lost = helpersM.endedAttempt(attempts, 0, "transform");

        assert.equal(lost.end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(lost));

        if (lost.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
          assert.ok(
            SHARED_CHILD_DEATH_CODES.has(lost.end.code),
            `${String(lost.end.code)} (${JSON.stringify(lost)})`,
          );
        }

        assert.ok(invariants.isSameId(lost.worker, workerId), JSON.stringify(lost));

        for (const node of ["extract", "load"] as const) {
          const run = runs[node];

          assert.ok(run !== undefined, `missing ${node} run`);
          assert.equal(
            (await invariants.attempts(app, run)).length,
            1,
            `${node} of another mode lost an attempt`,
          );
        }

        assert.deepEqual(
          mix.lostWakeUpCodes(await invariants.history(app, root)),
          [],
          "a wake-up of the graph was lost",
        );
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test.failing("mix_02_a_cancel_while_the_thread_node_runs_ends_the_graph_after_the_thread_body_returns", async () => {
    await harness.withScenario("mix02_cancel_thread", async ({ url, workers }) => {
      const prog = program();
      const period = "2026-09-x";
      const worker = workers.start(BOOKS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const { root, runs } = await booksAtTheirGates(url, app, period);

        const { endingAt, end } = await mix.stopRunWhileThreadBodyRuns(app, url, root, period, {
          byCancel: true,
          finished: [[EXTRACT_GATE, "extract"], [TRANSFORM_GATE, "transform"]],
          threadGate: LOAD_GATE,
          threadEffect: "load",
        });

        const cancelledByOperator = (waited: unknown): boolean => {
          const value = waited as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          };

          return value.kind === "NOT_COMPLETED"
            && value.reason?.kind === "CANCELLED"
            && value.reason.code === "CANCELLED_BY_OPERATOR";
        };

        await invariants.checkEndReads(app, root, "CANCELLED", cancelledByOperator, { subject: root.id.toText() });
        assert.ok(cancelledByOperator(end), JSON.stringify(end));
        const loadRun = runs["load"];

        assert.ok(loadRun !== undefined, "missing load run");
        await mix.checkThreadStepEndedBetween(app, url, root, loadRun, "load", period, endingAt);
        await checkUnstartedReconcile(app, url, root, period);
        await invariants.checkEffectsOnce(url, {
          extract: new Set([period]),
          transform: new Set([period]),
          load: new Set([period]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("extract", period)]: 1,
          [invariants.pairKey("transform", period)]: 1,
          [invariants.pairKey("load", period)]: 1,
        });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test.failing("mix_02_a_deadline_while_the_thread_node_runs_ends_the_graph_after_the_thread_body_returns", async () => {
    await harness.withScenario("mix02_deadline_thread", async ({ url, workers }) => {
      const prog = program();
      const period = "2026-09-d";
      const worker = workers.start(BOOKS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const { root, runs } = await booksAtTheirGates(url, app, period, { deadline: BOOKS_DEADLINE });

        const { endingAt, end } = await mix.stopRunWhileThreadBodyRuns(app, url, root, period, {
          byCancel: false,
          finished: [[EXTRACT_GATE, "extract"], [TRANSFORM_GATE, "transform"]],
          threadGate: LOAD_GATE,
          threadEffect: "load",
        });

        const deadlinePassed = (waited: unknown): boolean => {
          const value = waited as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          };

          return value.kind === "NOT_COMPLETED"
            && value.reason?.kind === "DEADLINE_PASSED"
            && value.reason.code === "WORKFLOW_RUN_DEADLINE_PASSED";
        };

        await invariants.checkEndReads(app, root, "DEADLINE_PASSED", deadlinePassed, { subject: root.id.toText() });
        assert.ok(deadlinePassed(end), JSON.stringify(end));
        const loadRun = runs["load"];

        assert.ok(loadRun !== undefined, "missing load run");
        await mix.checkThreadStepEndedBetween(app, url, root, loadRun, "load", period, endingAt);
        await checkUnstartedReconcile(app, url, root, period);
        await invariants.checkEffectsOnce(url, {
          extract: new Set([period]),
          transform: new Set([period]),
          load: new Set([period]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("extract", period)]: 1,
          [invariants.pairKey("transform", period)]: 1,
          [invariants.pairKey("load", period)]: 1,
        });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test.failing("mix_02_a_blocked_shared_loop_costs_only_the_node_that_blocks_it", async () => {
    await harness.withScenario("mix02_blocked_loop_costs", async ({ url, workers }) => {
      const found = await runBlockedBooksEvent(url, workers, "2026-08");
      const end = found.culpritFirstAttempt.end;

      assert.equal(end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(found.culpritFirstAttempt));

      if (end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
        assert.equal(end.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(found.culpritFirstAttempt));
      }
    });
  }, 240_000);

  test.failing("mix_02_a_blocked_shared_loop_names_the_node_that_blocked_it", async () => {
    await harness.withScenario("mix02_blocked_loop_names", async ({ url, workers }) => {
      const found = await runBlockedBooksEvent(url, workers, "2026-07");
      const end = found.culpritFirstAttempt.end;

      assert.equal(end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(found.culpritFirstAttempt));

      if (end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
        assert.equal(end.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(found.culpritFirstAttempt));
      }
    });
  }, 240_000);
});
