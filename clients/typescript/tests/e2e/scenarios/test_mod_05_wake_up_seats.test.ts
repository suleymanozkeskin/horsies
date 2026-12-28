// MOD-05, the seat of a wake-up: each wake-up runs in a child process of the mode that its function declares.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import type * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as invariants from "./invariants.ts";
import { executionOf } from "./programs/common.ts";
import { CHILDREN, SEAT_MODES, program } from "./programs/wake_up_seats.ts";

/** The seat kind of each child process of the worker `workerPid`, by pid, once its snapshot lists every child. */
async function kindsOfChildren(app: H.Perennial, workerPid: number): Promise<Map<number, H.ExecutionKind>> {
  return await harness.waitUntil(
    async () => {
      const health = await app.ops.health();

      assert.equal(health.kind, "FOUND", JSON.stringify(health));

      if (health.kind !== "FOUND") {
        return undefined;
      }

      const facts = harness.liveWorkerFacts(health.value).find((worker) => worker.pid === workerPid);

      return facts !== undefined && facts.childProcesses.length === CHILDREN
        ? new Map(facts.childProcesses.map((child) => [child.pid, child.execution]))
        : undefined;
    },
    { bound: helpersJ.SNAPSHOT_BOUND, what: `the ${String(CHILDREN)} child processes of worker ${String(workerPid)}` },
  );
}

describe("MOD-05 the seat of a wake-up", () => {
  test("mod_05_every_wake_up_runs_in_a_child_of_the_mode_that_its_function_declares", async () => {
    await harness.withScenario("mod05_wake_up_seats", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("wake_up_seats:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const kinds = await kindsOfChildren(app, worker.pid);

        for (const mode of SEAT_MODES) {
          const run = await helpersH.startWorkflow(app, prog.tellSeats[mode], { key: mode });
          const end = await app.wait(run, { maxWait: harness.STEP_BOUND });

          if (end.kind !== "COMPLETED") {
            assert.fail(`${mode}: ${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`);
          }

          const wakeUps = invariants.checkWakeUpsSerial(await invariants.history(app, run));

          assert.deepEqual(
            wakeUps.map((wakeUp) => wakeUp.endedHow),
            ["RE_ARMED", "WORKFLOW_RUN_ENDED"],
            JSON.stringify(wakeUps),
          );
          const pids = [end.value.first, end.value.second];

          // guarantee: D62p
          assert.deepEqual(
            pids.map((pid) => kinds.get(pid)),
            [executionOf(mode), executionOf(mode)],
            `a wake-up of the ${mode} function ran outside a child of its mode: pids ${JSON.stringify(pids)}, children ${JSON.stringify([...kinds])}`,
          );
        }

        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);
});
