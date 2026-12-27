// Scenario FLT-01: a graph loses its worker with two slow nodes in flight.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as mix from "./mix.ts";
import { MODES, type Mode } from "./programs/common.ts";
import {
  RECOVERY_QUEUE_NAME,
  program,
  type AfterOut,
  type Finished,
} from "./programs/recovery_chain.ts";

const CHAIN = "chain-1";
const LOST = "ATTEMPT_LOST_WITH_WORKER";
const EXPECTED_E: AfterOut = { chainId: CHAIN, cCode: LOST, dCode: LOST };
const EXPECTED_F: Finished = { chainId: CHAIN, seen: EXPECTED_E };

async function taskRun(
  app: H.Perennial,
  root: H.GraphRunRef<{ readonly chainId: string }, Finished>,
  nodeId: string,
  definition: H.TaskDefinition<any, any, never>,
): Promise<H.TaskRunRef<any, any, never>> {
  const made = await waitStepRun(app, root, nodeId, definition);

  return definition.ref(made as H.TaskRunId);
}

async function waitStepRun(
  app: H.Perennial,
  root: H.GraphRunRef<{ readonly chainId: string }, Finished>,
  nodeId: string,
  definition: unknown,
): Promise<H.TaskRunId | H.WorkflowRunId> {
  const made = await invariants.stepRunId(app, root, nodeId, definition);

  // guarantee: G4
  assert.ok(made !== undefined, `node ${nodeId} made no run`);

  if (made === undefined) {
    throw new Error(`node ${nodeId} made no run`);
  }

  return made;
}

function modeName(mode: Mode): string {
  return `flt_01_a_graph_that_loses_its_worker_with_two_slow_nodes_in_flight_ends_every_node [${mode}]`;
}

describe("FLT-01 the recovery chain", () => {
  for (const mode of MODES) {
    test(modeName(mode), async () => {
      await harness.withScenario(`flt01_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `recovery_chain:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killed = await helpersH.liveWorkerId(app, first.pid);
          const root = await helpersH.startWorkflow(app, prog.recoveryChain, { chainId: CHAIN });

          for (const nodeId of ["C", "D"]) {
            await mix.waitBodyStarts(url, "slow", nodeId, 1);
          }

          await first.killTree();
          const second = workers.start(locator, { name: "w2" });

          await helpersH.liveWorkerId(app, second.pid);
          const end = await helpersH.waitForEnd(app, root, { bound: helpersI.RECOVERED_WORK_BOUND });

          // guarantee: G2
          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: EXPECTED_F },
            `${JSON.stringify(end)}: ${await helpers.describeRun(app, root)}`,
          );
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          const a = await helpersI.nodeRead(app, root, "A", prog.first);
          const b = await helpersI.nodeRead(app, root, "B", prog.second);
          const e = await helpersI.nodeRead(app, root, "E", prog.after);
          const f = await helpersI.nodeRead(app, root, "F", prog.finish);

          // guarantee: R10
          assert.deepEqual(a.outcome, { kind: "COMPLETED", value: { chainId: CHAIN, name: "A" } }, JSON.stringify(a));
          // guarantee: RR4
          assert.deepEqual(b.outcome, { kind: "COMPLETED", value: { chainId: CHAIN, name: "B" } }, JSON.stringify(b));
          // guarantee: C4
          assert.deepEqual(e.outcome, { kind: "COMPLETED", value: EXPECTED_E }, JSON.stringify(e));
          // guarantee: L2
          assert.deepEqual(f.outcome, { kind: "COMPLETED", value: EXPECTED_F }, JSON.stringify(f));

          const lostNodes = {
            C: await helpersI.nodeRead(app, root, "C", prog.slow),
            D: await helpersI.nodeRead(app, root, "D", prog.slow),
          };

          for (const nodeId of ["C", "D"] as const) {
            const read = helpersH.must(lostNodes[nodeId], `missing node ${nodeId}`);

            assert.ok(helpersI.isLostWithWorker(read.outcome), `${nodeId}: ${JSON.stringify(read.outcome)}`);
            assert.equal(read.facts.state, "ENDED", `${nodeId}: ${JSON.stringify(read.facts)}`);

            if (read.facts.state === "ENDED") {
              assert.equal(read.facts.end, "FAILED", `${nodeId}: ${JSON.stringify(read.facts)}`);
            }
          }

          const steps = await invariants.steps(app, root);

          for (const nodeId of ["A", "B", "C", "D", "E", "F"]) {
            const facts = steps.filter((step) => step.node === nodeId);

            assert.equal(facts.length, 1, `node ${nodeId}: ${JSON.stringify(facts)}`);
            assert.ok(
              facts.every((step) => step.state !== "PENDING" && step.state !== "READY" && step.state !== "STARTED"),
              `node ${nodeId} did not end: ${JSON.stringify(facts)}`,
            );
          }

          await invariants.checkEffectsOnce(url, {
            A: new Set([CHAIN]),
            B: new Set([CHAIN]),
            E: new Set([CHAIN]),
            F: new Set([CHAIN]),
          });
          await helpersH.checkBodyStarts(url, [
            { body: "A", key: CHAIN, count: 1 },
            { body: "B", key: CHAIN, count: 1 },
            { body: "slow", key: "C", count: 1 },
            { body: "slow", key: "D", count: 1 },
            { body: "E", key: CHAIN, count: 1 },
            { body: "F", key: CHAIN, count: 1 },
          ]);

          const runs = {
            A: await taskRun(app, root, "A", prog.first),
            B: await taskRun(app, root, "B", prog.second),
            C: await taskRun(app, root, "C", prog.slow),
            D: await taskRun(app, root, "D", prog.slow),
            E: await taskRun(app, root, "E", prog.after),
            F: await taskRun(app, root, "F", prog.finish),
          };

          await helpersI.checkLostOnce(app, runs.C, { worker: killed, subject: "C" });
          await helpersI.checkLostOnce(app, runs.D, { worker: killed, subject: "D" });
          await helpersH.checkAttemptsMatchLedger(app, url, [
            { body: "A", key: CHAIN, run: runs.A },
            { body: "B", key: CHAIN, run: runs.B },
            { body: "slow", key: "C", run: runs.C },
            { body: "slow", key: "D", run: runs.D },
            { body: "E", key: CHAIN, run: runs.E },
            { body: "F", key: CHAIN, run: runs.F },
          ]);
          await invariants.checkLostWakeUps(app, root, killed, { requireLoss: false });

          for (const name of ["E", "F"] as const) {
            await helpersI.checkQueue(app, runs[name], RECOVERY_QUEUE_NAME, { subject: name });
          }

          const intervals: [H.Instant, H.Instant][] = [];

          for (const name of ["E", "F"] as const) {
            const attempts = await invariants.attempts(app, runs[name]);

            assert.equal(attempts.length, 1, `${name}: ${JSON.stringify(attempts)}`);
            intervals.push(helpersI.attemptInterval(helpersH.must(attempts[0], `${name}: no attempt`)));
          }

          assert.equal(
            helpersI.maxOverlap(intervals),
            1,
            `E and F ran at the same time on a queue of one place: ${JSON.stringify(intervals)}`,
          );

          const intervalE = helpersH.must(intervals[0], "missing E interval");
          const intervalF = helpersH.must(intervals[1], "missing F interval");

          assert.ok(
            intervalE[1].toDate().getTime() <= intervalF[0].toDate().getTime(),
            `F began before E ended: ${JSON.stringify(intervals)}`,
          );
          await invariants.checkNoStuckRun(app);
          await helpers.checkFreshAppReads(prog.definitions, url, [[root, end]]);
        });
      });
    }, 180_000);
  }
});
