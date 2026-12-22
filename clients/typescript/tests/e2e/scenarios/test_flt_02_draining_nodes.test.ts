// Scenario FLT-02: a cancelled graph whose running node is still draining loses its worker.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as mix from "./mix.ts";
import { MODES } from "./programs/common.ts";
import { DEFAULT_LABEL, RETRIED_LABEL, program } from "./programs/draining_nodes.ts";

function isCancelledByOperator(outcome: unknown): boolean {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly code?: string } };

  return (
    value.kind === "NOT_COMPLETED"
    && value.reason?.kind === "CANCELLED"
    && value.reason.code === "CANCELLED_BY_OPERATOR"
  );
}

function isCancelledByEnding(outcome: unknown): boolean {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly code?: string } };

  return (
    value.kind === "NOT_COMPLETED"
    && value.reason?.kind === "CANCELLED"
    && value.reason.code === "CANCELLED_BY_WORKFLOW_ENDING"
  );
}

async function waitEnding(app: H.Horsies, run: invariants.AnyWorkflowRunRef, subject: string): Promise<void> {
  await harness.waitUntil(
    async () => {
      const state = await app.state(run);

      // guarantee: G9
      assert.equal(state.kind, "FOUND", JSON.stringify(state));

      if (state.kind !== "FOUND") {
        throw new Error(JSON.stringify(state));
      }

      return state.value.state.kind === "OPEN" && state.value.state.code === "ENDING" ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: `${subject} ENDING` },
  );
}

async function nodeRunId(
  app: H.Horsies,
  run: invariants.AnyGraphRunRef,
  definition: H.TaskDefinition<any, any, never>,
): Promise<H.TaskRunId> {
  const made = await invariants.stepRunId(app, run, "node", definition);

  // guarantee: G4
  assert.ok(made !== undefined, `${run.id.toText()}: the node made no run`);

  if (made === undefined) {
    throw new Error(`${run.id.toText()}: the node made no run`);
  }

  return made as H.TaskRunId;
}

describe("FLT-02 draining nodes", () => {
  for (const mode of MODES) {
    test(`flt_02_a_cancelled_graph_with_a_draining_node_that_loses_its_worker_ends_by_the_retry_rule [${mode}]`, async () => {
      await harness.withScenario(`flt02_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `draining_nodes:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killed = await helpersH.liveWorkerId(app, first.pid);
          const retried = await helpersH.startWorkflow(app, prog.drainRetried, { label: RETRIED_LABEL });
          const fallback = await helpersH.startWorkflow(app, prog.drainDefault, { label: DEFAULT_LABEL });

          for (const label of [RETRIED_LABEL, DEFAULT_LABEL]) {
            await mix.waitBodyStarts(url, "drain", label, 1);
          }

          for (const run of [retried, fallback]) {
            const applied = await app.cancel(run, {
              runningSteps: "LET_RUNNING_STEPS_FINISH",
              reason: "flt02: let the node finish",
            });

            // guarantee: R10
            assert.equal(applied.kind, "APPLIED", JSON.stringify(applied));
          }

          await waitEnding(app, retried, "drain_retried");
          await waitEnding(app, fallback, "drain_default");
          await first.killTree();
          const second = workers.start(locator, { name: "w2" });

          await helpersH.liveWorkerId(app, second.pid);

          const ends = {
            drain_retried: await helpersH.waitForEnd(app, retried, { bound: helpersI.RECOVERED_WORK_BOUND }),
            drain_default: await helpersH.waitForEnd(app, fallback, { bound: helpersI.RECOVERED_WORK_BOUND }),
          };

          // guarantee: R31p
          assert.ok(
            isCancelledByOperator(ends.drain_retried),
            `drain_retried: ${JSON.stringify(ends.drain_retried)}: ${await helpers.describeRun(app, retried)}`,
          );
          assert.ok(
            isCancelledByOperator(ends.drain_default),
            `drain_default: ${JSON.stringify(ends.drain_default)}: ${await helpers.describeRun(app, fallback)}`,
          );
          await invariants.checkEndReads(app, retried, "CANCELLED", isCancelledByOperator, { subject: "drain_retried" });
          await invariants.checkEndReads(app, fallback, "CANCELLED", isCancelledByOperator, { subject: "drain_default" });

          const retriedRead = await helpersI.nodeRead(app, retried, "node", prog.retriedNode);
          const defaultRead = await helpersI.nodeRead(app, fallback, "node", prog.defaultNode);

          // guarantee: R32p
          assert.ok(isCancelledByEnding(retriedRead.outcome), JSON.stringify(retriedRead));
          assert.equal(retriedRead.facts.state, "ENDED", JSON.stringify(retriedRead.facts));

          if (retriedRead.facts.state === "ENDED") {
            assert.equal(retriedRead.facts.end, "CANCELLED", JSON.stringify(retriedRead.facts));
          }

          assert.ok(helpersI.isLostWithWorker(defaultRead.outcome), JSON.stringify(defaultRead));
          assert.equal(defaultRead.facts.state, "ENDED", JSON.stringify(defaultRead.facts));

          if (defaultRead.facts.state === "ENDED") {
            assert.equal(defaultRead.facts.end, "FAILED", JSON.stringify(defaultRead.facts));
          }

          for (const run of [retried, fallback]) {
            const steps = await invariants.steps(app, run);

            assert.equal(steps.length, 1, `${run.id.toText()}: ${JSON.stringify(steps)}`);
            const only = helpersH.must(steps[0], `${run.id.toText()}: missing step`);

            assert.ok(
              only.state !== "PENDING" && only.state !== "READY" && only.state !== "STARTED",
              `${run.id.toText()}: ${JSON.stringify(steps)}`,
            );
          }

          await invariants.checkEffectsOnce(url, {});
          await helpersH.checkBodyStarts(url, [
            { body: "drain", key: RETRIED_LABEL, count: 1 },
            { body: "drain", key: DEFAULT_LABEL, count: 1 },
          ]);

          const retriedRef = prog.retriedNode.ref(await nodeRunId(app, retried, prog.retriedNode));
          const defaultRef = prog.defaultNode.ref(await nodeRunId(app, fallback, prog.defaultNode));

          await helpersI.checkLostOnce(app, retriedRef, { worker: killed, subject: "node of R" });
          await helpersI.checkLostOnce(app, defaultRef, { worker: killed, subject: "node of D" });
          await helpersH.checkAttemptsMatchLedger(app, url, [
            { body: "drain", key: RETRIED_LABEL, run: retriedRef },
            { body: "drain", key: DEFAULT_LABEL, run: defaultRef },
          ]);
          await invariants.checkLostWakeUps(app, retried, killed, { requireLoss: false });
          await invariants.checkLostWakeUps(app, fallback, killed, { requireLoss: false });
          await invariants.checkNoStuckRun(app);
          await helpers.checkFreshAppReads(prog.definitions, url, [
            [retried, ends.drain_retried],
            [fallback, ends.drain_default],
          ]);
        });
      });
    }, 180_000);
  }
});
