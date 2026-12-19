// Scenario MOD-04: durable runs on a worker with one seat of their mode.

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as mix from "./mix.ts";
import { MODES } from "./programs/common.ts";
import {
  LINGER,
  STEP_TIMEOUT,
  STEPS_PER_RUN,
  program,
  stepKey,
} from "./programs/one_seat.ts";
import type { ChainIn, Chained } from "./programs/one_seat.ts";

const RUNS = ["a", "b"] as const;

const ENDINGS_THAT_ARE_NOT_LOSSES: ReadonlySet<H.WakeUpEndCode> = new Set([
  "SUSPENDED",
  "RE_ARMED",
  "YIELDED",
  "WORKFLOW_RUN_ENDED",
]);

describe("MOD-04 one seat", () => {
  for (const mode of MODES) {
    test(`mod_04_a_lingering_wake_up_gives_its_only_seat_to_its_step_and_no_step_times_out_waiting [${mode}]`, async () => {
      await harness.withScenario(`mod04_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`one_seat:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);
          const began = performance.now();
          const roots: Record<string, H.DurableRunRef<ChainIn, Chained, never>> = {};
          const ends: Record<string, unknown> = {};

          for (const run of RUNS) {
            roots[run] = await helpersH.startWorkflow(app, prog.chain3, { run });
          }

          for (const run of RUNS) {
            const root = helpersH.must(roots[run], `missing run ${run}`);

            ends[run] = await helpers.waitForEnd(app, root, { bound: LINGER });
          }

          const elapsed = (performance.now() - began) / 1000;
          const lingerSeconds = LINGER.microseconds / 1_000_000;

          // Without preemption the first step of a run could start only after the wake-up's linger (30 s) ended.
          assert.ok(elapsed < lingerSeconds, `both runs took ${elapsed.toFixed(1)} s, the linger is ${String(lingerSeconds)} s`);

          for (const run of RUNS) {
            assert.deepEqual(
              ends[run],
              { kind: "COMPLETED", value: { run, steps: STEPS_PER_RUN } },
              `${run}: ${JSON.stringify(ends[run])}`,
            );
          }

          // outcome_everywhere
          for (const run of RUNS) {
            await invariants.checkWorkflowEnd(
              app,
              helpersH.must(roots[run], `missing run ${run}`),
              "COMPLETED",
              ends[run],
            );
          }

          await helpers.checkFreshAppReads(
            prog.definitions,
            url,
            RUNS.map((run) => [helpersH.must(roots[run], `missing run ${run}`), ends[run]] as const),
          );

          // effects_once
          const keys = new Set<string>();

          for (const run of RUNS) {
            for (let number = 1; number <= STEPS_PER_RUN; number += 1) {
              keys.add(stepKey(run, number));
            }
          }

          await invariants.checkEffectsOnce(url, { step: keys });
          await invariants.checkBodyStarts(
            url,
            Object.fromEntries([...keys].map((key) => [invariants.pairKey("step", key), 1])),
          );

          // No step ended TASK_TIMEOUT (its wait for the seat is not part of its timeout): one completed attempt each.
          const stepRuns: { readonly body: string; readonly key: string; readonly run: invariants.AnyTaskRunRef }[] = [];

          for (const run of RUNS) {
            const root = helpersH.must(roots[run], `missing run ${run}`);

            for (let number = 1; number <= STEPS_PER_RUN; number += 1) {
              stepRuns.push({
                body: "step",
                key: stepKey(run, number),
                run: await mix.taskStepRun(app, root, number, prog.work),
              });
            }
          }

          await helpersH.checkAttemptsMatchLedger(app, url, stepRuns);

          for (const item of stepRuns) {
            const attempts = await helpersJ.attemptsOfRun(app, item.run);

            assert.equal(attempts.length, 1, `${item.key}: ${JSON.stringify(attempts)}`);
            const attempt = helpersH.must(attempts[0], `${item.key}: missing attempt`);

            assert.equal(attempt.end.kind, "ATTEMPT_COMPLETED", `${item.key}: ${JSON.stringify(attempt)}`);
            assert.ok(attempt.beganAt !== undefined, `${item.key}: the attempt never began`);

            if (attempt.beganAt !== undefined) {
              const worked = (attempt.end.endedAt.getTime() - attempt.beganAt.getTime()) / 1000;

              assert.ok(
                worked < STEP_TIMEOUT.microseconds / 1_000_000,
                `${item.key}: the step ran ${worked.toFixed(2)} s from its own start`,
              );
            }
          }

          // history_matches_effects: every wake-up of both runs ended as a suspend or a clean end, none as a loss; the
          // lingering wake-ups released their seat by suspending.
          let suspended = 0;

          for (const run of RUNS) {
            const codes = invariants
              .eventsOf(
                await invariants.history(app, helpersH.must(roots[run], `missing run ${run}`)),
                "WAKE_UP_ENDED_EVENT",
              )
              .map((event) => event.endedHow);

            assert.ok(codes.every((code) => ENDINGS_THAT_ARE_NOT_LOSSES.has(code)), `${run}: ${JSON.stringify(codes)}`);
            suspended += codes.filter((code) => code === "SUSPENDED").length;
          }

          assert.ok(suspended >= 1, "no wake-up ended SUSPENDED: no wake-up gave its seat to its step");
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});
