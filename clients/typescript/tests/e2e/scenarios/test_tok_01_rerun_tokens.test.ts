// Scenario TOK-01: the fencing token of a rerun is above the token of every attempt before it in the chain, so a store that
// takes only a greater token refuses the late write of an older run.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import { CHARGE_ATTEMPTS, FAILED_RUNS, FAILED_STARTS, program } from "./programs/rerun_tokens.ts";

const REF = "charge-1";

describe("TOK-01 the fencing token across reruns", () => {
  for (const mode of MODES) {
    test(`tok_01_each_rerun_outranks_every_attempt_before_it_and_the_store_refuses_their_late_writes [${mode}]`, async () => {
      await harness.withScenario(`tok01_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`rerun_tokens:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);
          const sent = await harness.whenRangeOpen(() => app.send(prog.charge, { ref: REF }));

          assert.ok(sent.kind === "SENT", JSON.stringify(sent));

          let run = sent.run;

          for (let failedRun = 1; failedRun <= FAILED_RUNS; failedRun += 1) {
            assert.deepEqual(
              await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND }),
              { kind: "TOK01_CHARGE_BUSY", start: failedRun * CHARGE_ATTEMPTS },
            );
            const rerun = await app.rerun(run, { reason: "the charge did not go through" });

            assert.ok(rerun.kind === "RERUN", JSON.stringify(rerun));
            run = rerun.run;
          }

          assert.deepEqual(
            await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND }),
            { kind: "COMPLETED", value: { ref: REF } },
          );

          const starts = await ledger.bodyStarts(url, "charge");
          const shown = JSON.stringify(starts);
          const ofAFailedRun = Array.from({ length: CHARGE_ATTEMPTS }, (_, index) => index + 1);

          // The attempt number begins again in each run, so it does not order the chain. Only the token does.
          assert.deepEqual(starts.map((start) => start.attempt), [...ofAFailedRun, ...ofAFailedRun, 1], shown);
          assert.equal(new Set(starts.map((start) => start.operationKey)).size, 1, shown);

          for (let index = 1; index < starts.length; index += 1) {
            const before = starts[index - 1];
            const current = starts[index];

            assert.ok(before !== undefined && current !== undefined, shown);
            // guarantee: C19
            assert.ok(before.fencingToken < current.fencingToken, `the tokens of the chain do not strictly grow: ${shown}`);
          }

          const earlier = starts.slice(0, FAILED_STARTS);
          const last = starts[FAILED_STARTS];

          assert.ok(last !== undefined, shown);

          const written = (start: ledger.BodyStart): ledger.Effect => ({
            effect: "charge",
            key: REF,
            operationKey: start.operationKey,
            attempt: start.attempt,
            fencingToken: start.fencingToken,
          });

          assert.deepEqual(await ledger.effects(url), [written(last)]);

          for (const start of earlier) {
            await ledger.applyEffectAt(url, "charge", REF, start);
          }

          assert.deepEqual(await ledger.effects(url), [written(last)], "a late write of an earlier attempt changed the effect");
          assert.deepEqual(await ledger.repeats(url), [], "the store took the late write of an earlier attempt");
          assert.deepEqual(await ledger.refusals(url), earlier.map(written));
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 120_000);
  }
});
