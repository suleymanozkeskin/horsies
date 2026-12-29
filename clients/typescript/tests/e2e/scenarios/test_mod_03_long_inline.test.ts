// Scenario MOD-03: the wake-up time limit stops an inline step, and the run goes on.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { MODES, type Mode } from "./programs/common.ts";
import { napKey, program } from "./programs/long_inline.ts";
import type { LongIn, LongReport, Napped } from "./programs/long_inline.ts";

const KEY = "run-1";

const ENDINGS_THAT_ARE_NOT_LOSSES: ReadonlySet<H.WakeUpEndCode> = new Set([
  "SUSPENDED",
  "RE_ARMED",
  "YIELDED",
  "WORKFLOW_RUN_ENDED",
]);

function expectedWakeUpEnd(mode: Mode): H.WakeUpEndCode {
  return mode === "isolated" ? "TIME_LIMIT_ALONE_IN_OWN_CODE" : "TIME_LIMIT_ON_SHARED_SEAT";
}

async function runScenario(mode: Mode): Promise<void> {
  await harness.withScenario(`mod03_${mode}`, async ({ url, workers }) => {
    const prog = program(mode);
    const worker = workers.start(`long_inline:${mode}`, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const root = await helpersH.startWorkflow(app, prog.longInline, { key: KEY } satisfies LongIn);
      const end = await helpers.waitForEnd(app, root, { bound: helpersJ.DEATH_BOUND });

      const expected: LongReport = {
        key: KEY,
        warm: { key: KEY, label: "warm" } satisfies Napped,
        longNapCode: "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT",
      };

      // guarantee: D68p
      assert.deepEqual(end, { kind: "COMPLETED", value: expected }, JSON.stringify(end));

      // outcome_everywhere
      await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
      await helpers.checkFreshAppReads(prog.definitions, url, [[root, end]]);
      const inlineSteps = (await invariants.steps(app, root)).filter((step) => step.kind === "INLINE_TASK");

      // guarantee: D06p
      assert.equal(inlineSteps.length, 2, JSON.stringify(inlineSteps));

      const longInlineStep = helpersH.must(inlineSteps[1], "missing long inline step");
      const longStep = await app.step(root, longInlineStep.number, prog.nap);

      assert.equal(longStep.kind, "FOUND", JSON.stringify(longStep));

      if (longStep.kind === "FOUND") {
        const longOutcome = longStep.value.outcome as {
          readonly kind?: string;
          readonly reason?: { readonly kind?: string; readonly code?: string };
        };

        assert.equal(longOutcome?.kind, "NOT_COMPLETED", JSON.stringify(longOutcome));
        assert.equal(longOutcome?.reason?.kind, "BUILT_IN_FAILURE", JSON.stringify(longOutcome));
        assert.equal(longOutcome?.reason?.code, "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT", JSON.stringify(longOutcome));
      }

      // effects_once, bodies_bounded: the long nap started once, never ended, applied nothing; no nap ran twice.
      await invariants.checkEffectsOnce(url, {
        nap: new Set([napKey(KEY, "warm")]),
      });
      await invariants.checkBodyStarts(url, {
        [invariants.pairKey("nap", napKey(KEY, "warm"))]: 1,
        [invariants.pairKey("nap", napKey(KEY, "long"))]: 1,
      });

      // crash_traceable: the wake-up that the limit ended names the code that the mode gives it, once.
      const events = await invariants.history(app, root);

      const hurt = invariants
        .eventsOf(events, "WAKE_UP_ENDED_EVENT")
        .map((event) => event.endedHow)
        .filter((code) => !ENDINGS_THAT_ARE_NOT_LOSSES.has(code));

      assert.deepEqual(
        hurt,
        [expectedWakeUpEnd(mode)],
        `wake-up ends caused by the limit: ${JSON.stringify(hurt)}`,
      );
      await invariants.checkNoStuckRun(app);
    });
  });
}

describe("MOD-03 long inline", () => {
  for (const mode of MODES) {
    const title = `mod_03_the_wake_up_time_limit_stops_an_inline_step_and_the_body_handles_it [${mode}]`;

    test(title, async () => {
      await runScenario(mode);
    }, 180_000);
  }
});
