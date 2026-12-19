// Regression test of the core defect that the TypeScript DUR-02 port found: when a lost inline step that retries on the
// loss codes is recovered, its next attempt was claimed at the claim of the retrying wake-up, before the recovery of
// that wake-up recorded the end of the lost attempt (check_attempt_sequence read attempt 2 claimed_at < attempt 1
// ended_at). A retry is claimed when it begins (core `step_attempt_claimed_at`).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import * as lp from "./programs/ledger_posting.ts";

const ENTRY = "p1";

async function waitBodyStarts(url: string, body: string, count: number, what: string): Promise<void> {
  await harness.waitUntil(
    async () => {
      const starts = await ledger.bodyStarts(url, body);

      return starts.length >= count ? true : undefined;
    },
    { bound: harness.RECOVERY_BOUND, what },
  );
}

describe("a retried lost attempt is claimed after the previous attempt ended", () => {
  test("smallest reproduction: the retried stamp attempt is not claimed before the lost attempt ends", async () => {
    await harness.withScenario("ts_bug_retry_claim_order", async ({ url, workers }) => {
      const prog = lp.program("shared_async");
      const locator = "ledger_posting:shared_async";
      const w1 = workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, w1.pid);

        const started = await harness.whenRangeOpen(() =>
          app.start(prog.postLedger, { entryId: ENTRY })
        );

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        await waitBodyStarts(url, "sign", 1, "sign standing at its gate");
        await w1.killTree();
        const w2 = workers.start(locator, { name: "w2" });

        await harness.liveWorkerId(app, w2.pid);
        await ledger.openGate(url, lp.GATE_SIGN);
        await waitBodyStarts(url, "stamp", 1, "stamp standing at its gate");
        await w2.killTree();
        const w3 = workers.start(locator, { name: "w3" });

        await harness.liveWorkerId(app, w3.pid);
        await ledger.openGate(url, lp.GATE_STAMP);
        await waitBodyStarts(url, "stamp", 2, "stamp retried after the kill");

        const taskNumber = (await helpers.stepNumbersOfKind(app, run, "INLINE_TASK"))[4];

        assert.ok(taskNumber !== undefined, "missing stamp inline step");
        const ref = await mix.taskStepRun(app, run, taskNumber, prog.stamp);

        const facts = await harness.waitUntil(
          async () => {
            const read = await invariants.attempts(app, ref);

            return read.length >= 2 ? read : undefined;
          },
          { bound: harness.STEP_BOUND, what: "the two attempts of stamp" },
        );

        invariants.checkAttemptSequence(facts, { subject: "stamp" });
      });
    });
  }, 300_000);
});
