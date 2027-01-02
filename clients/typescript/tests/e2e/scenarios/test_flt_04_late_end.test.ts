// Scenario FLT-04, a late end that the worker itself sends: it lost the answer to the commit of an end, so it sends the
// end again, and the retry already runs on another worker.

import assert from "node:assert/strict";
import { test } from "bun:test";

import { attemptClaim, findAttemptClaim } from "./claim_writes.ts";
import { comparable } from "./helpers_feed.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import * as qc from "./programs/queue_claims.ts";
import { WorkerOutage, type WatchedCommit } from "./worker_outage.ts";

/** Both workers have this timing, so neither stops itself nor declares the other dead in the outage of some seconds. */
const PATIENT_WORKER = "queue_claim_prefetch_two_patient:shared_async";

/** The SQL function that a worker calls for the end of an attempt (core/store/src/broker/terminalization.rs). */
const END_FUNCTION = "perennial_end_task_run_batch";

async function answered(commit: WatchedCommit): Promise<void> {
  await harness.waitUntil(async () => (commit.isAnswered ? true : undefined), {
    bound: harness.STEP_BOUND,
    what: `the committed call of ${commit.function} by the worker`,
  });
}

test("flt_04_an_end_sent_again_after_a_lost_answer_does_not_touch_the_retry", async () => {
  await harness.withScenario("flt04_late_end", async ({ url, workers }) => {
    const prog = qc.program();
    await using outage = await WorkerOutage.create(url);
    const firstEnd = outage.watchCommit(END_FUNCTION, "LOST");
    const w1 = workers.start(PATIENT_WORKER, { name: "w1", databaseUrl: outage.url });

    await harness.openApp(prog.definitions, url, async (app) => {
      const w1Id = await helpersH.liveWorkerId(app, w1.pid);
      const run = await mix.sendTask(app, prog.gatedRetry, { key: "r" });

      await mix.waitBodyStarts(url, "gated_retry", "r", 1);
      const w2 = workers.start(PATIENT_WORKER, { name: "w2" });
      const w2Id = await helpersH.liveWorkerId(app, w2.pid);

      // Attempt 1 fails. The database commits its end, and W1 loses the answer together with every connection.
      await ledger.openGate(url, qc.attemptGate("r", 1));
      await answered(firstEnd);
      await mix.waitBodyStarts(url, "gated_retry", "r", 2);
      const attempts = await invariants.attempts(app, run);

      assert.equal(attempts.length, 2, JSON.stringify(attempts));
      const first = helpersH.must(attempts[0], "no first attempt");
      const second = helpersH.must(attempts[1], "no second attempt");

      assert.ok(first.kind === "ENDED" && invariants.isSameId(first.worker, w1Id), JSON.stringify(attempts));
      assert.ok(first.kind === "ENDED" && first.end.kind === "ATTEMPT_FAILED", JSON.stringify(attempts));
      assert.ok(second.kind === "OPEN" && invariants.isSameId(second.worker, w2Id), JSON.stringify(attempts));
      const claimOfW2 = await attemptClaim(url, run);

      // W1 reaches the database again and sends the end once more. Attempt 2 stands at its gate on W2.
      const secondEnd = outage.watchCommit(END_FUNCTION, "FORWARDED");

      outage.end();
      await answered(secondEnd);
      const afterSecondEnd = await invariants.attempts(app, run);

      // guarantee: C20
      // guarantee: E1
      assert.deepEqual(comparable(afterSecondEnd), comparable(attempts), "the end that W1 sent again changed an attempt");
      // guarantee: C20
      // guarantee: E1
      assert.deepEqual(await findAttemptClaim(url, run), claimOfW2, "the end that W1 sent again took the claim of W2");

      await ledger.openGate(url, qc.attemptGate("r", 2));
      const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

      assert.deepEqual(end, { kind: "COMPLETED", value: { key: "r" } }, JSON.stringify(end));
      const atEnd = await invariants.attempts(app, run);
      const firstAtEnd = helpersH.must(atEnd[0], "no first attempt at the end");
      const secondAtEnd = helpersH.must(atEnd[1], "no second attempt at the end");

      assert.deepEqual(comparable(firstAtEnd), comparable(first), JSON.stringify(firstAtEnd));
      assert.ok(secondAtEnd.kind === "ENDED" && invariants.isSameId(secondAtEnd.worker, w2Id), JSON.stringify(secondAtEnd));
      assert.ok(secondAtEnd.kind === "ENDED" && secondAtEnd.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(secondAtEnd));
      await invariants.checkEffectsOnce(url, { gated_retry: new Set(["r"]) });
      await invariants.checkBodyStarts(url, { [invariants.pairKey("gated_retry", "r")]: 2 });

      for (const worker of [w1, w2]) {
        assert.equal(await worker.terminate(), 0, worker.logTail());
      }
    });
  });
}, 240_000);
