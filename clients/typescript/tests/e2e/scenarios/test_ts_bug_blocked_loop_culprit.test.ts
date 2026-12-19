// Smallest reproduction of the TypeScript product finding that the blocked-loop tests of MIX-01, MIX-02 and MIX-03
// hit: the TypeScript client never marks the task run that holds the host event loop (`addon.loopHold(taskId)` and
// `loopRelease()` around the synchronous part of each task body and each continuation; the native bridge has the
// methods in bridge/src/child/loop_watch.rs, but v9/app.ts calls none of them). The host-loop watch of a shared async
// child therefore samples holder Unknown, the worker kills the shared child without naming a culprit, and the culprit
// ends ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS (or ATTEMPT_CRASHED_ITS_CHILD_PROCESS when it was alone in the child)
// instead of TASK_BLOCKED_EVENT_LOOP. A neighbour also ends ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS instead of
// NEIGHBOUR_BLOCKED_LOOP.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersM from "./helpers_m.ts";
import * as invariants from "./invariants.ts";
import * as mix from "./mix.ts";
import { program } from "./programs/claims.ts";

const LOCATOR = "mix_claims:shared_async";

describe("TypeScript finding: a blocked shared event loop names its culprit", () => {
  test.failing("smallest reproduction: a shared async task that blocks the event loop ends with TASK_BLOCKED_EVENT_LOOP", async () => {
    await harness.withScenario("ts_bug_blocked_loop", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start(LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const culprit = await mix.sendTask(app, prog.blocker, { claimId: "ts-bug", seconds: 30 });

        await mix.waitBodyStarts(url, "block", "ts-bug", 1);
        const end = await helpersH.waitForEnd(app, culprit, { bound: mix.LOOP_BLOCK_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { claimId: "ts-bug" } }, JSON.stringify(end));
        const attempts = await invariants.attempts(app, culprit);

        assert.equal(attempts.length, 2, JSON.stringify(attempts));
        const first = helpersM.endedAttempt(attempts, 0, "blocker");

        assert.equal(first.end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(first));

        if (first.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
          assert.equal(first.end.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(first));
        }
      });
    });
  }, 120_000);
});
