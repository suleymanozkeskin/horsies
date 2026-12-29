// Scenario ADP-01, the task timeout: Perennial writes the timeout of a task only after its child process exited.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { ExitWatch } from "./exit_watch.ts";
import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as invariants from "./invariants.ts";
import * as mix from "./mix.ts";
import { program } from "./programs/task_timeout.ts";
import { microsToDate } from "./time.ts";

describe("ADP-01 task timeout", () => {
  test("adp_01_a_timeout_is_written_only_after_the_child_process_exited", async () => {
    await harness.withScenario("adp01_timeout", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("task_timeout:isolated", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const run = await mix.sendTask(app, prog.holdMemory, { key: "m" });
        const start = helpersH.must((await mix.waitBodyStarts(url, "hold_memory", "m", 1))[0], "no body start");
        const child = await ExitWatch.start(url, [start.pid]);
        let end: invariants.WaitLike;
        let running: number[];

        try {
          end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
          running = child.stillRunning();
        } finally {
          await child.stop();
        }

        assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
        // SAFETY: a `NOT_COMPLETED` answer holds the reason of the run, and every reason has a kind and a code.
        const reason = end.reason as { readonly kind: string; readonly code: string };

        assert.equal(`${reason.kind} ${reason.code}`, "BUILT_IN_FAILURE TASK_TIMEOUT", JSON.stringify(end));
        // guarantee: R15
        assert.deepEqual(running, [], "the timed-out child ran when the caller read the timeout");
        const attempts = await invariants.attempts(app, run);

        assert.equal(attempts.length, 1, JSON.stringify(attempts));
        const attempt = helpersH.must(attempts[0], "no attempt");

        if (attempt.kind !== "ENDED") {
          throw new Error(`the attempt did not end: ${JSON.stringify(attempt)}`);
        }

        // The API gives the end time in whole milliseconds, so the time of the watch loses its microseconds too.
        const ranAfter = microsToDate(child.lastRanAfter());

        // guarantee: R15
        assert.ok(
          attempt.end.endedAt.toDate().getTime() >= ranAfter.getTime(),
          `the timeout ended at ${attempt.end.endedAt.toDate().toISOString()}, the timed-out child ran after ${ranAfter.toISOString()}`,
        );
        assert.equal(await worker.terminate(), 0, worker.logTail());
      });
    });
  }, 180_000);
});
