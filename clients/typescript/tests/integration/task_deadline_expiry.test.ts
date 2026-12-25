// A task whose first-attempt deadline passes is never claimed, and a waiter of such a run is woken with
// DEADLINE_PASSED.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Deadline,
  Definitions,
  Duration,
  Retention,
  Retry,
  TestRuntime,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { requireDevAddon } from "../../horsies/src/native/dev-addon.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const TEST_TIMEOUT_MS = 60_000;

const ECHO_TASK = defineTask({
  name: "ts_deadline_expiry_echo",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const DEFS = Definitions({
  tasks: [implement(ECHO_TASK, async (_a, s) => ok(s))],
});

async function runIdle(rt: TestRuntime): Promise<void> {
  assertOk(await rt.runUntilIdle({ maxItems: 500 }));
}

describe("task deadline expiry", () => {
  test("a task sent with a deadline that is already past is never claimed", async () => {
    await withTempDatabase("expiry_past", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(DEFS, { url: dbUrl }));

      try {
        const now = assertOk(await rt.clock.now());
        const past = new Date(now.toDate().getTime() - 5 * 60_000);

        const sent = await rt.app.send(ECHO_TASK, "late", {
          deadline: Deadline.firstAttempt({ startBy: past }),
        });

        if (sent.kind === "SENT") {
          await runIdle(rt);

          const ended = await rt.app.wait(sent.run, { maxWait: Duration.seconds(5) });
          const attempts = assertOk(await rt.app.attempts(sent.run));

          assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));

          if (ended.kind === "NOT_COMPLETED") {
            assert.equal(ended.reason.kind, "DEADLINE_PASSED", JSON.stringify(ended));
          }

          assert.equal(attempts.length, 0, JSON.stringify(attempts));
        } else {
          assert.equal(sent.kind, "NOT_SENT", JSON.stringify(sent));
        }
      } finally {
        await rt.close();
      }
    });
  }, TEST_TIMEOUT_MS);

  test("a waiter of a run whose deadline passes before its first attempt is woken with DEADLINE_PASSED", async () => {
    await withTempDatabase("expiry_waiter", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(DEFS, { url: dbUrl }));

      try {
        const paused = await rt.app.queues.pause("default", { reason: "hold the run" });

        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));

        const sent = await rt.app.send(ECHO_TASK, "held", {
          deadline: Deadline.firstAttempt({ startBy: Duration.seconds(10) }),
        });

        assert.equal(sent.kind, "SENT", JSON.stringify(sent));

        if (sent.kind !== "SENT") {
          return;
        }

        let settled = false;

        const waiter = rt.app.wait(sent.run, { maxWait: Duration.seconds(60) }).then((res) => {
          settled = true;

          return res;
        });

        await new Promise<void>((resolve) => setTimeout(resolve, 500));
        assert.equal(settled, false, "waiter finished before deadline passed");

        assertOk(await rt.clock.advance(Duration.seconds(20)));
        await runIdle(rt);

        const ended = await waiter;

        assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));

        if (ended.kind === "NOT_COMPLETED") {
          assert.equal(ended.reason.kind, "DEADLINE_PASSED", JSON.stringify(ended));
        }
      } finally {
        await rt.close();
      }
    });
  }, TEST_TIMEOUT_MS);
});
