// Scenario QUE-01 extra queue tasks: retry claim order, a claim ahead across child death, and a stale release.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as qc from "./programs/queue_claims.ts";

const STEP_BOUND = harness.STEP_BOUND;
const SELF_STOPPED_BY_LIVENESS_EXIT = 5;
const CLEAN_EXIT = 0;

function plainAttempts(facts: readonly H.AttemptFacts[]): unknown {
  return JSON.parse(JSON.stringify(facts, (_key, value: unknown) => {
    if (
      value !== null
      && typeof value === "object"
      && typeof (value as { readonly toText?: unknown }).toText === "function"
    ) {
      return (value as { toText(): string }).toText();
    }

    return value;
  })) as unknown;
}

function workerTreePids(worker: harness.WorkerProcess): Set<number> {
  return new Set([worker.pid, ...worker.descendants()]);
}

async function waitTaskState(
  app: H.Horsies,
  run: H.TaskRunRef<unknown, unknown, unknown>,
  code: string,
  what: string,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const found = await app.state(run);

      if (found.kind !== "FOUND") {
        return undefined;
      }

      return found.value.state.kind === "OPEN" && found.value.state.code === code ? true : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

async function waitBody(url: string, body: string, key: string, what: string): Promise<ledger.BodyStart[]> {
  return await harness.waitUntil(
    async () => {
      const starts = await ledger.bodyStarts(url, body);

      return starts.some((start) => start.key === key) ? starts : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

describe("QUE-01 queue claims of retries, child death and stale release", () => {
  test("que_01_a_retry_joins_the_claim_order_at_its_new_due_time", async () => {
    await harness.withScenario("que01_retry_order", async ({ url, workers }) => {
      const prog = qc.program();
      const worker = workers.start("queue_claim_one_seat:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const first = await harness.whenRangeOpen(() => app.send(prog.orderedRetry, { key: "a" }));

        assert.equal(first.kind, "SENT", JSON.stringify(first));

        if (first.kind !== "SENT") {
          return;
        }

        await harness.waitUntil(
          async () => {
            const starts = await ledger.bodyStarts(url, "claim_order");

            return starts.some((start) => start.key === "a" && start.attempt === 1) ? true : undefined;
          },
          { bound: STEP_BOUND, what: "the first attempt of task a at its gate" },
        );
        const second = await app.send(prog.orderedOk, { key: "b" });

        assert.equal(second.kind, "SENT", JSON.stringify(second));

        if (second.kind !== "SENT") {
          return;
        }

        await waitTaskState(app, second.run, "WAITING", "task b waiting behind the one seat");
        await ledger.openGate(url, qc.RETRY_GATE);
        const firstEnd = await helpers.waitForEnd(app, first.run, { bound: STEP_BOUND });
        const secondEnd = await helpers.waitForEnd(app, second.run, { bound: STEP_BOUND });

        assert.deepEqual(firstEnd, { kind: "COMPLETED", value: { key: "a" } }, JSON.stringify(firstEnd));
        assert.deepEqual(secondEnd, { kind: "COMPLETED", value: { key: "b" } }, JSON.stringify(secondEnd));
        const starts = await ledger.bodyStarts(url, "claim_order");
        const order = starts.map((start) => [start.key, start.attempt] as const);

        // guarantee: R5
        assert.deepEqual(order, [["a", 1], ["b", 1], ["a", 2]], JSON.stringify(order));
        await invariants.checkEffectsOnce(url, { claim_order: new Set(["a", "b"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("claim_order", "a")]: 2,
          [invariants.pairKey("claim_order", "b")]: 1,
        });
        const exit = await worker.terminate();

        assert.equal(exit, CLEAN_EXIT);
      });
    });
  }, 180_000);

  test("que_01_a_claimed_task_of_a_killed_child_runs_once_with_no_lost_attempt", async () => {
    await harness.withScenario("que01_claimed_child", async ({ url, workers }) => {
      const prog = qc.program();
      const worker = workers.start("queue_claim_prefetch:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const hold = await harness.whenRangeOpen(() => app.send(prog.hold, { key: "h" }));

        assert.equal(hold.kind, "SENT", JSON.stringify(hold));

        if (hold.kind !== "SENT") {
          return;
        }

        const holdStarts = await waitBody(url, "hold", "h", "the hold body on the only child");
        const quick = await app.send(prog.quick, { key: "q" });

        assert.equal(quick.kind, "SENT", JSON.stringify(quick));

        if (quick.kind !== "SENT") {
          return;
        }

        await waitTaskState(app, quick.run, "CLAIMED", "the quick task claimed ahead behind the busy seat");
        const before = await app.attempts(quick.run);

        assert.equal(before.kind, "FOUND", JSON.stringify(before));
        assert.equal(before.kind === "FOUND" ? before.value.length : -1, 1, JSON.stringify(before));
        const firstOpen = before.kind === "FOUND" ? before.value[0] : undefined;

        assert.ok(firstOpen !== undefined && firstOpen.kind === "OPEN" && firstOpen.beganAt === undefined, JSON.stringify(before));
        process.kill(holdStarts[0]?.pid ?? -1, "SIGKILL");
        const quickEnd = await helpers.waitForEnd(app, quick.run, { bound: STEP_BOUND });

        assert.deepEqual(quickEnd, { kind: "COMPLETED", value: { key: "q" } }, JSON.stringify(quickEnd));
        assert.ok(worker.alive(), "the worker parent died with its isolated child");
        const attempts = await invariants.attempts(app, quick.run);

        assert.equal(attempts.length, 1, JSON.stringify(attempts));
        const quickEnded = attempts[0];

        assert.ok(quickEnded !== undefined && quickEnded.kind === "ENDED", JSON.stringify(attempts));
        // guarantee: R8
        assert.ok(quickEnded.kind === "ENDED" && quickEnded.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(attempts));
        const quickStarts = await ledger.bodyStarts(url, "quick");

        assert.deepEqual(
          quickStarts.map((start) => [start.key, start.attempt]),
          [["q", 1]],
          JSON.stringify(quickStarts),
        );
        await invariants.checkEffectsOnce(url, { quick: new Set(["q"]) });
        await ledger.openGate(url, qc.holdGate("h"));
        const holdEnd = await helpers.waitForEnd(app, hold.run, { bound: STEP_BOUND });

        assert.deepEqual(holdEnd, { kind: "COMPLETED", value: { key: "h" } }, JSON.stringify(holdEnd));
        await invariants.checkEffectsOnce(url, { quick: new Set(["q"]), hold: new Set(["h"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("quick", "q")]: 1,
          [invariants.pairKey("hold", "h")]: 2,
        });
        const exit = await worker.terminate();

        assert.equal(exit, CLEAN_EXIT);
      });
    });
  }, 180_000);

  test("que_01_a_stale_release_does_not_touch_a_reclaimed_and_completed_row", async () => {
    await harness.withScenario("que01_stale_release", async ({ url, workers }) => {
      const prog = qc.program();
      const w1 = workers.start("queue_claim_prefetch:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const w1Id = await helpersH.liveWorkerId(app, w1.pid);
        const hold = await harness.whenRangeOpen(() => app.send(prog.hold, { key: "h" }));

        assert.equal(hold.kind, "SENT", JSON.stringify(hold));

        if (hold.kind !== "SENT") {
          return;
        }

        const holdStarts = await waitBody(url, "hold", "h", "the hold body of W1 on the only child");
        const quick = await app.send(prog.quick, { key: "t" });

        assert.equal(quick.kind, "SENT", JSON.stringify(quick));

        if (quick.kind !== "SENT") {
          return;
        }

        await waitTaskState(app, quick.run, "CLAIMED", "task t claimed ahead by W1");
        const w1Pids = workerTreePids(w1);
        w1.stopSignal("SIGSTOP");
        const w2 = workers.start("queue_claim_one_seat:shared_async", { name: "w2" });
        const w2Id = await helpersH.liveWorkerId(app, w2.pid);
        const quickEnd = await helpers.waitForEnd(app, quick.run, { bound: harness.RECOVERY_BOUND });

        assert.deepEqual(quickEnd, { kind: "COMPLETED", value: { key: "t" } }, JSON.stringify(quickEnd));
        const attempts = await invariants.attempts(app, quick.run);

        // guarantee: R7
        assert.equal(attempts.length, 1, JSON.stringify(attempts));
        const quickEnded = attempts[0];

        assert.ok(quickEnded !== undefined && quickEnded.kind === "ENDED", JSON.stringify(attempts));

        if (quickEnded.kind !== "ENDED") {
          return;
        }

        assert.equal(quickEnded.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(attempts));
        assert.ok(invariants.isSameId(quickEnded.worker, w2Id), JSON.stringify(quickEnded));
        const quickStarts = await ledger.bodyStarts(url, "quick");

        assert.equal(quickStarts.length, 1, JSON.stringify(quickStarts));
        // Read now: the child process that ran the body can start after the worker is live.
        assert.ok(quickStarts[0] !== undefined && workerTreePids(w2).has(quickStarts[0].pid), JSON.stringify(quickStarts));
        process.kill(holdStarts[0]?.pid ?? -1, "SIGKILL");
        const stateBefore = await app.state(quick.run);
        const attemptsBefore = await invariants.attempts(app, quick.run);
        const effectsBefore = await ledger.effects(url);
        const startsBefore = await ledger.bodyStarts(url);
        w1.stopSignal("SIGCONT");
        const exitCode = await w1.waitForExit(harness.durationMs(harness.WORKER_STOP_BOUND));

        assert.equal(exitCode, SELF_STOPPED_BY_LIVENESS_EXIT, `${String(exitCode)}: ${w1.logTail()}`);
        assert.deepEqual(await w1.leakedChildren(), []);
        assert.deepEqual(await app.state(quick.run), stateBefore, "the stale release changed the re-claimed row");
        // guarantee: R9
        assert.deepEqual(
          plainAttempts(await invariants.attempts(app, quick.run)),
          plainAttempts(attemptsBefore),
          "the stale release changed its attempt",
        );
        assert.deepEqual(await ledger.effects(url), effectsBefore, "the stale release applied an effect");
        assert.deepEqual(await ledger.bodyStarts(url), startsBefore, "the stale release started a body");
        await ledger.openGate(url, qc.holdGate("h"));
        const holdEnd = await helpers.waitForEnd(app, hold.run, { bound: harness.RECOVERY_BOUND });

        assert.deepEqual(holdEnd, { kind: "COMPLETED", value: { key: "h" } }, JSON.stringify(holdEnd));
        await invariants.checkEffectsOnce(url, { quick: new Set(["t"]), hold: new Set(["h"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("quick", "t")]: 1,
          [invariants.pairKey("hold", "h")]: 2,
        });
        const w2Exit = await w2.terminate();

        assert.equal(w2Exit, CLEAN_EXIT);
        void w1Id;
        void w1Pids;
      });
    });
  }, 240_000);
});
