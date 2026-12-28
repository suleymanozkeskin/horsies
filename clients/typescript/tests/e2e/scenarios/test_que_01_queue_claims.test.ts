// Scenario QUE-01 extra queue tasks: retry claim order, a claim that no seat began, and a late release.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import { attemptClaim, findAttemptClaim, releaseAttempt, releaseFunction, type AttemptClaim } from "./claim_writes.ts";
import { loseClaimInOutage } from "./claims_again.ts";
import { countCallsOfNewSessions, countedCalls } from "./function_calls.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import * as qc from "./programs/queue_claims.ts";
import { WorkerOutage } from "./worker_outage.ts";

const STEP_BOUND = harness.STEP_BOUND;
const CLEAN_EXIT = 0;

const CLAIM_LOSSES = ["worker_stopped", "lease_ended", "worker_declared_dead"] as const;
/** Why the worker that claimed a task no longer holds it. */

type ClaimLoss = (typeof CLAIM_LOSSES)[number];

/** Take the claim of `holder` away in the way of `loss`; gives the state that `ops.health` then reads of the holder. The
 * peer takes no work of the scenario, so the task keeps the state that the loss of the claim gives it. */
async function loseClaim(
  loss: ClaimLoss,
  app: H.Perennial,
  workers: harness.Workers,
  holder: harness.WorkerProcess,
): Promise<H.WorkerStateCode> {
  switch (loss) {
    case "worker_stopped":
      assert.equal(await holder.terminate(), CLEAN_EXIT, holder.logTail());

      return "STOPPED";
    case "lease_ended":
      await helpersH.liveWorkerId(app, workers.start("queue_claim_peer_patient:shared_async", { name: "peer" }).pid);
      holder.stopSignal("SIGSTOP");

      return "LIVE";
    case "worker_declared_dead":
      await helpersH.liveWorkerId(app, workers.start("queue_claim_peer:shared_async", { name: "peer" }).pid);
      await holder.killParent();

      return "DECLARED_DEAD";
  }
}

async function waitTaskState(
  app: H.Perennial,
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
        assert.ok(quickEnded.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(attempts));
        // guarantee: R8
        assert.deepEqual(quickEnded.claimedAt, firstOpen.claimedAt, "the kill of another child took the claim away");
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

  for (const loss of CLAIM_LOSSES) {
    test(`que_01_a_claimed_task_that_no_seat_began_waits_again_after_its_worker_loses_the_claim [${loss}]`, async () => {
      await harness.withScenario("que01_claim_loss", async ({ url, workers }) => {
        const prog = qc.program();

        const holder = workers.start(
          loss === "lease_ended" ? "queue_claim_prefetch_two_patient:shared_async" : "queue_claim_prefetch_long_lease:shared_async",
          { name: "holder" },
        );

        await harness.openApp(prog.definitions, url, async (app) => {
          const holderId = await helpersH.liveWorkerId(app, holder.pid);

          await mix.sendTask(app, prog.hold, { key: "h" });
          await mix.waitBodyStarts(url, "hold", "h", 1);
          const quick = await mix.sendTask(app, prog.quick, { key: "q" });

          await waitTaskState(app, quick, "CLAIMED", "quick claimed ahead of the busy seat");
          const claimed = await invariants.attempts(app, quick);

          // guarantee: R8
          assert.ok(
            claimed.length === 1 && claimed[0]?.kind === "OPEN" && claimed[0].beganAt === undefined,
            JSON.stringify(claimed),
          );

          const holderState = await loseClaim(loss, app, workers, holder);
          const status = await helpers.taskStatusWithin(app, quick, "WAITING", { bound: STEP_BOUND });

          // guarantee: R8
          // guarantee: R7
          assert.ok(status.kind === "OPEN" && status.code === "WAITING", `${loss}: ${JSON.stringify(status)}`);
          // The state of the holder tells the causes apart: only the reaper needs a dead worker, only the lease a live one.
          assert.equal(
            (await helpersI.workerFacts(app, holderId)).state,
            holderState,
            `${loss}: another cause gave the task back`,
          );
          // guarantee: R8
          // guarantee: R7
          assert.deepEqual(await invariants.attempts(app, quick), [], `${loss}: the claim is read as an attempt`);

          if (holder.alive()) {
            await holder.killParent();
          }

          const last = workers.start("queue_claim_one_seat:shared_async", { name: "last" });
          const lastId = await helpersH.liveWorkerId(app, last.pid);

          await ledger.openGate(url, qc.holdGate("h"));
          assert.deepEqual(await helpers.waitForEnd(app, quick, { bound: harness.RECOVERY_BOUND }), {
            kind: "COMPLETED",
            value: { key: "q" },
          });
          const attempts = await invariants.attempts(app, quick);

          assert.equal(attempts.length, 1, `${loss}: ${JSON.stringify(attempts)}`);
          const attempt = helpersH.must(attempts[0], `${loss}: no attempt`);

          // guarantee: R8
          assert.equal(attempt.number, 1, `${loss}: ${JSON.stringify(attempt)}`);
          assert.ok(attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(attempt));
          assert.ok(invariants.isSameId(attempt.worker, lastId), JSON.stringify(attempt));
          const starts = await ledger.bodyStarts(url, "quick");
          const effects = (await ledger.effects(url)).filter((effect) => effect.effect === "quick");

          assert.deepEqual(starts.map((start) => [start.key, start.attempt]), [["q", 1]], JSON.stringify(starts));
          assert.deepEqual(effects.map((effect) => [effect.key, effect.attempt]), [["q", 1]], JSON.stringify(effects));
        });
      });
    }, 240_000);
  }

  test("que_01_a_worker_that_claims_a_task_again_uses_only_its_new_claim", async () => {
    // W1 claimed a task ahead of its busy seat and lost the claim in an outage. It claims the task again, at once or when
    // its seat gets free. Both claims name the same worker, so only the claim generation can refuse a release under the
    // lost one.
    await harness.withScenario("que01_claims_again", async ({ url, workers }) => {
      const prog = qc.program();
      await using outage = await WorkerOutage.create(url);
      const w1 = workers.start("queue_claim_prefetch_two_patient:shared_async", { name: "w1", databaseUrl: outage.url });

      await harness.openApp(prog.definitions, url, async (app) => {
        const w1Id = await helpersH.liveWorkerId(app, w1.pid);
        const peer = workers.start("queue_claim_peer_patient:shared_async", { name: "peer" });

        await helpersH.liveWorkerId(app, peer.pid);
        const hold = await mix.sendTask(app, prog.hold, { key: "h" });

        await mix.waitBodyStarts(url, "hold", "h", 1);
        const task = await mix.sendTask(app, prog.quickGated, { key: "q" });

        await waitTaskState(app, task, "CLAIMED", "the task claimed ahead of the busy seat");
        const lost = await loseClaimInOutage(app, url, outage, w1Id, task);

        // The release of the lost claim while the seat of W1 is busy: the task waits, or W1 holds it again.
        const first = await releaseAttempt(url, lost);

        // guarantee: R9
        assert.equal(first.answer, "LOST_CLAIM", "the release was not refused");
        // guarantee: R9
        assert.deepEqual(first.after, first.before, "the refused release changed the row");

        // The seat gets free, and the body stands at its gate under the new claim. The same release once more.
        await ledger.openGate(url, qc.holdGate("h"));
        await mix.waitBodyStarts(url, "quick_gated", "q", 1);
        const held = await attemptClaim(url, task);

        assert.deepEqual([held.state, held.workerId], ["BEGUN", lost.workerId], JSON.stringify([lost, held]));
        assert.ok(BigInt(held.claimGeneration) > BigInt(lost.claimGeneration), JSON.stringify([lost, held]));
        const second = await releaseAttempt(url, lost);

        // guarantee: R9
        assert.equal(second.answer, "LOST_CLAIM", "the release was not refused while the body ran");
        // guarantee: R9
        assert.deepEqual(second.after, second.before, "the refused release changed the row while the body ran");

        await ledger.openGate(url, qc.quickGate("q"));
        const taskEnd = await helpers.waitForEnd(app, task, { bound: STEP_BOUND });

        assert.deepEqual(taskEnd, { kind: "COMPLETED", value: { key: "q" } }, JSON.stringify(taskEnd));
        const starts = (await ledger.bodyStarts(url, "quick_gated")).map((start) => [start.key, start.attempt]);

        assert.deepEqual(starts, [["q", 1]], `the body of the task ran ${String(starts.length)} times`);
        const attempts = await invariants.attempts(app, task);
        const attempt = helpersH.must(attempts[0], "no attempt of the task");

        assert.equal(attempts.length, 1, JSON.stringify(attempts));
        assert.ok(attempt.kind === "ENDED" && invariants.isSameId(attempt.worker, w1Id), JSON.stringify(attempt));
        assert.deepEqual([attempt.number, attempt.claims], [1, 2], JSON.stringify(attempt));
        assert.ok(attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(attempt));
        const holdEnd = await helpers.waitForEnd(app, hold, { bound: STEP_BOUND });

        assert.deepEqual(holdEnd, { kind: "COMPLETED", value: { key: "h" } }, JSON.stringify(holdEnd));
        await invariants.checkEffectsOnce(url, { quick_gated: new Set(["q"]), hold: new Set(["h"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("quick_gated", "q")]: 1,
          [invariants.pairKey("hold", "h")]: 1,
        });
        assert.ok(w1.alive(), w1.logTail());

        for (const worker of [w1, peer]) {
          assert.equal(await worker.terminate(), CLEAN_EXIT, worker.logTail());
        }
      });
    });
  }, 240_000);

  test("que_01_a_worker_does_not_begin_a_task_that_another_worker_claimed_from_it", async () => {
    // W1 claimed a task ahead of its busy seat and lost the claim in an outage. W2 claimed the task, also behind a busy
    // seat. When the seat of W1 gets free, W1 begins the task under its lost claim. The row is claimed and not begun, so
    // only the claim fence of the begin can refuse that.
    await harness.withScenario("que01_lost_begin", async ({ url, workers }) => {
      const prog = qc.program();
      const locator = "queue_claim_prefetch_two_patient:shared_async";
      await using outage = await WorkerOutage.create(url);
      const w1 = workers.start(locator, { name: "w1", databaseUrl: outage.url });

      await harness.openApp(prog.definitions, url, async (app) => {
        const w1Id = await helpersH.liveWorkerId(app, w1.pid);
        const firstHold = await mix.sendTask(app, prog.hold, { key: "w1" });

        await mix.waitBodyStarts(url, "hold", "w1", 1);
        const task = await mix.sendTask(app, prog.quick, { key: "q" });

        await waitTaskState(app, task, "CLAIMED", "the task claimed by W1");
        const lost = await attemptClaim(url, task);

        // W1 is cut off, and W2 starts with two tasks to claim: one for its seat, one for the first of its two places.
        // No other worker lives, so only the first recovery pass of W2 gives the task of W1 back, and it takes the last
        // place of W2.
        outage.begin();
        const secondHold = await mix.sendTask(app, prog.hold, { key: "w2" });
        const filler = await mix.sendTask(app, prog.quick, { key: "filler" });
        const w2 = workers.start(locator, { name: "w2" });
        const w2Id = await helpersH.liveWorkerId(app, w2.pid);

        await mix.waitBodyStarts(url, "hold", "w2", 1);

        const claimOfW2: AttemptClaim = await harness.waitUntil(
          async () => {
            const claim = await findAttemptClaim(url, task);

            return claim !== undefined && claim.workerId !== lost.workerId ? claim : undefined;
          },
          { bound: STEP_BOUND, what: "the task claimed by W2" },
        );

        assert.equal(claimOfW2.state, "CLAIMED", JSON.stringify(claimOfW2));

        // W1 is back. W2 has no place left, so W1 claims the next task, behind its lost claim.
        const lastBeat = (await helpersI.workerFacts(app, w1Id)).lastBeatAt;

        outage.end();
        assert.equal(await helpersI.stateAtNextBeat(app, w1Id, lastBeat), "LIVE");
        const nextTask = await mix.sendTask(app, prog.quick, { key: "next" });

        await waitTaskState(app, nextTask, "CLAIMED", "the next task claimed by W1");
        assert.equal((await attemptClaim(url, nextTask)).workerId, lost.workerId);

        // The seat of W1 gets free. W1 begins its oldest claim first, the lost one, so the database answered that begin
        // when the next task runs.
        await ledger.openGate(url, qc.holdGate("w1"));
        await mix.waitBodyStarts(url, "quick", "next", 1);
        // guarantee: C7
        assert.deepEqual(await findAttemptClaim(url, task), claimOfW2, "W1 began a task that W2 holds");
        const startedKeys = (await ledger.bodyStarts(url, "quick")).map((start) => start.key);

        // guarantee: C9
        assert.deepEqual(startedKeys, ["next"], "W1 ran the body of W2");

        await ledger.openGate(url, qc.holdGate("w2"));

        for (const [run, key] of [[task, "q"], [filler, "filler"], [nextTask, "next"], [firstHold, "w1"], [secondHold, "w2"]] as const) {
          const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { key } }, JSON.stringify(end));
        }

        const attempts = await invariants.attempts(app, task);
        const attempt = helpersH.must(attempts[0], "no attempt of the task");

        assert.equal(attempts.length, 1, JSON.stringify(attempts));
        assert.ok(attempt.kind === "ENDED" && invariants.isSameId(attempt.worker, w2Id), JSON.stringify(attempt));
        assert.deepEqual([attempt.number, attempt.claims], [1, 2], JSON.stringify(attempt));
        await invariants.checkEffectsOnce(url, { quick: new Set(["q", "filler", "next"]), hold: new Set(["w1", "w2"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("quick", "q")]: 1,
          [invariants.pairKey("quick", "filler")]: 1,
          [invariants.pairKey("quick", "next")]: 1,
          [invariants.pairKey("hold", "w1")]: 1,
          [invariants.pairKey("hold", "w2")]: 1,
        });

        for (const worker of [w1, w2]) {
          assert.equal(await worker.terminate(), CLEAN_EXIT, worker.logTail());
        }
      });
    });
  }, 240_000);

  test("que_01_a_late_release_does_not_touch_a_row_that_another_worker_claimed", async () => {
    // W1 holds two claims ahead of its busy seat when an outage cuts it off. Their leases end and W2 claims both rows. W1
    // comes back, still holds the two lost claims, and releases them at its stop.
    await harness.withScenario("que01_late_release", async ({ url, workers }) => {
      const prog = qc.program();
      const locator = "queue_claim_prefetch_two_patient:shared_async";
      await using outage = await WorkerOutage.create(url);
      const w1 = workers.start(locator, { name: "w1", databaseUrl: outage.url });

      await harness.openApp(prog.definitions, url, async (app) => {
        const w1Id = await helpersH.liveWorkerId(app, w1.pid);
        const hold = await mix.sendTask(app, prog.hold, { key: "h" });

        await mix.waitBodyStarts(url, "hold", "h", 1);
        const begun = await mix.sendTask(app, prog.quickGated, { key: "begun" });
        const claimed = await mix.sendTask(app, prog.quickGated, { key: "claimed" });

        await waitTaskState(app, begun, "CLAIMED", "the first task claimed by W1");
        await waitTaskState(app, claimed, "CLAIMED", "the second task claimed by W1");
        const heldByW1 = [await attemptClaim(url, begun), await attemptClaim(url, claimed)];

        assert.deepEqual(heldByW1.map((claim) => claim.state), ["CLAIMED", "CLAIMED"], JSON.stringify(heldByW1));

        // W2 takes both rows once their leases ended: one begins on its free seat, the other stays claimed behind it.
        const w2 = workers.start(locator, { name: "w2" });
        const w2Id = await helpersH.liveWorkerId(app, w2.pid);

        outage.begin();
        await mix.waitBodyStarts(url, "quick_gated", "begun", 1);

        const claimedByW2 = await harness.waitUntil(
          async () => {
            const claim = await findAttemptClaim(url, claimed);

            return claim !== undefined && claim.workerId !== heldByW1[1]?.workerId ? claim : undefined;
          },
          { bound: STEP_BOUND, what: "the second row claimed by W2" },
        );

        const begunByW2 = await attemptClaim(url, begun);

        assert.deepEqual([begunByW2.state, claimedByW2.state], ["BEGUN", "CLAIMED"]);

        // W1 reaches the database again and stops. Its sessions after the outage are new, so their calls are counted: both
        // late releases ran before the rows are read.
        const lastBeat = (await helpersI.workerFacts(app, w1Id)).lastBeatAt;

        await countCallsOfNewSessions(url);
        outage.end();
        assert.equal(await helpersI.stateAtNextBeat(app, w1Id, lastBeat), "LIVE");
        assert.equal(await w1.terminate(), CLEAN_EXIT, w1.logTail());
        const sqlFunction = await releaseFunction(url);

        await harness.waitUntil(
          async () => ((await countedCalls(url, sqlFunction)) >= 2 ? true : undefined),
          { bound: STEP_BOUND, what: "the two late releases of W1" },
        );
        // guarantee: R9
        assert.deepEqual(await findAttemptClaim(url, claimed), claimedByW2, "the late release changed a claimed row");
        // guarantee: R9
        assert.deepEqual(await findAttemptClaim(url, begun), begunByW2, "the late release changed a begun row");

        for (const gate of [qc.holdGate("h"), qc.quickGate("begun"), qc.quickGate("claimed")]) {
          await ledger.openGate(url, gate);
        }

        for (const [run, key] of [[begun, "begun"], [claimed, "claimed"]] as const) {
          assert.deepEqual(await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND }), {
            kind: "COMPLETED",
            value: { key },
          });
          const attempts = await invariants.attempts(app, run);

          assert.equal(attempts.length, 1, JSON.stringify(attempts));
          const attempt = helpersH.must(attempts[0], `${key}: no attempt`);

          assert.equal(attempt.number, 1, JSON.stringify(attempt));
          assert.ok(attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(attempt));
          assert.ok(invariants.isSameId(attempt.worker, w2Id), JSON.stringify(attempt));
        }

        assert.deepEqual(await helpers.waitForEnd(app, hold, { bound: harness.RECOVERY_BOUND }), {
          kind: "COMPLETED",
          value: { key: "h" },
        });
        await invariants.checkEffectsOnce(url, { quick_gated: new Set(["begun", "claimed"]), hold: new Set(["h"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("quick_gated", "begun")]: 1,
          [invariants.pairKey("quick_gated", "claimed")]: 1,
          [invariants.pairKey("hold", "h")]: 2,
        });
        assert.equal(await w2.terminate(), CLEAN_EXIT, w2.logTail());
      });
    });
  }, 300_000);
});
