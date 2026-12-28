// Scenario QUE-01, the places of a capped queue and the queue of a wake-up: a claimed run, a stopping run and an open
// wake-up each keep a place of their queue, and a wake-up waits on the queue that its function declares.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import {
  CAP,
  EAST,
  Go,
  STAY_AWAKE_GATE,
  WEST,
  awakeStepKeys,
  holdGate,
  program,
  type PlaceIn,
  type Program,
} from "./programs/queue_places.ts";
import { microsOf } from "./time.ts";

const STEP_BOUND = harness.STEP_BOUND;

/** How long a signalled run must stay open on its paused queue. A wake-up that no pause holds has ended 0.03 to
 * 0.05 s after the signal (Python client, 16 cores, three test processes at once). */
const PAUSE_HELD_FOR = H.Duration.seconds(2);

type WaiterRun = H.DurableRunRef<PlaceIn, PlaceIn, never>;

/** The state of a task run that has not ended. */
async function openCode(app: H.Perennial, run: invariants.AnyTaskRunRef): Promise<string> {
  const found = await app.state(run);

  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  if (found.kind !== "FOUND" || found.value.state.kind !== "OPEN") {
    assert.fail(`${run.id.toText()} is not open: ${JSON.stringify(found)}`);
  }

  return found.value.state.code;
}

async function checkCompleted(
  app: H.Perennial,
  run: invariants.AnyTaskRunRef | invariants.AnyWorkflowRunRef,
  key: string,
): Promise<void> {
  const end = await invariants.waitWorkflow(app, run, STEP_BOUND);

  assert.deepEqual(end, { kind: "COMPLETED", value: { key } }, `${key}: ${JSON.stringify(end)}`);
}

/** Sends a run to the queue that is claimed after the capped one, and waits for its end: then a claim that began after
 * this send has passed over the runs that wait on the capped queue. */
async function letAClaimPassOverTheCappedQueue(app: H.Perennial, prog: Program): Promise<void> {
  await checkCompleted(app, await mix.sendTask(app, prog.afterCapped, { key: "control" }), "control");
}

async function holdPlaceStarts(url: string): Promise<ledger.BodyStart[]> {
  return await ledger.bodyStarts(url, "hold_place");
}

describe("QUE-01 the places of a capped queue and the queue of a wake-up", () => {
  test("que_01_a_run_claimed_ahead_of_a_busy_seat_keeps_a_place_of_its_queue", async () => {
    await harness.withScenario("que01_claimed_place", async ({ url, workers }) => {
      const prog = program();
      const first = workers.start("queue_places_claims_ahead:isolated", { name: "w1" });
      const keys = ["a", "b", "c"];

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, first.pid);

        const batch = await harness.whenRangeOpen(() =>
          app.sendBatch(prog.holdPlace, keys.map((key) => ({ input: { key } })))
        );

        assert.equal(batch.kind, "BATCH_SENT", JSON.stringify(batch));

        if (batch.kind !== "BATCH_SENT") {
          return;
        }

        const runs = batch.answers.map((answer) => answer.run);

        const before = await harness.waitUntil(
          async () => {
            const codes: string[] = [];

            for (const run of runs) {
              codes.push(await openCode(app, run));
            }

            return codes.includes("RUNNING") && codes.includes("CLAIMED") ? codes : undefined;
          },
          { bound: STEP_BOUND, what: "one run begun and one claimed ahead" },
        );

        assert.deepEqual([...before].sort(), ["CLAIMED", "RUNNING", "WAITING"], JSON.stringify(before));
        const claimed = helpersH.must(runs[before.indexOf("CLAIMED")], "no claimed run");
        const attempts = await invariants.attempts(app, claimed);

        assert.equal(attempts.length, 1, JSON.stringify(attempts));
        const open = helpersH.must(attempts[0], "no attempt");

        assert.ok(open.kind === "OPEN" && open.beganAt === undefined, JSON.stringify(attempts));

        // One run holds a seat and one is only claimed. The second worker has free seats: the cap of two leaves no place.
        const second = workers.start("queue_places_free_task_seats:isolated", { name: "w2" });

        await helpersH.liveWorkerId(app, second.pid);
        await letAClaimPassOverTheCappedQueue(app, prog);
        const controls = await ledger.bodyStarts(url, "after_capped");

        assert.ok(
          controls.length === 1 && second.descendants().includes(helpersH.must(controls[0], "no control").pid),
          `the second worker did not claim: ${JSON.stringify(controls)}`,
        );
        const after: string[] = [];

        for (const run of runs) {
          after.push(await openCode(app, run));
        }

        // guarantee: C5
        assert.deepEqual(
          after,
          before,
          `a claimed run gave no place of the cap of ${String(CAP)}: ${JSON.stringify(before)}, then ${JSON.stringify(after)}`,
        );
        assert.equal((await holdPlaceStarts(url)).length, 1, JSON.stringify(await holdPlaceStarts(url)));

        for (const key of keys) {
          await ledger.openGate(url, holdGate(key));
        }

        for (const [index, key] of keys.entries()) {
          await checkCompleted(app, helpersH.must(runs[index], `no run ${key}`), key);
        }

        await invariants.checkEffectsOnce(url, { hold_place: new Set(keys), after_capped: new Set(["control"]) });
      });
    });
  }, 300_000);

  test("que_01_a_stopping_run_keeps_its_place_of_the_queue_until_it_ends", async () => {
    await harness.withScenario("que01_stopping_place", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("queue_places_free_task_seats:isolated", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const stopping = await mix.sendTask(app, prog.holdPlace, { key: "stopping" });
        const running = await mix.sendTask(app, prog.holdPlace, { key: "running" });

        for (const key of ["stopping", "running"]) {
          await mix.waitBodyStarts(url, "hold_place", key, 1);
        }

        const waiting = await mix.sendTask(app, prog.holdPlace, { key: "waiting" });
        const cancelled = await app.cancel(stopping, { scope: "STOP_IF_RUNNING", reason: "scenario" });

        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
        await letAClaimPassOverTheCappedQueue(app, prog);
        const codes = [await openCode(app, stopping), await openCode(app, running), await openCode(app, waiting)];

        assert.deepEqual(codes.slice(0, 2), ["CANCELLING", "RUNNING"], JSON.stringify(codes));
        // guarantee: C5
        assert.equal(
          codes[2],
          "WAITING",
          `the stopping run gave back its place of the cap of ${String(CAP)} before its end: ${JSON.stringify(codes)}`,
        );

        await ledger.openGate(url, holdGate("stopping"));
        await mix.waitBodyStarts(url, "hold_place", "waiting", 1);
        const stopped = helpersH.must((await helpersJ.attemptsOfRun(app, stopping))[0], "no attempt of the stopping run");

        assert.equal(stopped.end.kind, "ATTEMPT_CANCELLED", JSON.stringify(stopped));

        for (const [key, run] of [["running", running], ["waiting", waiting]] as const) {
          await ledger.openGate(url, holdGate(key));
          await checkCompleted(app, run, key);
        }

        const admitted = helpersH.must((await helpersJ.attemptsOfRun(app, waiting))[0], "no attempt of the waiting run");

        // guarantee: C5
        assert.ok(
          admitted.claimedAt.toDate().getTime() >= stopped.end.endedAt.toDate().getTime(),
          `claimed before the end of the stopping run: ${JSON.stringify(admitted)}, ${JSON.stringify(stopped)}`,
        );
      });
    });
  }, 300_000);

  test("que_01_an_open_wake_up_keeps_a_place_of_its_queue", async () => {
    await harness.withScenario("que01_awake_place", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("queue_places_free_task_seats:isolated", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const run = await helpersH.startWorkflow(app, prog.holdAPlaceAwake, { key: "awake" });

        await mix.waitBodyStarts(url, "stay_awake", "awake", 1);
        await harness.waitUntil(
          async () => ((await holdPlaceStarts(url)).length > 0 ? true : undefined),
          { bound: STEP_BOUND, what: "a step on the place that the wake-up leaves" },
        );
        await letAClaimPassOverTheCappedQueue(app, prog);
        const begun = (await holdPlaceStarts(url)).map((start) => start.key);

        // guarantee: D62p
        assert.equal(
          begun.length,
          CAP - 1,
          `the open wake-up has no place of the cap of ${String(CAP)}: steps ${JSON.stringify(begun)} began beside it`,
        );

        // The wake-up ends its inline step, waits for its steps and suspends: its place goes to the second step.
        await ledger.openGate(url, STAY_AWAKE_GATE);

        for (const key of awakeStepKeys("awake")) {
          await mix.waitBodyStarts(url, "hold_place", key, 1);
        }

        const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");

        assert.deepEqual(wakeUps.map((wakeUp) => wakeUp.endedHow), ["SUSPENDED"], JSON.stringify(wakeUps));
        const suspended = helpersH.must(wakeUps[0], "no wake-up");
        const secondStart = helpersH.must((await holdPlaceStarts(url))[1], "no second step");

        assert.ok(
          secondStart.startedAt >= microsOf(suspended.endedAt),
          `${JSON.stringify(secondStart)}, ${JSON.stringify(suspended)}`,
        );

        for (const key of awakeStepKeys("awake")) {
          await ledger.openGate(url, holdGate(key));
        }

        const end = await app.wait(run, { maxWait: STEP_BOUND });

        assert.deepEqual(
          end,
          { kind: "COMPLETED", value: { key: "awake" } },
          `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
        );
        await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);

  test("que_01_a_wake_up_waits_on_the_queue_that_its_function_declares", async () => {
    await harness.withScenario("que01_wake_up_queue", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("queue_places_free_task_seats:isolated", { name: "w1" });
      const east = { queue: EAST.name, waiter: prog.waitOnEast };
      const west = { queue: WEST.name, waiter: prog.waitOnWest };

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);

        for (const [paused, served] of [[east, west], [west, east]] as const) {
          const held: WaiterRun = await helpersH.startWorkflow(app, paused.waiter, { key: paused.queue });
          const free: WaiterRun = await helpersH.startWorkflow(app, served.waiter, { key: served.queue });

          await harness.waitUntil(
            async () => {
              const both = await helpers.lastWakeUpSuspended(app, held) && await helpers.lastWakeUpSuspended(app, free);

              return both ? true : undefined;
            },
            { bound: STEP_BOUND, what: "both runs suspended in their wait" },
          );
          const pause = await app.queues.pause(paused.queue, { reason: "scenario" });

          assert.equal(pause.kind, "APPLIED", JSON.stringify(pause));

          for (const run of [held, free]) {
            const signaled = await app.signal(run, Go, { note: "go" });

            assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));
          }

          await checkCompleted(app, free, served.queue);
          await helpersG.passDatabaseTime(app, PAUSE_HELD_FOR, `${paused.queue} paused`);
          const wakeUps = invariants.eventsOf(await invariants.history(app, held), "WAKE_UP_ENDED_EVENT");

          // guarantee: D62p
          assert.equal(
            wakeUps.length,
            1,
            `a wake-up of the run on the paused queue ${paused.queue} ran: ${JSON.stringify(wakeUps)}`,
          );
          const resume = await app.queues.resume(paused.queue, { reason: "scenario" });

          assert.equal(resume.kind, "APPLIED", JSON.stringify(resume));
          await checkCompleted(app, held, paused.queue);
        }

        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);
});
