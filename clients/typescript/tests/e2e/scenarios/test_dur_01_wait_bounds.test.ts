// Scenario DUR-01 (durable): a wait for an event outside its run returns at its `until` bound when nothing comes: on a
// worker that other work wakes, on an idle one, and on one whose wake-ups linger for longer. There the deadline of the run
// holds too.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import { databaseTime } from "./helpers_g.ts";
import { startWorkflow } from "./helpers_h.ts";
import { isStepOpen } from "./helpers_l.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  AWAITED,
  COURIER_GATE,
  Call,
  POSITION,
  SHORT_BOUND_MS,
  program,
  type Awaited,
  type DeskIn,
  type DeskOut,
  type Program,
} from "./programs/wait_bounds.ts";

/** The step of the wait with the short bound: the end request desk opens `stand` before it, the published value desk
 * sends the courier before it. */
const BOUNDED_WAIT_STEP: Record<Awaited, number> = { SIGNAL: 1, END_REQUEST: 2, PUBLISHED_VALUE: 2 };

/** What each desk gets when its event comes: the answer of its second wait. */
const SECOND_ANSWER: Record<Awaited, string> = {
  SIGNAL: "CALL at last",
  END_REQUEST: "END_REQUESTED",
  PUBLISHED_VALUE: "CALL at last",
};

/** The time allowed from a due time to its effect when something wakes the claim loop of the worker at that time: the claim
 * of the wake-up, its begin and the replay of the body. Measured from the bound to the end of the wait in the Python form
 * of this test, with a task sent at each read: at most 0.27 s in nine waits (three modes) on 16 cores at a load of about
 * 40, three test processes at a time. The limit is seven times that, for a slower machine, and below one claim poll. */
const CLAIM_AND_REPLAY_MS = 2_000;

/** The latest end of a wait with the short bound, after its call. */
const LATEST_RETURN_MS = SHORT_BOUND_MS + CLAIM_AND_REPLAY_MS;

/** The longest time between two claim passes of a worker that nothing wakes (`CLAIM_POLL_INTERVAL` of
 * `core/worker/src/worker/config.rs`). A time that comes sends no notice. */
const CLAIM_POLL_INTERVAL_MS = 5_000;

/** A run deadline after `LATEST_RETURN_MS`: the desk is in its second wait by then, whose own bound is far away, so only
 * the deadline makes the run due. It is far below the long linger time (20 s). */
const RUN_DEADLINE_MS = 6_000;

type DeskRef = H.DurableRunRef<DeskIn, DeskOut, never>;

/** The facts of the desk's wait with the short bound; `undefined` before the desk called it. */
async function boundedWait(app: H.Perennial, desk: DeskRef, awaited: Awaited): Promise<H.StepFacts | undefined> {
  return (await invariants.steps(app, desk)).find((step) => step.number === BOUNDED_WAIT_STEP[awaited]);
}

/** The facts of the short wait of each desk, once each has ended or has not ended by `LATEST_RETURN_MS`.
 *
 * Each read sends a task. Its notice starts a claim pass of the worker at once, so a wake-up that is due before its bound
 * also runs before it, and one that is due at its bound runs right after it. */
async function ringUntilTheWaitsReturn(
  app: H.Perennial,
  prog: Program,
  desks: Readonly<Record<Awaited, DeskRef>>,
): Promise<ReadonlyMap<Awaited, H.StepFacts>> {
  return await harness.waitUntil(
    async () => {
      const sent = await app.send(prog.tick, { label: "tick" });

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));
      const now = (await databaseTime(app)).toDate().getTime();
      const waits = new Map<Awaited, H.StepFacts>();

      for (const awaited of AWAITED) {
        const wait = await boundedWait(app, desks[awaited], awaited);

        if (wait === undefined) {
          return undefined;
        }

        if (wait.state !== "ENDED" && now <= wait.recordedAt.toDate().getTime() + LATEST_RETURN_MS) {
          return undefined;
        }

        waits.set(awaited, wait);
      }

      return waits;
    },
    { bound: harness.STEP_BOUND, what: "the short wait of every desk" },
  );
}

/** The facts of the desk's wait with the short bound once it ended, or those that it has after `STEP_BOUND`. */
async function returnedWait(app: H.Perennial, desk: DeskRef, awaited: Awaited): Promise<H.StepFacts | undefined> {
  const deadline = harness.monotonicMs() + harness.durationMs(harness.STEP_BOUND);
  let wait = await boundedWait(app, desk, awaited);

  while (wait?.state !== "ENDED" && harness.monotonicMs() < deadline) {
    await harness.sleepMs(harness.POLL_MS);
    wait = await boundedWait(app, desk, awaited);
  }

  return wait;
}

describe("DUR-01 waits for events outside the run return at their until bound", () => {
  for (const mode of MODES) {
    test(`dur_01_waits_for_events_outside_the_run_return_at_their_until_bound [${mode}]`, async () => {
      await harness.withScenario("dur01_wait_bounds", async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`wait_bounds:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);

          const desks: Record<Awaited, DeskRef> = {
            SIGNAL: await startWorkflow(app, prog.desk, { awaited: "SIGNAL" }),
            END_REQUEST: await startWorkflow(app, prog.desk, { awaited: "END_REQUEST" }),
            PUBLISHED_VALUE: await startWorkflow(app, prog.desk, { awaited: "PUBLISHED_VALUE" }),
          };

          for (const [awaited, wait] of await ringUntilTheWaitsReturn(app, prog, desks)) {
            // guarantee: P8-2
            assert.ok(
              wait.state === "ENDED",
              `the ${awaited} wait did not return at its bound: ${JSON.stringify(wait)}`,
            );
            const tookMs = wait.endedAt.toDate().getTime() - wait.recordedAt.toDate().getTime();

            // guarantee: P8-2
            assert.ok(
              tookMs >= SHORT_BOUND_MS && tookMs <= LATEST_RETURN_MS,
              `the ${awaited} wait with the bound ${String(SHORT_BOUND_MS)} ms returned after ${String(tookMs)} ms`,
            );
          }

          // Nothing came up to here, so only the bounds ended the waits: no signal, no end request, no position, and the
          // open step of the end request desk still stands at its gate.
          const signalEvents = await invariants.history(app, desks.SIGNAL);

          assert.deepEqual(invariants.eventsOf(signalEvents, "SIGNAL_ACCEPTED_EVENT"), [], JSON.stringify(signalEvents));
          const endRequestEvents = await invariants.history(app, desks.END_REQUEST);

          assert.deepEqual(
            invariants.eventsOf(endRequestEvents, "END_REQUESTED_EVENT"),
            [],
            JSON.stringify(endRequestEvents),
          );
          const stand = (await invariants.steps(app, desks.END_REQUEST)).find((step) => step.number === 1);

          assert.ok(stand !== undefined && isStepOpen(stand), JSON.stringify(stand));
          const courier = await helpers.sentRun(app, desks.PUBLISHED_VALUE, 1, prog.courier, { what: "the courier run" });

          assert.deepEqual(await app.published(courier, POSITION), { kind: "NOT_PUBLISHED_YET" });

          // The second waits get their events; the courier goes on, so that no run stays open.
          for (const desk of [desks.SIGNAL, desks.PUBLISHED_VALUE]) {
            const called = await app.signal(desk, Call, { note: "at last" });

            assert.equal(called.kind, "SIGNALED", JSON.stringify(called));
          }

          const requested = await app.requestEnd(desks.END_REQUEST, {
            window: harness.STEP_BOUND,
            reason: "the desk closes",
          });

          assert.equal(requested.kind, "END_REQUEST_RECORDED", JSON.stringify(requested));
          await ledger.openGate(url, COURIER_GATE);

          for (const awaited of AWAITED) {
            const end = await helpers.waitForEnd(app, desks[awaited], { bound: harness.STEP_BOUND });
            const expected: DeskOut = { awaited, firstWait: "TIME_REACHED", secondWait: SECOND_ANSWER[awaited] };

            // guarantee: P8-2
            assert.deepEqual(end, { kind: "COMPLETED", value: expected }, `${awaited}: ${JSON.stringify(end)}`);
          }

          await helpers.waitForEnd(app, courier, { bound: harness.STEP_BOUND });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 240_000);
  }

  test("dur_01_an_idle_worker_finds_a_due_wait_with_its_own_poll", async () => {
    // One suspended desk and nothing else: no send and no end wakes the claim loop at the bound, only its poll does.
    await harness.withScenario("dur01_idle_worker", async ({ url, workers }) => {
      const prog = program("shared_async");

      workers.start("wait_bounds:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const desk: DeskRef = await startWorkflow(app, prog.desk, { awaited: "SIGNAL" });
        const wait = await returnedWait(app, desk, "SIGNAL");

        assert.ok(
          wait !== undefined && wait.state === "ENDED",
          `the wait of the idle worker did not return: ${JSON.stringify(wait)}`,
        );
        const tookMs = wait.endedAt.toDate().getTime() - wait.recordedAt.toDate().getTime();

        // guarantee: P8-2
        assert.ok(
          tookMs >= SHORT_BOUND_MS && tookMs <= LATEST_RETURN_MS + CLAIM_POLL_INTERVAL_MS,
          `the idle worker answered the wait with the bound ${String(SHORT_BOUND_MS)} ms after ${String(tookMs)} ms`,
        );
      });
    });
  }, 180_000);

  test("dur_01_a_wait_with_an_open_step_returns_at_its_bound_on_a_worker_that_lingers_for_longer", async () => {
    // The wake-up of the end request desk keeps its seat for the linger time, because the open step of its wait runs. It
    // gives the seat back at the bound, and a free seat wakes the claim loop.
    await harness.withScenario("dur01_long_linger", async ({ url, workers }) => {
      const prog = program("shared_async");

      workers.start("wait_bounds_long_linger:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const desk: DeskRef = await startWorkflow(app, prog.desk, { awaited: "END_REQUEST" });
        const wait = await returnedWait(app, desk, "END_REQUEST");

        assert.ok(wait !== undefined && wait.state === "ENDED", `the wait did not return: ${JSON.stringify(wait)}`);
        const tookMs = wait.endedAt.toDate().getTime() - wait.recordedAt.toDate().getTime();

        // guarantee: P8-2
        assert.ok(
          tookMs >= SHORT_BOUND_MS && tookMs <= LATEST_RETURN_MS,
          `the wait with the bound ${String(SHORT_BOUND_MS)} ms returned after ${String(tookMs)} ms`,
        );
      });
    });
  }, 180_000);

  test("dur_01_a_run_ends_at_its_deadline_on_a_worker_that_lingers_for_longer", async () => {
    // The deadline comes while the wake-up of the end request desk keeps its seat in the second wait.
    await harness.withScenario("dur01_linger_deadline", async ({ url, workers }) => {
      const prog = program("shared_async");

      workers.start("wait_bounds_long_linger:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);

        const desk: DeskRef = await startWorkflow(app, prog.desk, { awaited: "END_REQUEST" }, {
          deadline: H.Duration.milliseconds(RUN_DEADLINE_MS),
        });

        await helpers.waitForEnd(app, desk, { bound: harness.STEP_BOUND });
        await invariants.checkWorkflowNotCompleted(
          app,
          desk,
          "DEADLINE_PASSED",
          "DEADLINE_PASSED",
          "WORKFLOW_RUN_DEADLINE_PASSED",
        );
        const state = await app.state(desk);

        assert.ok(state.kind === "FOUND", JSON.stringify(state));
        const deadlineMs = state.value.dueAt.toDate().getTime() + RUN_DEADLINE_MS;

        // guarantee: R52p
        assert.equal(state.value.deadline?.toDate().getTime(), deadlineMs, JSON.stringify(state));

        const endingAt = (await invariants.history(app, desk)).find(
          (entry) =>
            entry.event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT" && entry.event.cause === "ENDING_BY_DEADLINE",
        )?.at;

        assert.ok(endingAt !== undefined, "the run has no ending by its deadline");
        const lateMs = endingAt.toDate().getTime() - deadlineMs;

        // guarantee: R52p
        assert.ok(
          lateMs >= 0 && lateMs <= CLAIM_AND_REPLAY_MS,
          `the run began to end ${String(lateMs)} ms after its deadline`,
        );
      });
    });
  }, 180_000);
});
