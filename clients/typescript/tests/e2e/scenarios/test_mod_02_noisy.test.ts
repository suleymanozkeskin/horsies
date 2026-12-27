// Scenario MOD-02: a body that spoils a shared child (a blocked event loop) beside a durable wake-up.
// The scenario runs on shared_async; shared_thread is listed, not ported: it needs SHARED_THREAD workflow wake-ups,
// which the TypeScript client refuses.
// The test runs its worker on Node: Node's Promise hooks mark the run at each continuation, so the
// host-loop watch names the run whose code blocks the loop after an await (TASK_BLOCKED_EVENT_LOOP) and its neighbours
// (NEIGHBOUR_BLOCKED_LOOP). Bun has no Promise hooks; there only a block before the first await of a body is named
// (perennial/src/engine/loop_marks.ts). Regression test: test_ts_bug_blocked_loop_culprit.test.ts.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { BEAT_INTERVAL } from "./programs/common.ts";
import {
  HOLD_GATE,
  THREAD_CULPRIT_TIMEOUT,
  program,
  type Watched,
  SNAPSHOT_SEEN_DRAIN,
} from "./programs/noisy.ts";

const KEY = "run-4";
const HELD_STEP_NUMBER = 1;

/** The step number of the queued step of `watch` (the first call of its body). */
const ENDINGS_THAT_ARE_NOT_LOSSES: ReadonlySet<H.WakeUpEndCode> = new Set([
  "SUSPENDED",
  "RE_ARMED",
  "YIELDED",
  "WORKFLOW_RUN_ENDED",
]);
/** The wake-up ends of a run that nothing hurt. */

function endCode(attempt: H.AttemptEnded): H.BuiltInCode | H.DeadlineCause {
  // guarantee: X5
  assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(attempt));

  if (attempt.end.kind !== "ATTEMPT_ENDED_BY_ENGINE") {
    throw new Error(JSON.stringify(attempt));
  }

  return attempt.end.code;
}

describe("MOD-02 noisy neighbours", () => {
  test("mod_02_a_spoiled_shared_child_kills_its_neighbours_and_the_durable_run_still_completes [shared_async]", async () => {
    await harness.withScenario("mod02_shared_async", async ({ url, workers }) => {
      const prog = program("shared_async");
      const culpritCode: H.BuiltInCode = "TASK_BLOCKED_EVENT_LOOP";
      const neighbourCode: H.BuiltInCode = "NEIGHBOUR_BLOCKED_LOOP";
      const wakeUpCode: H.WakeUpEndCode = "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP";
      const worker = workers.start("noisy:shared_async", { name: "w1", runtime: "NODE" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const workerId = await helpersH.liveWorkerId(app, worker.pid);
        const root = await helpersH.startWorkflow(app, prog.watch, { key: KEY });

        await mix.waitBodyStarts(url, "step", KEY, 1);
        await mix.waitBodyStarts(url, "inline", KEY, 1); // the wake-up holds its seat in the shared child
        const stepRun = await mix.taskStepRun(app, root, HELD_STEP_NUMBER, prog.heldStep);
        const culprit = await mix.sendTask(app, prog.culprit, { key: KEY });

        await mix.waitBodyStarts(url, "culprit", KEY, 1);

        // The worker finds the spoiled child, kills it, and the neighbours start again.
        for (const body of ["step", "culprit"] as const) {
          await mix.waitBodyStarts(url, body, KEY, 2);
        }

        const first = new Map<string, number>();

        for (const body of ["step", "inline", "culprit"] as const) {
          const starts = await helpersJ.startsOf(url, body, KEY);

          first.set(body, helpersH.must(starts[0], `${body}: no first start`).pid);
        }

        const second = new Map<string, number>();

        for (const body of ["step", "culprit"] as const) {
          const starts = await helpersJ.startsOf(url, body, KEY);

          second.set(body, helpersH.must(starts[1], `${body}: no second start`).pid);
        }

        // guarantee: X6
        assert.equal(
          new Set(first.values()).size,
          1,
          `the three bodies did not share one child: ${JSON.stringify([...first])}`,
        );

        const secondCulprit = helpersH.must(second.get("culprit"), "culprit: no second pid");
        const secondStep = helpersH.must(second.get("step"), "step: no second pid");
        const firstCulprit = helpersH.must(first.get("culprit"), "culprit: no first pid");

        // guarantee: X7
        assert.notEqual(secondCulprit, secondStep, `the culprit retried in the neighbours child: ${JSON.stringify([...second])}`);
        // guarantee: D60p
        assert.notEqual(secondCulprit, firstCulprit, "the culprit retried in the child that was killed");
        await helpersJ.waitChildModes(app, worker.pid, new Set([secondCulprit]), "ISOLATED", {
          what: "shared_async: the async culprit retries on an isolated seat",
        });

        await ledger.openGate(url, HOLD_GATE);
        const end = await app.wait(root, { maxWait: mix.LOOP_BLOCK_BOUND });
        const culpritEnd = await app.wait(culprit, { maxWait: mix.LOOP_BLOCK_BOUND });

        const expected: Watched = {
          key: KEY,
          step: { key: KEY },
          inline: { code: neighbourCode },
        };

        // guarantee: B08
        assert.deepEqual(end, { kind: "COMPLETED", value: expected }, JSON.stringify(end));
        assert.deepEqual(culpritEnd, { kind: "COMPLETED", value: { key: KEY } }, JSON.stringify(culpritEnd));

        // outcome_everywhere
        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        const taskEnd = await app.state(culprit);

        assert.equal(taskEnd.kind, "FOUND", JSON.stringify(taskEnd));

        if (taskEnd.kind === "FOUND") {
          assert.equal(taskEnd.value.state.kind, "ENDED", JSON.stringify(taskEnd));
          assert.equal(
            taskEnd.value.state.kind === "ENDED" ? taskEnd.value.state.end : undefined,
            "COMPLETED",
            JSON.stringify(taskEnd),
          );
        }

        await helpers.checkFreshAppReads(prog.definitions, url, [
          [root, end],
          [culprit, culpritEnd],
        ]);

        // effects_once, bodies_bounded
        await invariants.checkEffectsOnce(url, {
          step: new Set([KEY]),
          culprit: new Set([KEY]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("step", KEY)]: 2,
          [invariants.pairKey("inline", KEY)]: 1,
          [invariants.pairKey("culprit", KEY)]: 2,
        });
        await invariants.checkTokensGrow(url, "step");
        await invariants.checkTokensGrow(url, "culprit");

        // history_matches_effects, crash_traceable
        await helpersH.checkAttemptsMatchLedger(app, url, [
          { body: "step", key: KEY, run: stepRun },
          { body: "culprit", key: KEY, run: culprit },
        ]);

        for (const [name, run, code] of [
          ["culprit", culprit, culpritCode],
          ["neighbour step", stepRun, neighbourCode],
        ] as const) {
          const attempts = await helpersJ.attemptsOfRun(app, run);

          assert.equal(attempts.length, 2, `${name}: ${JSON.stringify(attempts)}`);
          const firstAttempt = helpersH.must(attempts[0], `${name}: missing first attempt`);
          const secondAttempt = helpersH.must(attempts[1], `${name}: missing second attempt`);

          assert.ok(invariants.isSameId(firstAttempt.worker, workerId), `${name}: ended on ${firstAttempt.worker.toText()}`);
          assert.equal(secondAttempt.end.kind, "ATTEMPT_COMPLETED", `${name}: ${JSON.stringify(secondAttempt)}`);
          // guarantee: R16
          assert.equal(
            endCode(firstAttempt),
            code,
            `${name}: first attempt ended ${endCode(firstAttempt)}, expected ${code}`,
          );
        }

        const events = await invariants.history(app, root);
        const ends = invariants.eventsOf(events, "WAKE_UP_ENDED_EVENT").map((event) => event.endedHow);
        const hurt = ends.filter((code) => !ENDINGS_THAT_ARE_NOT_LOSSES.has(code));

        assert.deepEqual(
          hurt,
          [wakeUpCode],
          `the wake-up ends that a spoiled child caused: ${JSON.stringify(hurt)}, expected one ${wakeUpCode}`,
        );

        // The kill was not counted: the worker's crash limit is 1, so a counted crash would quarantine the run; the
        // root ended COMPLETED with no quarantine event, and no_stuck_run (below) reads no quarantined run.
        assert.deepEqual(invariants.eventsOf(events, "WORKFLOW_RUN_QUARANTINED_EVENT"), [], JSON.stringify(events));
        const rootState = await app.state(root);

        assert.equal(rootState.kind, "FOUND", JSON.stringify(rootState));

        if (rootState.kind === "FOUND") {
          assert.equal(rootState.value.state.kind, "ENDED", JSON.stringify(rootState));
          assert.equal(
            rootState.value.state.kind === "ENDED" ? rootState.value.state.end : undefined,
            "COMPLETED",
            JSON.stringify(rootState),
          );
        }

        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);
});

test("mod_02_a_draining_thread_child_takes_no_new_task_and_its_neighbours_end_at_the_drain_bound", async () => {
  await harness.withScenario("mod02_thread_drain", async ({ url, workers }) => {
    const drain = SNAPSHOT_SEEN_DRAIN;
    const prog = program("shared_thread", drain);
    const worker = workers.start("noisy_long_drain:shared_thread", { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const stepRun = await mix.sendTask(app, prog.heldStep, { key: KEY });

      await mix.waitBodyStarts(url, "step", KEY, 1);
      const culprit = await mix.sendTask(app, prog.culprit, { key: KEY });

      await mix.waitBodyStarts(url, "culprit", KEY, 1);
      const stuckPid = helpersH.must((await helpersJ.startsOf(url, "culprit", KEY))[0], "no culprit start").pid;

      const clock = await harness.waitUntil(
        async () => {
          const child = (await invariants.drainingChildren(app)).find((found) => found.pid === stuckPid);

          return child?.drain.kind === "RUNNING" ? child.drain : undefined;
        },
        { bound: mix.LOOP_BLOCK_BOUND, what: "the child of the stuck thread reads DRAINING" },
      );

      const quick = await mix.sendTask(app, prog.quick, { key: KEY });
      const quickEnd = await app.wait(quick, { maxWait: mix.LOOP_BLOCK_BOUND });

      assert.deepEqual(quickEnd, { kind: "COMPLETED", value: { key: KEY } }, JSON.stringify(quickEnd));
      const quickStarts = await helpersJ.startsOf(url, "quick", KEY);

      // guarantee: X6
      assert.ok(quickStarts.length === 1 && quickStarts[0]?.pid !== stuckPid, `new task on the draining child: ${JSON.stringify([stuckPid, quickStarts])}`);
      const quickAttempts = await helpersJ.attemptsOfRun(app, quick);

      assert.deepEqual(quickAttempts.map((attempt) => attempt.end.kind), ["ATTEMPT_COMPLETED"], JSON.stringify(quickAttempts));

      // The neighbour stands at its gate, so only the kill at the drain bound can end its first attempt.
      // Five drain bounds: a worker that keeps the child too long fails at the drain assertion, not at this wait.
      const stepFirst = await harness.waitUntil(
        async () => {
          const [first] = await invariants.attempts(app, stepRun);

          return first?.kind === "ENDED" ? first : undefined;
        },
        { bound: H.Duration.seconds((5 * harness.durationMs(drain.maxDrainTime)) / 1_000), what: "the neighbour ended" },
      );

      // Read the first attempt only: the retry of the culprit may still run.
      const [culpritFirst] = await invariants.attempts(app, culprit);

      assert.ok(culpritFirst?.kind === "ENDED", JSON.stringify(culpritFirst));
      const beganAt = helpersH.must(culpritFirst.beganAt, "the culprit attempt never began");

      // A thread is stuck when it did not stop after its timeout and its cancel grace: the clock starts then.
      assert.ok(
        clock.startedAt.toDate().getTime() >= beganAt.toDate().getTime() + harness.durationMs(THREAD_CULPRIT_TIMEOUT),
        JSON.stringify([clock, culpritFirst]),
      );
      assert.ok(stepFirst.end.kind === "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(stepFirst));
      const drainedFor = stepFirst.end.endedAt.toDate().getTime() - clock.startedAt.toDate().getTime();
      const bound = harness.durationMs(drain.maxDrainTime);
      const beat = harness.durationMs(BEAT_INTERVAL);

      // The worker sees the drain bound at a beat, so one beat lies between the bound and the end.
      // guarantee: X5
      // guarantee: X6
      assert.ok(
        bound - beat <= drainedFor && drainedFor <= bound + beat,
        `drain bound of the stuck child: ${String(drainedFor)} ms: ${JSON.stringify([culpritFirst, stepFirst])}`,
      );
      await mix.waitBodyStarts(url, "step", KEY, 2);
      await ledger.openGate(url, HOLD_GATE);
      const culpritEnd = await app.wait(culprit, { maxWait: mix.LOOP_BLOCK_BOUND });

      assert.deepEqual(culpritEnd, { kind: "COMPLETED", value: { key: KEY } }, JSON.stringify(culpritEnd));
      const stepEnd = await app.wait(stepRun, { maxWait: mix.LOOP_BLOCK_BOUND });

      assert.deepEqual(stepEnd, { kind: "COMPLETED", value: { key: KEY } }, JSON.stringify(stepEnd));
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);
