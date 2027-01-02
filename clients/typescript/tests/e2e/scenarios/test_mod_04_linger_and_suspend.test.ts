// MOD-04, the linger and the suspend: a wake-up takes the quick ends of its steps, and past its linger it gives back its
// claim. A step end that meets the suspend starts the next wake-up, in both orders of the two writes.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import {
  WAKE_UP_END,
  holding,
  statementsWaiting,
  waitingStatement,
  waitingStepEnd,
  type HeldRow,
  type Hold,
} from "./held_wake_up_end.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { MODES, type PortedMode } from "./programs/common.ts";
import {
  HELD_STEPS,
  QUICK_STEPS,
  SHORT_LINGER,
  heldGate,
  program,
  quickKey,
  type Program,
  type Ran,
  type RunIn,
} from "./programs/linger_and_suspend.ts";

const RUN = "r";
const STEP_BOUND = harness.STEP_BOUND;

/** How long the suspend may take to begin after its step began: the linger, and the time of a loaded machine. */
const SUSPEND_BOUND = H.Duration.milliseconds(harness.durationMs(SHORT_LINGER) + harness.durationMs(STEP_BOUND));

/** Below the death span of a worker with the default liveness (185 s, see the program): a claim that the first worker
 * still had would come free only after it. */
const OTHER_WORKER_BOUND = H.Duration.seconds(60);

type HeldRun = H.DurableRunRef<RunIn, Ran, never>;

/** The seat mode of the run, and the deadline that its start gives; its definition has none. A run with no deadline has no queue entry after its suspend; a run with a
 * deadline has an entry that is due at the deadline. A step end must start the next wake-up from both. */
interface SuspendCase {
  readonly mode: PortedMode;
  readonly deadline: H.Duration | undefined;
  readonly label: string;
}

const SUSPEND_CASES: readonly SuspendCase[] = [
  { mode: "isolated", deadline: undefined, label: "isolated-no_deadline" },
  { mode: "shared_async", deadline: H.Duration.minutes(15), label: "shared_async-deadline" },
];

/** Starts a run whose one step stands at its gate: the next write of its wake-up is the suspend after the linger. */
async function startWithHeldStep(
  app: H.Perennial,
  url: string,
  prog: Program,
  suspendCase: SuspendCase,
): Promise<HeldRun> {
  const run = await helpersH.startWorkflow(app, prog.runHeldStep, { run: RUN }, { deadline: suspendCase.deadline });

  await mix.waitBodyStarts(url, "held_step", RUN, 1);

  return run;
}

/** The times of the two ends and of the begin of the next wake-up, in the order that the held row gives. Each of the two
 * ends reads its time after it has the lock of the run, so the times give the order of the writes. */
function timesInOrder(row: HeldRow, times: { readonly suspend: H.Instant; readonly stepEnd: H.Instant; readonly next: H.Instant }): number[] {
  switch (row) {
    case "WAKE_UP_ENTRY":
      return [times.suspend.toDate().getTime(), times.stepEnd.toDate().getTime(), times.next.toDate().getTime()];
    case "RUN":
      return [times.stepEnd.toDate().getTime(), times.suspend.toDate().getTime(), times.next.toDate().getTime()];
  }
}

/** The held end was the suspend of the first wake-up, the two ends wrote in the order that the held row gives, and a
 * second wake-up ended the run. Nothing but the step end can start the second wake-up: the wait has no time bound, and the
 * run has no deadline or a far one. */
async function checkStepEndStartedTheNextWakeUp(
  app: H.Perennial,
  url: string,
  prog: Program,
  run: HeldRun,
  held: Hold,
): Promise<void> {
  const end = await app.wait(run, { maxWait: STEP_BOUND });

  // guarantee: D56p
  assert.deepEqual(
    end,
    { kind: "COMPLETED", value: { run: RUN, steps: 1 } },
    `the step end woke no wake-up: ${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
  );
  const wakeUps = invariants.checkWakeUpsSerial(await invariants.history(app, run));

  // guarantee: D56p
  assert.deepEqual(wakeUps.map((wakeUp) => wakeUp.endedHow), ["SUSPENDED", "WORKFLOW_RUN_ENDED"], JSON.stringify(wakeUps));
  const suspended = helpersH.must(wakeUps[0], "no first wake-up");
  const last = helpersH.must(wakeUps[1], "no second wake-up");

  assert.equal(
    suspended.generation,
    held.generation,
    `the held end is not the suspend: ${JSON.stringify(held)}, ${JSON.stringify(wakeUps)}`,
  );
  const step = await mix.taskStepRun(app, run, 1, prog.heldStep);
  const attempts = await helpersJ.attemptsOfRun(app, step);

  assert.equal(attempts.length, 1, JSON.stringify(attempts));
  const stepEndedAt = helpersH.must(attempts[0], "no attempt").end.endedAt;

  const inOrder = timesInOrder(held.row, { suspend: suspended.endedAt, stepEnd: stepEndedAt, next: last.beganAt });

  assert.deepEqual(
    inOrder,
    [...inOrder].sort((left, right) => left - right),
    `the two ends wrote in the other order: ${JSON.stringify(held)}, ${JSON.stringify(wakeUps)}, ${JSON.stringify(attempts)}`,
  );
  await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
  await invariants.checkEffectsOnce(url, { held_step: new Set([RUN]) });
  await invariants.checkBodyStarts(url, { [invariants.pairKey("held_step", RUN)]: 1 });
  await invariants.checkNoStuckRun(app);
}

describe("MOD-04 the linger and the suspend of a wake-up", () => {
  for (const suspendCase of SUSPEND_CASES) {
    // The suspend has the lock of the run and has written nothing yet; the step end waits for that lock. So the suspend
    // commits without the step end, and the step end must put a wake-up in the queue again.
    test(`mod_04_a_step_end_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up [${suspendCase.label}]`, async () => {
      await harness.withScenario(`mod04_waits_${suspendCase.mode}`, async ({ url, workers }) => {
        const prog = program(suspendCase.mode);
        const worker = workers.start(`short_linger:${suspendCase.mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);
          const run = await startWithHeldStep(app, url, prog, suspendCase);

          const held = await holding(url, run, "WAKE_UP_ENTRY", async (hold) => {
            const suspend = await waitingStatement(url, WAKE_UP_END, { behind: hold.backendPid, bound: SUSPEND_BOUND });

            await ledger.openGate(url, heldGate(RUN));
            await waitingStepEnd(url, { behind: suspend, bound: STEP_BOUND });
          });

          await checkStepEndStartedTheNextWakeUp(app, url, prog, run, held);
        });
      });
    }, 300_000);

    // The statement of the suspend has begun and waits for the row of the run; the step end commits meanwhile. The step
    // end still finds a claimed wake-up, so the suspend must see the end and put the wake-up in the queue again.
    test(`mod_04_a_step_end_that_commits_while_the_suspend_of_its_run_waits_starts_the_next_wake_up [${suspendCase.label}]`, async () => {
      await harness.withScenario(`mod04_commits_${suspendCase.mode}`, async ({ url, workers }) => {
        const prog = program(suspendCase.mode);
        const worker = workers.start(`short_linger:${suspendCase.mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);
          const run = await startWithHeldStep(app, url, prog, suspendCase);
          const step = await mix.taskStepRun(app, run, 1, prog.heldStep);

          const held = await holding(url, run, "RUN", async (hold) => {
            const suspend = await waitingStatement(url, WAKE_UP_END, { behind: hold.backendPid, bound: SUSPEND_BOUND });

            await ledger.openGate(url, heldGate(RUN));
            const stepEnd = await app.wait(step, { maxWait: STEP_BOUND });

            assert.deepEqual(stepEnd, { kind: "COMPLETED", value: { key: RUN } }, JSON.stringify(stepEnd));
            const stillWaiting = await statementsWaiting(url, WAKE_UP_END, hold.backendPid);

            assert.deepEqual(stillWaiting, [suspend], "the suspend went on before the step end committed");
          });

          await checkStepEndStartedTheNextWakeUp(app, url, prog, run, held);
        });
      });
    }, 300_000);
  }

  for (const mode of MODES) {
    test(`mod_04_one_lingering_wake_up_takes_every_quick_step_end [${mode}]`, async () => {
      await harness.withScenario(`mod04_quick_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`long_linger:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);
          const run = await helpersH.startWorkflow(app, prog.runQuickSteps, { run: RUN });
          const end = await app.wait(run, { maxWait: STEP_BOUND });

          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: { run: RUN, steps: QUICK_STEPS } },
            `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
          );
          const wakeUps = invariants.checkWakeUpsSerial(await invariants.history(app, run));

          // Each step works far longer than its wake-up needs to reach the wait, so each step ended while the wake-up
          // waited.
          // guarantee: D54p
          assert.deepEqual(
            wakeUps.map((wakeUp) => wakeUp.endedHow),
            ["WORKFLOW_RUN_ENDED"],
            `a step end began a new wake-up: ${JSON.stringify(wakeUps)}`,
          );
          const wakeUp = helpersH.must(wakeUps[0], "no wake-up");
          const expected: helpers.ExpectedAttemptRun[] = [];

          for (let number = 1; number <= QUICK_STEPS; number += 1) {
            const step = await mix.taskStepRun(app, run, number, prog.quickStep);
            const attempts = await helpersJ.attemptsOfRun(app, step);

            assert.equal(attempts.length, 1, JSON.stringify(attempts));
            const attempt = helpersH.must(attempts[0], "no attempt");
            const beganAt = helpersH.must(attempt.beganAt, `step ${String(number)} never began`);

            assert.ok(
              wakeUp.beganAt.toDate().getTime() <= beganAt.toDate().getTime()
              && attempt.end.endedAt.toDate().getTime() <= wakeUp.endedAt.toDate().getTime(),
              `step ${String(number)} ran outside the wake-up: ${JSON.stringify(attempt)}, ${JSON.stringify(wakeUp)}`,
            );
            expected.push({ body: "quick_step", key: quickKey(RUN, number), run: step });
          }

          await invariants.checkEffectsOnce(url, { quick_step: new Set(expected.map((item) => item.key)) });
          await invariants.checkBodyStarts(
            url,
            Object.fromEntries(expected.map((item) => [invariants.pairKey(item.body, item.key), 1])),
          );
          await helpers.checkAttemptsMatchLedger(app, url, expected);
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 240_000);

    test(`mod_04_a_run_suspended_past_its_linger_wakes_on_another_worker_while_its_first_worker_is_frozen [${mode}]`, async () => {
      await harness.withScenario(`mod04_frozen_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const first = workers.start(`short_linger:${mode}`, { name: "w1" });

        await ledger.openGate(url, heldGate(RUN));
        await harness.openApp(prog.definitions, url, async (app) => {
          const firstId = await helpersH.liveWorkerId(app, first.pid);

          // The queue of the step is paused: the step waits, due, while the wake-up lingers and then suspends.
          const paused = await app.queues.pause(HELD_STEPS.name, { reason: "scenario" });

          assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
          const run = await helpersH.startWorkflow(app, prog.runHeldStep, { run: RUN });

          await harness.waitUntil(
            async () => ((await helpers.lastWakeUpSuspended(app, run)) ? true : undefined),
            { bound: SUSPEND_BOUND, what: "the wake-up of the first worker suspended" },
          );
          const before = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");

          assert.equal(before.length, 1, JSON.stringify(before));
          const lingered = helpersH.must(before[0], "no wake-up");

          assert.ok(invariants.isSameId(lingered.worker, firstId), JSON.stringify(lingered));
          assert.ok(
            lingered.endedAt.toDate().getTime() - lingered.beganAt.toDate().getTime() >= harness.durationMs(SHORT_LINGER),
            `the wake-up suspended before its linger passed: ${JSON.stringify(lingered)}`,
          );

          const second = workers.start(`short_linger:${mode}`, { name: "w2" });
          const secondId = await helpersH.liveWorkerId(app, second.pid);

          first.stopSignal("SIGSTOP");

          try {
            const resumed = await app.queues.resume(HELD_STEPS.name, { reason: "scenario" });

            assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
            const step = await mix.taskStepRun(app, run, 1, prog.heldStep);
            const stepEnd = await app.wait(step, { maxWait: STEP_BOUND });

            assert.deepEqual(stepEnd, { kind: "COMPLETED", value: { key: RUN } }, JSON.stringify(stepEnd));
            const end = await app.wait(run, { maxWait: OTHER_WORKER_BOUND });

            // guarantee: D55p
            assert.deepEqual(
              end,
              { kind: "COMPLETED", value: { run: RUN, steps: 1 } },
              `the frozen worker kept the claim of its suspended wake-up: ${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
            );
            const wakeUps = invariants.checkWakeUpsSerial(await invariants.history(app, run));

            assert.deepEqual(
              wakeUps.map((wakeUp) => [wakeUp.worker.toText(), wakeUp.endedHow]),
              [[firstId.toText(), "SUSPENDED"], [secondId.toText(), "WORKFLOW_RUN_ENDED"]],
              JSON.stringify(wakeUps),
            );
            await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          } finally {
            first.stopSignal("SIGCONT");
          }

          await invariants.checkEffectsOnce(url, { held_step: new Set([RUN]) });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});
