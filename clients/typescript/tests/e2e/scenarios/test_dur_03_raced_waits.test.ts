// Scenario DUR-03, the other members of a first wait: with `STOP` the wait answers when the slow step has ended, after the
// signal, after the time bound, and through the kill of two workers; with `LET_RUN` the body goes on beside the slow step.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { attemptEndTime } from "./mix.ts";
import { MODES } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";
import {
  Decided,
  ENDS_BY,
  FOLLOW,
  SAW_STOP,
  SHORT_WINDOW,
  SLOW,
  WIND_DOWN,
  program,
  type EndsBy,
  type Program,
  type RaceIn,
  type Raced,
} from "./programs/raced_waits.ts";

type RaceRef = H.DurableRunRef<RaceIn, Raced, never>;

const STEP_BOUND = harness.STEP_BOUND;
const LABEL = "R1";

/** The key of the effect `saw_stop`: the slow body saw a stop request with the cause of a step that workflow code
 * stopped. */
const STOP_SEEN = `${LABEL}:STOPPED_BY_WORKFLOW_CODE`;

const ANSWERS: Readonly<Record<EndsBy, string>> = { SIGNAL: "SIGNAL go", TIME: "TIME" };
const SLOW_STEP = 1;

/** How long the slow step is held at one place while the test looks at the body. The step `follow` starts within a claim of
 * the queue after the wait answers, so a body that does not wait for the end of the slow step starts it in this time. */
const STILL_SPAN = H.Duration.seconds(3);

const STOPPED_JOURNAL: readonly H.StepKind[] = ["TASK", "WAIT_FOR_FIRST", "STOP_STEPS", "TASK"];
const LET_RUN_JOURNAL: readonly H.StepKind[] = ["TASK", "WAIT_FOR_FIRST", "TASK"];

function kindsOf(steps: readonly H.StepFacts[]): H.StepKind[] {
  return steps.map((step) => step.kind);
}

/** Starts the race, waits until the slow body stands at its gate, and sends the signal when the signal ends the wait. */
async function startRace(
  app: H.Perennial,
  prog: Program,
  url: string,
  how: { readonly endsBy: EndsBy; readonly unfinished: H.Unfinished },
): Promise<RaceRef> {
  const run = await helpersH.startWorkflow(app, prog.race, { label: LABEL, ...how });

  await helpers.waitBodyKeys(url, SLOW, [LABEL]);

  switch (how.endsBy) {
    case "SIGNAL": {
      const signaled = await app.signal(run, Decided, { choice: "go" });

      assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));
      break;
    }

    case "TIME":
      break;
  }

  return run;
}

/** The slow body saw its stop request and has not ended: the wait has ended, its stop is recorded and open, and the body
 * did not go on. */
async function checkBodyWaitsForTheStoppedStep(app: H.Perennial, run: RaceRef, url: string): Promise<void> {
  await helpers.waitEffectKeys(url, SAW_STOP, [STOP_SEEN]);
  const steps = await invariants.steps(app, run);

  assert.deepEqual(kindsOf(steps), STOPPED_JOURNAL.slice(0, 3), JSON.stringify(steps));
  assert.equal(steps[1]?.state, "ENDED", `the wait has not ended when its stop is recorded: ${JSON.stringify(steps[1])}`);
  assert.notEqual(steps[2]?.state, "ENDED", `the stop ended while the stopped body runs: ${JSON.stringify(steps[2])}`);
  assert.deepEqual(await ledger.bodyStarts(url, FOLLOW), []);
}

async function slowRef(app: H.Perennial, prog: Program, run: RaceRef) {
  return await helpers.childRun(app, run, SLOW_STEP, prog.slow, { what: "the run of the slow step" });
}

/** The slow step ended cancelled by workflow code, by every read, in one attempt that ended before `follow` started. Gives
 * that attempt. */
async function checkSlowStepStopped(
  app: H.Perennial,
  prog: Program,
  run: RaceRef,
  url: string,
): Promise<H.AttemptEnded> {
  const slow = await slowRef(app, prog, run);
  const step = await app.step(run, SLOW_STEP, prog.slow);

  assert.ok(step.kind === "FOUND", JSON.stringify(step));

  for (const outcome of [step.value.outcome, await app.wait(slow, { maxWait: H.Duration.microseconds(0) })]) {
    assert.ok(outcome?.kind === "NOT_COMPLETED" && outcome.reason.kind === "CANCELLED", JSON.stringify(outcome));
    assert.equal(outcome.reason.code, "STOPPED_BY_WORKFLOW_CODE", JSON.stringify(outcome));
  }

  const state = await app.state(slow);

  assert.ok(state.kind === "FOUND" && state.value.state.kind === "ENDED", JSON.stringify(state));
  assert.equal(state.value.state.end, "CANCELLED", JSON.stringify(state));
  const attempts = await invariants.attempts(app, slow);
  const [attempt] = attempts;

  assert.equal(attempts.length, 1, JSON.stringify(attempts));
  assert.ok(attempt?.kind === "ENDED" && attempt.end.kind === "ATTEMPT_CANCELLED", JSON.stringify(attempt));
  assert.equal(attempt.end.cause, "STOPPED_BY_WORKFLOW_CODE", JSON.stringify(attempt));
  const wentOn = (await ledger.startTimes(url, FOLLOW)).get(LABEL)?.[0];

  assert.ok(
    wentOn !== undefined && attemptEndTime(attempt) <= wentOn,
    `the body went on at ${String(wentOn)} us, before the slow step ended: ${JSON.stringify(attempt)}`,
  );

  return attempt;
}

/** The race ended with `answer` and the steps of `journal`, each of them ended; its attempts are the body starts of the
 * ledger. Gives the run of `follow`. */
async function checkEnd(
  app: H.Perennial,
  prog: Program,
  run: RaceRef,
  url: string,
  expected: { readonly answer: string; readonly journal: readonly H.StepKind[]; readonly bound: H.Duration },
) {
  const end = await helpers.waitForEnd(app, run, { bound: expected.bound });

  assert.deepEqual(end, { kind: "COMPLETED", value: { answer: expected.answer } });
  await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
  await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
  const steps = await invariants.steps(app, run);

  assert.deepEqual(kindsOf(steps), expected.journal, JSON.stringify(steps));
  assert.ok(steps.every((step) => step.state === "ENDED"), JSON.stringify(steps));
  const follow = await helpers.childRun(app, run, expected.journal.length, prog.follow, { what: "the run of follow" });

  await helpers.checkAttemptsMatchLedger(app, url, [
    { body: SLOW, key: LABEL, run: await slowRef(app, prog, run) },
    { body: FOLLOW, key: LABEL, run: follow },
  ]);
  await invariants.checkNoStuckRun(app);

  return follow;
}

async function checkStarts(url: string, followStarts: number): Promise<void> {
  await invariants.checkBodyStarts(url, [
    { body: SLOW, key: LABEL, count: 1 },
    { body: FOLLOW, key: LABEL, count: followStarts },
  ]);
}

describe("DUR-03 the other members of a first wait", () => {
  for (const mode of MODES) {
    for (const endsBy of ENDS_BY) {
      test(`dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended [${mode}, ${endsBy}]`, async () => {
        await harness.withScenario("dur03_raced_stop", async ({ url, workers }) => {
          const prog = program(mode);
          const worker = workers.start(`raced_waits:${mode}`, { name: "w1" });

          await harness.openApp(prog.definitions, url, async (app) => {
            await harness.liveWorkerId(app, worker.pid);
            const run = await startRace(app, prog, url, { endsBy, unfinished: "STOP" });

            // The stopped body still runs, so the body of the race stands in its wait.
            await checkBodyWaitsForTheStoppedStep(app, run, url);
            await helpersG.passDatabaseTime(app, STILL_SPAN, "the stopped body winds down");
            await checkBodyWaitsForTheStoppedStep(app, run, url);

            // The stopped body ends: the wait answers, and the body goes on. The gate of the slow effect opens too late.
            await ledger.openGate(url, gateName(WIND_DOWN, LABEL));
            await helpers.waitBodyKeys(url, FOLLOW, [LABEL]);
            await ledger.openGate(url, gateName(SLOW, LABEL));
            await ledger.openGate(url, gateName(FOLLOW, LABEL));
            await checkEnd(app, prog, run, url, {
              answer: ANSWERS[endsBy],
              journal: STOPPED_JOURNAL,
              bound: STEP_BOUND,
            });
            await checkSlowStepStopped(app, prog, run, url);

            if (endsBy === "TIME") {
              const wait = (await invariants.steps(app, run))[1];

              assert.ok(wait?.state === "ENDED", JSON.stringify(wait));
              assert.ok(
                wait.endedAt.toDate().getTime() - wait.recordedAt.toDate().getTime() >= harness.durationMs(SHORT_WINDOW) - 1,
                `the wait ended before its bound: ${JSON.stringify(wait)}`,
              );
            }

            await invariants.checkEffectsOnce(url, { [SAW_STOP]: new Set([STOP_SEEN]), [FOLLOW]: new Set([LABEL]) });
            await checkStarts(url, 1);
          });
        });
      });
    }

    test(`dur_03_a_first_wait_that_lets_the_others_run_goes_on_beside_the_slow_step [${mode}]`, async () => {
      await harness.withScenario("dur03_raced_let_run", async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`raced_waits:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const run = await startRace(app, prog, url, { endsBy: "SIGNAL", unfinished: "LET_RUN" });

          // The body goes on while the slow step stands at its gate, and nothing asks the step to stop.
          await helpers.waitBodyKeys(url, FOLLOW, [LABEL]);
          await helpersG.passDatabaseTime(app, STILL_SPAN, "the slow step runs beside the body");
          const steps = await invariants.steps(app, run);

          assert.deepEqual(kindsOf(steps), LET_RUN_JOURNAL, JSON.stringify(steps));
          assert.deepEqual(
            steps.map((step) => step.state === "ENDED"),
            [false, true, false],
            `only the wait has ended: ${JSON.stringify(steps)}`,
          );
          assert.deepEqual(await ledger.effects(url), []);

          // The slow step applies its effect and completes while `follow` still stands at its gate.
          await ledger.openGate(url, gateName(SLOW, LABEL));
          const slowEnd = await app.wait(await slowRef(app, prog, run), { maxWait: STEP_BOUND });

          assert.deepEqual(slowEnd, { kind: "COMPLETED", value: { stage: SLOW, label: LABEL } });
          await invariants.checkEffectsOnce(url, { [SLOW]: new Set([LABEL]) });

          await ledger.openGate(url, gateName(FOLLOW, LABEL));
          await checkEnd(app, prog, run, url, {
            answer: ANSWERS.SIGNAL,
            journal: LET_RUN_JOURNAL,
            bound: STEP_BOUND,
          });
          await invariants.checkEffectsOnce(url, { [SLOW]: new Set([LABEL]), [FOLLOW]: new Set([LABEL]) });
          await checkStarts(url, 1);
        });
      });
    });

    // The first kill is after the end of the wait and before its answer: the stopped body winds down. The second kill is
    // after the answer and before the end of the body.
    test(`dur_03_a_first_wait_that_stops_the_others_keeps_its_answer_and_its_stop_through_worker_kills [${mode}]`, async () => {
      await harness.withScenario("dur03_raced_kills", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `raced_waits:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const firstId = await harness.liveWorkerId(app, first.pid);
          const run = await startRace(app, prog, url, { endsBy: "SIGNAL", unfinished: "STOP" });

          await checkBodyWaitsForTheStoppedStep(app, run, url);
          await first.killTree();

          // Another worker ends the lost attempt as stopped, with no retry, and only then the body goes on. The gates of
          // the slow body are open, so an attempt that ran again would apply its effect.
          await ledger.openGate(url, gateName(SLOW, LABEL));
          await ledger.openGate(url, gateName(WIND_DOWN, LABEL));
          const second = workers.start(locator, { name: "w2" });
          const secondId = await harness.liveWorkerId(app, second.pid);

          await harness.waitUntil(
            async () => {
              const pids = new Set([second.pid, ...second.descendants()]);

              return (await ledger.bodyStarts(url, FOLLOW)).some((start) => pids.has(start.pid)) ? true : undefined;
            },
            { bound: helpersI.RECOVERED_WORK_BOUND, what: "the body goes on with the second worker" },
          );
          const lost = await checkSlowStepStopped(app, prog, run, url);

          assert.ok(invariants.isSameId(lost.worker, firstId), JSON.stringify(lost));
          await second.killTree();

          // The third worker replays the ended wait and its ended stop, runs `follow` again, and ends the run.
          const third = workers.start(locator, { name: "w3" });
          const thirdId = await harness.liveWorkerId(app, third.pid);

          await ledger.openGate(url, gateName(FOLLOW, LABEL));

          const follow = await checkEnd(app, prog, run, url, {
            answer: ANSWERS.SIGNAL,
            journal: STOPPED_JOURNAL,
            bound: helpersI.RECOVERED_WORK_BOUND,
          });

          assert.deepEqual(invariants.plainFacts(await checkSlowStepStopped(app, prog, run, url)), invariants.plainFacts(lost));
          const attempts = await invariants.attempts(app, follow);
          const [, retried] = attempts;

          assert.equal(invariants.checkLostThenRetried(attempts, { worker: secondId, subject: FOLLOW }), 1);
          assert.equal(attempts.length, 2, JSON.stringify(attempts));
          assert.ok(retried !== undefined && invariants.isSameId(retried.worker, thirdId), JSON.stringify(retried));
          await invariants.checkTokensGrow(url, FOLLOW, { attemptsByKey: { [LABEL]: attempts } });
          await invariants.checkLostWakeUpsOn(app, run, new Set([firstId, secondId]), { requireLoss: false });
          await invariants.checkEffectsOnce(url, { [SAW_STOP]: new Set([STOP_SEEN]), [FOLLOW]: new Set([LABEL]) });
          await checkStarts(url, 2);
        });
      });
    });
  }
});
