// Scenario WRK-02: every TypeScript worker entry under a worker kill and a SIGTERM drain.
//
// The TypeScript client is async-only: it has the CLI entry and the user-program entry (`app.serve()`); it has no
// blocking entry (`serve_blocking`). Each mode runs the two entries x two faults.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import * as H from "../../../horsies/src/index.ts";

import { ExitWatch } from "./exit_watch.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import type { Mode } from "./programs/common.ts";
import { holdGate, program } from "./programs/worker_lifecycle.ts";
import { microsToDate } from "./time.ts";

const MODE_PARAMS: readonly Mode[] = ["shared_async", "isolated"];
const FAULTS = ["kill_worker_step", "sigterm_drain"] as const;
const ENTRIES: readonly harness.WorkerEntry[] = ["CLI", "SERVE_ASYNC"];
/** The supported worker entries and the two faults: eight runs per mode in the Python original (six with the blocking
 * entry), four here. */

function locatorFor(_entry: harness.WorkerEntry, mode: Mode): string {
  return `worker_lifecycle:${mode}`;
}

function entryKey(entry: harness.WorkerEntry): string {
  return entry === "CLI" ? "cli" : "serve_async";
}

function requireEnded(attempt: H.AttemptFacts | undefined, subject: string): H.AttemptEnded {
  // guarantee: L2
  assert.ok(attempt !== undefined, `${subject}: missing attempt`);

  if (attempt === undefined) {
    throw new Error(`${subject}: missing attempt`);
  }

  // guarantee: L11
  assert.equal(attempt.kind, "ENDED", `${subject}: ${JSON.stringify(attempt)}`);

  if (attempt.kind !== "ENDED") {
    throw new Error(`${subject}: ${JSON.stringify(attempt)}`);
  }

  return attempt;
}

function checkFirstAttemptLost(
  attempt: H.AttemptFacts | undefined,
  options: { readonly code: H.BuiltInCode; readonly worker: H.WorkerId; readonly subject: string },
): void {
  /** crash_traceable: the first attempt ended with `code` on the worker that was killed or drained. */
  const ended = requireEnded(attempt, options.subject);

  // guarantee: L12
  assert.ok(invariants.isSameId(ended.worker, options.worker), `${options.subject}: lost on ${ended.worker.toText()}, the worker is ${options.worker.toText()}`);
  // guarantee: RR4
  assert.equal(ended.end.kind, "ATTEMPT_ENDED_BY_HORSIES", `${options.subject}: ${JSON.stringify(ended)}`);

  if (ended.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
    // guarantee: RR5
    assert.equal(ended.end.code, options.code, `${options.subject}: ${ended.end.code}, expected ${options.code}`);
  }
}

async function runMode(scenario: harness.Scenario, mode: Mode): Promise<void> {
  const { url, workers } = scenario;
  const prog = program(mode);
  const outcomes: (readonly [invariants.AnyWorkflowRunRef, unknown])[] = [];
  const stepRuns: helpers.ExpectedAttemptRun[] = [];
  const keys: string[] = [];

  await harness.openApp(prog.definitions, url, async (app) => {
    for (const entry of ENTRIES) {
      const locator = locatorFor(entry, mode);

      for (const fault of FAULTS) {
        const key = `${entryKey(entry)}-${fault}`;

        keys.push(key);
        const first = workers.start(locator, { name: `${key}-w1`, entry });
        const oldId = await helpersH.liveWorkerId(app, first.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.run, { key }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          throw new Error(JSON.stringify(started));
        }

        const root = started.run;

        await mix.waitBodyStarts(url, "hold", key, 1);
        const holdRun = await mix.taskStepRun(app, root, 1, prog.hold);
        let firstAttemptCode: H.BuiltInCode;
        let second: harness.WorkerProcess;
        let newId: H.WorkerId;
        let children: ExitWatch | undefined;

        if (fault === "kill_worker_step") {
          // The peer runs before the kill, so it can retry the held step as soon as the engine lets it.
          second = workers.start(locator, { name: `${key}-w2`, entry });
          newId = await helpersH.liveWorkerId(app, second.pid);
          children = await ExitWatch.start(url, first.descendants());
          let running: number[];

          try {
            await first.killParent();
            await mix.waitBodyStarts(url, "hold", key, 2);
            running = children.stillRunning();
          } finally {
            await children.stop();
          }

          // guarantee: RR5
          assert.deepEqual(running, [], `${key}: children of the killed worker ran beside the retry`);
          assert.deepEqual(await first.leakedChildren(), [], `${key}: a child survived the kill`);
          firstAttemptCode = "ATTEMPT_LOST_WITH_WORKER";
        } else {
          const exitCode = await first.terminate();

          assert.equal(exitCode, 0, `${key}: worker exit code ${String(exitCode)}: ${first.logTail()}`);
          assert.deepEqual(await first.leakedChildren(), [], `${key}: a child survived the stop`);
          firstAttemptCode = "ATTEMPT_LOST_AT_WORKER_SHUTDOWN";
          second = workers.start(locator, { name: `${key}-w2`, entry });
          newId = await helpersH.liveWorkerId(app, second.pid);
        }

        await ledger.openGate(url, holdGate(key));
        const end = await helpers.waitForEnd(app, root, { bound: harness.RECOVERY_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { key } }, `${key}: ${JSON.stringify(end)}`);
        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        outcomes.push([root, end] as const);

        // crash_traceable: the held step lost attempt 1 on the killed/drained worker, then completed on the next.
        const holdFacts = await invariants.attempts(app, holdRun);

        assert.equal(holdFacts.length, 2, `${key}: ${JSON.stringify(holdFacts)}`);
        checkFirstAttemptLost(holdFacts[0], { code: firstAttemptCode, worker: oldId, subject: `${key} hold` });
        const secondAttempt = requireEnded(holdFacts[1], `${key} hold attempt 2`);

        assert.equal(secondAttempt.end.kind, "ATTEMPT_COMPLETED", `${key}: ${JSON.stringify(secondAttempt)}`);
        assert.ok(invariants.isSameId(secondAttempt.worker, newId), `${key}: ${JSON.stringify(secondAttempt)}`);

        if (children !== undefined) {
          const goneBy = microsToDate(children.allGoneBy());

          // guarantee: RR5
          assert.ok(
            secondAttempt.claimedAt.toDate().getTime() >= goneBy.getTime(),
            `${key}: the retry was claimed at ${secondAttempt.claimedAt.toDate().toISOString()}, the last child was gone at ${goneBy.toISOString()}`,
          );
        }

        const stepId = await invariants.stepRunId(app, root, 2, prog.step);

        assert.ok(stepId !== undefined, `${key}: step made no run`);

        if (stepId === undefined) {
          throw new Error(`${key}: step made no run`);
        }

        const stepRun = prog.step.ref(stepId as H.TaskRunId);

        stepRuns.push({ body: "step", key, run: stepRun });
        const stepFacts = await invariants.attempts(app, stepRun);

        assert.equal(stepFacts.length, 1, `${key}: ${JSON.stringify(stepFacts)}`);
        const stepAttempt = requireEnded(stepFacts[0], `${key} step`);

        assert.equal(stepAttempt.end.kind, "ATTEMPT_COMPLETED", `${key}: ${JSON.stringify(stepAttempt)}`);
        assert.ok(invariants.isSameId(stepAttempt.worker, newId), `${key}: ${JSON.stringify(stepAttempt)}`);

        const exitCode = await second.terminate();

        assert.equal(exitCode, 0, `${key}: replacement worker exit code ${String(exitCode)}: ${second.logTail()}`);
        assert.deepEqual(await second.leakedChildren(), [], `${key}: a child survived the replacement stop`);
      }
    }

    await helpers.checkFreshAppReads(prog.definitions, url, outcomes);
    await invariants.checkEffectsOnce(url, { step: new Set(keys) });
    const expectedStarts: Record<string, number> = {};

    for (const key of keys) {
      expectedStarts[invariants.pairKey("hold", key)] = 2;
      expectedStarts[invariants.pairKey("step", key)] = 1;
    }

    await invariants.checkBodyStarts(url, expectedStarts);
    await helpers.checkAttemptsMatchLedger(app, url, stepRuns);
    await invariants.checkTokensGrow(url, "hold");
    await invariants.checkTokensGrow(url, "step");
    await invariants.checkNoStuckRun(app);
  });
}

describe("WRK-02 worker lifecycle", () => {
  for (const mode of MODE_PARAMS) {
    test(`wrk_02_every_entry_completes_after_a_kill_and_after_a_sigterm_drain [${mode}]`, { timeout: 900_000 }, async () => {
      await harness.withScenario(`wrk02_${mode}`, async (scenario) => {
        await runMode(scenario, mode);
      });
    });
  }
});
