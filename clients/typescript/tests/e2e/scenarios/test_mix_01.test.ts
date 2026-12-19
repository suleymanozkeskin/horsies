// Scenario MIX-01: claims intake across the three seat kinds.
// Ported: worker kill, isolated scan child kill, cancel and deadline while the thread step runs, blocked shared loop
// (costs only its own child, names culprit and neighbour).
// The blocked-loop tests run their worker on Node: Node's Promise hooks mark the run at each continuation, so the
// host-loop watch names the run whose code blocks the loop after an await (TASK_BLOCKED_EVENT_LOOP) and its neighbours
// (NEIGHBOUR_BLOCKED_LOOP). Bun has no Promise hooks; there only a block before the first await of a body is named
// (horsies/src/v9/loop_marks.ts). Regression test: test_ts_bug_blocked_loop_culprit.test.ts.

// Every test here is `test.failing` for the TypeScript defect `BUG_TS_CLI_THREAD_SEAT_ENTRY`: its program has a
// SHARED_THREAD task (`score_claim` / `load_warehouse`), and under the CLI worker entry (`horsies worker <module>`) the
// thread seat starts the CLI entry script itself with no `worker <module>` arguments, prints usage and exits, so the
// thread task never runs. Smallest reproduction: `test_ts_bug_cli_thread_seat.test.ts`. With the `SERVE_ASYNC` entry
// all checks pass on Bun and Node workers (`HORSIES_SCENARIO_WORKER_ENTRY=SERVE_ASYNC`).
import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersM from "./helpers_m.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import {
  DOCUMENTS_PER_CLAIM,
  RECORD_GATE,
  SCAN_GATE,
  SCORE_GATE,
  SCORE_OF_CLAIM,
  program,
  type Program,
  type Recorded,
} from "./programs/claims.ts";

const CLAIMS_LOCATOR = "mix_claims:shared_async";
const SCAN_STEP = 1;
const SCORE_STEP = 2;
const RECORD_STEP = 4;
const BLOCK_SECONDS = 30.0;
const CLAIM_DEADLINE = H.Duration.seconds(6);
/** The deadline of the deadline event of MIX-01: long against the boot of two bodies at their gates, so the deadline
 * passes while the thread body stands at its gate. */

function expectedRecorded(claimId: string): Recorded {
  return { claimId, documents: DOCUMENTS_PER_CLAIM, score: SCORE_OF_CLAIM };
}

async function claimAtItsGates(
  url: string,
  app: H.Horsies,
  claimId: string,
  options: { readonly holdRecord?: boolean; readonly deadline?: H.Duration | undefined } = {},
): Promise<{
  readonly root: invariants.AnyWorkflowRunRef;
  readonly scanRun: invariants.AnyTaskRunRef;
  readonly scoreRun: invariants.AnyTaskRunRef;
}> {
  const prog: Program = program();

  const root = await helpersH.startWorkflow(
    app,
    prog.intake,
    { claimId, holdRecord: options.holdRecord ?? false },
    options.deadline === undefined ? undefined : { deadline: options.deadline },
  );

  const scanRun = await mix.taskStepRun(app, root, SCAN_STEP, prog.scanDocuments);
  const scoreRun = await mix.taskStepRun(app, root, SCORE_STEP, prog.scoreClaim);

  await mix.waitBodyStarts(url, "scan", claimId, 1);
  await mix.waitBodyStarts(url, "score", claimId, 1);

  return { root, scanRun, scoreRun };
}

interface BlockedLoopRun {
  readonly culpritFirstAttempt: H.AttemptEnded;
  readonly neighbourFirstAttempt: H.AttemptEnded;
  readonly wakeUpLosses: readonly H.WakeUpEndCode[];
}

async function runBlockedLoopEvent(
  url: string,
  workers: harness.Workers,
  claimId: string,
): Promise<BlockedLoopRun> {
  const prog = program();
  const worker = workers.start(CLAIMS_LOCATOR, { name: "w1", runtime: "NODE" });

  return await harness.openApp(prog.definitions, url, async (app) => {
    await helpersH.liveWorkerId(app, worker.pid);
    const { root, scanRun, scoreRun } = await claimAtItsGates(url, app, claimId, { holdRecord: true });

    await ledger.openGate(url, SCAN_GATE);
    await ledger.openGate(url, SCORE_GATE);
    await mix.waitBodyStarts(url, "record", claimId, 1);
    const recordRun = await mix.taskStepRun(app, root, RECORD_STEP, prog.record);
    const culprit = await mix.sendTask(app, prog.blocker, { claimId, seconds: BLOCK_SECONDS });

    await mix.waitBodyStarts(url, "block", claimId, 1);
    await mix.waitBodyStarts(url, "record", claimId, 2);
    await ledger.openGate(url, RECORD_GATE);

    const end = await helpersH.waitForEnd(app, root, { bound: mix.LOOP_BLOCK_BOUND });
    const culpritEnd = await helpersH.waitForEnd(app, culprit, { bound: mix.LOOP_BLOCK_BOUND });

    assert.deepEqual(end, { kind: "COMPLETED", value: expectedRecorded(claimId) }, JSON.stringify(end));
    await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
    assert.deepEqual(culpritEnd, { kind: "COMPLETED", value: { claimId } }, JSON.stringify(culpritEnd));

    const culpritAttempts = await invariants.attempts(app, culprit);
    const recordAttempts = await invariants.attempts(app, recordRun);

    for (const [name, attempts] of [
      ["culprit", culpritAttempts],
      ["record", recordAttempts],
    ] as const) {
      assert.equal(attempts.length, 2, `${name}: ${JSON.stringify(attempts)}`);
      helpersM.endedAttempt(attempts, 0, `${name} first`);
      const second = helpersM.endedAttempt(attempts, 1, `${name} second`);

      assert.equal(second.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(second));
    }

    await invariants.checkEffectsOnce(url, {
      scan: new Set([claimId]),
      score: new Set([claimId]),
      record: new Set([claimId]),
      block: new Set([claimId]),
    });
    await invariants.checkBodyStarts(url, {
      [invariants.pairKey("scan", claimId)]: 1,
      [invariants.pairKey("score", claimId)]: 1,
      [invariants.pairKey("record", claimId)]: 2,
      [invariants.pairKey("block", claimId)]: 2,
    });
    await invariants.checkTokensGrow(url, "record");
    await invariants.checkTokensGrow(url, "block");

    for (const [name, run] of [
      ["scan", scanRun],
      ["score", scoreRun],
    ] as const) {
      assert.equal((await invariants.attempts(app, run)).length, 1, `${name} of another mode lost an attempt`);
    }

    await invariants.checkNoStuckRun(app);

    return {
      culpritFirstAttempt: helpersM.endedAttempt(culpritAttempts, 0, "culprit"),
      neighbourFirstAttempt: helpersM.endedAttempt(recordAttempts, 0, "record"),
      wakeUpLosses: mix.lostWakeUpCodes(await invariants.history(app, root)),
    };
  });
}

describe("MIX-01 claims intake across three seat kinds", () => {
  test.failing("mix_01_intake_waiting_on_isolated_and_thread_steps_survives_a_worker_kill", async () => {
    await harness.withScenario("mix01_worker_kill", async ({ url, workers }) => {
      const prog = program();
      const claimId = "claim-k";
      const first = workers.start(CLAIMS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const killed = await helpersH.liveWorkerId(app, first.pid);
        const { root, scanRun, scoreRun } = await claimAtItsGates(url, app, claimId);

        await first.killTree();
        const second = workers.start(CLAIMS_LOCATOR, { name: "w2" });

        await helpersH.liveWorkerId(app, second.pid);
        await ledger.openGate(url, SCAN_GATE);
        await ledger.openGate(url, SCORE_GATE);
        const end = await helpersH.waitForEnd(app, root, { bound: mix.RECOVERY_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: expectedRecorded(claimId) }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        await invariants.checkEffectsOnce(url, {
          scan: new Set([claimId]),
          score: new Set([claimId]),
          record: new Set([claimId]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("scan", claimId)]: 2,
          [invariants.pairKey("score", claimId)]: 2,
          [invariants.pairKey("record", claimId)]: 1,
        });
        await invariants.checkTokensGrow(url, "scan");
        await invariants.checkTokensGrow(url, "score");

        for (const [name, run] of [
          ["scan", scanRun],
          ["score", scoreRun],
        ] as const) {
          const lost = invariants.checkLostThenRetried(await invariants.attempts(app, run), {
            worker: killed,
            subject: name,
          });

          assert.equal(lost, 1, `${name} stood at its gate at the kill and lost ${String(lost)} attempts`);
        }

        await invariants.checkLostWakeUps(app, root, killed, { requireLoss: false });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);

  test.failing("mix_01_intake_survives_the_kill_of_the_isolated_child_of_its_scan", async () => {
    await harness.withScenario("mix01_scan_child_kill", async ({ url, workers }) => {
      const prog = program();
      const claimId = "claim-c";
      const worker = workers.start(CLAIMS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const workerId = await helpersH.liveWorkerId(app, worker.pid);
        const { root, scanRun, scoreRun } = await claimAtItsGates(url, app, claimId);
        const scanPid = await helpersM.startPid(url, "scan", claimId, 1);
        const scorePid = await helpersM.startPid(url, "score", claimId, 1);

        assert.notEqual(scanPid, scorePid, "the isolated scan and the other step ran in one process");
        mix.killChild(worker, scanPid);
        await mix.waitBodyStarts(url, "scan", claimId, 2); // the retry stands at the gate again
        await ledger.openGate(url, SCAN_GATE);
        await ledger.openGate(url, SCORE_GATE);
        const end = await helpersH.waitForEnd(app, root, { bound: harness.STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: expectedRecorded(claimId) }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        await invariants.checkEffectsOnce(url, {
          scan: new Set([claimId]),
          score: new Set([claimId]),
          record: new Set([claimId]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("scan", claimId)]: 2,
          [invariants.pairKey("score", claimId)]: 1,
          [invariants.pairKey("record", claimId)]: 1,
        });
        await invariants.checkTokensGrow(url, "scan");
        const scanAttempts = await invariants.attempts(app, scanRun);

        assert.equal(scanAttempts.length, 2, JSON.stringify(scanAttempts));
        const lost = helpersM.endedAttempt(scanAttempts, 0, "scan");

        assert.equal(lost.end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(lost));

        if (lost.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
          assert.equal(lost.end.code, "ATTEMPT_CRASHED_ITS_CHILD_PROCESS", JSON.stringify(lost));
        }

        assert.ok(
          invariants.isSameId(lost.worker, workerId),
          `the loss is on ${lost.worker.toText()}, the worker is ${workerId.toText()}`,
        );
        assert.equal(
          (await invariants.attempts(app, scoreRun)).length,
          1,
          "the step of the neighbour mode lost an attempt",
        );
        const events = await invariants.history(app, root);

        assert.deepEqual(
          mix.lostWakeUpCodes(events),
          [],
          `a wake-up of intake was lost: ${JSON.stringify(mix.lostWakeUpCodes(events))}`,
        );
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test.failing("mix_01_a_cancel_while_the_thread_step_runs_ends_the_run_after_the_thread_body_returns", async () => {
    await harness.withScenario("mix01_cancel_thread", async ({ url, workers }) => {
      const prog = program();
      const claimId = "claim-x";
      const worker = workers.start(CLAIMS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const { root, scoreRun } = await claimAtItsGates(url, app, claimId);

        const { endingAt, end } = await mix.stopRunWhileThreadBodyRuns(app, url, root, claimId, {
          byCancel: true,
          finished: [[SCAN_GATE, "scan"]],
          threadGate: SCORE_GATE,
          threadEffect: "score",
        });

        const cancelledByOperator = (waited: unknown): boolean => {
          const value = waited as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          };

          return value.kind === "NOT_COMPLETED"
            && value.reason?.kind === "CANCELLED"
            && value.reason.code === "CANCELLED_BY_OPERATOR";
        };

        await invariants.checkEndReads(app, root, "CANCELLED", cancelledByOperator, { subject: root.id.toText() });
        assert.ok(cancelledByOperator(end), JSON.stringify(end));
        await mix.checkThreadStepEndedBetween(app, url, root, scoreRun, "score", claimId, endingAt);
        await invariants.checkEffectsOnce(url, {
          scan: new Set([claimId]),
          score: new Set([claimId]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("scan", claimId)]: 1,
          [invariants.pairKey("score", claimId)]: 1,
        });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test.failing("mix_01_a_deadline_while_the_thread_step_runs_ends_the_run_after_the_thread_body_returns", async () => {
    await harness.withScenario("mix01_deadline_thread", async ({ url, workers }) => {
      const prog = program();
      const claimId = "claim-d";
      const worker = workers.start(CLAIMS_LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const { root, scoreRun } = await claimAtItsGates(url, app, claimId, { deadline: CLAIM_DEADLINE });

        const { endingAt, end } = await mix.stopRunWhileThreadBodyRuns(app, url, root, claimId, {
          byCancel: false,
          finished: [[SCAN_GATE, "scan"]],
          threadGate: SCORE_GATE,
          threadEffect: "score",
        });

        const deadlinePassed = (waited: unknown): boolean => {
          const value = waited as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          };

          return value.kind === "NOT_COMPLETED"
            && value.reason?.kind === "DEADLINE_PASSED"
            && value.reason.code === "WORKFLOW_RUN_DEADLINE_PASSED";
        };

        await invariants.checkEndReads(app, root, "DEADLINE_PASSED", deadlinePassed, { subject: root.id.toText() });
        assert.ok(deadlinePassed(end), JSON.stringify(end));
        await mix.checkThreadStepEndedBetween(app, url, root, scoreRun, "score", claimId, endingAt);
        await invariants.checkEffectsOnce(url, {
          scan: new Set([claimId]),
          score: new Set([claimId]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("scan", claimId)]: 1,
          [invariants.pairKey("score", claimId)]: 1,
        });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test.failing("mix_01_a_blocked_shared_loop_costs_only_its_own_child_and_intake_completes", async () => {
    await harness.withScenario("mix01_blocked_loop_costs", async ({ url, workers }) => {
      const found = await runBlockedLoopEvent(url, workers, "claim-b");
      const culpritEnd = found.culpritFirstAttempt.end;

      assert.equal(culpritEnd.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(found.culpritFirstAttempt));

      if (culpritEnd.kind === "ATTEMPT_ENDED_BY_HORSIES") {
        assert.equal(culpritEnd.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(culpritEnd));
      }

      const neighbourEnd = found.neighbourFirstAttempt.end;

      assert.equal(neighbourEnd.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(found.neighbourFirstAttempt));

      if (neighbourEnd.kind === "ATTEMPT_ENDED_BY_HORSIES") {
        assert.equal(neighbourEnd.code, "NEIGHBOUR_BLOCKED_LOOP", JSON.stringify(neighbourEnd));
      }

      // Whether the wake-up of intake was handed to that child before the worker saw the block depends on timing: if it
      // was, it was lost as a neighbour, once, and the run went on.
      for (const code of found.wakeUpLosses) {
        assert.equal(code, "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP", JSON.stringify(found.wakeUpLosses));
      }

      assert.ok(found.wakeUpLosses.length <= 1, JSON.stringify(found.wakeUpLosses));
    });
  }, 240_000);

  test.failing("mix_01_a_blocked_shared_loop_names_the_culprit_and_the_neighbour", async () => {
    await harness.withScenario("mix01_blocked_loop_names", async ({ url, workers }) => {
      const found = await runBlockedLoopEvent(url, workers, "claim-n");
      const culpritEnd = found.culpritFirstAttempt.end;

      assert.equal(culpritEnd.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(found.culpritFirstAttempt));

      if (culpritEnd.kind === "ATTEMPT_ENDED_BY_HORSIES") {
        assert.equal(culpritEnd.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(culpritEnd));
      }

      const neighbourEnd = found.neighbourFirstAttempt.end;

      assert.equal(neighbourEnd.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(found.neighbourFirstAttempt));

      if (neighbourEnd.kind === "ATTEMPT_ENDED_BY_HORSIES") {
        assert.equal(neighbourEnd.code, "NEIGHBOUR_BLOCKED_LOOP", JSON.stringify(neighbourEnd));
      }
    });
  }, 240_000);
});
