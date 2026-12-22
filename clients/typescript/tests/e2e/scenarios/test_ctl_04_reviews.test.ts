// Scenario CTL-04: fraud review. Task cancel scopes on task runs that a durable function made (a step, sent tasks and
// an end hook run), on each seat kind: refused on a step, refused while running under `ONLY_IF_NOT_RUNNING`, a stop
// request that a body sees (`STOP_IF_RUNNING`), a body that ignores it and is killed after its grace or is left alone,
// and a hook run cancelled before any worker claims it.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { performance } from "node:perf_hooks";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersK from "./helpers_k.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES, type Mode } from "./programs/common.ts";
import {
  ABANDONED_PUB,
  ARCHIVE_QUEUE_NAME,
  KILL_GRACE,
  program,
} from "./programs/reviews.ts";

const CASE = "R1";
const OPERATOR_CANCEL: H.CancelCause = "TASK_RUN_CANCELLED_BY_OPERATOR";

/** The text of the WARNING record of a call that a child process made for a run that its worker no longer holds. */
const CALL_OF_AN_UNHELD_RUN = "a relayed call for a run that the worker does not hold; nothing ran";

/** The horsies calls of the abandoned body after its attempt ended: a publish, an output chunk and a send. */
const LATE_CALLS = 3;

function reasonKind(reason: unknown): string {
  return (reason as { readonly kind: string }).kind;
}

function isOperatorCancel(outcome: unknown): boolean {
  const value = outcome as {
    readonly kind?: string;
    readonly reason?: { readonly kind?: string; readonly code?: string };
  };

  return (
    value.kind === "NOT_COMPLETED"
    && value.reason?.kind === "CANCELLED"
    && value.reason.code === OPERATOR_CANCEL
  );
}

async function waitCancelled(app: H.Horsies, run: invariants.AnyTaskRunRef, subject: string): Promise<void> {
  await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
  await helpersK.checkTaskEndReads(app, run, "CANCELLED", isOperatorCancel, { subject });
}

async function checkOneCancelledAttempt(
  app: H.Horsies,
  run: invariants.AnyTaskRunRef,
  subject: string,
): Promise<void> {
  const facts = await invariants.attempts(app, run);

  // guarantee: C15
  assert.equal(facts.length, 1, `${subject}: ${String(facts.length)} attempts: ${JSON.stringify(facts)}`);
  const attempt = helpersH.must(facts[0], `${subject}: no attempt`);

  // guarantee: C16
  assert.equal(attempt.kind, "ENDED", `${subject}: ${JSON.stringify(attempt)}`);

  if (attempt.kind !== "ENDED") {
    throw new Error(`${subject}: ${JSON.stringify(attempt)}`);
  }

  // guarantee: C18
  assert.equal(attempt.end.kind, "ATTEMPT_CANCELLED", `${subject}: ${JSON.stringify(attempt.end)}`);

  if (attempt.end.kind === "ATTEMPT_CANCELLED") {
    // guarantee: E8
    assert.equal(attempt.end.cause, OPERATOR_CANCEL, `${subject}: ${JSON.stringify(attempt.end)}`);
  }
}

async function waitHookRun(app: H.Horsies, root: invariants.AnyWorkflowRunRef): Promise<H.TaskRunId> {
  const found = await harness.waitUntil(
    async () => {
      const hooks = await app.endHooks(root);

      if (hooks.kind === "FOUND" && hooks.value.runs.length === 1) {
        return hooks.value.runs[0];
      }

      return undefined;
    },
    { bound: harness.STEP_BOUND, what: "the end hook run" },
  );

  return found as H.TaskRunId;
}

describe("CTL-04 task cancel scopes on runs that a durable function made", () => {
  for (const mode of MODES) {
    test(`ctl_04_task_cancel_scopes_on_runs_that_a_durable_function_made [${mode}]`, async () => {
      await harness.withScenario(`ctl04_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const isolated = mode === "isolated";

        workers.start(`reviews:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);
          const paused = await app.queues.pause(ARCHIVE_QUEUE_NAME, { reason: "the hook run stays unclaimed" });

          assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
          const root = await helpersH.startWorkflow(app, prog.reviewCase, { label: CASE });
          const stages = ["score", "notify", ...(isolated ? ["hold_killed", "hold_left"] : [])];

          for (const stage of stages) {
            await helpers.waitBodyKeys(url, stage, new Set([CASE]));
          }

          const scoreRef = await helpersH.childRun(app, root, prog.scoreStep, prog.score, {
            what: "the run of the score step",
          });

          const notifyRef = await helpersH.childRun(app, root, 1, prog.notifyAnalyst, {
            what: "the run of the notify step",
          });

          // 1. A step of a run cannot be cancelled as a task run; nothing changes.
          const refusedStep = await app.cancel(scoreRef, { scope: "STOP_IF_RUNNING", reason: "step" });

          // guarantee: P9
          assert.equal(refusedStep.kind, "NOT_APPLIED", JSON.stringify(refusedStep));

          if (refusedStep.kind === "NOT_APPLIED") {
            assert.equal(reasonKind(refusedStep.reason), "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN", JSON.stringify(refusedStep));
            assert.ok(
              invariants.isSameId((refusedStep.reason as { readonly workflowRun: H.WorkflowRunId }).workflowRun, root.id),
              JSON.stringify(refusedStep),
            );
          }

          const scoreAttempts = await invariants.attempts(app, scoreRef);

          assert.equal(scoreAttempts.length, 1, JSON.stringify(scoreAttempts));
          assert.equal(scoreAttempts[0]?.kind, "OPEN", JSON.stringify(scoreAttempts));

          // 2. A running sent task: ONLY_IF_NOT_RUNNING is refused; STOP_IF_RUNNING reaches the body, which returns the
          // stop request that it saw.
          const refusedRunning = await app.cancel(notifyRef, {
            scope: "ONLY_IF_NOT_RUNNING",
            reason: "running",
          });

          assert.equal(refusedRunning.kind, "NOT_APPLIED", JSON.stringify(refusedRunning));

          if (refusedRunning.kind === "NOT_APPLIED") {
            assert.equal(reasonKind(refusedRunning.reason), "CANCEL_REFUSED_TASK_RUNNING", JSON.stringify(refusedRunning));
          }

          const stopped = await app.cancel(notifyRef, { scope: "STOP_IF_RUNNING", reason: "stop" });

          assert.equal(stopped.kind, "APPLIED", JSON.stringify(stopped));
          await waitCancelled(app, notifyRef, "notify_analyst");
          await checkOneCancelledAttempt(app, notifyRef, "notify_analyst");

          // 3. Isolated seats: a body that ignores the stop request is killed after its grace. The other sent task
          // (`hold_left`) is not touched by any of these commands and runs on.
          let killedRef: invariants.AnyTaskRunRef | undefined;
          let leftRef: invariants.AnyTaskRunRef | undefined;
          let leftEnd: unknown;

          if (isolated) {
            const holdKilled = helpersH.must(prog.holdKilled, "isolated program lacks hold_killed");
            const holdLeft = helpersH.must(prog.holdLeft, "isolated program lacks hold_left");

            killedRef = await helpersH.childRun(app, root, 2, holdKilled, {
              what: "the run of hold_killed",
            });

            const killedStart = helpersH.must(
              (await ledger.bodyStarts(url, "hold_killed"))[0],
              "hold_killed has no body start",
            );

            const requestedAt = performance.now();
            const applied = await app.cancel(killedRef, { scope: "STOP_IF_RUNNING", reason: "stop" });

            assert.equal(applied.kind, "APPLIED", JSON.stringify(applied));
            await waitCancelled(app, killedRef, "hold_killed");
            const elapsedSeconds = (performance.now() - requestedAt) / 1_000;

            assert.ok(
              elapsedSeconds >= KILL_GRACE.microseconds / 1_000_000,
              `killed before its grace: ${String(elapsedSeconds)} s, grace ${String(KILL_GRACE.microseconds / 1_000_000)} s`,
            );
            // guarantee: X12
            assert.equal(
              helpers.processAlive(killedStart.pid),
              false,
              `the child process ${String(killedStart.pid)} of hold_killed still runs`,
            );
            await ledger.openGate(url, `hold_killed:${CASE}`);
            await checkOneCancelledAttempt(app, killedRef, "hold_killed");
            await ledger.openGate(url, `hold_left:${CASE}`);

            leftRef = await helpersH.childRun(app, root, 3, holdLeft, {
              what: "the run of hold_left",
            });

            leftEnd = await helpers.waitForEnd(app, leftRef, { bound: harness.STEP_BOUND });

            assert.deepEqual(leftEnd, { kind: "COMPLETED", value: { stage: "hold_left", label: CASE } });
          }

          // 4. The parent completes after its step; the hook run waits on the paused queue: cancelled before any claim.
          await ledger.openGate(url, `score:${CASE}`);
          const end = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { label: CASE } });
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
          const archiveRef = prog.archiveCase.ref(await waitHookRun(app, root));
          const waiting = await app.state(archiveRef);

          assert.equal(waiting.kind, "FOUND", JSON.stringify(waiting));

          if (waiting.kind === "FOUND") {
            assert.equal(waiting.value.state.kind, "OPEN", JSON.stringify(waiting));
            assert.equal(waiting.value.state.code, "WAITING", JSON.stringify(waiting));
          }

          const hookCancel = await app.cancel(archiveRef, {
            scope: "ONLY_IF_NOT_RUNNING",
            reason: "hook",
          });

          assert.equal(hookCancel.kind, "APPLIED", JSON.stringify(hookCancel));
          await waitCancelled(app, archiveRef, "archive_case");
          assert.deepEqual(await invariants.attempts(app, archiveRef), [], "the cancelled hook run has an attempt");
          await invariants.checkOrigin(app, archiveRef, { kind: "END_HOOK_OF", run: root.id });

          // lineage, effects_once, outcome_everywhere (fresh app), no_stuck_run.
          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });
          await invariants.checkOrigin(app, notifyRef, { kind: "SENT_BY_RUN", run: root.id, step: 1 });
          const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [[root, end]];

          for (const ref of [notifyRef, archiveRef]) {
            const waited = await invariants.waitWorkflow(app, ref, H.Duration.microseconds(0));

            const read = waited as {
              readonly kind?: string;
              readonly reason?: { readonly kind?: string };
            };

            assert.equal(read.kind, "NOT_COMPLETED", JSON.stringify(waited));
            assert.equal(read.reason?.kind, "CANCELLED", JSON.stringify(waited));
            freshReads.push([ref, waited]);
          }

          const taskRuns = new Map<string, invariants.AnyTaskRunRef>([
            [invariants.pairKey("score", CASE), scoreRef],
          ]);

          if (isolated && prog.holdKilled !== undefined && prog.holdLeft !== undefined) {
            assert.ok(leftRef !== undefined && killedRef !== undefined, "missing isolated hold runs");

            if (leftRef !== undefined && killedRef !== undefined) {
              freshReads.push([leftRef, leftEnd]);
              taskRuns.set(invariants.pairKey("hold_killed", CASE), killedRef);
              taskRuns.set(invariants.pairKey("hold_left", CASE), leftRef);
            }
          }

          await helpers.checkAttemptsMatchLedger(app, url, taskRuns);
          const scoreFinal = await invariants.attempts(app, scoreRef);

          assert.equal(scoreFinal.length, 1, JSON.stringify(scoreFinal));
          const scoreAttempt = scoreFinal[0];

          assert.ok(
            scoreAttempt !== undefined
            && scoreAttempt.kind === "ENDED"
            && scoreAttempt.end.kind === "ATTEMPT_COMPLETED",
            JSON.stringify(scoreFinal),
          );
          await helpers.checkFreshAppReads(prog.definitions, url, freshReads);

          const effects: Record<string, Set<string>> = {
            score: new Set([CASE]),
            saw_stop: new Set([`${CASE}:TASK_RUN_CANCEL`]),
          };

          const starts: Record<string, number> = {
            [invariants.pairKey("score", CASE)]: 1,
            [invariants.pairKey("notify", CASE)]: 1,
          };

          if (isolated) {
            effects["hold_left"] = new Set([CASE]);
            starts[invariants.pairKey("hold_killed", CASE)] = 1;
            starts[invariants.pairKey("hold_left", CASE)] = 1;
          }

          await invariants.checkEffectsOnce(url, effects);
          await invariants.checkBodyStarts(url, starts);
          await invariants.checkCompletedIffEffect(app, url, root, prog.scoreStep, prog.score, {
            effect: "score",
            key: CASE,
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }

  test("ctl_04_bug_a_leave_to_body_task_is_not_killed_after_its_grace", async () => {
    await harness.withScenario("ctl04_leave_to_body", async ({ url, workers }) => {
      const mode: Mode = "isolated";
      const prog = program(mode);

      helpersH.must(prog.holdKilled, "isolated program lacks hold_killed");
      helpersH.must(prog.holdLeft, "isolated program lacks hold_left");
      workers.start("reviews:isolated", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const paused = await app.queues.pause(ARCHIVE_QUEUE_NAME, { reason: "the hook run stays unclaimed" });

        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        const root = await helpersH.startWorkflow(app, prog.reviewCase, { label: CASE });

        for (const stage of ["score", "notify", "hold_killed", "hold_left"]) {
          await helpers.waitBodyKeys(url, stage, new Set([CASE]));
        }

        const holdKilled = helpersH.must(prog.holdKilled, "isolated program lacks hold_killed");
        const holdLeft = helpersH.must(prog.holdLeft, "isolated program lacks hold_left");

        const killedRef = await helpersH.childRun(app, root, 2, holdKilled, {
          what: "the run of hold_killed",
        });

        const leftRef = await helpersH.childRun(app, root, 3, holdLeft, {
          what: "the run of hold_left",
        });

        const leftStart = helpersH.must((await ledger.bodyStarts(url, "hold_left"))[0], "hold_left has no body start");

        for (const ref of [killedRef, leftRef]) {
          const applied = await app.cancel(ref, { scope: "STOP_IF_RUNNING", reason: "stop" });

          assert.equal(applied.kind, "APPLIED", JSON.stringify(applied));
        }

        await waitCancelled(app, killedRef, "hold_killed");
        // The grace of hold_killed (2 s) is longer than the grace of hold_left (1 s): LEAVE_TO_BODY has no kill.
        const leftState = await app.state(leftRef);

        assert.equal(leftState.kind, "FOUND", JSON.stringify(leftState));

        if (leftState.kind === "FOUND") {
          assert.equal(
            leftState.value.state.kind,
            "OPEN",
            `hold_left ended or was killed after its grace: ${JSON.stringify(leftState)}`,
          );
        }

        assert.equal(
          helpers.processAlive(leftStart.pid),
          true,
          `the child process ${String(leftStart.pid)} of hold_left was killed`,
        );
        await ledger.openGate(url, `hold_left:${CASE}`);
        await waitCancelled(app, leftRef, "hold_left");

        for (const gate of [`hold_killed:${CASE}`, `score:${CASE}`, `notify:${CASE}`]) {
          await ledger.openGate(url, gate);
        }
      });
    });
  }, 180_000);

  test("ctl_04_an_abandoned_shared_async_body_cannot_change_horsies_state_with_later_writes", async () => {
    await harness.withScenario("ctl04_abandoned_writes", async ({ url, workers }) => {
      const mode: Mode = "shared_async";
      const prog = program(mode);
      const writer = helpersH.must(prog.abandonedWriter, "shared_async program lacks abandonedWriter");
      const label = "ABANDONED";
      const worker = workers.start("reviews:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const neighbourSent = await harness.whenRangeOpen(() => app.send(prog.score, { label: "NEIGHBOUR" }));

        assert.equal(neighbourSent.kind, "SENT", JSON.stringify(neighbourSent));
        await helpers.waitBodyKeys(url, "score", new Set(["NEIGHBOUR"]));
        const sent = await harness.whenRangeOpen(() => app.send(writer, { label }));

        assert.equal(sent.kind, "SENT", JSON.stringify(sent));

        if (sent.kind !== "SENT") {
          return;
        }

        const run = sent.run;

        await helpers.waitBodyKeys(url, "abandoned_writer", new Set([label]));
        const cancelled = await app.cancel(run, { scope: "STOP_IF_RUNNING", reason: "abandon shared async body" });

        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
        await waitCancelled(app, run, "abandoned_writer");
        const doneBeforeTheGate = await ledger.bodyStarts(url, "abandoned_late_done");

        // guarantee: X12
        assert.deepEqual(doneBeforeTheGate, [], "the body ended with its run: it was not abandoned");

        // Now let the abandoned promise resume on the still-living shared child and perform late writes.
        await ledger.openGate(url, `abandoned_writer:${label}`);
        await helpers.waitBodyKeys(url, "abandoned_late_done", new Set([label]));

        assert.deepEqual(
          await app.published(run, ABANDONED_PUB),
          { kind: "NOT_PUBLISHED_YET" },
          "an abandoned body published a value after its attempt ended",
        );
        const output = await app.waitOutput(run, { maxWait: H.Duration.milliseconds(500) });

        assert.equal(output.kind, "OUTPUT_DONE", `an abandoned body wrote output: ${JSON.stringify(output)}`);
        const lateSends = (await ledger.bodyStarts(url, "score")).filter((start) => start.key === `${label}-late-send`);

        assert.deepEqual(lateSends, [], `an abandoned body started a sent task: ${JSON.stringify(lateSends)}`);
        const seenStarts = (await ledger.bodyStarts(url)).map((start) => start.body);

        // Each late call reached the worker and was refused there: no call failed earlier, in the body itself.
        await harness.waitUntil(
          async () => {
            const refused = readFileSync(worker.logPath, "utf8")
              .split(/\r?\n/u)
              .filter((line) => line.includes(CALL_OF_AN_UNHELD_RUN));

            return refused.length === LATE_CALLS ? refused : undefined;
          },
          { bound: harness.STEP_BOUND, what: "one refusal in the worker log for each late call of the abandoned body" },
        );
        assert.ok(
          seenStarts.includes("abandoned_send_NOT_SENT")
          || seenStarts.some((body) => body.startsWith("abandoned_send_err_")),
          `expected the abandoned body's late send to fail or be refused: ${JSON.stringify(seenStarts)}`,
        );

        await ledger.openGate(url, "score:NEIGHBOUR");

        if (neighbourSent.kind === "SENT") {
          await helpers.waitForEnd(app, neighbourSent.run, { bound: harness.STEP_BOUND });
        }
      });
    });
  }, 180_000);

  test("ctl_04_a_claimed_task_cancelled_before_its_begin_ends_cancelled_with_no_attempt", async () => {
    const ps = await import("./programs/parked_step.ts");

    await harness.withScenario("ctl04_claimed_cancel", async ({ url, workers }) => {
      const prog = ps.program();
      const worker = workers.start("parked_prefetch:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const blocker = await harness.whenRangeOpen(() => app.send(prog.blocker, { key: "b" }));

        assert.equal(blocker.kind, "SENT", JSON.stringify(blocker));
        // The blocker holds the only isolated seat from here on.
        await helpers.waitBodyKeys(url, "blocker", new Set(["b"]));
        const victim = await harness.whenRangeOpen(() => app.send(prog.step, { key: "victim" }));

        assert.equal(victim.kind, "SENT", JSON.stringify(victim));

        if (victim.kind !== "SENT") {
          return;
        }

        await harness.waitUntil(
          async () => {
            const state = await app.state(victim.run);

            return state.kind === "FOUND"
              && state.value.state.kind === "OPEN"
              && state.value.state.code === "CLAIMED"
              ? true
              : undefined;
          },
          { bound: harness.STEP_BOUND, what: "victim claimed ahead behind blocker" },
        );
        const claimed = await invariants.attempts(app, victim.run);
        const open = claimed[0];

        assert.ok(claimed.length === 1 && open?.kind === "OPEN" && open.beganAt === undefined, JSON.stringify(claimed));

        const cancelled = await app.cancel(victim.run, {
          scope: "ONLY_IF_NOT_RUNNING",
          reason: "cancel claimed",
        });

        // guarantee: C15
        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
        await waitCancelled(app, victim.run, "victim");
        const attempts = await invariants.attempts(app, victim.run);

        // guarantee: C15
        assert.equal(attempts.length, 0, JSON.stringify(attempts));
        await ledger.openGate(url, ps.BLOCKER_GATE);
        const blockerEnd = await helpers.waitForEnd(app, blocker.run, { bound: harness.STEP_BOUND });

        assert.deepEqual(blockerEnd, { kind: "COMPLETED", value: { key: "b" } }, JSON.stringify(blockerEnd));
        assert.ok(
          !(await ledger.bodyStarts(url, "step")).some((start) => start.key === "victim"),
          "victim started after cancel",
        );
        await worker.terminate();
      });
    });
  }, 180_000);
});
