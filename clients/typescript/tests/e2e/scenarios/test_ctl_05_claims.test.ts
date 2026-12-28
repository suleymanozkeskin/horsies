// Scenario CTL-05: the claims desk, a paused durable run that keeps taking facts.
//
// The history of claim C2 holds Evidence delivered and consumed while the run is paused: its consumed event sorts after
// its accepted signal (the core gives the consume event a time inside the consuming transaction and after the arrival),
// so checkSignalsOnce holds in both modes.
//
// The TypeScript client runs isolated and shared_async here; the shared_thread (blocking durable) mode is listed, not
// ported: it needs SHARED_THREAD workflow wake-ups, which the TypeScript client refuses.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersL from "./helpers_l.ts";
import { waitForStepAtRest, withRunLockHeld } from "./helpers_run_lock.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as claims from "./programs/claims_desk.ts";
import { MODES } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";
import * as surfaceReasons from "./programs/surface_reasons.ts";

function onePosition(
  events: readonly invariants.HistoryEntry[],
  predicate: (event: H.WorkflowRunEvent) => boolean,
  subject: string,
): number {
  /** The index of the one event that matches. */
  const found: number[] = [];

  for (let index = 0; index < events.length; index += 1) {
    const entry = events[index];

    if (entry !== undefined && predicate(entry.event)) {
      found.push(index);
    }
  }

  // guarantee: G6
  assert.equal(found.length, 1, `${subject}: ${String(found.length)} events`);
  const position = found[0];

  assert.ok(position !== undefined, `${subject}: no position`);

  return position;
}

function causePosition(events: readonly invariants.HistoryEntry[], cause: H.StateChangeCause): number {
  return onePosition(
    events,
    (event) => event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT" && event.cause === cause,
    `STATE_CHANGED ${cause}`,
  );
}

describe("CTL-05 a paused durable run takes signals, timers and ends but starts no work", () => {
  for (const mode of MODES) {
    test(`ctl_05_a_paused_durable_run_takes_signals_timers_and_ends_but_starts_no_work [${mode}]`, async () => {
      await harness.withScenario(`ctl05_${mode}`, async ({ url, workers }) => {
        const prog = claims.program(mode);
        const locator = `claims_desk:${mode}`;

        workers.start(locator, { name: "w1" });
        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);

          const [c1, c2, c3] = await Promise.all([
            helpersL.driveClaimOne(app, prog, url),
            helpersL.driveClaimTwo(app, prog, url),
            helpersL.driveClaimThree(app, prog, url),
          ]);

          const endC1 = await helpers.waitForEnd(app, c1, { bound: harness.STEP_BOUND });
          const endC2 = await helpers.waitForEnd(app, c2, { bound: harness.STEP_BOUND });
          const endC3 = await helpers.waitForEnd(app, c3, { bound: harness.STEP_BOUND });
          // The verify bodies of C2 and C3 were stopped with their parents: opening their gates now applies nothing.
          await ledger.openGate(url, gateName("verify", "C2"));
          await ledger.openGate(url, gateName("verify", "C3"));

          // outcome_everywhere.
          assert.deepEqual(
            endC1,
            { kind: "COMPLETED", value: { label: "C1", evidence: "c1-evidence" } },
            JSON.stringify(endC1),
          );
          await invariants.checkWorkflowEnd(app, c1, "COMPLETED", endC1);
          await invariants.checkWorkflowNotCompleted(
            app,
            c2,
            "DEADLINE_PASSED",
            "DEADLINE_PASSED",
            "WORKFLOW_RUN_DEADLINE_PASSED",
          );
          await invariants.checkWorkflowNotCompleted(
            app,
            c3,
            "CANCELLED",
            "CANCELLED",
            "CANCELLED_BY_OPERATOR",
          );

          // C1 history: the facts are recorded between the pause and the resume; settle starts after the resume.
          const events = await invariants.history(app, c1);
          const pausedAt = causePosition(events, "PAUSED_BY_OPERATOR");
          const resumedAt = causePosition(events, "RESUMED_BY_OPERATOR");
          const ended: number[] = [];

          for (let index = 0; index < events.length; index += 1) {
            const event = events[index]?.event;

            if (
              event?.kind === "STEP_RECORDED_EVENT"
              && event.stepKind === "SLEEP"
              && event.state === "SUCCEEDED"
            ) {
              ended.push(index);
            }
          }

          const firstEnded = ended[0];

          assert.ok(
            firstEnded !== undefined && pausedAt < firstEnded && firstEnded < resumedAt,
            `C1: sleep succeeded at ${JSON.stringify(ended)}, paused ${String(pausedAt)}..${String(resumedAt)}`,
          );
          const firstRecord = new Map<H.StepKind, number>();

          for (let index = 0; index < events.length; index += 1) {
            const event = events[index]?.event;

            if (event?.kind === "STEP_RECORDED_EVENT" && !firstRecord.has(event.stepKind)) {
              firstRecord.set(event.stepKind, index);
            }
          }

          const order: readonly H.StepKind[] = ["CHILD", "SLEEP", "WAIT_FOR_FIRST"];

          for (const kind of order) {
            assert.ok(firstRecord.has(kind), JSON.stringify([...firstRecord.entries()]));
          }

          const recordedAt = order.map((kind) => firstRecord.get(kind) ?? -1);

          assert.deepEqual(recordedAt, [...recordedAt].sort((left, right) => left - right), JSON.stringify(recordedAt));
          const childRecordedAt = firstRecord.get("CHILD");
          const sleepRecordedAt = firstRecord.get("SLEEP");
          const waitRecordedAt = firstRecord.get("WAIT_FOR_FIRST");

          assert.ok(
            childRecordedAt !== undefined && childRecordedAt < pausedAt,
            JSON.stringify([...firstRecord.entries()]),
          );
          assert.ok(
            sleepRecordedAt !== undefined && sleepRecordedAt < pausedAt,
            JSON.stringify([...firstRecord.entries()]),
          );
          assert.ok(
            waitRecordedAt !== undefined && waitRecordedAt > resumedAt,
            JSON.stringify([...firstRecord.entries()]),
          );

          const childSucceeded: number[] = [];
          const waitSucceeded: number[] = [];

          for (let index = 0; index < events.length; index += 1) {
            const event = events[index]?.event;

            if (event?.kind === "STEP_RECORDED_EVENT" && event.state === "SUCCEEDED") {
              if (event.stepKind === "CHILD") {
                childSucceeded.push(index);
              }

              if (event.stepKind === "WAIT_FOR_FIRST") {
                waitSucceeded.push(index);
              }
            }
          }

          assert.ok(
            childSucceeded.length > 0 && childSucceeded.every((index) => index > resumedAt),
            `C1: child records ${JSON.stringify(childSucceeded)}, resumed ${String(resumedAt)}`,
          );
          assert.ok(
            waitSucceeded.length > 0 && waitSucceeded.every((index) => index > resumedAt),
            `C1: WAIT_FOR_FIRST records ${JSON.stringify(waitSucceeded)}, resumed ${String(resumedAt)}`,
          );

          const verifyId = await invariants.stepRunId(app, c1, 2, prog.verify);

          assert.ok(verifyId !== undefined, "C1: no verify child");

          if (verifyId === undefined) {
            throw new Error("C1: no verify child");
          }

          const verifyChild = prog.verify.ref(verifyId as H.WorkflowRunId);
          const verifyEnd = await invariants.waitWorkflow(app, verifyChild, H.Duration.microseconds(0));

          assert.deepEqual(
            verifyEnd,
            { kind: "COMPLETED", value: { stage: "verify", label: "C1" } },
            JSON.stringify(verifyEnd),
          );
          await invariants.checkWorkflowEnd(app, verifyChild, "COMPLETED", verifyEnd);
          const verifyEvents = await invariants.history(app, verifyChild);
          const verifyEndedAt = verifyEvents.find((entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT")?.at;
          const resumedEntry = events[resumedAt];

          assert.ok(verifyEndedAt !== undefined, "verify has no end event");
          assert.ok(resumedEntry !== undefined, "C1 has no resume entry");
          assert.ok(
            verifyEndedAt.toDate().getTime() > resumedEntry.at.toDate().getTime(),
            `${verifyEndedAt.toDate().toISOString()} <= ${resumedEntry.at.toDate().toISOString()}`,
          );

          const taskFacts = await helpersL.stepFacts(app, c1, "TASK");
          const settleNumbers = taskFacts.map((step) => step.number);
          const settleNumber = Math.max(...settleNumbers);

          for (let index = 0; index < events.length; index += 1) {
            const event = events[index]?.event;

            if (
              event?.kind === "STEP_RECORDED_EVENT"
              && event.step === settleNumber
              && event.state === "STARTED"
            ) {
              assert.ok(index > resumedAt, `C1: settle started at event ${String(index)}, before the resume at ${String(resumedAt)}`);
            }
          }

          // C2 history: the signal is taken while paused; the deadline ends the paused run (no resume).
          const eventsC2 = await invariants.history(app, c2);
          const pausedC2 = causePosition(eventsC2, "PAUSED_BY_OPERATOR");
          const deadlineAt = causePosition(eventsC2, "ENDING_BY_DEADLINE");

          const acceptedAt = onePosition(
            eventsC2,
            (event) => event.kind === "SIGNAL_ACCEPTED_EVENT",
            "SignalAcceptedEvent",
          );

          const consumedAt = onePosition(
            eventsC2,
            (event) => event.kind === "SIGNAL_CONSUMED_EVENT",
            "SignalConsumedEvent",
          );

          assert.ok(
            pausedC2 < acceptedAt && acceptedAt < consumedAt && consumedAt < deadlineAt,
            `C2: paused ${String(pausedC2)}, Evidence accepted ${String(acceptedAt)}, consumed ${String(consumedAt)}, deadline ${String(deadlineAt)}`,
          );
          const causesC2 = await invariants.stateCauses(app, c2);

          assert.ok(!causesC2.includes("RESUMED_BY_OPERATOR"), JSON.stringify(causesC2));

          // C3 history: cancelled while paused, with its wait cancelled; no signal was taken.
          const eventsC3 = await invariants.history(app, c3);
          const pausedC3 = causePosition(eventsC3, "PAUSED_BY_OPERATOR");
          const cancelAt = causePosition(eventsC3, "ENDING_BY_OPERATOR_CANCEL");

          assert.ok(pausedC3 < cancelAt, `C3: paused ${String(pausedC3)}, cancel ${String(cancelAt)}`);
          assert.equal(invariants.eventsOf(eventsC3, "SIGNAL_CONSUMED_EVENT").length, 0);

          const waits = eventsC3.filter(
            (entry) =>
              entry.event.kind === "STEP_RECORDED_EVENT"
              && entry.event.stepKind === "WAIT_FOR_FIRST"
              && entry.event.state === "CANCELLED",
          );

          assert.equal(waits.length, 1, `C3: the cancelled Evidence wait: ${JSON.stringify(waits)}`);

          // The children of C2 and C3 end cancelled with their parent; C1's child completes.
          for (const run of [c2, c3]) {
            const verify = await invariants.stepRunId(app, run, 2, prog.verify);

            assert.ok(verify !== undefined, `${run.id.toText()}: no verify child`);

            if (verify === undefined) {
              continue;
            }

            await invariants.checkWorkflowNotCompleted(
              app,
              prog.verify.ref(verify as H.WorkflowRunId),
              "CANCELLED",
              "CANCELLED",
              "CANCELLED_BY_PARENT",
            );
          }

          // signals_once, effects_once, bodies_bounded, history_matches_effects, lineage, no_stuck_run.
          await invariants.checkSignalsOnce(app, c1, [["BUFFERED", invariants.SignalResolution.CONSUMED]]);
          await invariants.checkSignalsOnce(app, c2, [["DELIVERED", invariants.SignalResolution.CONSUMED]]);
          await invariants.checkSignalsOnce(app, c3, []);
          await invariants.checkEffectsOnce(url, {
            assess: new Set(["C1", "C2", "C3"]),
            verify: new Set(["C1"]),
            settle: new Set(["C1"]),
          });
          const starts: Record<string, number> = {};

          for (const stage of ["assess", "verify"]) {
            for (const label of ["C1", "C2", "C3"]) {
              starts[invariants.pairKey(stage, label)] = 1;
            }
          }

          starts[invariants.pairKey("settle", "C1")] = 1;
          await invariants.checkBodyStarts(url, starts);
          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();

          for (const [label, run] of [["C1", c1], ["C2", c2], ["C3", c3]] as const) {
            await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
            const tasks = await helpersL.stepFacts(app, run, "TASK");
            const assessStep = tasks[0];

            assert.ok(assessStep !== undefined, `${label}: no assess step`);
            await invariants.checkCompletedIffEffect(app, url, run, assessStep.number, prog.assess, {
              effect: "assess",
              key: label,
            });

            const assessRead = await app.step(run, assessStep.number, prog.assess);

            assert.equal(assessRead.kind, "FOUND", JSON.stringify(assessRead));

            if (assessRead.kind === "FOUND") {
              const facts = assessRead.value.facts as H.StepFacts;

              assert.ok("run" in facts && facts.run.kind === "RUN", JSON.stringify(facts));

              if ("run" in facts && facts.run.kind === "RUN") {
                taskRuns.set(
                  invariants.pairKey("assess", label),
                  prog.assess.ref(facts.run.runId as H.TaskRunId),
                );
              }
            }

            const child = await app.step(run, 2, prog.verify);

            assert.equal(child.kind, "FOUND", JSON.stringify(child));
            const verifyId2 = await invariants.stepRunId(app, run, 2, prog.verify);

            assert.ok(verifyId2 !== undefined, `${label}: no verify child`);

            if (verifyId2 === undefined) {
              continue;
            }

            const childRun = prog.verify.ref(verifyId2 as H.WorkflowRunId);

            await invariants.checkOrigin(app, childRun, {
              kind: "SENT_BY_RUN",
              runId: run.id,
              step: 2,
            });
            await invariants.checkCompletedIffEffect(app, url, childRun, 1, prog.verifyStep, {
              effect: "verify",
              key: label,
            });
            const verifyStepRead = await app.step(childRun, 1, prog.verifyStep);

            assert.equal(verifyStepRead.kind, "FOUND", JSON.stringify(verifyStepRead));

            if (verifyStepRead.kind === "FOUND") {
              const facts = verifyStepRead.value.facts as H.StepFacts;

              if (facts.state === "ENDED" && facts.run.kind === "RUN") {
                taskRuns.set(
                  invariants.pairKey("verify", label),
                  prog.verifyStep.ref(facts.run.runId as H.TaskRunId),
                );
              }
            }

            if (label === "C1") {
              const settleSteps = (await helpersL.stepFacts(app, run, "TASK"))
                .filter((step) => step.number !== assessStep.number);

              assert.equal(settleSteps.length, 1, JSON.stringify(settleSteps));
              const settleStep = settleSteps[0];

              assert.ok(settleStep !== undefined, "C1: no settle step");
              const settleRead = await app.step(run, settleStep.number, prog.settle);

              assert.equal(settleRead.kind, "FOUND", JSON.stringify(settleRead));

              if (settleRead.kind === "FOUND") {
                const facts = settleRead.value.facts as H.StepFacts;

                assert.ok("run" in facts && facts.run.kind === "RUN", JSON.stringify(facts));

                if ("run" in facts && facts.run.kind === "RUN") {
                  taskRuns.set(
                    invariants.pairKey("settle", "C1"),
                    prog.settle.ref(facts.run.runId as H.TaskRunId),
                  );
                }
              }
            }
          }

          await helpers.checkAttemptsMatchLedger(app, url, taskRuns);

          const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [
            [c1, endC1],
            [c2, endC2],
            [c3, endC3],
            [verifyChild, verifyEnd],
          ];

          await helpers.checkFreshAppReads(prog.definitions, url, freshReads);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }

  test("ctl_01_a_cancel_with_no_open_attempt_ends_the_same_under_both_policies", async () => {
    await harness.withScenario("ctl01_cancel_no_attempt", async ({ url, workers }) => {
      const prog = claims.program("shared_async");
      const worker = workers.start("claims_desk:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        const startedA = await harness.whenRangeOpen(() => app.start(prog.idleWait, { label: "idle-a" }));
        const startedB = await harness.whenRangeOpen(() => app.start(prog.idleWait, { label: "idle-b" }));

        assert.ok(startedA.kind === "STARTED" && startedB.kind === "STARTED");

        if (startedA.kind !== "STARTED" || startedB.kind !== "STARTED") {
          return;
        }

        const runA = startedA.run;
        const runB = startedB.run;

        for (const [run, name] of [[runA, "idle-a"], [runB, "idle-b"]] as const) {
          await helpers.waitForOpenStep(app, run, "WAIT_FOR_FIRST", { what: `${name}: waiting for signal` });
          const steps = await invariants.steps(app, run);

          assert.ok(!steps.some((step) => step.kind === "TASK"), `${name}: ${JSON.stringify(steps)}`);
        }

        const cancelA = await app.cancel(runA, { runningSteps: "STOP_RUNNING_STEPS", reason: "stop policy" });
        const cancelB = await app.cancel(runB, { runningSteps: "LET_RUNNING_STEPS_FINISH", reason: "let finish policy" });

        assert.ok(cancelA.kind === "APPLIED" && cancelB.kind === "APPLIED");

        for (const run of [runA, runB]) {
          await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
        }

        const stateA = await app.state(runA);
        const stateB = await app.state(runB);

        assert.ok(stateA.kind === "FOUND" && stateB.kind === "FOUND", JSON.stringify([stateA, stateB]));

        if (stateA.kind === "FOUND" && stateB.kind === "FOUND") {
          // guarantee: R31p
          assert.deepEqual(stateA.value.state, stateB.value.state);
        }

        for (const run of [runA, runB]) {
          await invariants.checkWorkflowNotCompleted(app, run, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");
          const waits = (await invariants.steps(app, run)).filter((step) => step.kind === "WAIT_FOR_FIRST");

          assert.ok(
            waits.length === 1 && waits[0]?.state === "ENDED" && waits[0]?.end === "CANCELLED",
            JSON.stringify(waits),
          );
        }

        const causesA = await invariants.stateCauses(app, runA);
        const causesB = await invariants.stateCauses(app, runB);

        // guarantee: R31p
        assert.deepEqual(causesA, causesB);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test("ctl_05_a_run_quarantined_while_paused_can_be_failed", async () => {
    // A paused run does not run its body, so only the engine can quarantine it then: here the wake-up that ran at the
    // pause loses its child process, on a worker whose crash limit is 1.
    await harness.withScenario("ctl05_quarantined_paused", async ({ url, workers }) => {
      const prog = surfaceReasons.program();
      const worker = workers.start("surface_reasons_crash_one:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.pausePoison, { label: "qp" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        const wakeUp = await harness.waitUntil(
          async () => (await ledger.bodyStarts(url, "sr_pause_kill")).find((start) => start.key === "qp"),
          { bound: harness.STEP_BOUND, what: "qp: the inline step of the wake-up at its gate" },
        );

        const paused = await app.pause(run, { reason: "pause before the crash" });

        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        process.kill(wakeUp.pid, "SIGKILL");
        await harness.waitUntil(
          async () => {
            const found = await app.state(run);

            return found.kind === "FOUND" && found.value.state.kind === "QUARANTINED_WHILE_PAUSED" ? true : undefined;
          },
          { bound: harness.STEP_BOUND, what: "qp: quarantined while paused" },
        );

        const failed = await app.fail(run, {
          runningSteps: "STOP_RUNNING_STEPS",
          reason: "fail a run quarantined while paused",
        });

        // guarantee: R42p
        assert.equal(failed.kind, "APPLIED", JSON.stringify(failed));
        await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
        await invariants.checkWorkflowNotCompleted(app, run, "FAILED", "BUILT_IN_FAILURE", "FAILED_BY_OPERATOR");
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test("ctl_05_a_change_wait_resolves_during_pause", async () => {
    await harness.withScenario("ctl05_change_wait_paused", async ({ url, workers }) => {
      const prog = claims.program("shared_async");
      const worker = workers.start("claims_desk:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.watch, { label: "cw" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        await helpers.waitForOpenStep(app, run, "WAIT_FOR_FIRST", { what: "cw: waiting on change" });
        await harness.waitUntil(
          async () =>
            (await ledger.bodyStarts(url)).some((s) => s.body === "watch_task" && s.key === "cw")
              ? true
              : undefined,
          { bound: harness.STEP_BOUND, what: "cw: watch_task standing at its gate" },
        );
        const paused = await app.pause(run, { reason: "pause during change wait" });

        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        await harness.waitUntil(
          async () => {
            const found = await app.state(run);

            return found.kind === "FOUND"
              && found.value.state.kind === "PAUSED"
              && found.value.state.pauseReason === "OPERATOR"
              ? true
              : undefined;
          },
          { bound: harness.STEP_BOUND, what: "cw: paused" },
        );
        await ledger.openGate(url, gateName("watch_task", "cw"));
        await harness.waitUntil(
          async () => {
            const events = await invariants.history(app, run);

            return events.some(
              (entry) =>
                entry.event.kind === "STEP_RECORDED_EVENT"
                && entry.event.stepKind === "WAIT_FOR_FIRST"
                && entry.event.state === "SUCCEEDED",
            )
              ? true
              : undefined;
          },
          { bound: harness.STEP_BOUND, what: "cw: change wait succeeded during pause" },
        );
        const resumed = await app.resume(run, { reason: "resume after change wait" });

        assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
        const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { stage: "watch_task", label: "cw" } });
        const events = await invariants.history(app, run);
        const pausedAt = causePosition(events, "PAUSED_BY_OPERATOR");
        const resumedAt = causePosition(events, "RESUMED_BY_OPERATOR");

        const succeededAt = events.findIndex(
          (entry) =>
            entry.event.kind === "STEP_RECORDED_EVENT"
            && entry.event.stepKind === "WAIT_FOR_FIRST"
            && entry.event.state === "SUCCEEDED",
        );

        // guarantee: R34p
        assert.ok(pausedAt < succeededAt && succeededAt < resumedAt, `${String(pausedAt)}, ${String(succeededAt)}, ${String(resumedAt)}`);
      });
    });
  }, 180_000);

  test("ctl_05_a_new_work_call_of_a_running_wake_up_suspends_while_paused", async () => {
    await harness.withScenario("ctl05_new_work_paused", async ({ url, workers }) => {
      const prog = claims.program("shared_async");
      const worker = workers.start("claims_desk:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.inlineThenSettle, { label: "nw" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        await harness.waitUntil(
          async () =>
            (await ledger.bodyStarts(url)).some((s) => s.body === "inline_assess" && s.key === "nw")
              ? true
              : undefined,
          { bound: harness.STEP_BOUND, what: "nw: inline step standing at its gate" },
        );
        const paused = await app.pause(run, { reason: "pause during inline step" });

        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        await harness.waitUntil(
          async () => {
            const found = await app.state(run);

            return found.kind === "FOUND"
              && found.value.state.kind === "PAUSED"
              && found.value.state.pauseReason === "OPERATOR"
              ? true
              : undefined;
          },
          { bound: harness.STEP_BOUND, what: "nw: paused" },
        );
        await ledger.openGate(url, gateName("inline_assess", "nw"));
        await harness.waitUntil(
          async () => {
            const events = await invariants.history(app, run);

            const pausedAt = events.findIndex(
              (entry) =>
                entry.event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT"
                && entry.event.cause === "PAUSED_BY_OPERATOR",
            );

            return pausedAt >= 0
              && events.some((entry, idx) => idx > pausedAt && entry.event.kind === "WAKE_UP_ENDED_EVENT")
              ? true
              : undefined;
          },
          { bound: harness.STEP_BOUND, what: "nw: wake-up ended while paused" },
        );
        // guarantee: R34p
        assert.ok(
          !(await ledger.bodyStarts(url)).some((s) => s.body === "settle" && s.key === "nw"),
          "nw: settle started while paused",
        );
        const eventsBefore = await invariants.history(app, run);

        // guarantee: R34p
        assert.ok(
          !eventsBefore.some(
            (entry) =>
              entry.event.kind === "STEP_RECORDED_EVENT"
              && entry.event.stepKind === "TASK"
              && entry.event.state === "STARTED",
          ),
          JSON.stringify(eventsBefore),
        );
        await ledger.openGate(url, gateName("settle", "nw"));
        const resumed = await app.resume(run, { reason: "resume after suspended new work" });

        assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
        const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { stage: "settle", label: "nw" } });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("inline_assess", "nw")]: 1,
          [invariants.pairKey("settle", "nw")]: 1,
        });
      });
    });
  }, 180_000);
});

describe("CTL-05 a signal and a cancel are ordered by the run lock", () => {
  test("ctl_05_a_signal_and_a_cancel_are_ordered_by_the_run_lock", async () => {
    // A signal and a cancel of one run wait for its lock together. The signal that gets the lock first is accepted and
    // stands before the cancel in the history; the signal that gets it after the cancel is refused and leaves no event.
    await harness.withScenario("ctl05_lock_order", async ({ url, workers }) => {
      const prog = claims.program("shared_async");
      const worker = workers.start("claims_desk:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        /** A claim that waits for its Evidence: no transaction of it needs the lock. */
        const waitingClaim = async (label: string): Promise<helpersL.ClaimRun> => {
          const run = await helpersL.startClaim(app, prog, url, label, helpersL.SHORT_SLEEP_SECONDS);

          await waitForStepAtRest(app, run, "WAIT_FOR_FIRST", `${label}: the wait for Evidence`);

          return run;
        };

        /** Wait for the cancelled end of `run`; give its history. */
        const endedByTheCancel = async (run: helpersL.ClaimRun): Promise<readonly invariants.HistoryEntry[]> => {
          await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
          await invariants.checkWorkflowNotCompleted(app, run, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");

          return await invariants.history(app, run);
        };

        // 1. The signal gets the lock first.
        const first = await waitingClaim("L1");

        const signalFirst = await withRunLockHeld(url, first, async (lock) => {
          const signalling = await lock.queue(
            () => app.signal(first, claims.Evidence, { note: "L1" }, { matchKey: "L1" }),
            "the signal",
          );

          const cancelling = await lock.queue(
            () => app.cancel(first, { runningSteps: "STOP_RUNNING_STEPS", reason: "L1" }),
            "the cancel",
          );

          return { signalling, cancelling };
        });

        const accepted = await signalFirst.signalling.answer;
        const cancelled = await signalFirst.cancelling.answer;

        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
        // guarantee: R31p
        assert.equal(helpers.signalAnswer(accepted), "DELIVERED", `the signal held the lock first: ${JSON.stringify(accepted)}`);
        const events = await endedByTheCancel(first);
        const acceptedAt = onePosition(events, (event) => event.kind === "SIGNAL_ACCEPTED_EVENT", "SIGNAL_ACCEPTED");
        const cancelledAt = causePosition(events, "ENDING_BY_OPERATOR_CANCEL");

        // guarantee: R31p
        assert.ok(
          acceptedAt < cancelledAt,
          `the history shows the cancel before the signal that held the lock first: ${JSON.stringify(events)}`,
        );

        // 2. The cancel gets the lock first.
        const second = await waitingClaim("L2");

        const cancelFirst = await withRunLockHeld(url, second, async (lock) => {
          const cancelling = await lock.queue(
            () => app.cancel(second, { runningSteps: "STOP_RUNNING_STEPS", reason: "L2" }),
            "the cancel",
          );

          const signalling = await lock.queue(
            () => app.signal(second, claims.Evidence, { note: "L2" }, { matchKey: "L2" }),
            "the signal",
          );

          return { cancelling, signalling };
        });

        const cancelledFirst = await cancelFirst.cancelling.answer;
        const refused = await cancelFirst.signalling.answer;

        assert.equal(cancelledFirst.kind, "APPLIED", JSON.stringify(cancelledFirst));
        // guarantee: R31p
        assert.equal(
          helpers.signalAnswer(refused),
          "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
          `the cancel held the lock first: ${JSON.stringify(refused)}`,
        );
        const acceptedEvents = invariants.eventsOf(await endedByTheCancel(second), "SIGNAL_ACCEPTED_EVENT");

        // guarantee: R31p
        assert.deepEqual(acceptedEvents, [], `a refused signal stands in the history: ${JSON.stringify(acceptedEvents)}`);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);
});
