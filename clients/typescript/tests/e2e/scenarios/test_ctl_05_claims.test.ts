// Scenario CTL-05: the claims desk, a paused durable run that keeps taking facts.
//
// The Python client keeps this test as a strict xfail (BUG_CTL05_HISTORY_ORDER, core item 70: history of claim C2
// records SignalConsumedEvent for Evidence before SignalAcceptedEvent when Evidence is delivered and consumed while
// the run is paused; invariants.check_signals_once rejects it). Smallest reproduction: pause a claim while it waits for
// Evidence, send the matching Evidence while paused, end the run, then read app.history. In the shared core the
// ordering is timing-dependent: an isolated run recorded consumed before accepted and failed checkSignalsOnce, and a
// later run of both modes passed. Both modes here are test.failing for this known core defect.
//
// The TypeScript client runs isolated and shared_async here; the shared_thread (blocking durable) mode is listed, not
// ported: it needs SHARED_THREAD workflow wake-ups, which the TypeScript client refuses.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersL from "./helpers_l.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as claims from "./programs/claims_desk.ts";
import { MODES } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";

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
    // Core item 70, BUG_CTL05_HISTORY_ORDER (Python strict xfail): the consumed event's time is horsies_now()
    // (the transaction start time) while the accepted signal's time is horsies_clock_timestamp() (arrived_at), so
    // history sorts SIGNAL_CONSUMED_EVENT before SIGNAL_ACCEPTED_EVENT. Smallest reproduction: pause the claim while
    // it waits for Evidence, send the matching Evidence while paused, let the deadline end the paused run, then read
    // app.history; claim C2's consumed event precedes its accepted event and checkSignalsOnce fails.
    test.failing(`ctl_05_a_paused_durable_run_takes_signals_timers_and_ends_but_starts_no_work [${mode}]`, async () => {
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
            verifyEndedAt.getTime() > resumedEntry.at.getTime(),
            `${verifyEndedAt.toISOString()} <= ${resumedEntry.at.toISOString()}`,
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
                  prog.assess.ref(facts.run.run as H.TaskRunId),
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
              run: run.id,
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
                  prog.verifyStep.ref(facts.run.run as H.TaskRunId),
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
                    prog.settle.ref(facts.run.run as H.TaskRunId),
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
});
