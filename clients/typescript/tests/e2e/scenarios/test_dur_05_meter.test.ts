// Scenario DUR-05 (durable): a meter rolls into new segments and moves to version 2, with a worker killed before the
// roll; a run that ignores the segment size quarantines.
// The second test pins that segment_steps_left() gives the same number in every replay of a body: it counts the steps up
// to the replay position, not every step that is recorded.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import type { Mode } from "./programs/common.ts";
import {
  CHECKPOINT_TRIES,
  DEFAULT_SEGMENT_STEPS,
  GREEDY_SEGMENT_STEPS,
  GREEDY_STEPS,
  PROBE_SLEEP,
  ROLL_GATE,
  TOTAL_USAGES,
  Usage,
  program,
  type GreedyIn,
  type GreedyOut,
  type MeterOut,
  type Program,
} from "./programs/meter.ts";

const MODES: readonly Mode[] = ["shared_async"];

const CUSTOMER = "c1";

// The specification of DUR-05: usage n bills 10 * n cents; version 1 has 12 steps per segment and a usage takes 3 of
// them (the record of the steps left, the wait and the bill), so with the roll below 5 steps left, version 1 bills 3
// usages (12 - 3 * 3 = 3 < 5; after 2 usages 6 are left).
const CENTS_OF_USAGE: Record<number, number> = Object.fromEntries(
  Array.from({ length: TOTAL_USAGES }, (_, index) => {
    const n = index + 1;

    return [n, 10 * n] as const;
  }),
);

const EXPECTED_TOTAL_CENTS = Object.values(CENTS_OF_USAGE).reduce((sum, cents) => sum + cents, 0);
const USAGES_IN_FIRST_SEGMENT = 3;

/** The steps left at each record of them: version 1 before each of its three usages and before its checkpoint, then
 * version 2 at its first line, which has recorded no step of the new segment (1,000: a version that names no limit). */
const EXPECTED_STEPS_LEFT = [12, 9, 6, 3, 1_000] as const;
const REPEATED_KEYS = [2, 9] as const;
/** Usages that the caller sends a second time with the same dedup key. */

function pidsOf(worker: harness.WorkerProcess): Set<number> {
  return new Set([worker.pid, ...worker.descendants()]);
}

function endedRun(found: unknown, subject: string): H.TaskRunId {
  const read = found as {
    readonly kind: string;
    readonly value?: { readonly facts?: H.StepFacts };
  };

  // guarantee: D45p
  assert.equal(read.kind, "FOUND", `${subject}: ${JSON.stringify(found)}`);
  const facts = read.value?.facts;

  // guarantee: D46p
  assert.ok(facts !== undefined && facts.state === "ENDED", `${subject}: ${JSON.stringify(facts)}`);
  // guarantee: D47p
  assert.equal(facts.run.kind, "RUN", `${subject}: ${JSON.stringify(facts.run)}`);

  if (facts.run.kind !== "RUN") {
    throw new Error(`${subject}: step has no run`);
  }

  return facts.run.runId as H.TaskRunId;
}

/** Start a greedy run and wait until it is quarantined SEGMENT_FULL, with its fifth recorded value as its last step. */
async function segmentFullRun(
  app: H.Perennial,
  prog: Program,
  name: string,
): Promise<H.DurableRunRef<GreedyIn, GreedyOut, never>> {
  const started = await harness.whenRangeOpen(() => app.start(prog.greedy, { name }));

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    throw new Error(`the greedy run ${name} did not start: ${JSON.stringify(started)}`);
  }

  const run = started.run;

  const status = await harness.waitUntil(
    async () => {
      const read = await app.state(run);

      assert.equal(read.kind, "FOUND", JSON.stringify(read));

      if (read.kind !== "FOUND") {
        return undefined;
      }

      const held = read.value.state;

      return held.kind === "QUARANTINED" ? held : undefined;
    },
    { bound: harness.STEP_BOUND, what: `the greedy run ${name} quarantined` },
  );

  assert.equal(status.code, "QUARANTINED", JSON.stringify(status));
  assert.equal(status.quarantine.reason, "SEGMENT_FULL", JSON.stringify(status));
  const recorded = (await invariants.steps(app, run)).filter((step) => step.kind === "RECORDED_VALUE");

  assert.equal(recorded.length, GREEDY_SEGMENT_STEPS, JSON.stringify(recorded));

  return run;
}

describe("DUR-05 a meter rolls into a new segment on version 2 through a kill and a greedy run quarantines", () => {
  for (const mode of MODES) {
    test(`dur_05_a_meter_rolls_into_a_new_segment_on_version_2_through_a_kill_and_a_greedy_run_quarantines [${mode}]`, async () => {
      await harness.withScenario("dur05_meter", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `meter:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.meterV1, { customer: CUSTOMER, billed: 0, cents: 0, stepsLeft: [] })
          );

          // guarantee: D49p
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

          // The usages come with dedup keys; the repeats of two keys are reported DUPLICATE and never consumed.
          const deliveries: H.SignalDelivery[] = [];

          for (const [numberText, cents] of Object.entries(CENTS_OF_USAGE)) {
            const number = Number(numberText);

            const sent = await app.signal(
              run,
              Usage,
              { usageId: `u${String(number)}`, cents },
              { dedupKey: `u${String(number)}` },
            );

            assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));

            if (sent.kind !== "SIGNALED") {
              return;
            }

            deliveries.push(sent.sent.delivery);
            assert.ok(
              sent.sent.delivery === "DELIVERED" || sent.sent.delivery === "BUFFERED",
              JSON.stringify(sent),
            );
          }

          for (const number of REPEATED_KEYS) {
            const cents = CENTS_OF_USAGE[number];

            // guarantee: R33p
            assert.ok(cents !== undefined, `no cents of ${String(number)}`);

            const again = await app.signal(
              run,
              Usage,
              { usageId: `u${String(number)}`, cents },
              { dedupKey: `u${String(number)}` },
            );

            // guarantee: D03p
            assert.equal(again.kind, "SIGNALED", JSON.stringify(again));

            if (again.kind === "SIGNALED") {
              // guarantee: D48p
              assert.equal(again.sent.delivery, "DUPLICATE", JSON.stringify(again));
            }
          }

          // Version 1 bills its usages, then stands in the inline step before the roll: kill the worker there.
          try {
            await harness.waitUntil(
              async () => ((await ledger.bodyStarts(url, "checkpoint")).length > 0 ? true : undefined),
              { bound: harness.STEP_BOUND, what: "the checkpoint standing at its gate" },
            );
          } catch (error) {
            throw new Error(
              `${error instanceof Error ? error.message : String(error)}: ${await helpers.describeRun(app, run)}; bills ${JSON.stringify((await ledger.effects(url)).map((effect) => effect.key))}`,
              { cause: error },
            );
          }

          const firstTry = await ledger.bodyStarts(url, "checkpoint");
          const firstPids = pidsOf(first);

          // guarantee: D53p
          assert.equal(firstTry.length, 1, JSON.stringify(firstTry));
          // guarantee: X02p
          assert.ok(firstTry[0] !== undefined && firstPids.has(firstTry[0].pid), JSON.stringify(firstTry));

          const billedBeforeRoll = new Set(
            (await ledger.effects(url)).filter((effect) => effect.effect === "bill").map((effect) => effect.key),
          );

          assert.deepEqual(
            billedBeforeRoll,
            new Set(Array.from({ length: USAGES_IN_FIRST_SEGMENT }, (_, n) => `u${String(n + 1)}`)),
            JSON.stringify([...billedBeforeRoll]),
          );
          const runIdBeforeRoll = run.id;
          const beforeRoll = await invariants.history(app, run);

          assert.ok(
            beforeRoll.length > 0 && beforeRoll.every((entry) => invariants.isSameId(entry.event.runId, runIdBeforeRoll)),
            JSON.stringify(beforeRoll),
          );
          assert.equal(
            invariants.eventsOf(beforeRoll, "WORKFLOW_RUN_STARTED_EVENT").length,
            1,
            JSON.stringify(beforeRoll),
          );
          await first.killTree();
          const second = workers.start(locator, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await ledger.openGate(url, ROLL_GATE);
          const end = await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

          const ended = end as { readonly kind: string; readonly value?: MeterOut };

          assert.equal(ended.kind, "COMPLETED", `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`);
          // The values come from the record: the wake-up that rolled replayed all four of version 1, in a new process.
          // guarantee: D50p
          assert.deepEqual(ended.value?.stepsLeft, EXPECTED_STEPS_LEFT, JSON.stringify(end));
          assert.deepEqual(
            ended.value,
            {
              customer: CUSTOMER,
              usages: TOTAL_USAGES,
              cents: EXPECTED_TOTAL_CENTS,
              stepsLeft: EXPECTED_STEPS_LEFT,
            },
            JSON.stringify(end),
          );

          // outcome_everywhere; the run keeps its id and reads version 2.
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
          const state = await app.state(run);

          assert.equal(state.kind, "FOUND", JSON.stringify(state));

          if (state.kind === "FOUND") {
            assert.equal(state.value.workflowVersion, 2, JSON.stringify(state.value));
            assert.equal(state.value.workflowName, prog.meterV2.name, JSON.stringify(state.value));
          }

          // history_matches_effects: one roll; no quarantine; the wake-ups that the kill ended name the killed worker.
          assert.ok(invariants.isSameId(run.id, runIdBeforeRoll), `${run.id.toText()} != ${runIdBeforeRoll.toText()}`);
          const events = await invariants.history(app, run);

          assert.ok(
            events.length > 0 && events.every((entry) => invariants.isSameId(entry.event.runId, run.id)),
            JSON.stringify(events),
          );
          assert.equal(invariants.eventsOf(events, "WORKFLOW_RUN_STARTED_EVENT").length, 1, JSON.stringify(events));
          const wakeUps = invariants.eventsOf(events, "WAKE_UP_ENDED_EVENT");
          const rolls = wakeUps.filter((wake) => wake.endedHow === "NEW_SEGMENT");

          assert.equal(rolls.length, 1, JSON.stringify(wakeUps.map((wake) => wake.endedHow)));
          const causes = await invariants.stateCauses(app, run);

          assert.ok(!causes.some((cause) => cause.includes("QUARANTINE")), JSON.stringify(causes));
          await invariants.checkLostWakeUps(app, run, killedWorker);

          // effects_once, bodies_bounded: each usage billed once; the checkpoint started twice (one try lost).
          const billKeys = new Set(Object.keys(CENTS_OF_USAGE).map((number) => `u${number}`));

          await invariants.checkEffectsOnce(url, { bill: billKeys });

          const expectedStarts: Record<string, number> = {};

          for (const key of billKeys) {
            expectedStarts[invariants.pairKey("bill", key)] = 1;
          }

          expectedStarts[invariants.pairKey("checkpoint", CUSTOMER)] = 2;
          await invariants.checkBodyStarts(url, expectedStarts);

          // The steps of two segments never share an operation key (step numbers restart in each segment).
          const keys = (await ledger.effects(url))
            .filter((effect) => effect.effect === "bill")
            .map((effect) => effect.operationKey);

          assert.equal(new Set(keys).size, TOTAL_USAGES, JSON.stringify(keys));

          // history_matches_effects: each bill step has one task run with one completed attempt and its effect.
          const billSteps = (await invariants.steps(app, run)).filter((step) => step.kind === "TASK");

          assert.equal(billSteps.length, TOTAL_USAGES, JSON.stringify(billSteps));
          const billRuns = new Map<string, invariants.AnyTaskRunRef>();
          const billTaskReads: [invariants.AnyTaskRunRef, unknown][] = [];

          for (const [index, step] of billSteps.entries()) {
            const number = index + 1;
            const usageId = `u${String(number)}`;
            const found = await app.step(run, step.number, prog.billUsage);

            assert.equal(found.kind, "FOUND", `${usageId}: ${JSON.stringify(found)}`);

            if (found.kind === "FOUND") {
              assert.deepEqual(
                found.value.outcome,
                { kind: "COMPLETED", value: { usageId } },
                `${usageId}: ${JSON.stringify(found.value.outcome)}`,
              );
            }

            const made = await invariants.stepRunId(app, run, step.number, prog.billUsage);

            assert.ok(made !== undefined, `${usageId}: bill step made no run`);
            const ref = prog.billUsage.ref(made as never);

            billRuns.set(invariants.pairKey("bill", usageId), ref);
            const billTaskEnd = await app.wait(ref, { maxWait: H.Duration.microseconds(0) });

            assert.deepEqual(
              billTaskEnd,
              { kind: "COMPLETED", value: { usageId } },
              `${usageId}: ${JSON.stringify(billTaskEnd)}`,
            );
            billTaskReads.push([ref, billTaskEnd]);
          }

          await helpers.checkAttemptsMatchLedger(app, url, billRuns);
          await helpers.checkFreshAppReads(prog.definitions, url, billTaskReads);

          // The inline checkpoint: first try lost with the killed worker and recovered, second try completed.
          const inlineSteps = (await invariants.steps(app, run)).filter(
            (step) => step.kind === "INLINE_TASK",
          );

          assert.equal(inlineSteps.length, CHECKPOINT_TRIES, JSON.stringify(inlineSteps));
          assert.ok(inlineSteps.every((step) => step.state === "ENDED"), JSON.stringify(inlineSteps));
          const firstInline = inlineSteps[0];
          const secondInline = inlineSteps[1];

          assert.ok(firstInline !== undefined && secondInline !== undefined, "missing inline step");
          const firstStep = await app.step(run, firstInline.number, prog.checkpoint);

          assert.equal(firstStep.kind, "FOUND", JSON.stringify(firstStep));

          const firstOutcome = firstStep.kind === "FOUND" ? firstStep.value.outcome as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          } : undefined;

          assert.equal(firstOutcome?.kind, "NOT_COMPLETED", JSON.stringify(firstOutcome));
          assert.equal(firstOutcome?.reason?.kind, "BUILT_IN_FAILURE", JSON.stringify(firstOutcome));
          assert.equal(firstOutcome?.reason?.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(firstOutcome));
          const firstInlineRun = prog.checkpoint.ref(endedRun(firstStep, "first inline step"));
          const firstInlineAttempts = await invariants.attempts(app, firstInlineRun);

          assert.equal(firstInlineAttempts.length, 1, JSON.stringify(firstInlineAttempts));
          const firstAttempt = firstInlineAttempts[0];

          assert.ok(firstAttempt !== undefined && firstAttempt.kind === "ENDED", JSON.stringify(firstInlineAttempts));

          if (firstAttempt !== undefined && firstAttempt.kind === "ENDED") {
            assert.equal(firstAttempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(firstAttempt));

            if (firstAttempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
              assert.equal(firstAttempt.end.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(firstAttempt));
              assert.equal(firstAttempt.end.endedBy, "RECOVERY", JSON.stringify(firstAttempt));
            }

            assert.ok(invariants.isSameId(firstAttempt.worker, killedWorker), JSON.stringify(firstAttempt));
          }

          const secondStep = await app.step(run, secondInline.number, prog.checkpoint);

          assert.equal(secondStep.kind, "FOUND", JSON.stringify(secondStep));

          if (secondStep.kind === "FOUND") {
            assert.equal(secondStep.value.outcome?.kind, "COMPLETED", JSON.stringify(secondStep.value.outcome));
          }

          const secondInlineRun = prog.checkpoint.ref(endedRun(secondStep, "second inline step"));
          const secondInlineAttempts = await invariants.attempts(app, secondInlineRun);

          assert.equal(secondInlineAttempts.length, 1, JSON.stringify(secondInlineAttempts));
          const secondAttempt = secondInlineAttempts[0];

          assert.ok(secondAttempt !== undefined && secondAttempt.kind === "ENDED", JSON.stringify(secondInlineAttempts));

          if (secondAttempt !== undefined && secondAttempt.kind === "ENDED") {
            assert.equal(secondAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(secondAttempt));
          }

          // signals_once: the 20 accepted usages, in order, each consumed once; the repeats are not accepted.
          await invariants.checkSignalsOnce(
            app,
            run,
            deliveries.map((delivery) => [delivery, invariants.SignalResolution.CONSUMED] as const),
          );
          assert.equal(invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT").length, TOTAL_USAGES, JSON.stringify(events));
          assert.deepEqual(invariants.eventsOf(events, "SIGNAL_NOT_CONSUMED_AT_END_EVENT"), [], JSON.stringify(events));
          await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });

          // Two greedy runs ignore their segment size: each is quarantined SEGMENT_FULL after its fifth step. The operator
          // cancels one and fails the other.
          const toCancel = await segmentFullRun(app, prog, "to_cancel");
          const toFail = await segmentFullRun(app, prog, "to_fail");

          const cancelled = await (app.cancel as unknown as (
            target: invariants.AnyWorkflowRunRef,
            options: { readonly runningSteps: H.RunningSteps; readonly reason: string },
          ) => Promise<{ readonly kind: string }>).call(app, toCancel, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "scenario end",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          const gone = await helpers.waitForEnd(app, toCancel, { bound: harness.STEP_BOUND });
          const goneValue = gone as { readonly kind: string; readonly reason?: { readonly kind: string } };

          // guarantee: D51p
          assert.equal(goneValue.kind, "NOT_COMPLETED", JSON.stringify(gone));
          assert.equal(goneValue.reason?.kind, "CANCELLED", JSON.stringify(gone));
          await invariants.checkWorkflowEnd(app, toCancel, "CANCELLED", gone);
          const failed = await app.fail(toFail, { runningSteps: "STOP_RUNNING_STEPS", reason: "scenario end" });

          // guarantee: D51p
          assert.equal(failed.kind, "APPLIED", `the operator cannot fail the SEGMENT_FULL run: ${JSON.stringify(failed)}`);
          const failure = await helpers.waitForEnd(app, toFail, { bound: harness.STEP_BOUND });
          const failureValue = failure as { readonly kind: string; readonly reason?: { readonly kind: string } };

          // guarantee: D51p
          assert.equal(failureValue.reason?.kind, "BUILT_IN_FAILURE", JSON.stringify(failure));
          await invariants.checkWorkflowNotCompleted(app, toFail, "FAILED", "BUILT_IN_FAILURE", "FAILED_BY_OPERATOR");
          await helpers.checkFreshAppReads(prog.definitions, url, [[run, end], [toCancel, gone], [toFail, failure]]);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }

  test("dur_05_repro_segment_steps_left_gives_the_same_number_on_every_replay", async () => {
    // A body that branches on ctx.segment_steps_left() must read the same number in every wake-up; a smaller number
    // in a later wake-up would quarantine the run with JOURNAL_MISMATCH.
    await harness.withScenario("dur05_steps_left_probe", async ({ url, workers }) => {
      const prog = program("shared_async");
      const worker = workers.start("meter:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.stepsLeftProbe, { name: "probe" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const end = await helpers.waitForEnd(app, started.run, {
          bound: H.Duration.milliseconds(harness.durationMs(harness.STEP_BOUND) + harness.durationMs(PROBE_SLEEP)),
        });

        assert.deepEqual(
          end,
          { kind: "COMPLETED", value: { leftAtStart: DEFAULT_SEGMENT_STEPS } },
          `${JSON.stringify(end)}: ${await helpers.describeRun(app, started.run)}`,
        );
      });
    });
  }, 120_000);

  test("dur_05_a_segment_full_run_quarantines_again_on_the_same_build_and_completes_on_a_build_with_a_larger_limit", async () => {
    await harness.withScenario("dur05_segment_full", async ({ url, workers }) => {
      const prog = program("shared_async");
      const w1 = workers.start("meter:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, w1.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.greedy, { name: "greedy" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        const quarantined = async (exceptId?: H.QuarantineId): Promise<H.WorkflowRunQuarantined> =>
          await harness.waitUntil(
            async () => {
              const read = await app.state(run);

              assert.equal(read.kind, "FOUND", JSON.stringify(read));

              if (read.kind !== "FOUND") {
                return undefined;
              }

              const held = read.value.state;

              if (
                held.kind !== "QUARANTINED"
                || held.code !== "QUARANTINED"
                || held.quarantine.reason !== "SEGMENT_FULL"
              ) {
                return undefined;
              }

              if (exceptId !== undefined && invariants.isSameId(held.quarantine.id, exceptId)) {
                return undefined;
              }

              return held;
            },
            { bound: harness.STEP_BOUND, what: "the greedy run quarantined SEGMENT_FULL" },
          );

        const first = await quarantined();
        let recorded = (await invariants.steps(app, run)).filter((step) => step.kind === "RECORDED_VALUE");

        assert.equal(recorded.length, GREEDY_SEGMENT_STEPS, JSON.stringify(recorded));

        const sameBuild = await app.unblock(run, {
          quarantine: first.quarantine.id,
          reason: "x04p: unblock on the same build",
        });

        assert.equal(sameBuild.kind, "APPLIED", JSON.stringify(sameBuild));
        const again = await quarantined(first.quarantine.id);

        recorded = (await invariants.steps(app, run)).filter((step) => step.kind === "RECORDED_VALUE");
        assert.equal(recorded.length, GREEDY_SEGMENT_STEPS, JSON.stringify(recorded));

        await w1.killTree();
        const w2 = workers.start("meter_large:shared_async", { name: "w2" });

        await harness.liveWorkerId(app, w2.pid);

        const raised = await app.unblock(run, {
          quarantine: again.quarantine.id,
          reason: "x04p: unblock on the build with the raised limit",
        });

        assert.equal(raised.kind, "APPLIED", JSON.stringify(raised));
        const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

        // guarantee: X04p
        assert.deepEqual(
          end,
          { kind: "COMPLETED", value: { steps: GREEDY_STEPS } },
          `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
        );
        await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        recorded = (await invariants.steps(app, run)).filter((step) => step.kind === "RECORDED_VALUE");
        assert.ok(
          recorded.length === GREEDY_STEPS && new Set(recorded.map((step) => step.number)).size === GREEDY_STEPS,
          JSON.stringify(recorded),
        );
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);
});
