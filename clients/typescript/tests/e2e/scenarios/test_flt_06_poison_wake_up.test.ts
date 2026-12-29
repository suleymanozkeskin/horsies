// Scenario FLT-06: a wake-up that kills its own child process until the crash limit quarantines its run.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { comparable, feedSince, watchFeed } from "./helpers_feed.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { MODES, WAKE_UP_CRASH_LIMIT } from "./programs/common.ts";
import { NEIGHBOUR_GATE, NEIGHBOUR_LABEL, POISON_LABEL, program } from "./programs/poison_wake_up.ts";

const SIGKILL_NUMBER = 9;
const CERTAIN_CULPRIT: H.WakeUpEndCode = "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS";
const SHARED_CHILD_LOSS: H.WakeUpEndCode = "LOST_WITH_SHARED_CHILD_PROCESS";
const REUSED_CHILD_LOSS: H.WakeUpEndCode = "LOST_IN_REUSED_CHILD_PROCESS";
const UNCERTAIN_ENDS: ReadonlySet<H.WakeUpEndCode> = new Set([SHARED_CHILD_LOSS, REUSED_CHILD_LOSS]);

function isCancelledByOperator(outcome: unknown): boolean {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly code?: string } };

  return (
    value.kind === "NOT_COMPLETED"
    && value.reason?.kind === "CANCELLED"
    && value.reason.code === "CANCELLED_BY_OPERATOR"
  );
}

describe("FLT-06 poison wake-up", () => {
  for (const mode of MODES) {
    test(`flt_06_a_wake_up_that_kills_its_child_is_quarantined_at_the_crash_limit_and_spares_its_neighbour [${mode}]`, async () => {
      await harness.withScenario(`flt06_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`poison_wake_up:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const workerId = await helpersH.liveWorkerId(app, worker.pid);
          const feedStart = await watchFeed(app, "flt06");
          const neighbour = await helpersH.startWorkflow(app, prog.neighbour, { label: NEIGHBOUR_LABEL });

          await mix.waitBodyStarts(url, "neighbour", NEIGHBOUR_LABEL, 1);
          const poison = await helpersH.startWorkflow(app, prog.poison, { label: POISON_LABEL });
          const held = await helpersH.waitQuarantined(app, poison, { what: "the poison run quarantined" });

          // guarantee: D60p
          assert.equal(held.reason, "WAKE_UP_CRASH_LIMIT_REACHED", JSON.stringify(held));

          // crash_traceable: the limit counts the wake-ups that were certain culprits; each names this worker and SIGKILL.
          const poisonEvents = await invariants.history(app, poison);
          const wakeUps = invariants.eventsOf(poisonEvents, "WAKE_UP_ENDED_EVENT");
          const ends = wakeUps.map((event) => event.endedHow);
          const counted = new Map<H.WakeUpEndCode, number>();

          for (const code of ends) {
            counted.set(code, (counted.get(code) ?? 0) + 1);
          }

          // guarantee: G19
          assert.equal(
            counted.get(CERTAIN_CULPRIT) ?? 0,
            WAKE_UP_CRASH_LIMIT,
            `wake-up ends ${JSON.stringify(ends)}`,
          );
          // guarantee: R14
          assert.ok(
            ends.every((code) => code === CERTAIN_CULPRIT || UNCERTAIN_ENDS.has(code)),
            `wake-up ends ${JSON.stringify(ends)}`,
          );

          for (let index = 0; index + 1 < ends.length; index += 1) {
            const earlier = helpersH.must(ends[index], `missing wake-up ${String(index)}`);
            const later = helpersH.must(ends[index + 1], `missing wake-up ${String(index + 1)}`);

            // guarantee: D58p
            assert.ok(
              !UNCERTAIN_ENDS.has(earlier) || later === CERTAIN_CULPRIT,
              `the wake-up after an uncertain loss does not run alone in a fresh child: ${JSON.stringify(ends)}`,
            );
          }

          const lastEnd = helpersH.must(ends[ends.length - 1], "missing last wake-up end");

          assert.equal(lastEnd, CERTAIN_CULPRIT, `the last wake-up before the quarantine is not a certain culprit: ${JSON.stringify(ends)}`);

          for (const wakeUp of wakeUps) {
            assert.ok(invariants.isSameId(wakeUp.worker, workerId), JSON.stringify(wakeUp));
            assert.equal(wakeUp.exitKind, "OS_SIGNAL", JSON.stringify(wakeUp));
            assert.equal(wakeUp.exitValue, SIGKILL_NUMBER, JSON.stringify(wakeUp));
          }

          const suspected = (await feedSince(app, "flt06", feedStart)).flatMap((event) => {
            if (event.kind !== "CHILD_PROCESS_INCIDENT_EVENT" || "kind" in event.suspects) {
              return [];
            }

            assert.deepEqual(comparable(H.ChildProcessIncidentId.parse(event.incidentId.toText())), comparable(H.ok(event.incidentId)));

            const runs = event.suspects.flatMap((group) => group.runs.map((run) => run.toText())).sort();

            return [[event.worker.toText(), event.execution, event.exitValue, ...runs]];
          });

          // An incident is the death of a shared child process with two or more occupants and no certain culprit. Here that
          // is the first crash on a shared seat, with the neighbour in the same child; after it the poison wake-up runs
          // alone.
          const both = [poison.id.toText(), neighbour.id.toText()].sort();
          const expected = mode === "isolated" ? [] : [[workerId.toText(), mode.toUpperCase(), SIGKILL_NUMBER, ...both]];

          // guarantee: E11p
          assert.deepEqual(suspected, expected, `feed child process incidents: ${JSON.stringify(suspected)}`);
          const quarantines = invariants.eventsOf(poisonEvents, "WORKFLOW_RUN_QUARANTINED_EVENT");

          assert.equal(quarantines.length, 1, JSON.stringify(quarantines));
          const onlyQuarantine = helpersH.must(quarantines[0], "missing quarantine event");

          assert.equal(onlyQuarantine.reason, held.reason, JSON.stringify(quarantines));
          assert.ok(invariants.isSameId(onlyQuarantine.quarantineId, held.id), JSON.stringify(quarantines));

          if (mode === "isolated") {
            assert.ok(ends.every((code) => !UNCERTAIN_ENDS.has(code)), `wake-up ends ${JSON.stringify(ends)}`);
          }

          assert.ok(worker.alive(), "the worker died with the poison child process");

          // The neighbour: not blamed, not quarantined; its wake-up lost with the shared child (if it shared one) reads
          // LOST_WITH_SHARED_CHILD_PROCESS; it finishes once its gate opens.
          assert.equal(await helpersH.quarantineOf(app, neighbour), undefined, "the neighbour was quarantined");

          const neighbourEvents = await invariants.history(app, neighbour);

          const neighbourEnds = invariants
            .eventsOf(neighbourEvents, "WAKE_UP_ENDED_EVENT")
            .map((event) => event.endedHow);

          if (mode === "isolated") {
            assert.ok(!neighbourEnds.includes(SHARED_CHILD_LOSS), `an isolated neighbour lost a wake-up: ${JSON.stringify(neighbourEnds)}`);
            assert.equal((await ledger.bodyStarts(url, "neighbour")).length, 1);
            assert.equal(neighbourEnds.filter((code) => code === "WORKER_LOST").length, 0);
          } else {
            assert.equal(
              neighbourEnds.filter((code) => code === SHARED_CHILD_LOSS).length,
              1,
              `the neighbour shared the poison child: ${JSON.stringify(neighbourEnds)}`,
            );
          }

          assert.ok(!neighbourEnds.includes(CERTAIN_CULPRIT), `the neighbour was blamed: ${JSON.stringify(neighbourEnds)}`);
          const expectedNeighbourStarts = mode === "isolated" ? 1 : 2;

          await mix.waitBodyStarts(url, "neighbour", NEIGHBOUR_LABEL, expectedNeighbourStarts);
          await ledger.openGate(url, NEIGHBOUR_GATE);
          const neighbourEnd = await helpersH.waitForEnd(app, neighbour, { bound: harness.STEP_BOUND });

          assert.deepEqual(
            neighbourEnd,
            { kind: "COMPLETED", value: { label: NEIGHBOUR_LABEL } },
            `${JSON.stringify(neighbourEnd)}: ${await helpers.describeRun(app, neighbour)}`,
          );
          await invariants.checkWorkflowEnd(app, neighbour, "COMPLETED", neighbourEnd);

          // The operator cancels the quarantined poison run: it ends cancelled by the operator.
          const cancelled = await app.cancel(poison, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "flt06: cancel the poison run",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          const poisonEnd = await helpersH.waitForEnd(app, poison, { bound: harness.STEP_BOUND });

          assert.ok(
            isCancelledByOperator(poisonEnd),
            `${JSON.stringify(poisonEnd)}: ${await helpers.describeRun(app, poison)}`,
          );
          await invariants.checkEndReads(app, poison, "CANCELLED", isCancelledByOperator, { subject: "poison" });
          const causes = await invariants.stateCauses(app, poison);

          assert.ok(causes.includes("ENDING_BY_OPERATOR_CANCEL"), JSON.stringify(causes));

          // The cancel, the end of the run and the later records leave each record of the crashed wake-ups as it was read.
          const finalWakeUps = invariants.eventsOf(await invariants.history(app, poison), "WAKE_UP_ENDED_EVENT");

          // guarantee: D58p
          assert.deepEqual(comparable(finalWakeUps.slice(0, wakeUps.length)), comparable(wakeUps), "wake-up records after the run end");

          // effects_once, bodies_bounded: the poison step applied nothing and started once per crashed wake-up; the
          // neighbour applied its inline effect and its queued step once each.
          await invariants.checkEffectsOnce(url, {
            neighbour: new Set([NEIGHBOUR_LABEL]),
            finish: new Set([NEIGHBOUR_LABEL]),
          });
          await helpersH.checkBodyStarts(url, [
            { body: "neighbour", key: NEIGHBOUR_LABEL, count: expectedNeighbourStarts },
            { body: "finish", key: NEIGHBOUR_LABEL, count: 1 },
            { body: "poison", key: POISON_LABEL, count: wakeUps.length },
          ]);
          const poisonStarts = (await ledger.bodyStarts(url, "poison")).filter((start) => start.key === POISON_LABEL);

          assert.equal(
            poisonStarts.length,
            wakeUps.length,
            `${String(poisonStarts.length)} poison starts, ${String(wakeUps.length)} crashed wake-ups`,
          );
          await invariants.checkNoStuckRun(app);
          await helpers.checkFreshAppReads(prog.definitions, url, [
            [neighbour, neighbourEnd],
            [poison, poisonEnd],
          ]);
        });
      });
    }, 240_000);
  }
});
