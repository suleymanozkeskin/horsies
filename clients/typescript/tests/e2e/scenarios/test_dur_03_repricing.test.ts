// Scenario DUR-03 (durable): bulk re-pricing under a per-creating-run limit, through the kill of a worker.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  GATED_SKUS,
  LIMIT_MAX_OPEN,
  LIMIT_NAME,
  PRICE_GATE,
  PROBE_REGIONS,
  PROBES_NEEDED,
  SKU_COUNT,
  program,
} from "./programs/repricing.ts";
import { microsToDate } from "./time.ts";

// The specification of DUR-03, written out from the scenario (not read from the program under test).
const ALL_SKUS = new Set(Array.from({ length: SKU_COUNT }, (_, n) => String(n)));
const COMPLETING_PROBE_REGIONS = new Set(Array.from({ length: PROBES_NEEDED }, (_, n) => String(n)));

const HELD_PROBE_REGIONS = new Set(
  Array.from({ length: PROBE_REGIONS - PROBES_NEEDED }, (_, n) => String(PROBES_NEEDED + n)),
);

function maxOverlap(intervals: readonly (readonly [number, number])[]): number {
  const points: [number, number][] = [];

  for (const [begin, end] of intervals) {
    points.push([begin, 1]);
    points.push([end, -1]);
  }

  points.sort((left, right) => (left[0] === right[0] ? left[1] - right[1] : left[0] - right[0]));
  let held = 0;
  let most = 0;

  for (const [, change] of points) {
    held += change;
    most = Math.max(most, held);
  }

  return most;
}

function pidsOf(worker: harness.WorkerProcess): Set<number> {
  return new Set([worker.pid, ...worker.descendants()]);
}

describe("DUR-03 a per-creating-run limit paces forty steps through a worker kill and a first-k wait stops the rest", () => {
  for (const mode of MODES) {
    test(`dur_03_a_per_creating_run_limit_paces_forty_steps_through_a_worker_kill_and_a_first_k_wait_stops_the_rest [${mode}]`, async () => {
      await harness.withScenario("dur03_repricing", async ({ url, workers: manager }) => {
        const prog = program(mode);
        const locator = `repricing:${mode}`;

        const workers = [manager.start(locator, { name: "w1" })];

        await harness.openApp(prog.definitions, url, async (app) => {
          const workerIds = new Map<string, H.WorkerId>();

          workerIds.set("w1", await harness.liveWorkerId(app, workers[0]!.pid));

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.reprice, { skus: SKU_COUNT, gated: GATED_SKUS })
          );

          // guarantee: D15p
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

          // W1 claims at least one price body before W2 starts, so the kill of W1 finds one of its bodies in flight.
          await harness.waitUntil(
            async () => {
              const firstWorker = workers[0];

              // guarantee: D17p
              assert.ok(firstWorker !== undefined, "no first worker");
              const firstPids = pidsOf(firstWorker);
              const held = (await ledger.bodyStarts(url, "price")).some((start) => firstPids.has(start.pid));

              return held ? true : undefined;
            },
            { bound: harness.STEP_BOUND, what: "W1 holding a price body" },
          );
          const second = manager.start(locator, { name: "w2" });

          workers.push(second);
          workerIds.set("w2", await harness.liveWorkerId(app, second.pid));

          // limit_where per_creating_run: the limit admits four of the forty runs of this creating run, and the other
          // thirty-six wait for a place, in the bucket of the run that made them.
          const stands = await harness.waitUntil(
            async () => {
              const held = await app.limits.listRuns(LIMIT_NAME, {
                role: "HOLDS_PLACE",
                key: run.id,
                pageSize: invariants.PAGE_SIZE,
              });

              const waiting = await app.limits.listRuns(LIMIT_NAME, {
                role: "WAITS_FOR_PLACE",
                key: run.id,
                pageSize: invariants.PAGE_SIZE,
              });

              // guarantee: D57p
              assert.equal(held.kind, "FOUND", JSON.stringify(held));
              // guarantee: D13p
              assert.equal(waiting.kind, "FOUND", JSON.stringify(waiting));

              if (held.kind !== "FOUND" || waiting.kind !== "FOUND") {
                return undefined;
              }

              const bodyStands = (await ledger.bodyStarts(url, "price")).length;

              if (
                held.value.items.length === LIMIT_MAX_OPEN
                && waiting.value.items.length === SKU_COUNT - LIMIT_MAX_OPEN
              ) {
                return bodyStands >= LIMIT_MAX_OPEN ? bodyStands : undefined;
              }

              return undefined;
            },
            { bound: harness.STEP_BOUND, what: "four places held, thirty-six runs waiting" },
          );

          // guarantee: D16p
          assert.equal(stands, LIMIT_MAX_OPEN, `${String(stands)} price bodies started under a limit of ${String(LIMIT_MAX_OPEN)}`);
          const atGate = await ledger.bodyStarts(url, "price");

          // guarantee: D05p
          assert.deepEqual(
            new Set(atGate.map((start) => start.key)),
            new Set(["0", "1", "2", "3"]),
            `places go in arrival order: ${JSON.stringify(atGate)}`,
          );

          // Kill W1: the bodies that it held at the kill retry on W2 or W3.
          const victim = workers[0];

          // guarantee: R2
          assert.ok(victim !== undefined, "no first worker");
          const victimPids = pidsOf(victim);

          const lostSkus = new Set(
            atGate.filter((start) => victimPids.has(start.pid)).map((start) => start.key),
          );

          assert.ok(lostSkus.size > 0, `W1 holds no price body at the kill: ${JSON.stringify(atGate)}`);
          const killedWorker = workerIds.get("w1");

          assert.ok(killedWorker !== undefined, "no worker id of w1");
          const workerSecond = workerIds.get("w2");

          assert.ok(workerSecond !== undefined, "no worker id of w2");
          await victim.killTree();
          await ledger.openGate(url, PRICE_GATE);
          // W2 serves alone until it has run a wake-up of the recovered run; then W3 starts. The check on
          // `originals` still requires a wake-up on both W1 and W2, and W3 may claim later wake-ups.
          await harness.waitUntil(
            async () => {
              const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");

              return wakeUps.some((event) => invariants.isSameId(event.worker, workerSecond)) ? true : undefined;
            },
            { bound: harness.RECOVERY_BOUND, what: "W2 ran a wake-up after W1 was killed" },
          );
          const replacement = manager.start(locator, { name: "w3" });
          const replacementWorker = await harness.liveWorkerId(app, replacement.pid);

          const end = await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

          assert.deepEqual(end, {
            kind: "COMPLETED",
            value: {
              count: SKU_COUNT,
              probes: PROBES_NEEDED,
              stopped: PROBE_REGIONS - PROBES_NEEDED,
            },
          });

          // outcome_everywhere.
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);

          // The steps: forty price steps and five probe steps, in program order.
          const steps = await invariants.steps(app, run);
          const taskNumbers = steps.filter((step) => step.kind === "TASK").map((step) => step.number);

          assert.equal(taskNumbers.length, SKU_COUNT + PROBE_REGIONS, JSON.stringify(taskNumbers));
          const priceRefs: invariants.AnyTaskRunRef[] = [];
          const probeRefs: invariants.AnyTaskRunRef[] = [];

          for (const number of taskNumbers.slice(0, SKU_COUNT)) {
            const made = await invariants.stepRunId(app, run, number, prog.priceSku);

            assert.ok(made !== undefined, `step ${String(number)} made no run`);
            priceRefs.push(prog.priceSku.ref(made as never));
          }

          for (const number of taskNumbers.slice(SKU_COUNT)) {
            const made = await invariants.stepRunId(app, run, number, prog.probe);

            assert.ok(made !== undefined, `step ${String(number)} made no run`);
            probeRefs.push(prog.probe.ref(made as never));
          }

          for (let sku = 0; sku < SKU_COUNT; sku += 1) {
            const number = taskNumbers[sku];

            assert.ok(number !== undefined, `no step of sku ${String(sku)}`);
            const found = await app.step(run, number, prog.priceSku);

            assert.equal(found.kind, "FOUND", JSON.stringify(found));

            if (found.kind === "FOUND") {
              assert.deepEqual(found.value.outcome, { kind: "COMPLETED", value: { sku } }, `${String(sku)}: ${JSON.stringify(found.value.outcome)}`);
            }
          }

          const waitsAll = steps.filter((step) => step.kind === "WAIT_FOR_ALL");

          assert.equal(waitsAll.length, 1, JSON.stringify(waitsAll));
          assert.equal(waitsAll[0]?.state, "ENDED", JSON.stringify(waitsAll));
          const stops = steps.filter((step) => step.kind === "STOP_STEPS");

          assert.equal(stops.length, 1, JSON.stringify(stops));
          const probeEnds = new Map<string, unknown>();

          for (let region = 0; region < PROBE_REGIONS; region += 1) {
            const number = taskNumbers[SKU_COUNT + region];

            assert.ok(number !== undefined, `no step of probe ${String(region)}`);
            const found = await app.step(run, number, prog.probe);

            assert.equal(found.kind, "FOUND", JSON.stringify(found));

            if (found.kind === "FOUND") {
              probeEnds.set(String(region), found.value);
            }
          }

          for (const region of COMPLETING_PROBE_REGIONS) {
            const value = probeEnds.get(region) as { readonly outcome?: { readonly kind: string } };

            assert.equal(value?.outcome?.kind, "COMPLETED", `${region}: ${JSON.stringify(value)}`);
          }

          for (const region of HELD_PROBE_REGIONS) {
            const outcome = (probeEnds.get(region) as { readonly outcome?: { readonly kind: string; readonly reason?: { readonly kind: string; readonly code?: string } } })?.outcome;

            assert.equal(outcome?.kind, "NOT_COMPLETED", `${region}: ${JSON.stringify(outcome)}`);
            assert.equal(outcome?.reason?.kind, "CANCELLED", `${region}: ${JSON.stringify(outcome)}`);
            assert.equal(outcome?.reason?.code, "STOPPED_BY_WORKFLOW_CODE", `${region}: ${JSON.stringify(outcome)}`);
          }

          // The limit: no moment had more than four of the price runs open, and the places are all back.
          const starts = await ledger.startTimes(url, "price");
          const applied = await ledger.effectTimes(url, "price");

          assert.deepEqual([...starts.keys()].sort(), [...ALL_SKUS].sort());
          assert.deepEqual([...applied.keys()].sort(), [...ALL_SKUS].sort());
          const openSpans: [number, number][] = [];

          for (const sku of ALL_SKUS) {
            const begin = starts.get(sku)?.[0];
            const finish = applied.get(sku);

            assert.ok(begin !== undefined && finish !== undefined, `no span of ${sku}`);
            openSpans.push([begin, finish]);
          }

          // guarantee: D20p
          assert.equal(
            maxOverlap(openSpans),
            LIMIT_MAX_OPEN,
            `${String(maxOverlap(openSpans))} price runs open at once`,
          );

          for (const role of ["HOLDS_PLACE", "WAITS_FOR_PLACE"] as const) {
            const left = await app.limits.listRuns(LIMIT_NAME, { role, pageSize: invariants.PAGE_SIZE });

            assert.equal(left.kind, "FOUND", `${role}: ${JSON.stringify(left)}`);

            if (left.kind === "FOUND") {
              assert.equal(left.value.items.length, 0, `${role}: ${JSON.stringify(left)}`);
            }
          }

          // effects_once, bodies_bounded: a body that the kill ended started a second time, every other once.
          await invariants.checkEffectsOnce(url, {
            price: ALL_SKUS,
            probe: COMPLETING_PROBE_REGIONS,
          });

          const expectedStarts: Record<string, number> = {};

          for (const sku of ALL_SKUS) {
            expectedStarts[invariants.pairKey("price", sku)] = lostSkus.has(sku) ? 2 : 1;
          }

          for (const region of new Set([...COMPLETING_PROBE_REGIONS, ...HELD_PROBE_REGIONS])) {
            expectedStarts[invariants.pairKey("probe", region)] = 1;
          }

          await invariants.checkBodyStarts(url, expectedStarts);
          const priceAttempts: Record<string, readonly H.AttemptFacts[]> = {};

          for (const [sku, ref] of priceRefs.entries()) {
            priceAttempts[String(sku)] = await invariants.attempts(app, ref);
          }

          await invariants.checkTokensGrow(url, "price", { attemptsByKey: priceAttempts });

          // history_matches_effects: attempts per price run and every probe run equal the body starts; the completed
          // attempts equal the effects. Held probes are cancelled with no effect.
          const runs = new Map<string, invariants.AnyTaskRunRef>();

          priceRefs.forEach((ref, sku) => {
            runs.set(invariants.pairKey("price", String(sku)), ref);
          });
          probeRefs.forEach((ref, region) => {
            runs.set(invariants.pairKey("probe", String(region)), ref);
          });

          await helpers.checkAttemptsMatchLedger(app, url, runs);

          for (let region = 0; region < PROBE_REGIONS; region += 1) {
            const regionKey = String(region);
            const ref = probeRefs[region];

            assert.ok(ref !== undefined, `no ref of probe ${regionKey}`);
            const waited = await invariants.waitWorkflow(app, ref, H.Duration.microseconds(0));
            const stepValue = probeEnds.get(regionKey) as { readonly outcome?: { readonly kind: string } } | undefined;
            const stepOutcome = stepValue?.outcome;

            assert.ok(stepOutcome !== undefined, `${regionKey}: ${JSON.stringify(stepValue)}`);

            if (stepOutcome === undefined) {
              throw new Error(`${regionKey}: no probe step outcome: ${JSON.stringify(stepValue)}`);
            }

            if (COMPLETING_PROBE_REGIONS.has(regionKey)) {
              assert.equal(waited.kind, "COMPLETED", `${regionKey}: ${JSON.stringify(waited)}`);
              assert.equal(stepOutcome.kind, "COMPLETED", `${regionKey}: ${JSON.stringify(stepOutcome)}`);
              assert.equal(
                Object.getPrototypeOf((waited as { readonly value?: unknown }).value),
                Object.getPrototypeOf((stepOutcome as { readonly value?: unknown }).value),
                `${regionKey}: ${JSON.stringify({ waited, stepOutcome })}`,
              );
            } else {
              const waitedReason = (waited as { readonly reason?: { readonly kind?: string; readonly code?: string } }).reason;
              const outcomeReason = (stepOutcome as { readonly reason?: { readonly kind?: string; readonly code?: string } }).reason;

              assert.equal(waited.kind, "NOT_COMPLETED", `${regionKey}: ${JSON.stringify(waited)}`);
              assert.equal(waitedReason?.kind, "CANCELLED", `${regionKey}: ${JSON.stringify(waited)}`);
              assert.equal(waitedReason?.code, "STOPPED_BY_WORKFLOW_CODE", `${regionKey}: ${JSON.stringify(waited)}`);
              assert.equal(stepOutcome.kind, "NOT_COMPLETED", `${regionKey}: ${JSON.stringify(stepOutcome)}`);
              assert.equal(outcomeReason?.kind, "CANCELLED", `${regionKey}: ${JSON.stringify(stepOutcome)}`);
              assert.equal(outcomeReason?.code, waitedReason?.code, `${regionKey}: ${JSON.stringify({ waited, stepOutcome })}`);
            }

            const state = await app.state(ref);
            const expectedEnd = COMPLETING_PROBE_REGIONS.has(regionKey) ? "COMPLETED" : "CANCELLED";

            assert.equal(state.kind, "FOUND", `${regionKey}: ${JSON.stringify(state)}`);

            if (state.kind === "FOUND") {
              assert.ok(
                state.value.state.kind === "ENDED" && state.value.state.end === expectedEnd,
                `${regionKey}: ${JSON.stringify(state.value.state)}`,
              );
            }
          }

          // crash_traceable: each lost body's first attempt reads ATTEMPT_LOST_WITH_WORKER on the killed worker.
          let lostCount = 0;

          for (let sku = 0; sku < SKU_COUNT; sku += 1) {
            const ref = priceRefs[sku];

            assert.ok(ref !== undefined, `no ref of sku ${String(sku)}`);
            const facts = priceAttempts[String(sku)];

            assert.ok(facts !== undefined, `no attempts of sku ${String(sku)}`);

            if (facts === undefined) {
              throw new Error(`no attempts of sku ${String(sku)}`);
            }

            if (lostSkus.has(String(sku))) {
              assert.equal(facts.length, 2, `${String(sku)}: ${JSON.stringify(facts)}`);
              assert.ok(killedWorker !== undefined, "no killed worker id");
              lostCount += invariants.checkLostThenRetried(facts, {
                worker: killedWorker,
                subject: `price ${String(sku)}`,
              });
              const retry = facts[1];

              assert.ok(
                retry !== undefined && retry.kind === "ENDED" && retry.end.kind === "ATTEMPT_COMPLETED",
                `${String(sku)}: ${JSON.stringify(retry)}`,
              );

              if (retry === undefined || retry.kind !== "ENDED" || retry.end.kind !== "ATTEMPT_COMPLETED") {
                throw new Error(`${String(sku)}: retry attempt is not completed: ${JSON.stringify(retry)}`);
              }

              assert.equal(retry.number, 2, `${String(sku)}: ${JSON.stringify(retry)}`);
              const workerW2 = workerIds.get("w2");

              assert.ok(workerW2 !== undefined, "no worker id of w2");

              if (workerW2 === undefined) {
                throw new Error("no worker id of w2");
              }

              assert.ok(
                invariants.isSameId(retry.worker, workerW2) || invariants.isSameId(retry.worker, replacementWorker),
                `${String(sku)}: ${JSON.stringify(retry)}`,
              );
            } else {
              assert.equal(facts.length, 1, `${String(sku)}: ${JSON.stringify(facts)}`);
              assert.equal(facts[0]?.kind, "ENDED", `${String(sku)}: ${JSON.stringify(facts)}`);
            }
          }

          assert.equal(lostCount, lostSkus.size, `${String(lostCount)} lost, expected ${String(lostSkus.size)}`);
          assert.ok(killedWorker !== undefined, "no killed worker id");
          await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });

          // The wait_all_list step ended once, after the last price effect; the wake-ups ran on the three workers only.
          let lastEffect = 0;

          for (const at of applied.values()) {
            lastEffect = Math.max(lastEffect, at);
          }

          const endedAll = (await invariants.history(app, run))
            .filter(
              (entry) =>
                entry.event.kind === "STEP_RECORDED_EVENT"
                && entry.event.stepKind === "WAIT_FOR_ALL"
                && entry.event.state === "SUCCEEDED",
            )
            .map((entry) => entry.at);

          assert.equal(endedAll.length, 1, JSON.stringify(endedAll));
          const lastEffectAt = microsToDate(lastEffect);

          assert.ok(
            (endedAll[0]?.toDate().getTime() ?? 0) >= lastEffectAt.getTime(),
            `${JSON.stringify(endedAll)} before last effect ${lastEffectAt.toISOString()}`,
          );
          const workerW1 = workerIds.get("w1");
          const workerW2 = workerIds.get("w2");

          assert.ok(workerW1 !== undefined && workerW2 !== undefined, "missing worker ids");
          const known: H.WorkerId[] = [workerW1, workerW2, replacementWorker];
          const originals: H.WorkerId[] = [workerW1, workerW2];
          const wakeUpWorkers: H.WorkerId[] = [];

          for (const entry of await invariants.history(app, run)) {
            if (entry.event.kind === "WAKE_UP_ENDED_EVENT") {
              const eventWorker = entry.event.worker;

              assert.ok(
                known.some((id) => invariants.isSameId(id, eventWorker)),
                `a wake-up ran on an unknown worker: ${JSON.stringify(entry.event)}`,
              );
              wakeUpWorkers.push(eventWorker);
            }
          }

          for (const worker of originals) {
            assert.ok(
              wakeUpWorkers.some((id) => invariants.isSameId(id, worker)),
              `wake-ups ran on ${JSON.stringify(wakeUpWorkers)}, original workers are ${JSON.stringify(originals)}`,
            );
          }

          // lineage and no_stuck_run.
          await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
          const allTaskRefs = [...priceRefs, ...probeRefs];

          for (const [index, ref] of allTaskRefs.entries()) {
            const number = taskNumbers[index];

            assert.ok(number !== undefined, `no task run ${String(index)}`);
            await invariants.checkOrigin(app, ref, { kind: "SENT_BY_RUN", runId: run.id, step: number });
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});
