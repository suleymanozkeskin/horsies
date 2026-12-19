// Scenario DUR-03 (durable): bulk re-pricing under a per-creating-run limit, through the kill of a worker.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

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

// The specification of DUR-03, written out from the scenario (not read from the program under test).
const ALL_SKUS = new Set(Array.from({ length: SKU_COUNT }, (_, n) => String(n)));
const COMPLETING_PROBE_REGIONS = new Set(Array.from({ length: PROBES_NEEDED }, (_, n) => String(n)));

const HELD_PROBE_REGIONS = new Set(
  Array.from({ length: PROBE_REGIONS - PROBES_NEEDED }, (_, n) => String(PROBES_NEEDED + n)),
);

function maxOverlap(intervals: readonly (readonly [Date, Date])[]): number {
  const points: [number, number][] = [];

  for (const [begin, end] of intervals) {
    points.push([begin.getTime(), 1]);
    points.push([end.getTime(), -1]);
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

        const workers = [
          manager.start(locator, { name: "w1" }),
          manager.start(locator, { name: "w2" }),
        ];

        await harness.openApp(prog.definitions, url, async (app) => {
          const workerIds = new Map<string, H.WorkerId>();

          for (const worker of workers) {
            workerIds.set(worker.name, await harness.liveWorkerId(app, worker.pid));
          }

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.reprice, { skus: SKU_COUNT, gated: GATED_SKUS })
          );

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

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

              assert.equal(held.kind, "FOUND", JSON.stringify(held));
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

          assert.equal(stands, LIMIT_MAX_OPEN, `${String(stands)} price bodies started under a limit of ${String(LIMIT_MAX_OPEN)}`);
          const atGate = await ledger.bodyStarts(url, "price");

          assert.deepEqual(
            new Set(atGate.map((start) => start.key)),
            new Set(["0", "1", "2", "3"]),
            `places go in arrival order: ${JSON.stringify(atGate)}`,
          );

          // The victim is the worker that holds most of the four bodies (by the pid of each body in the ledger).
          const heldBy = new Map<string, number>();

          for (const worker of workers) {
            const pids = pidsOf(worker);

            heldBy.set(worker.name, atGate.filter((start) => pids.has(start.pid)).length);
          }

          let victim = workers[0];

          assert.ok(victim !== undefined, "no first worker");

          for (const worker of workers) {
            if ((heldBy.get(worker.name) ?? 0) > (heldBy.get(victim.name) ?? 0)) {
              victim = worker;
            }
          }

          assert.ok(victim !== undefined, "no victim worker");
          assert.ok((heldBy.get(victim.name) ?? 0) >= 1, `no worker holds a body: ${JSON.stringify(Object.fromEntries(heldBy))}`);
          const victimPids = pidsOf(victim);

          const lostSkus = new Set(
            atGate.filter((start) => victimPids.has(start.pid)).map((start) => start.key),
          );

          const killedWorker = workerIds.get(victim.name);

          assert.ok(killedWorker !== undefined, `no worker id of ${victim.name}`);
          await victim.killTree();
          const replacement = manager.start(locator, { name: "w3" });

          await harness.liveWorkerId(app, replacement.pid);
          await ledger.openGate(url, PRICE_GATE);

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
          const openSpans: [Date, Date][] = [];

          for (const sku of ALL_SKUS) {
            const begin = starts.get(sku)?.[0];
            const finish = applied.get(sku);

            assert.ok(begin !== undefined && finish !== undefined, `no span of ${sku}`);
            openSpans.push([begin, finish]);
          }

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
          await invariants.checkTokensGrow(url, "price");

          // history_matches_effects: attempts per price run equal the body starts; the completed attempts equal the
          // effects.
          const runs = new Map<string, invariants.AnyTaskRunRef>();

          priceRefs.forEach((ref, sku) => {
            runs.set(invariants.pairKey("price", String(sku)), ref);
          });
          probeRefs.forEach((ref, region) => {
            if (COMPLETING_PROBE_REGIONS.has(String(region))) {
              runs.set(invariants.pairKey("probe", String(region)), ref);
            }
          });

          await helpers.checkAttemptsMatchLedger(app, url, runs);

          // crash_traceable: each lost body's first attempt reads ATTEMPT_LOST_WITH_WORKER on the killed worker.
          let lostCount = 0;

          for (let sku = 0; sku < SKU_COUNT; sku += 1) {
            const ref = priceRefs[sku];

            assert.ok(ref !== undefined, `no ref of sku ${String(sku)}`);
            const facts = await invariants.attempts(app, ref);

            if (lostSkus.has(String(sku))) {
              assert.equal(facts.length, 2, `${String(sku)}: ${JSON.stringify(facts)}`);
              assert.ok(killedWorker !== undefined, "no killed worker id");
              lostCount += invariants.checkLostThenRetried(facts, {
                worker: killedWorker,
                subject: `price ${String(sku)}`,
              });
            } else {
              assert.equal(facts.length, 1, `${String(sku)}: ${JSON.stringify(facts)}`);
              assert.equal(facts[0]?.kind, "ENDED", `${String(sku)}: ${JSON.stringify(facts)}`);
            }
          }

          assert.equal(lostCount, lostSkus.size, `${String(lostCount)} lost, expected ${String(lostSkus.size)}`);
          assert.ok(killedWorker !== undefined, "no killed worker id");
          await invariants.checkLostWakeUps(app, run, killedWorker);

          // The wait_all_list step ended once, after the last price effect; the wake-ups ran on the three workers only.
          let lastEffect = 0;

          for (const at of applied.values()) {
            lastEffect = Math.max(lastEffect, at.getTime());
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
          assert.ok((endedAll[0]?.getTime() ?? 0) >= lastEffect, `${JSON.stringify(endedAll)} before last effect ${new Date(lastEffect).toISOString()}`);
          const replacementWorker = await harness.liveWorkerId(app, replacement.pid);
          const known: H.WorkerId[] = [...workerIds.values(), replacementWorker];
          const surviving: H.WorkerId[] = [];

          for (const worker of workers) {
            if (worker !== victim) {
              const id = workerIds.get(worker.name);

              assert.ok(id !== undefined, `no worker id of ${worker.name}`);
              surviving.push(id);
            }
          }

          surviving.push(replacementWorker);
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

          for (const worker of surviving) {
            assert.ok(
              wakeUpWorkers.some((id) => invariants.isSameId(id, worker)),
              `wake-ups ran on ${JSON.stringify(wakeUpWorkers)}, surviving workers are ${JSON.stringify(surviving)}`,
            );
          }

          // lineage and no_stuck_run.
          await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });

          for (let sku = 0; sku < SKU_COUNT; sku += 1) {
            const number = taskNumbers[sku];
            const ref = priceRefs[sku];

            assert.ok(number !== undefined && ref !== undefined, `no price run ${String(sku)}`);
            await invariants.checkOrigin(app, ref, { kind: "SENT_BY_RUN", run: run.id, step: number });
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});
