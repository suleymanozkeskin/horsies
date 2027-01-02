// Scenario FLT-10: fleet churn. Ten durable runs each fan out twenty queued steps under a per-creating-run limit and
// a queue cap, wait for two signals, and survive three worker kills across a four-worker fleet.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as fc from "./programs/fleet_churn.ts";

const END_BOUND = H.Duration.milliseconds(harness.durationMs(harness.RECOVERY_BOUND) + 300_000);
const LABELS = Array.from({ length: fc.RUNS }, (_, number) => `r${String(number)}`);
const SIGNAL_AMOUNTS = [5, 7] as const;
const EXPECTED_STEPS_SUM = fc.expectedStepsSum();
const EXPECTED_SIGNALS_SUM = 12;

const LOCATORS = {
  mixed: "fleet_churn_mixed:shared_async",
  isolated: "fleet_churn_isolated:shared_async",
  shared: "fleet_churn_shared:shared_async",
} as const;

function treePids(worker: harness.WorkerProcess): Set<number> {
  return new Set([worker.pid, ...worker.descendants()]);
}

async function activeCounts(url: string): Promise<Map<string, number>> {
  const applied = new Set((await ledger.effects(url)).filter((item) => item.effect === "step").map((item) => item.key));
  const latest = new Set<string>();

  for (const start of await ledger.bodyStarts(url, "step")) {
    if (!applied.has(start.key)) {
      latest.add(start.key);
    }
  }

  const counts = new Map<string, number>();

  for (const key of latest) {
    const label = key.split(":")[0] ?? "";

    counts.set(label, (counts.get(label) ?? 0) + 1);
  }

  return counts;
}

/** What a failed wait for a step on `worker` needs for its cause. */
async function fleetFacts(app: H.Perennial, url: string, worker: harness.WorkerProcess): Promise<string> {
  const applied = new Set((await ledger.effects(url)).filter((item) => item.effect === "step").map((item) => item.key));
  const starts = await ledger.bodyStarts(url, "step");

  const active = starts
    .filter((start) => !applied.has(start.key))
    .map((start) => `${start.key} attempt ${String(start.attempt)} in pid ${String(start.pid)}`);

  const show = (value: unknown): string => Bun.inspect(value, { depth: 6 });

  return [
    `${worker.name} (pid ${String(worker.pid)}, children ${worker.descendants().join(" ")}) is ${worker.alive() ? "alive" : "gone"}`,
    `${String(fc.TOTAL_STEPS - new Set(starts.map((start) => start.key)).size)} steps never started; started and without an effect: ${active.join(", ")}`,
    `placement of the step task: ${show(await app.tasks.state(fc.STEP_TASK_NAME))}`,
    // Each worker has its last beat, its seats by kind, and its child processes with their pid and kind.
    show(await app.ops.health()),
    `log of ${worker.name}: ${worker.logTail()}`,
  ].join("\n");
}

/** Waits until `worker` runs a step. The queue has more places than the other workers have seats for the steps, so a live
 * worker gets one while steps wait. */
async function waitActiveOn(app: H.Perennial, url: string, worker: harness.WorkerProcess, what: string): Promise<void> {
  const active = harness.waitUntil(
    async () => {
      const applied = new Set((await ledger.effects(url)).filter((item) => item.effect === "step").map((item) => item.key));
      const pids = treePids(worker);

      return (await ledger.bodyStarts(url, "step")).some((start) => start.pid === 0 && pids.size > 0 && !applied.has(start.key)) // DIAGNOSTIC: the wait must fail
        ? true
        : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );

  try {
    await active;
  } catch (error) {
    assert.fail(`${error instanceof Error ? error.message : String(error)}\n${await fleetFacts(app, url, worker)}`);
  }
}

async function waitRecovered(url: string, victimPids: ReadonlySet<number>, what: string): Promise<void> {
  await harness.waitUntil(
    async () => {
      const byKey = new Map<string, ledger.BodyStart[]>();

      for (const start of await ledger.bodyStarts(url, "step")) {
        const list = byKey.get(start.key) ?? [];

        list.push(start);
        byKey.set(start.key, list);
      }

      for (const starts of byKey.values()) {
        if (starts.some((start) => victimPids.has(start.pid)) && starts.some((start) => !victimPids.has(start.pid))) {
          return true;
        }
      }

      return undefined;
    },
    { bound: harness.RECOVERY_BOUND, what },
  );
}

async function checkBounds(
  app: H.Perennial,
  roots: ReadonlyMap<string, H.DurableRunRef<fc.ChurnIn, fc.ChurnOut, never>>,
): Promise<void> {
  const running = await app.ops.listRuns(H.RunFilter.openTaskRuns({ states: ["RUNNING"] }), {
    pageSize: invariants.PAGE_SIZE,
  });

  assert.equal(running.kind, "FOUND", JSON.stringify(running));
  // guarantee: C1
  assert.ok(
    running.kind === "FOUND" && running.value.items.length <= fc.STEP_QUEUE_CAP,
    JSON.stringify(running),
  );

  for (const [label, root] of roots) {
    const held = await app.limits.listRuns(fc.STEP_LIMIT_NAME, {
      role: "HOLDS_PLACE",
      key: root.id,
      pageSize: invariants.PAGE_SIZE,
    });

    assert.equal(held.kind, "FOUND", `${label}: ${JSON.stringify(held)}`);
    // guarantee: D17p
    assert.ok(
      held.kind === "FOUND" && held.value.items.length <= fc.STEP_LIMIT_MAX_OPEN,
      `${label}: ${held.kind === "FOUND" ? String(held.value.items.length) : "?"} steps hold a place, the per-creating-run limit is ${String(fc.STEP_LIMIT_MAX_OPEN)}`,
    );
  }
}

describe("FLT-10 fleet churn", () => {
  test("flt_10_a_four_worker_fleet_loses_three_workers_while_ten_runs_fan_out_two_hundred_steps", async () => {
    await harness.withScenario("flt10_fleet", async ({ url, workers }) => {
      const prog = fc.program();

      const fleet: Record<"mixed1" | "mixed2" | "isolated" | "shared", harness.WorkerProcess> = {
        mixed1: workers.start(LOCATORS.mixed, { name: "mixed1" }),
        mixed2: workers.start(LOCATORS.mixed, { name: "mixed2" }),
        isolated: workers.start(LOCATORS.isolated, { name: "isolated" }),
        shared: workers.start(LOCATORS.shared, { name: "shared" }),
      };

      await harness.openApp(prog.definitions, url, async (app) => {
        const ids = new Map<string, H.WorkerId>();

        for (const [name, worker] of Object.entries(fleet)) {
          ids.set(name, await helpersH.liveWorkerId(app, worker.pid));
        }

        const roots = new Map<string, H.DurableRunRef<fc.ChurnIn, fc.ChurnOut, never>>();

        for (const label of LABELS) {
          const started = await harness.whenRangeOpen(() => app.start(prog.churn, { label }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          roots.set(label, started.run);
        }

        await harness.waitUntil(
          async () => {
            const counts = await activeCounts(url);
            const total = [...counts.values()].reduce((sum, count) => sum + count, 0);

            return total >= fc.STEP_QUEUE_CAP ? true : undefined;
          },
          { bound: harness.STEP_BOUND, what: `${String(fc.STEP_QUEUE_CAP)} active step bodies` },
        );
        const early = await activeCounts(url);
        const earlyCounts = [...early.values()];

        // guarantee: C4
        assert.equal(earlyCounts.reduce((sum, count) => sum + count, 0), fc.STEP_QUEUE_CAP, JSON.stringify(earlyCounts));
        // guarantee: C5
        assert.ok(Math.max(...earlyCounts) <= fc.STEP_LIMIT_MAX_OPEN, JSON.stringify(earlyCounts));
        await checkBounds(app, roots);
        const deliveries = new Map<string, H.SignalDelivery[]>(LABELS.map((label) => [label, []]));
        const killedIds = new Set<H.WorkerId>();

        // Round 1: kill one mixed worker that holds a running step body.
        await waitActiveOn(app, url, fleet.mixed1, "mixed1 holding a step body");
        const victimPids1 = treePids(fleet.mixed1);

        killedIds.add(helpersH.must(ids.get("mixed1"), "mixed1 id"));
        await fleet.mixed1.killTree();
        const replacement1 = workers.start(LOCATORS.mixed, { name: "mixed1r" });
        const replacement1Id = await helpersH.liveWorkerId(app, replacement1.pid);

        for (const label of LABELS) {
          const sent = await app.signal(
            helpersH.must(roots.get(label), label),
            fc.FleetSignal,
            { amount: SIGNAL_AMOUNTS[0] },
            { matchKey: label },
          );

          assert.equal(sent.kind, "SIGNALED", `${label}: ${JSON.stringify(sent)}`);

          if (sent.kind === "SIGNALED") {
            assert.ok(sent.sent.delivery === "DELIVERED" || sent.sent.delivery === "BUFFERED", JSON.stringify(sent));
            helpersH.must(deliveries.get(label), label).push(sent.sent.delivery);
          }
        }

        await waitRecovered(url, victimPids1, "a step body of mixed1 retried on another worker");

        // Round 2: kill a worker that holds a running step body while round 1 recovery continues.
        let victimName: "mixed2" | "isolated" | "shared" = "mixed2";
        const appliedNow = new Set((await ledger.effects(url)).filter((item) => item.effect === "step").map((item) => item.key));
        const startsNow = await ledger.bodyStarts(url, "step");

        for (const candidate of ["mixed2", "isolated", "shared"] as const) {
          const pids = treePids(fleet[candidate]);

          if (startsNow.some((start) => pids.has(start.pid) && !appliedNow.has(start.key))) {
            victimName = candidate;
            break;
          }
        }

        const victim = fleet[victimName];

        await waitActiveOn(app, url, victim, `${victimName} holding a step body`);
        await checkBounds(app, roots);
        const victimPids2 = treePids(victim);

        killedIds.add(helpersH.must(ids.get(victimName), `${victimName} id`));
        await victim.killTree();

        const victimLocator = victimName === "mixed2"
          ? LOCATORS.mixed
          : victimName === "isolated" ? LOCATORS.isolated : LOCATORS.shared;

        const replacement2 = workers.start(victimLocator, { name: `${victimName}r` });
        const replacement2Id = await helpersH.liveWorkerId(app, replacement2.pid);

        for (const label of LABELS) {
          const sent = await app.signal(
            helpersH.must(roots.get(label), label),
            fc.FleetSignal,
            { amount: SIGNAL_AMOUNTS[1] },
            { matchKey: label },
          );

          assert.equal(sent.kind, "SIGNALED", `${label}: ${JSON.stringify(sent)}`);

          if (sent.kind === "SIGNALED") {
            assert.ok(sent.sent.delivery === "DELIVERED" || sent.sent.delivery === "BUFFERED", JSON.stringify(sent));
            helpersH.must(deliveries.get(label), label).push(sent.sent.delivery);
          }
        }

        await waitRecovered(url, victimPids2, `a step body of ${victimName} retried on another worker`);

        // Round 3: kill the replacement of the first killed worker.
        await waitActiveOn(app, url, replacement1, "the first replacement holding a step body");
        assert.ok(replacement1.alive(), "the replacement worker died before its kill");
        await checkBounds(app, roots);
        const replacementPids = treePids(replacement1);

        killedIds.add(replacement1Id);
        await replacement1.killTree();
        const replacement3 = workers.start(LOCATORS.mixed, { name: "mixed1r2" });
        const replacement3Id = await helpersH.liveWorkerId(app, replacement3.pid);
        const ends: [H.DurableRunRef<fc.ChurnIn, fc.ChurnOut, never>, unknown][] = [];

        for (const label of LABELS) {
          const root = helpersH.must(roots.get(label), label);
          const end = await helpers.waitForEnd(app, root, { bound: END_BOUND });

          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: { label, steps: EXPECTED_STEPS_SUM, signals: EXPECTED_SIGNALS_SUM } },
            `${label}: ${JSON.stringify(end)}`,
          );
          ends.push([root, end]);
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
        }

        await helpers.checkFreshAppReads(prog.definitions, url, ends);

        for (const label of LABELS) {
          const root = helpersH.must(roots.get(label), label);
          const events = await invariants.history(app, root);

          assert.ok(
            !events.some((entry) => entry.event.kind === "WORKFLOW_RUN_QUARANTINED_EVENT"),
            `${label}: a run of the fleet was quarantined`,
          );
          await invariants.checkSignalsOnce(
            app,
            root,
            helpersH.must(deliveries.get(label), label).map((delivery) => [delivery, invariants.SignalResolution.CONSUMED] as const),
          );
          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });

          await invariants.checkLostWakeUpsOn(app, root, killedIds, { requireLoss: false });
        }

        const allRefs = new Map<string, invariants.AnyTaskRunRef>();
        const attemptsByKey: Record<string, readonly H.AttemptFacts[]> = {};
        const expectedStarts: Record<string, number> = {};
        let lossCount = 0;

        for (const label of LABELS) {
          const root = helpersH.must(roots.get(label), label);
          const steps = (await invariants.steps(app, root)).filter((step) => step.kind === "TASK");

          assert.equal(steps.length, fc.STEPS_PER_RUN, `${label}: ${String(steps.length)}`);

          for (const step of steps) {
            assert.equal(step.state, "ENDED", JSON.stringify(step));
            assert.ok(step.state === "ENDED" && step.run.kind === "RUN", JSON.stringify(step));

            if (step.state !== "ENDED" || step.run.kind !== "RUN") {
              continue;
            }

            const made = step.run.runId as H.TaskRunId;
            const ref = prog.step.ref(made);
            const key = `${label}:${String(step.number)}`;

            allRefs.set(invariants.pairKey("step", key), ref);
            const attempts = await invariants.attempts(app, ref);
            const last = attempts.at(-1);

            assert.ok(last !== undefined && last.kind === "ENDED", `${key}: ${JSON.stringify(attempts)}`);
            // guarantee: R7
            // guarantee: L2
            assert.ok(last?.kind === "ENDED" && last.end.kind === "ATTEMPT_COMPLETED", `${key}: ${JSON.stringify(last)}`);
            let lossHere = 0;

            for (const attempt of attempts.slice(0, -1)) {
              assert.equal(attempt.kind, "ENDED", `${key}: ${JSON.stringify(attempt)}`);

              if (attempt.kind !== "ENDED") {
                continue;
              }

              assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", `${key}: ${JSON.stringify(attempt)}`);

              if (attempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
                assert.equal(attempt.end.code, "ATTEMPT_LOST_WITH_WORKER", `${key}: ${JSON.stringify(attempt)}`);
                assert.equal(attempt.end.endedBy, "RECOVERY", `${key}: ${JSON.stringify(attempt)}`);
              }

              // guarantee: D60p
              assert.ok(
                [...killedIds].some((killed) => invariants.isSameId(attempt.worker, killed)),
                `${key}: loss on worker ${attempt.worker.toText()}, not a killed worker`,
              );
              lossHere += 1;
            }

            lossCount += lossHere;
            attemptsByKey[key] = attempts;
            expectedStarts[invariants.pairKey("step", key)] = attempts.length;
            await invariants.checkOrigin(app, ref, { kind: "SENT_BY_RUN", runId: root.id, step: step.number });
          }
        }

        const allStepKeys = new Set(LABELS.flatMap((label) => Array.from({ length: fc.STEPS_PER_RUN }, (_, index) => `${label}:${String(index + 1)}`)));

        await invariants.checkEffectsOnce(url, { step: allStepKeys });
        await invariants.checkBodyStarts(url, expectedStarts);
        await invariants.checkTokensGrow(url, "step", { attemptsByKey });
        await helpers.checkAttemptsMatchLedger(app, url, allRefs);
        assert.deepEqual(await ledger.refusals(url), []);
        assert.deepEqual(await ledger.repeats(url), []);
        // guarantee: RR5
        assert.ok(lossCount >= 1, "the three killed workers lost no step attempt");
        await checkBounds(app, roots);

        for (const role of ["HOLDS_PLACE", "WAITS_FOR_PLACE"] as const) {
          const left = await app.limits.listRuns(fc.STEP_LIMIT_NAME, { role, pageSize: invariants.PAGE_SIZE });

          assert.ok(left.kind === "FOUND" && left.value.items.length === 0, `${role}: ${JSON.stringify(left)}`);
        }

        await invariants.checkNoStuckRun(app);

        for (const active of [fleet.mixed1, fleet.mixed2, fleet.isolated, fleet.shared, replacement1, replacement2, replacement3]) {
          if (active.alive()) {
            assert.equal(await active.terminate(), 0);
          }
        }

        void replacement2Id;
        void replacement3Id;
        void replacementPids;
      });
    });
  }, 480_000);
});
