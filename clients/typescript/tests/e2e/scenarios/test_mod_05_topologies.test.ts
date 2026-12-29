// Scenario MOD-05: worker topologies: isolated-only, shared-only and mixed, one after the other on one database.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { MODES, type PortedMode } from "./programs/common.ts";
import {
  HOLD_GATE,
  bodyName,
  program,
  type Done,
  type Family,
} from "./programs/topologies.ts";

const UNSERVED_ISOLATED_ROUTE = "queue default ISOLATED";
/** The subject that `ops.checkLive` gives a waiting route of the isolated class on the default queue. */

type AnyRunRef = invariants.AnyTaskRunRef | invariants.AnyWorkflowRunRef;

async function sendFamily(
  app: H.Perennial,
  family: Family,
  tag: string,
  hold: boolean,
): Promise<Record<string, AnyRunRef>> {
  const runs: Record<string, AnyRunRef> = {};
  let key = `${family.mode}-${tag}-task`;

  runs[key] = await mix.sendTask(app, family.task, { key, hold });
  key = `${family.mode}-${tag}-durable`;
  runs[key] = await helpersH.startWorkflow(app, family.durable, { key, hold });
  key = `${family.mode}-${tag}-graph`;
  runs[key] = await helpersH.startWorkflow(app, family.graph, { key, hold });

  return runs;
}

async function checkAllCompleted(
  app: H.Perennial,
  runs: Record<string, AnyRunRef>,
): Promise<[AnyRunRef, unknown][]> {
  const read: [AnyRunRef, unknown][] = [];

  for (const [key, run] of Object.entries(runs)) {
    const end = await helpersH.waitForEnd(app, run, { bound: helpersJ.DEATH_BOUND });

    // guarantee: L14
    assert.deepEqual(end, { kind: "COMPLETED", value: { key } satisfies Done }, `${key}: ${JSON.stringify(end)}`);
    read.push([run, end]);
  }

  return read;
}

function familyNames(mode: PortedMode, others: readonly Family[]): string[] {
  return [program().families[mode].task.name, ...others.map((family) => family.task.name)];
}

describe("MOD-05 worker topologies", () => {
  for (const mode of MODES) {
    test(`mod_05_each_topology_serves_the_routes_its_children_serve_and_a_mixed_worker_claims_by_mode [${mode}]`, async () => {
      await harness.withScenario(`mod05_${mode}`, async ({ url, workers }) => {
        const prog = program();
        const family = prog.families[mode];
        const others = MODES.filter((other) => other !== mode).map((other) => prog.families[other]);

        const expectedEffects: Record<string, Set<string>> = Object.fromEntries(
          MODES.map((m) => [bodyName(m), new Set<string>()]),
        );

        const outcomes: [AnyRunRef, unknown][] = [];

        await harness.openApp(prog.definitions, url, async (app) => {
          // 1. Isolated-only worker: every family completes, the shared families on isolated seats.
          let worker = workers.start("topologies_isolated_only:isolated", { name: "isolated-only" });

          await helpersH.liveWorkerId(app, worker.pid);
          // guarantee: X2
          assert.deepEqual(
            [...(await helpersJ.childrenModes(app, worker.pid))].sort(),
            ["ISOLATED"],
            "isolated-only worker children",
          );

          let runs = await sendFamily(app, family, "a", false);

          outcomes.push(...await checkAllCompleted(app, runs));

          for (const key of Object.keys(runs)) {
            helpersH.must(expectedEffects[bodyName(mode)], `missing expected effects of ${bodyName(mode)}`).add(key);
          }

          await helpersJ.stopWorker(app, worker);

          // 2. Shared-only worker: the shared family completes; the isolated family waits on a route that no live worker
          // serves.
          worker = workers.start("topologies_shared_only:isolated", { name: "shared-only" });
          await helpersH.liveWorkerId(app, worker.pid);
          // guarantee: B10
          assert.deepEqual(
            [...(await helpersJ.childrenModes(app, worker.pid))].sort(),
            ["SHARED_ASYNC"],
            "shared-only worker children",
          );

          runs = await sendFamily(app, family, "b", false);
          let waiting: Record<string, AnyRunRef> = {};

          if (mode === "shared_async") {
            outcomes.push(...await checkAllCompleted(app, runs));

            for (const key of Object.keys(runs)) {
              helpersH.must(expectedEffects[bodyName(mode)], `missing expected effects of ${bodyName(mode)}`).add(key);
            }

            const live = await app.ops.checkLive();

            const found = new Set(
              live.kind === "LIVE_CHECK_REPORT" ? [...live.problems, ...live.findings].map((problem) => problem.code) : [],
            );

            // guarantee: C4
            assert.ok(!found.has("WAITING_WORK_ON_UNSERVED_ROUTE"), JSON.stringify(live));
          } else {
            // A shared job sent after the isolated ones completes: the worker has claimed again since, and it left then.
            const control = prog.families["shared_async"];
            const controlRuns = await sendFamily(app, control, "ctl", false);

            outcomes.push(...await checkAllCompleted(app, controlRuns));

            for (const key of Object.keys(controlRuns)) {
              helpersH.must(expectedEffects[bodyName("shared_async")], "missing expected shared_async effects").add(key);
            }

            for (const [key, run] of Object.entries(runs)) {
              const waited = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));

              assert.equal(waited.kind, "STILL_OPEN", key);
            }

            const startedInB = (await ledger.bodyStarts(url, bodyName("isolated")))
              .filter((start) => start.key.includes("-b-"))
              .map((start) => start.key);

            assert.deepEqual(startedInB, [], `isolated bodies of the waiting family started: ${JSON.stringify(startedInB)}`);

            const live = await app.ops.checkLive();

            assert.equal(live.kind, "LIVE_CHECK_REPORT", JSON.stringify(live));

            if (live.kind === "LIVE_CHECK_REPORT") {
              const subjects = [...live.problems, ...live.findings]
                .filter((problem) => problem.code === "WAITING_WORK_ON_UNSERVED_ROUTE")
                .map((problem) => problem.subject.text);

              assert.ok(subjects.includes(UNSERVED_ISOLATED_ROUTE), JSON.stringify(live));
            }

            // The control runs show that the worker made claim passes while the isolated task waited.
            const taskRun = runs[`${mode}-b-task`] as invariants.AnyTaskRunRef;
            const state = await app.state(taskRun);

            // guarantee: L14
            assert.ok(
              state.kind === "FOUND"
                && state.value.state.kind === "OPEN"
                && state.value.state.code === "WAITING"
                && (await invariants.attempts(app, taskRun)).length === 0,
              `isolated task on a shared only worker: ${JSON.stringify(state)}`,
            );
            waiting = runs;
          }

          await helpersJ.stopWorker(app, worker);

          // 3. Mixed worker with one seat per mode: the waiting isolated family completes; claims fill each mode's seat.
          worker = workers.start("topologies_mixed:isolated", { name: "mixed" });
          await helpersH.liveWorkerId(app, worker.pid);
          assert.deepEqual(
            [...(await helpersJ.childrenModes(app, worker.pid))].sort(),
            ["ISOLATED", "SHARED_ASYNC"],
            "mixed worker children",
          );

          outcomes.push(...await checkAllCompleted(app, waiting));

          for (const key of Object.keys(waiting)) {
            helpersH.must(expectedEffects[bodyName(mode)], `missing expected effects of ${bodyName(mode)}`).add(key);
          }

          const held = new Map<string, invariants.AnyTaskRunRef>();

          for (let index = 0; index < 3; index += 1) {
            const key = `${mode}-held-${String(index)}`;

            held.set(key, await mix.sendTask(app, family.task, { key, hold: true }));
          }

          for (const other of others) {
            const key = `${other.mode}-held-0`;

            held.set(key, await mix.sendTask(app, other.task, { key, hold: true }));
          }

          const firstHeld = held.keys().next().value;

          assert.ok(firstHeld !== undefined, "no held task");

          if (firstHeld === undefined) {
            throw new Error("no held task");
          }

          await mix.waitBodyStarts(url, bodyName(mode), firstHeld, 1);

          for (const other of others) {
            await mix.waitBodyStarts(url, bodyName(other.mode), `${other.mode}-held-0`, 1);
          }

          // One seat of each mode, and four runs: each seat runs one body, nothing is claimed ahead, and the two extra
          // runs of `mode` wait. A claim that counted the sum of the seats would hold more of one mode.
          assert.deepEqual(
            await helpersJ.runStates(app, "RUNNING"),
            familyNames(mode, others).sort(),
            "running task runs",
          );
          assert.deepEqual(await helpersJ.runStates(app, "CLAIMED"), [], "claimed task runs");
          assert.deepEqual(
            await helpersJ.runStates(app, "WAITING"),
            [family.task.name, family.task.name],
            "waiting task runs",
          );

          await ledger.openGate(url, HOLD_GATE);

          for (const [key, run] of held) {
            const end = await helpersH.waitForEnd(app, run, { bound: helpersJ.DEATH_BOUND });

            assert.deepEqual(end, { kind: "COMPLETED", value: { key } satisfies Done }, `${key}: ${JSON.stringify(end)}`);
            outcomes.push([run, end]);
          }

          for (const key of held.keys()) {
            const bodyMode = key.split("-held-")[0] ?? "";

            helpersH.must(expectedEffects[`top_${bodyMode}`], `missing expected effects of top_${bodyMode}`).add(key);
          }

          // outcome_everywhere, effects_once, bodies_bounded, no_stuck_run
          await helpers.checkFreshAppReads(prog.definitions, url, outcomes);
          await invariants.checkEffectsOnce(url, expectedEffects);
          const counted = new Map<string, number>();

          for (const start of await ledger.bodyStarts(url)) {
            const label = `${start.body}:${start.key}`;

            counted.set(label, (counted.get(label) ?? 0) + 1);
          }

          assert.deepEqual(
            [...new Set(counted.values())],
            [1],
            `a body started more than once: ${JSON.stringify([...counted])}`,
          );
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 240_000);
  }
});

test("mod_05_a_worker_without_isolated_children_refuses_definitions_with_an_isolated_task", async () => {
  await harness.withScenario("mod05_no_isolated_seat", async ({ workers }) => {
    const worker = workers.start("topologies_shared_only_every_mode:isolated", { name: "no-isolated-seat" });
    const code = await worker.waitForExit(harness.WORKER_BOOT_BOUND_MS);
    const log = readFileSync(worker.logPath, "utf8");

    // guarantee: L14
    assert.ok(code !== 0 && log.includes("WORKER_HAS_NO_SEAT_FOR_TASK_MODE"), `refusal of the missing seat: ${String(code)}: ${worker.logTail()}`);
  });
}, 180_000);
