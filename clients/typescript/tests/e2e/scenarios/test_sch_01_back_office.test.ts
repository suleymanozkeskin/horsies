// Scenario SCH-01 (schedules): one scheduler fires a graph, a durable function and a limited durable flow; catch-up
// after downtime; a refused fire; an end hook that starts a durable function.
//
// `limits.listRuns` reads the held `quota_check` workflow run (regression test of the limits read:
// `test_ts_bug_limits_list_runs_workflow_summary.test.ts`).

import assert from "node:assert/strict";
import { Instant } from "../../../perennial/src/engine/value_kinds.ts";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpers_g from "./helpers_g.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  EVERY,
  QUOTA_LIMIT_NAME,
  ROLLUP_QUEUE,
  SYNC_CATCH_UP,
  program,
  rollupBuildPids,
} from "./programs/back_office.ts";

const FIRES_BEFORE_DOWNTIME = 3;
const DOWNTIME = H.Duration.milliseconds(4 * harness.durationMs(EVERY) + 1000);

/** The scheduler is down for more than `SYNC_CATCH_UP` fire times, so some are skipped. */
const SCHEDULES = ["rollup", "sync", "quota"] as const;

const ALLOWED_REFUSALS: Readonly<Record<(typeof SCHEDULES)[number], ReadonlySet<string>>> = {
  rollup: new Set(["ID_RANGE_CLOSED"]),
  sync: new Set(["ID_RANGE_CLOSED"]),
  quota: new Set(["ID_RANGE_CLOSED", "RUN_LIMIT_FULL"]),
};

/** The refusals that a schedule may have: the fire times met before the worker opened the id range of the new database,
 * and for the limited `quota` the fire times that met the one open run. */
const STEP_BOUND = harness.STEP_BOUND;

async function waitRunsEnded(app: H.Perennial): Promise<void> {
  await harness.waitUntil(
    async () => {
      const found = await app.ops.listRuns(H.RunFilter.openWorkflowRuns({ states: ["ACTIVE", "ENDING"] }), {
        pageSize: invariants.PAGE_SIZE,
      });

      // guarantee: T05p
      assert.equal(found.kind, "FOUND", JSON.stringify(found));

      if (found.kind === "FOUND" && found.value.items.length > 0) {
        return undefined;
      }

      const live = await app.ops.listRuns(H.RunFilter.openTaskRuns({ states: ["CLAIMED", "RUNNING", "CANCELLING"] }), { pageSize: invariants.PAGE_SIZE });

      // guarantee: T06p
      assert.equal(live.kind, "FOUND", JSON.stringify(live));

      const waiting = await app.ops.listRuns(H.RunFilter.openTaskRuns({ states: ["WAITING"] }), {
        pageSize: invariants.PAGE_SIZE,
      });

      // guarantee: T07p
      assert.equal(waiting.kind, "FOUND", JSON.stringify(waiting));

      if (live.kind !== "FOUND" || waiting.kind !== "FOUND") {
        return undefined;
      }

      return live.value.items.length === 0 && waiting.value.items.length === 0 ? true : undefined;
    },
    { bound: STEP_BOUND, what: "the fired runs and the hook runs ended" },
  );
}

describe("SCH-01 a scheduler fires a graph a durable and a limited flow with catch-up a refusal and an end hook", () => {
  test("sch_01_a_scheduler_fires_a_graph_a_durable_and_a_limited_flow_with_catch_up_a_refusal_and_an_end_hook", async () => {
    await harness.withScenario("sch01_back_office", async ({ url, workers }) => {
      const prog = program("shared_async");
      const locator = "back_office:shared_async";
      const first = workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, first.pid);

        // The scheduler fires a graph, a durable function and a limited durable flow every 2 s.
        for (const name of SCHEDULES) {
          await helpers_g.waitFires(app, name, FIRES_BEFORE_DOWNTIME, { allowed: ALLOWED_REFUSALS[name] });
        }

        // The scheduler is down: the newest SYNC_CATCH_UP missed fire times of `sync` fire once each, oldest first;
        // the older ones are skipped and counted.
        const syncBefore = await helpers_g.firesOf(app, "sync");
        const syncFirst = syncBefore[0];

        // guarantee: T08p
        assert.ok(syncFirst !== undefined, JSON.stringify(syncBefore));
        void (await first.terminate());
        const downSince = await helpers_g.databaseTime(app);
        const lastBefore = new Date(Math.max(...syncBefore.map((fire) => fire.fireTime.toDate().getTime())));

        await helpers_g.passDatabaseTime(app, DOWNTIME, "the scheduler stayed down");
        const second = workers.start(locator, { name: "w2" });

        await harness.liveWorkerId(app, second.pid);

        const after = await harness.waitUntil(
          async () => {
            const fired = (await helpers_g.firesOf(app, "sync")).filter(
              (fire) => fire.fireTime.toDate().getTime() > lastBefore.getTime(),
            );

            return fired.length >= SYNC_CATCH_UP + 1 ? fired : undefined;
          },
          { bound: STEP_BOUND, what: "the catch-up fires of sync after the restart" },
        );

        await helpers_g.checkCatchUp(
          app,
          prog.syncAccounts,
          after,
          Instant.fromDate(lastBefore),
          EVERY,
          SYNC_CATCH_UP,
          { subject: "sync" },
        );
        // guarantee: SC9
        assert.ok(downSince.toDate().getTime() >= syncFirst.fireTime.toDate().getTime(), JSON.stringify({ downSince, syncFirst }));

        // A long quota_check holds the only place: the next fire of `quota` is refused and stays refused.
        const holderStart = await helpers_g.databaseTime(app);

        const held = await harness.waitUntil(
          async () => {
            const started = await harness.whenRangeOpen(() =>
              app.start(prog.quotaCheck, { label: "holder", hold: true })
            );

            if (started.kind === "STARTED") {
              return started;
            }

            if (started.kind === "NOT_STARTED" && (started.reason as { readonly kind?: string }).kind === "RUN_LIMIT_FULL") {
              return undefined;
            }

            // guarantee: D20p
            assert.fail(`the holder start gave ${JSON.stringify(started)}`);
          },
          { bound: STEP_BOUND, what: "the holder taking the only quota place" },
        );

        const refusal = await harness.waitUntil(
          async () => {
            for (const entry of await helpers_g.historyOf(app, "quota")) {
              if (
                entry.kind === "FIRE_REFUSED"
                && entry.code === "RUN_LIMIT_FULL"
                && entry.fireTime.toDate().getTime() > holderStart.toDate().getTime()
              ) {
                return entry;
              }
            }

            return undefined;
          },
          { bound: STEP_BOUND, what: "a refused fire of quota" },
        );

        const places = await app.limits.listRuns(QUOTA_LIMIT_NAME, {
          role: "HOLDS_PLACE",
          pageSize: invariants.PAGE_SIZE,
        });

        // guarantee: R27p
        assert.equal(places.kind, "FOUND", JSON.stringify(places));

        if (places.kind === "FOUND") {
          invariants.assertSameIds(
            places.value.items.map((item) => item.runId),
            [held.run.id],
            "quota places held",
          );
        }

        await ledger.openGate(url, "quota_hold");
        const holderEnd = await app.wait(held.run, { maxWait: STEP_BOUND });

        // guarantee: SC8
        assert.deepEqual(holderEnd, { kind: "COMPLETED", value: { label: "holder" } }, JSON.stringify(holderEnd));

        const quotaFired = (await helpers_g.historyOf(app, "quota")).filter(
          (entry) => entry.kind === "FIRED_RUN",
        ).length;

        await helpers_g.waitFires(app, "quota", quotaFired + 2, { allowed: ALLOWED_REFUSALS["quota"] ?? new Set() });

        const sameTime = (await helpers_g.historyOf(app, "quota")).filter(
          (entry) => entry.fireTime.toDate().getTime() === refusal.fireTime.toDate().getTime(),
        );

        // guarantee: E18p
        assert.equal(sameTime.length, 1, JSON.stringify(sameTime));
        assert.equal(sameTime[0]?.kind, "FIRE_REFUSED", JSON.stringify(sameTime));

        // The scheduler fires `rollup` while no worker can take its wake-up: the run is committed and its graph is not
        // built. A worker builds it after the queue resumes.
        const pausedRollup = await app.queues.pause(ROLLUP_QUEUE.name, { reason: "sch01: no worker builds the rollup graph" });

        assert.equal(pausedRollup.kind, "APPLIED", JSON.stringify(pausedRollup));
        const pausedAt = await helpers_g.databaseTime(app);

        const unbuiltFire = await harness.waitUntil(
          async () => (await helpers_g.firesOf(app, "rollup")).find((fire) => fire.fireTime.toDate().getTime() > pausedAt.toDate().getTime()),
          { bound: STEP_BOUND, what: "a rollup fire while its queue is paused" },
        );

        const unbuiltRef = prog.dailyRollup.ref(unbuiltFire.runId as H.WorkflowRunId);
        const buildsWhilePaused = rollupBuildPids(url).length;
        const unbuiltStep = await app.step(unbuiltRef, "roll", prog.rollupNode);

        // guarantee: T06p
        assert.ok(unbuiltStep.kind === "NOT_READ" && unbuiltStep.reason.kind === "GRAPH_NOT_BUILT_YET", JSON.stringify(unbuiltStep));
        const resumedRollup = await app.queues.resume(ROLLUP_QUEUE.name, { reason: "sch01: a worker builds the rollup graph" });

        assert.equal(resumedRollup.kind, "APPLIED", JSON.stringify(resumedRollup));
        assert.deepEqual(await app.wait(unbuiltRef, { maxWait: STEP_BOUND }), { kind: "COMPLETED", value: { label: "rollup" } });
        // guarantee: T06p
        assert.ok(rollupBuildPids(url).length > buildsWhilePaused, `builds: ${String(buildsWhilePaused)}`);

        // Stop the schedules, let the runs end, and compare fires, effects, origins and hooks.
        for (const name of SCHEDULES) {
          const stopped = await app.schedules.pause(name, { reason: "scenario end" });

          assert.equal(stopped.kind, "APPLIED", JSON.stringify(stopped));
        }

        await helpers_g.passDatabaseTime(app, H.Duration.seconds(2), "the schedules stopped");
        await waitRunsEnded(app);
        const fired: Record<string, H.FiredRun[]> = {};

        for (const name of SCHEDULES) {
          fired[name] = await helpers_g.firesOf(app, name, { allowed: ALLOWED_REFUSALS[name] ?? new Set() });
        }

        const applied = new Map<string, Set<string>>();

        for (const effect of await ledger.effects(url)) {
          const key = effect.effect === "report"
            ? effect.key
            : effect.key === "hand"
              ? effect.key
              : helpers_g.datetimeKey(new Date(effect.key));

          const keys = applied.get(effect.effect) ?? new Set<string>();

          keys.add(key);
          applied.set(effect.effect, keys);
        }

        for (const name of SCHEDULES) {
          const expected = new Set((fired[name] ?? []).map((fire) => helpers_g.datetimeKey(fire.fireTime)));

          if (name === "quota") {
            expected.add("hand");
          }

          const actual = applied.get(name) ?? new Set<string>();

          assert.deepEqual(
            [...actual].sort(),
            [...expected].sort(),
            JSON.stringify({ name, applied: [...actual], expected: [...expected] }),
          );
        }

        assert.deepEqual(await ledger.repeats(url), [], "a fire time made two runs");

        // lineage and outcome_everywhere for each fired run: its schedule fire time as origin, and its exact
        // completed value through wait, state, end event and feed.
        const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [
          [held.run, { kind: "COMPLETED", value: { label: "holder" } }],
        ];

        for (const [name, target] of [
          ["rollup", prog.dailyRollup],
          ["sync", prog.syncAccounts],
          ["quota", prog.quotaCheck],
        ] as const) {
          for (const fire of fired[name] ?? []) {
            const ref = target.ref(fire.runId as H.WorkflowRunId);

            await invariants.checkOrigin(app, ref, {
              kind: "SCHEDULED_FIRE",
              schedule: name,
              fireTime: fire.fireTime,
            });
            const expected = { kind: "COMPLETED", value: { label: name } };

            await invariants.checkWorkflowEnd(app, ref, "COMPLETED", expected);
            freshReads.push([ref, expected]);
          }
        }

        const endedQuotaMap = new Map<string, H.WorkflowRunId>();

        for (const fire of fired["quota"] ?? []) {
          endedQuotaMap.set(fire.runId.toText(), fire.runId as H.WorkflowRunId);
        }

        endedQuotaMap.set(held.run.id.toText(), held.run.id);
        const endedQuotaRuns = new Set(endedQuotaMap.keys());

        const reportKeys = [...(applied.get("report") ?? new Set<string>())].sort();

        assert.deepEqual(reportKeys, [...endedQuotaRuns].sort(), JSON.stringify({ reportKeys, endedQuotaRuns }));

        const hooks = await invariants.everyWorkflowRun(app, prog.quotaReport);

        assert.equal(hooks.kind, "FOUND", JSON.stringify(hooks));

        if (hooks.kind === "FOUND") {
          assert.equal(
            hooks.value.items.length,
            endedQuotaRuns.size,
            JSON.stringify({ hooks: hooks.value.items.length, endedQuotaRuns: endedQuotaRuns.size }),
          );
          const origins = new Set<string>();

          for (const item of hooks.value.items) {
            const ref = prog.quotaReport.ref(item.runId as H.WorkflowRunId);
            const state = await app.state(ref);

            assert.equal(state.kind, "FOUND", JSON.stringify(state));

            if (state.kind === "FOUND") {
              const origin = state.value.origin;

              assert.equal(origin.kind, "END_HOOK_OF", JSON.stringify(state.value.origin));

              if (origin.kind !== "END_HOOK_OF") {
                throw new Error(`hook run origin is ${JSON.stringify(origin)}`);
              }

              const runId = origin.runId.toText();

              assert.ok(endedQuotaMap.has(runId), JSON.stringify(origin));
              const wantedRun = endedQuotaMap.get(runId);

              assert.ok(wantedRun !== undefined, `no ended quota run ${runId}`);
              assert.ok(
                origin.step === undefined && invariants.isSameId(origin.runId, wantedRun),
                JSON.stringify(origin),
              );
              origins.add(runId);
              const hookEnd = await app.wait(ref, { maxWait: STEP_BOUND });

              assert.deepEqual(
                hookEnd,
                { kind: "COMPLETED", value: { label: runId } },
                `${runId}: ${JSON.stringify(hookEnd)}`,
              );
              await invariants.checkWorkflowEnd(app, ref, "COMPLETED", hookEnd);
              freshReads.push([ref, hookEnd]);
            }
          }

          assert.deepEqual([...origins].sort(), [...endedQuotaRuns].sort(), JSON.stringify({ origins, endedQuotaRuns }));
        }

        await helpers.checkFreshAppReads(prog.definitions, url, freshReads);
        // Every rollup graph build ran in a worker child process, never in the scheduler parent process.
        const buildPids = rollupBuildPids(url);
        const childPids = new Set(second.descendants());

        assert.ok(buildPids.length >= (fired["rollup"] ?? []).length, JSON.stringify(buildPids));

        for (const buildPid of buildPids) {
          // guarantee: T06p
          assert.ok(buildPid !== first.pid && buildPid !== second.pid, JSON.stringify({ buildPid, first: first.pid, second: second.pid }));
        }

        assert.ok(buildPids.some((pid) => childPids.has(pid)), JSON.stringify({ buildPids, childPids: [...childPids] }));

        await invariants.checkNoStuckRun(app);
      });
    });
  }, 240_000);
});
