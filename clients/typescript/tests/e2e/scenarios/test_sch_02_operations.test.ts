// Scenario SCH-02 (schedules): two schedulers, pause and resume of a graph schedule, a fire by hand, a data schedule
// made, changed and removed, and refused schedule definitions.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpers_g from "./helpers_g.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  AUDIT_CHANGED_EVERY,
  AUDIT_FIRST_EVERY,
  NIGHTLY_CATCH_UP,
  NIGHTLY_EVERY,
  program,
} from "./programs/sched_ops.ts";

const FIRES_SEEN = 5;

/** The fires of `tick` that the two schedulers must have made before the scenario goes on. */
const PAUSE_FOR = H.Duration.milliseconds(3 * harness.durationMs(NIGHTLY_EVERY) + 1000);

/** The pause of `nightly`: more than `NIGHTLY_CATCH_UP` fire times pass, so some are skipped. */
const SETTLE = H.Duration.seconds(2);

/** Time after a pause or a removal for a fire that the scheduler had decided before the command to commit. */
const STEP_BOUND = harness.STEP_BOUND;

function countDistinctIds(ids: readonly { toText(): string }[]): number {
  const seen: { toText(): string }[] = [];

  for (const id of ids) {
    if (!seen.some((other) => invariants.isSameId(other, id))) {
      seen.push(id);
    }
  }

  return seen.length;
}

describe("SCH-02 two schedulers pause resume fire by hand and a data schedule through its life", () => {
  test("sch_02_two_schedulers_pause_resume_fire_by_hand_and_a_data_schedule_through_its_life", async () => {
    await harness.withScenario("sch02_sched_ops", async ({ url, workers }) => {
      const prog = program("shared_async");
      const locator = "sched_ops:shared_async";
      const started = [workers.start(locator, { name: "w1" }), workers.start(locator, { name: "w2" })];

      await harness.openApp(prog.definitions, url, async (app) => {
        for (const worker of started) {
          await harness.liveWorkerId(app, worker.pid);
        }

        // Two schedulers: every fire time of `tick` has one run.
        const ticks = await helpers_g.waitFires(app, "tick", FIRES_SEEN);
        const tickTimes = ticks.map((fire) => fire.fireTime.toDate().getTime());

        // guarantee: SC2
        assert.equal(new Set(tickTimes).size, ticks.length, "a fire time listed twice");
        // guarantee: SC10
        // guarantee: T05p
        assert.equal(
          countDistinctIds(ticks.map((fire) => fire.runId)),
          ticks.length,
          `one run for two fire times: ${JSON.stringify(ticks)}`,
        );

        // Pause and resume of the graph schedule: no fire while paused; after the resume, the newest catch_up fire
        // times that were missed fire once each, oldest first, and the older ones are skipped and counted.
        await helpers_g.waitFires(app, "nightly", 2);
        const paused = await app.schedules.pause("nightly", { reason: "scenario" });

        // guarantee: SC11
        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        const pausedAt = await helpers_g.passDatabaseTime(app, SETTLE, "the pause settled");
        const before = await helpers_g.firesOf(app, "nightly");
        const lastBeforeFire = before[before.length - 1];

        // guarantee: SC12
        assert.ok(lastBeforeFire !== undefined, JSON.stringify(before));
        const lastBefore = lastBeforeFire.fireTime;

        await helpers_g.passDatabaseTime(app, PAUSE_FOR, "the pause window passed");
        const during = await helpers_g.firesOf(app, "nightly");

        assert.deepEqual(
          during.map((fire) => fire.fireTime.toDate().getTime()),
          before.map((fire) => fire.fireTime.toDate().getTime()),
          "a fire while the schedule was paused",
        );
        const state = await app.schedules.state("nightly");

        // guarantee: SC3
        assert.equal(state.kind, "FOUND", JSON.stringify(state));
        // guarantee: SC4
        assert.equal(
          state.kind === "FOUND" ? state.value.state : undefined,
          "PAUSED",
          JSON.stringify(state),
        );

        // A restart of both schedulers keeps the paused state and fires nothing.
        for (const worker of started) {
          await worker.terminate();
        }

        for (const worker of [workers.start(locator, { name: "w3" }), workers.start(locator, { name: "w4" })]) {
          await harness.liveWorkerId(app, worker.pid);
        }

        const restartedAt = await helpers_g.databaseTime(app);

        await harness.waitUntil(
          async () =>
            (await helpers_g.firesOf(app, "tick")).some((fire) => fire.fireTime.toDate().getTime() > restartedAt.toDate().getTime())
              ? true
              : undefined,
          { bound: STEP_BOUND, what: "a tick fire by a restarted scheduler" },
        );
        await helpers_g.passDatabaseTime(app, H.Duration.milliseconds(3 * harness.durationMs(NIGHTLY_EVERY)), "paused across a restart");
        const restartedState = await app.schedules.state("nightly");

        // guarantee: SC11
        assert.equal(restartedState.kind === "FOUND" ? restartedState.value.state : undefined, "PAUSED", JSON.stringify(restartedState));
        // guarantee: SC11
        assert.deepEqual(
          (await helpers_g.firesOf(app, "nightly")).map((fire) => fire.fireTime.toDate().getTime()),
          before.map((fire) => fire.fireTime.toDate().getTime()),
          "a fire after restart while paused",
        );
        const resumed = await app.schedules.resume("nightly", { reason: "scenario" });

        assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));

        const after = await harness.waitUntil(
          async () => {
            const fired = (await helpers_g.firesOf(app, "nightly")).filter(
              (fire) => fire.fireTime.toDate().getTime() > lastBefore.toDate().getTime(),
            );

            return fired.length >= NIGHTLY_CATCH_UP + 1 ? fired : undefined;
          },
          { bound: STEP_BOUND, what: "the catch-up fires of nightly after the resume" },
        );

        await helpers_g.checkCatchUp(
          app,
          prog.nightlyGraph,
          after,
          lastBefore,
          NIGHTLY_EVERY,
          NIGHTLY_CATCH_UP,
          { subject: "nightly" },
        );
        assert.ok(pausedAt.toDate().getTime() >= lastBefore.toDate().getTime(), JSON.stringify({ pausedAt, lastBefore }));

        // A fire by hand: Fired once, then AlreadyFired with the same run.
        const byHand = new Date(lastBefore.toDate().getTime() - 3_600_000);

        byHand.setMilliseconds(0);
        const fired = await app.schedules.fire("tick", { fireTime: byHand, reason: "scenario" });

        assert.equal(fired.kind, "FIRED", JSON.stringify(fired));

        if (fired.kind !== "FIRED") {
          return;
        }

        const again = await app.schedules.fire("tick", { fireTime: byHand, reason: "scenario" });

        assert.equal(again.kind, "ALREADY_FIRED", JSON.stringify(again));

        if (again.kind === "ALREADY_FIRED") {
          assert.ok(invariants.isSameId(again.run.id, fired.run.id), JSON.stringify({ again, fired }));
          assert.equal(again.fireTime.toDate().getTime(), fired.fireTime.toDate().getTime(), JSON.stringify({ again, fired }));
        }

        const firedRun = fired.run;

        if (!("taskName" in firedRun)) {
          throw new Error(`the fire of the task schedule gave no task run: ${JSON.stringify(fired)}`);
        }

        assert.equal(firedRun.taskName, prog.tick.name, JSON.stringify(fired));
        const waited = await app.wait(prog.tick.ref(firedRun.id), { maxWait: STEP_BOUND });

        assert.equal(waited.kind, "COMPLETED", JSON.stringify(waited));

        const listed = (await helpers_g.firesOf(app, "tick")).filter(
          (fire) => fire.fireTime.toDate().getTime() === fired.fireTime.toDate().getTime(),
        );

        assert.equal(listed.length, 1, JSON.stringify(listed));
        assert.ok(
          listed[0] !== undefined && invariants.isSameId(listed[0].runId, fired.run.id),
          JSON.stringify(listed),
        );

        // A data schedule: made, changed (its next fire is recomputed) and removed (no more fires).
        const created = await app.schedules.create({
          name: "audit",
          target: prog.audit,
          input: { label: "audit" },
          pattern: H.SchedulePattern.interval(AUDIT_FIRST_EVERY),
          timezone: "UTC",
          catchUp: 1,
          reason: "scenario",
        });

        assert.equal(created.kind, "SCHEDULE_CREATED", JSON.stringify(created));

        const createdAgain = await app.schedules.create({
          name: "audit",
          target: prog.audit,
          input: { label: "audit" },
          pattern: H.SchedulePattern.interval(AUDIT_FIRST_EVERY),
          timezone: "UTC",
          catchUp: 1,
          reason: "scenario",
        });

        assert.equal(createdAgain.kind, "SCHEDULE_ALREADY_CREATED", JSON.stringify(createdAgain));

        const taken = await app.schedules.create({
          name: "audit",
          target: prog.audit,
          input: { label: "other" },
          pattern: H.SchedulePattern.interval(AUDIT_FIRST_EVERY),
          timezone: "UTC",
          catchUp: 1,
          reason: "scenario",
        });

        assert.equal(taken.kind, "SCHEDULE_NAME_TAKEN", JSON.stringify(taken));

        const codeName = await app.schedules.create({
          name: "tick",
          target: prog.audit,
          input: { label: "audit" },
          pattern: H.SchedulePattern.interval(AUDIT_FIRST_EVERY),
          timezone: "UTC",
          catchUp: 1,
          reason: "scenario",
        });

        assert.equal(codeName.kind, "SCHEDULE_NAME_TAKEN", JSON.stringify(codeName));

        const zero = await app.schedules.create({
          name: "zero",
          target: prog.audit,
          input: { label: "zero" },
          pattern: H.SchedulePattern.interval(H.Duration.seconds(0)),
          timezone: "UTC",
          catchUp: 1,
          reason: "scenario",
        });

        assert.equal(zero.kind, "SCHEDULE_NOT_CREATED", JSON.stringify(zero));
        await helpers_g.waitFires(app, "audit", 2);

        const changed = await app.schedules.change({
          name: "audit",
          target: prog.audit,
          input: { label: "audit" },
          pattern: H.SchedulePattern.interval(AUDIT_CHANGED_EVERY),
          timezone: "UTC",
          catchUp: 1,
          reason: "scenario",
        });

        assert.equal(changed.kind, "APPLIED", JSON.stringify(changed));
        const changedAt = await helpers_g.databaseTime(app);
        const auditState = await app.schedules.state("audit");

        assert.equal(auditState.kind, "FOUND", JSON.stringify(auditState));

        if (auditState.kind === "FOUND") {
          const nextFireAt = auditState.value.nextFireAt;

          assert.notEqual(nextFireAt, undefined, JSON.stringify(auditState.value));
          assert.ok(
            nextFireAt !== undefined
              && nextFireAt.toDate().getTime() >= changedAt.toDate().getTime() + harness.durationMs(AUDIT_CHANGED_EVERY) - harness.durationMs(SETTLE),
            JSON.stringify(auditState.value),
          );
          assert.ok(
            nextFireAt !== undefined
              && nextFireAt.toDate().getTime() <= changedAt.toDate().getTime() + harness.durationMs(AUDIT_CHANGED_EVERY) + harness.durationMs(STEP_BOUND),
            JSON.stringify(auditState.value),
          );
        }

        await helpers_g.passDatabaseTime(app, SETTLE, "the change settled");
        const auditFiresAfterChange = (await helpers_g.firesOf(app, "audit")).length;
        const auditFires = await helpers_g.firesOf(app, "audit");
        const removed = await app.schedules.remove("audit", { reason: "scenario" });

        assert.equal(removed.kind, "APPLIED", JSON.stringify(removed));
        const gone = await app.schedules.state("audit");

        assert.equal(gone.kind, "NOT_READ", JSON.stringify(gone));

        if (gone.kind === "NOT_READ") {
          assert.equal(
            (gone.reason as { readonly kind?: string }).kind,
            "SCHEDULE_WAS_REMOVED",
            JSON.stringify(gone),
          );
        }

        // Stop the code schedules, let the open runs end, and compare the runs with the fires.
        for (const name of ["tick", "nightly"]) {
          const stopped = await app.schedules.pause(name, { reason: "scenario end" });

          assert.equal(stopped.kind, "APPLIED", JSON.stringify(stopped));
        }

        await helpers_g.passDatabaseTime(app, SETTLE, "the schedules stopped");
        await harness.waitUntil(
          async () => {
            const live = await app.ops.listRuns(H.RunFilter.openTaskRuns({ states: ["CLAIMED", "RUNNING", "CANCELLING"] }), { pageSize: invariants.PAGE_SIZE });

            assert.equal(live.kind, "FOUND", JSON.stringify(live));

            const openWorkflows = await app.ops.listRuns(
              H.RunFilter.openWorkflowRuns({ states: ["ACTIVE"] }),
              { pageSize: invariants.PAGE_SIZE },
            );

            assert.equal(openWorkflows.kind, "FOUND", JSON.stringify(openWorkflows));

            const waiting = await app.ops.listRuns(
              H.RunFilter.openTaskRuns({ states: ["WAITING"] }),
              { pageSize: invariants.PAGE_SIZE },
            );

            assert.equal(waiting.kind, "FOUND", JSON.stringify(waiting));

            if (live.kind !== "FOUND" || openWorkflows.kind !== "FOUND" || waiting.kind !== "FOUND") {
              return undefined;
            }

            return live.value.items.length === 0
              && openWorkflows.value.items.length === 0
              && waiting.value.items.length === 0
              ? true
              : undefined;
          },
          { bound: STEP_BOUND, what: "the fired runs ended" },
        );
        const tickFires = await helpers_g.firesOf(app, "tick");
        const nightlyFires = await helpers_g.firesOf(app, "nightly");
        // Every fire of every schedule is listed once with its run, and every fired run ended COMPLETED with the
        // ScheduledFire origin of its fire time, on every end surface and on a fresh app.
        const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [];

        const scheduleFires: readonly (readonly [string, readonly H.FiredRun[]])[] = [
          ["tick", tickFires],
          ["nightly", nightlyFires],
          ["audit", auditFires],
        ];

        for (const [name, fires] of scheduleFires) {
          assert.equal(
            new Set(fires.map((fire) => fire.fireTime.toDate().getTime())).size,
            fires.length,
            `${name}: a fire time listed twice`,
          );
          assert.equal(
            countDistinctIds(fires.map((fire) => fire.runId)),
            fires.length,
            `${name}: one run for two fire times: ${JSON.stringify(fires)}`,
          );

          for (const fire of fires) {
            if (name === "tick") {
              const ref = prog.tick.ref(fire.runId as H.TaskRunId);

              await invariants.checkOrigin(app, ref, {
                kind: "SCHEDULED_FIRE",
                schedule: name,
                fireTime: fire.fireTime,
              });
              const expected = { kind: "COMPLETED", value: { label: name } };
              const waited = await invariants.waitWorkflow(app, ref, H.Duration.microseconds(0));

              assert.deepEqual(waited, expected, JSON.stringify({ fire, expected }));
              const state = await app.state(ref);

              assert.equal(state.kind, "FOUND", JSON.stringify(state));

              if (state.kind === "FOUND") {
                assert.ok(
                  state.value.state.kind === "ENDED" && state.value.state.end === "COMPLETED",
                  JSON.stringify({ fire, state }),
                );
                // guarantee: SC11
                assert.ok(state.value.sentAt.toDate().getTime() >= fire.fireTime.toDate().getTime(), JSON.stringify({ fire, state }));
              }

              freshReads.push([ref, expected]);
            } else if (name === "nightly") {
              const ref = prog.nightlyGraph.ref(fire.runId as H.WorkflowRunId);
              const made = await app.state(ref);

              // guarantee: SC11
              assert.ok(made.kind === "FOUND" && made.value.startedAt.toDate().getTime() >= fire.fireTime.toDate().getTime(), JSON.stringify({ fire, made }));
              const expected = { kind: "COMPLETED", value: { label: name } };

              await invariants.checkOrigin(app, ref, {
                kind: "SCHEDULED_FIRE",
                schedule: name,
                fireTime: fire.fireTime,
              });
              await invariants.checkWorkflowEnd(app, ref, "COMPLETED", expected);
              freshReads.push([ref, expected]);
            } else {
              const ref = prog.audit.ref(fire.runId as H.WorkflowRunId);
              const expected = { kind: "COMPLETED", value: { label: name } };

              await invariants.checkOrigin(app, ref, {
                kind: "SCHEDULED_FIRE",
                schedule: name,
                fireTime: fire.fireTime,
              });
              await invariants.checkWorkflowEnd(app, ref, "COMPLETED", expected);
              freshReads.push([ref, expected]);
            }
          }
        }

        await helpers.checkFreshAppReads(prog.definitions, url, freshReads);

        const auditEffects = new Set(
          (await ledger.effects(url)).filter((effect) => effect.effect === "audit").map((effect) => effect.key),
        );

        assert.equal(auditEffects.size, auditFiresAfterChange, JSON.stringify([...auditEffects]));

        const expected: Record<string, Set<string>> = {
          tick: new Set(tickFires.map((fire) => helpers_g.datetimeKey(fire.fireTime))),
          nightly: new Set(nightlyFires.map((fire) => helpers_g.datetimeKey(fire.fireTime))),
          audit: new Set([...auditEffects].map((key) => helpers_g.datetimeKey(new Date(key)))),
        };

        const applied = new Map<string, Set<string>>();

        for (const effect of await ledger.effects(url)) {
          const keys = applied.get(effect.effect) ?? new Set<string>();

          keys.add(helpers_g.datetimeKey(new Date(effect.key)));
          applied.set(effect.effect, keys);
        }

        assert.deepEqual(
          [...applied.keys()].sort(),
          Object.keys(expected).sort(),
          JSON.stringify(Object.fromEntries(applied)),
        );

        for (const [effect, expectedKeys] of Object.entries(expected)) {
          assert.deepEqual(
            [...(applied.get(effect) ?? new Set<string>())].sort(),
            [...expectedKeys].sort(),
            JSON.stringify({ effect, applied: [...(applied.get(effect) ?? new Set<string>())], expected: [...expectedKeys] }),
          );
        }

        assert.deepEqual(await ledger.repeats(url), [], "a fire time made two runs");
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 240_000);
});
