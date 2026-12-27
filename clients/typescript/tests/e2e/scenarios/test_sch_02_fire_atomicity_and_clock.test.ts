// Scenario SCH-02 (schedules): fire transaction atomicity across a worker kill, and due-fire detection by the database
// clock.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers_g from "./helpers_g.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { DAILY_EVERY, program } from "./programs/sch_fire_atomicity.ts";

const FIRE_LOCK_BOUND = H.Duration.seconds(30);
const HALF_DAY_MS = 12 * 3_600_000;
const STEP_BOUND = harness.STEP_BOUND;

async function query(url: string, sql: string, values: readonly unknown[] = []): Promise<Record<string, unknown>[]> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return (await client.query(sql, [...values])).rows as Record<string, unknown>[];
  } finally {
    await client.end();
  }
}

describe("SCH-02 fire atomicity and database-clock due detection", () => {
  test("sch_02_a_worker_killed_mid_fire_leaves_no_partial_fire_write", async () => {
    await harness.withScenario("sch02_fire_atomic", async ({ url, workers }) => {
      const prog = program("atomic");
      const first = workers.start("sch_fire_atomic:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, first.pid);
        await helpers_g.waitFires(app, "atomic_tick", 1);

        // A SHARE lock on the schedule state table stops the last write of the next fire: its run is written and not
        // committed. The row lock that the fire takes first is not in conflict with this lock.
        const blocker = new Client({ connectionString: url });

        await blocker.connect();

        try {
          await blocker.query("BEGIN");
          // The holder waits for the next fire for longer than a scenario database lets a transaction stand idle.
          await blocker.query("SET LOCAL idle_in_transaction_session_timeout = '0'");
          await blocker.query("LOCK TABLE perennial.perennial_schedule_state IN SHARE MODE");
          await harness.waitUntil(
            async () => {
              const waiting = await query(
                url,
                "SELECT l.pid FROM pg_locks l JOIN pg_class c ON c.oid = l.relation"
                  + " JOIN pg_namespace n ON n.oid = c.relnamespace"
                  + " WHERE n.nspname = 'perennial' AND c.relname = 'perennial_schedule_state'"
                  + " AND NOT l.granted AND l.mode = 'RowExclusiveLock' LIMIT 1",
              );

              return waiting.length > 0 ? true : undefined;
            },
            { bound: FIRE_LOCK_BOUND, what: "a fire blocked at its last write" },
          );

          const seen = await query(
            url,
            "SELECT (SELECT count(*) FROM perennial.perennial_task_runs)::int AS runs,"
              + " (SELECT sum(fire_count) FROM perennial.perennial_schedule_state)::int AS fires",
          );

          // guarantee: SC1
          assert.equal(seen[0]?.["runs"], seen[0]?.["fires"], `a part of the blocked fire is visible: ${JSON.stringify(seen)}`);
          await first.killTree();
        } finally {
          await blocker.query("ROLLBACK");
          await blocker.end();
        }

        const second = workers.start("sch_fire_atomic:shared_async", { name: "w2" });

        await harness.liveWorkerId(app, second.pid);
        const beforeCount = (await helpers_g.firesOf(app, "atomic_tick")).length;

        await helpers_g.waitFires(app, "atomic_tick", beforeCount + 2);
        const state = await app.schedules.state("atomic_tick");

        assert.ok(state.kind === "FOUND" && state.value.nextFireAt !== undefined, JSON.stringify(state));
        const nextFire = state.value.nextFireAt;
        const paused = await app.schedules.pause("atomic_tick", { reason: "sch02_fire: end" });

        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        const fires = await helpers_g.firesOf(app, "atomic_tick");

        // guarantee: SC1
        assert.equal(new Set(fires.map((fire) => fire.fireTime.toDate().getTime())).size, fires.length, JSON.stringify(fires));

        for (const fire of fires) {
          const ref = prog.task.ref(fire.runId as H.TaskRunId);
          const found = await app.state(ref);

          // guarantee: SC1
          assert.equal(found.kind, "FOUND", JSON.stringify({ fire, found }));
          assert.deepEqual(await app.wait(ref, { maxWait: STEP_BOUND }), { kind: "COMPLETED", value: { label: "atomic" } });
        }

        const rows = await query(url, "SELECT count(*)::int AS n FROM perennial.perennial_task_runs");

        // guarantee: SC1
        assert.equal(rows[0]?.["n"], fires.length, JSON.stringify({ rows, fires: fires.length }));
        assert.ok(nextFire.toDate().getTime() >= Math.max(...fires.map((fire) => fire.fireTime.toDate().getTime())), JSON.stringify(nextFire));
        assert.deepEqual(await ledger.repeats(url), []);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);

  test("sch_02_the_scheduler_fires_due_slots_by_the_database_clock", async () => {
    await harness.withScenario("sch02_fire_daily", async ({ url, workers }) => {
      const prog = program("daily");
      const previous = process.env["DATABASE_URL"];

      process.env["DATABASE_URL"] = url;
      const created = await H.TestRuntime.create(prog.definitions, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        throw new Error(JSON.stringify(created));
      }

      const rt = created.value;

      try {
        const app = rt.app;
        const worker = workers.start("sch_fire_daily:shared_async", { name: "w1" });

        await harness.liveWorkerId(app, worker.pid);

        const dueAt = await harness.waitUntil(
          async () => {
            const state = await app.schedules.state("daily_tick");

            return state.kind === "FOUND" ? state.value.nextFireAt : undefined;
          },
          { bound: STEP_BOUND, what: "daily_tick registered" },
        );

        assert.deepEqual(await helpers_g.firesOf(app, "daily_tick"), []);
        assert.ok(Date.now() < dueAt.toDate().getTime() - HALF_DAY_MS, JSON.stringify(dueAt));

        const advanced = await rt.clock.advance(
          H.Duration.milliseconds(harness.durationMs(DAILY_EVERY) + 60_000),
        );

        assert.equal(advanced.kind, "OK", JSON.stringify(advanced));

        let fire: H.FiredRun;

        // guarantee: SC6
        assert.ok(
          (fire = await harness.waitUntil(
            async () => (await helpers_g.firesOf(app, "daily_tick")).find((made) => made.fireTime.toDate().getTime() === dueAt.toDate().getTime()),
            { bound: H.Duration.seconds(30), what: "daily_tick fired on the database clock" },
          )),
        );

        assert.ok(Date.now() < dueAt.toDate().getTime() - HALF_DAY_MS, JSON.stringify(dueAt));
        assert.deepEqual(await app.wait(prog.task.ref(fire.runId as H.TaskRunId), { maxWait: STEP_BOUND }), {
          kind: "COMPLETED",
          value: { label: "daily" },
        });
        await invariants.checkNoStuckRun(app);
      } finally {
        await rt.close();

        if (previous === undefined) {
          delete process.env["DATABASE_URL"];
        } else {
          process.env["DATABASE_URL"] = previous;
        }
      }
    });
  }, 180_000);
});
