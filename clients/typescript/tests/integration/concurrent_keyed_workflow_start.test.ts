// Concurrent keyed starts under one key create one run, and two inputs under one key give one start and one
// KEY_CONFLICT.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";
import { Client } from "pg";

import {
  AllOf,
  Definitions,
  Duration,
  Once,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const TEST_TIMEOUT_MS = 60_000;

const STEP_TASK = defineTask({
  name: "ts_keyed_start_step",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const TWO_NODE_GRAPH = defineGraph({
  name: "ts_keyed_start_two_node",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

const DEFS = Definitions({
  tasks: [implement(STEP_TASK, async (_a, input) => ok(input.n + 1))],
  workflows: [
    implement(TWO_NODE_GRAPH, {
      checkInputs: [{ n: 1 }],
      build: (g, input) => {
        const a = g.task("a", STEP_TASK, { n: input.n });
        const b = g.task("b", STEP_TASK, { n: input.n }, { waitsFor: AllOf([a]) });

        return g.end({ output: b, completesWhen: AllOf([b]) });
      },
    }),
  ],
});

describe("concurrent keyed workflow starts", () => {
  test("concurrent keyed starts under one key give one run and with two inputs one wins and the other conflicts", async () => {
    await withTempDatabase("wf_start_race", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(DEFS, { url: dbUrl }));

      try {
        const key = Once("ts-st-race", { keep: Duration.days(1) });

        const same = await Promise.all(
          Array.from({ length: 5 }, () => rt.app.startKeyed(TWO_NODE_GRAPH, { n: 1 }, { key })),
        );

        assert.ok(same.every((s) => s.kind === "STARTED" || s.kind === "ALREADY_STARTED"), JSON.stringify(same));

        const ids = new Set(same.map((s) => (s.kind === "STARTED" || s.kind === "ALREADY_STARTED" ? s.run.id.toText() : "")));
        const createdCount = same.filter((s) => s.kind === "STARTED").length;

        assert.equal(ids.size, 1, JSON.stringify([...ids]));
        assert.equal(createdCount, 1, JSON.stringify(same));

        const raceKey = Once("ts-st-race-two", { keep: Duration.days(1) });

        const mixed = await Promise.all([
          rt.app.startKeyed(TWO_NODE_GRAPH, { n: 1 }, { key: raceKey }),
          rt.app.startKeyed(TWO_NODE_GRAPH, { n: 2 }, { key: raceKey }),
        ]);

        const kinds = mixed.map((m) => m.kind).sort();

        assert.deepEqual(kinds, ["KEY_CONFLICT", "STARTED"], JSON.stringify(mixed));

        const pg = new Client({ connectionString: dbUrl });

        await pg.connect();

        try {
          const row = await pg.query<{ c: number }>("SELECT count(*)::int AS c FROM perennial.perennial_workflow_runs");

          assert.equal(row.rows[0]?.c, 2);
        } finally {
          await pg.end();
        }
      } finally {
        await rt.close();
      }
    });
  }, TEST_TIMEOUT_MS);
});
