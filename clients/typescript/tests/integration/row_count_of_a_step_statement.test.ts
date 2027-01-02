// `rowCount` of a statement in a database step is the `rowCount` that the driver `pg` gives for the same statement: the
// count of the command, also when it answers no row, and `null` for a command that has no count.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  Definitions,
  Duration,
  Queue,
  RunDeadline,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  h,
  implement,
  ok,
  type CallerConnection,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("step_counts_q", { priority: 50 });

/** Each statement with the `rowCount` of its answer. */
const STATEMENTS = [
  ["CREATE TABLE step_orders (id bigint, paid boolean NOT NULL DEFAULT false)", null],
  ["INSERT INTO step_orders (id) VALUES (1), (2), (3)", 3],
  ["INSERT INTO step_orders (id) VALUES (4), (5) RETURNING id", 2],
  ["UPDATE step_orders SET paid = true WHERE id <= 3", 3],
  ["/* no such order */ UPDATE step_orders SET paid = true WHERE id = 99", 0],
  ["SELECT id FROM step_orders WHERE paid", 3],
  ["SELECT id FROM step_orders WHERE id = 99", 0],
  ["SHOW server_version_num", null],
] as const;

const ROW_COUNTS = STATEMENTS.map(([, rowCount]) => rowCount);

/** The `rowCount` of the answer of each statement on `connection`, in order. */
async function rowCountsOn(connection: CallerConnection): Promise<readonly (number | null)[]> {
  const counts: (number | null)[] = [];

  for (const [text] of STATEMENTS) {
    const answer = await connection.query(text);

    assert.ok(answer !== null && typeof answer === "object" && "rowCount" in answer, `${text}: an answer with a rowCount`);

    const { rowCount } = answer;

    assert.ok(rowCount === null || typeof rowCount === "number", `${text}: rowCount is a number or null`);
    counts.push(rowCount);
  }

  return counts;
}

const countRows = defineDatabaseStepTask({
  name: "step_counts_rows",
  input: h.none(),
  output: h.json(),
  timeout: Duration.seconds(5),
});

const flow = defineDurableFunction({
  name: "step_counts_flow",
  version: 1,
  input: h.none(),
  output: h.json(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  otherTargets: [countRows],
});

const DEFINITIONS = Definitions({
  tasks: [implement(countRows, async (tx) => ok(await rowCountsOn(tx.connection)))],
  workflows: [
    implement(flow, async (ctx) => {
      const step = await ctx.runDatabaseStep(countRows, null);

      return ok(step.kind === "COMPLETED" ? step.value : step.reason.code);
    }),
  ],
});

describe("rowCount of a statement in a database step", () => {
  test("it is the rowCount that the driver gives for the same statement", async () => {
    await withTempDatabase("step_counts", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
      const pg = new Client({ connectionString: url });

      await pg.connect();

      try {
        await pg.query("BEGIN");
        assert.deepEqual(await rowCountsOn(pg), ROW_COUNTS);
        await pg.query("ROLLBACK");

        const { run } = assertKind(await rt.app.start(flow, null), "STARTED");

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const ended = assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

        assert.deepEqual(ended.value, ROW_COUNTS);
      } finally {
        await pg.end();
        await rt.close();
      }
    });
  });
});
