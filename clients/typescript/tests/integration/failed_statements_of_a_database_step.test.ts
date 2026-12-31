// A failed statement of a database step rejects with `DatabaseStatementFailed`, whose `cause` is one of three kinds. A
// function that returns nothing answers `null`.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  DatabaseStatementFailed,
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
  type StatementFailureCause,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("failed_statements_q", { priority: 50 });

/** The cause of each failed statement, in order. */
const causes: StatementFailureCause[] = [];

/** The statements that the body of the step runs. */
let statements: readonly (readonly [text: string, params: readonly unknown[]])[] = [];

const step = defineDatabaseStepTask({
  name: "failed_statements_step",
  input: h.none(),
  output: h.json(),
  timeout: Duration.seconds(10),
});

/** The step whose body runs its statement after the timeout of the step. */
const lateStep = defineDatabaseStepTask({
  name: "failed_statements_late_step",
  input: h.none(),
  output: h.json(),
  timeout: Duration.seconds(1),
});

/** Which step the flow runs. */
let runs: "STATEMENTS" | "LATE" = "STATEMENTS";

const flow = defineDurableFunction({
  name: "failed_statements_flow",
  version: 1,
  input: h.none(),
  output: h.json(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  otherTargets: [step, lateStep],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(step, async (tx) => {
      // A body that already met a failure in an earlier run of the step does nothing.
      if (causes.length > 0) {
        return ok("ran again");
      }

      const answers: unknown[] = [];

      for (const [text, params] of statements) {
        try {
          const { rows, rowCount } = await tx.connection.query(text, params);

          answers.push({ rows, rowCount });
        } catch (error) {
          assert.ok(error instanceof DatabaseStatementFailed, String(error));
          causes.push(error.cause);
        }
      }

      return ok(JSON.stringify(answers));
    }),
    implement(lateStep, async (tx) => {
      await new Promise((resolve) => setTimeout(resolve, 1_500));

      try {
        await tx.connection.query("SELECT 1", []);
      } catch (error) {
        assert.ok(error instanceof DatabaseStatementFailed, String(error));
        causes.push(error.cause);
      }

      return ok("ran late");
    }),
  ],
  workflows: [
    implement(flow, async (ctx) => {
      const end = runs === "LATE" ? await ctx.runDatabaseStep(lateStep, null) : await ctx.runDatabaseStep(step, null);

      return ok(end.kind === "COMPLETED" ? end.value : end.reason.code);
    }),
  ],
});

/** Runs the step with `texts` and answers how it ended: its value, or the code of its failure. */
async function stepEnd(texts: typeof statements, which: typeof runs = "STATEMENTS"): Promise<unknown> {
  causes.length = 0;
  statements = texts;
  runs = which;

  return withTempDatabase("failed_statements", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      const { run } = assertKind(await rt.app.start(flow, null), "STARTED");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      return assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED").value;
    } finally {
      await rt.close();
    }
  });
}

describe("a failed statement of a database step", () => {
  test("that the database refuses has its SQLSTATE, and a later one is not sent", async () => {
    const end = await stepEnd([["SELECT 1 / 0", []], ["SELECT 1", []]]);

    assert.deepEqual(causes, [
      { kind: "REFUSED_BY_DATABASE", sqlstate: "22012" },
      { kind: "REFUSED_BY_ENGINE", code: "TRANSACTION_ABORTED" },
    ]);
    assert.equal(end, "STEP_TRANSACTION_ABORTED");
  });

  test("that Perennial refuses has the code of the rule", async () => {
    const cycle: Record<string, unknown> = {};

    cycle["self"] = cycle;

    const end = await stepEnd([
      ["COMMIT", []],
      ["SELECT 1.5::numeric", []],
      ["SELECT $1::float8", [Number.NaN]],
      ["SELECT $1::timestamptz", [new Date(Number.NaN)]],
      ["SELECT $1::jsonb", [cycle]],
      ["SELECT $1::text", [Symbol("s")]],
    ]);

    assert.deepEqual(causes, [
      { kind: "REFUSED_BY_ENGINE", code: "TRANSACTION_CONTROL" },
      { kind: "REFUSED_BY_ENGINE", code: "COLUMN_TYPE_NOT_SUPPORTED" },
      { kind: "REFUSED_BY_ENGINE", code: "PARAMETER_REFUSED" },
      { kind: "REFUSED_BY_ENGINE", code: "PARAMETER_REFUSED" },
      { kind: "REFUSED_BY_ENGINE", code: "PARAMETER_REFUSED" },
      { kind: "REFUSED_BY_ENGINE", code: "PARAMETER_REFUSED" },
    ]);
    assert.equal(end, "[]");
  });

  test("that comes after the timeout of the step names the timeout", async () => {
    const end = await stepEnd([], "LATE");

    assert.deepEqual(causes, [{ kind: "REFUSED_BY_ENGINE", code: "STEP_TIMEOUT_PASSED" }]);
    assert.equal(end, "TASK_TIMEOUT");
  });

  test("whose connection is lost commits nothing, and the next wake-up runs the body again", async () => {
    // The step has no retry policy, and its value is that of the second run.
    const end = await stepEnd([["SELECT pg_terminate_backend(pg_backend_pid())", []]]);

    assert.deepEqual(causes, [{ kind: "CONNECTION_LOST" }]);
    assert.equal(end, "ran again");
  });
});

describe("a statement that calls a function with no result", () => {
  test("answers null", async () => {
    const end = await stepEnd([["SELECT pg_notify($1, 'x')", ["failed_statements"]]]);

    assert.deepEqual(causes, []);
    assert.equal(end, JSON.stringify([{ rows: [[null]], rowCount: 1 }]));
  });
});
