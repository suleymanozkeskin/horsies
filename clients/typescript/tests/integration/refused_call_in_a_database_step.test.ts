// A failed call or a failed statement of a database step leaves the step transaction able only to roll back: the rows of
// the step and the runs of its calls are stored together, or not at all, also when the body looks at the failure and goes
// on. A statement or a call that the body did not await ends before the step does, and one that starts later is refused.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  DatabaseStatementFailed,
  Definitions,
  Duration,
  Queue,
  RunDeadline,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  type CallerTransaction,
  ignore,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("step_refused_q", { priority: 50 });

/** What fails first in the body: a call that the client refuses, a call that the core refuses, or a statement. */
const FAILURES = ["CALL_REFUSED_BY_THE_CLIENT", "CALL_REFUSED_BY_THE_CORE", "STATEMENT_FAILED"] as const;

type FirstFailure = (typeof FAILURES)[number];

const StepGaveUp = defineError("STEP_GAVE_UP", h.object({ seen: h.array(h.string()) }));

const work = defineTask({
  name: "step_refused_work",
  input: h.object({ label: h.string() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const StepInput = h.object({
  first: h.enumOf(FAILURES),
  after: h.enumOf(["RETURN", "DECLARED_ERROR"]),
});

/** Makes the transaction of `tx` able only to roll back, by the failure `first`. */
async function fail(tx: CallerTransaction, first: FirstFailure): Promise<void> {
  switch (first) {
    case "CALL_REFUSED_BY_THE_CLIENT":
      // The client refuses a priority that is no whole number.
      ignore(assertKind(await tx.now.send(work, { label: "refused" }, { priority: 0.5 }), "NOT_SENT"));

      return;
    case "CALL_REFUSED_BY_THE_CORE":
      // The core refuses a priority below 1.
      ignore(assertKind(await tx.now.send(work, { label: "refused" }, { priority: 0 }), "NOT_SENT"));

      return;
    case "STATEMENT_FAILED":
      await assert.rejects(tx.connection.query("SELECT 1 / 0"));

      return;
  }
}

const record = defineDatabaseStepTask({
  name: "step_refused_record",
  input: StepInput,
  output: h.string(),
  errors: [StepGaveUp],
  timeout: Duration.seconds(5),
});

const hurried = defineDatabaseStepTask({
  name: "step_refused_hurried",
  input: h.none(),
  output: h.string(),
  timeout: Duration.seconds(5),
});

const flow = defineDurableFunction({
  name: "step_refused_flow",
  version: 1,
  input: StepInput,
  output: h.array(h.string()),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  otherTargets: [record],
});

const hurriedFlow = defineDurableFunction({
  name: "step_refused_hurried_flow",
  version: 1,
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  otherTargets: [hurried],
});

/** The end of the statement that the body of `hurried` starts after it returned. */
let lateStatement: Promise<unknown> = Promise.resolve("not started");

/** The call that the body left running. */
let hurriedSend: Promise<{ readonly kind: string }> = Promise.resolve({ kind: "NOT_STARTED" });

const DEFINITIONS = Definitions({
  tasks: [
    implement(work, async () => ok(null)),
    implement(record, async (tx, input) => {
      await tx.connection.query("INSERT INTO app_orders (id) VALUES ('before')");
      await fail(tx, input.first);

      // The body looks at the failure and goes on: neither a statement nor a call of it can be stored any more.
      const statement = await tx.connection.query("INSERT INTO app_orders (id) VALUES ('after')").then(
        () => "ran",
        () => "failed",
      );

      const later = await tx.now.send(work, { label: "later" });
      const reason = later.kind === "NOT_SENT" ? later.reason : undefined;
      const seen = [statement, later.kind, reason?.kind === "CALLER_TRANSACTION_FAILED" ? reason.cause : `${reason?.kind}`];

      return input.after === "RETURN" ? ok(seen.join(" ")) : err(StepGaveUp({ seen }));
    }),
    implement(hurried, async (tx) => {
      // No promise is awaited. The first statement and the call belong to the step, which ends after them. The second
      // statement starts when the body has ended.
      lateStatement = tx.connection
        .query("INSERT INTO app_orders (id) VALUES ('hurried')")
        .then(() => tx.connection.query("INSERT INTO app_orders (id) VALUES ('late')"))
        .then(
          () => "ran",
          (error: unknown) => (error instanceof DatabaseStatementFailed ? error.cause : error),
        );
      hurriedSend = tx.now.send(work, { label: "hurried" });

      return ok("returned");
    }),
  ],
  workflows: [
    implement(flow, async (ctx, input) => {
      const step = await ctx.runDatabaseStep(record, input);

      switch (step.kind) {
        case "STEP_GAVE_UP":
          return ok(step.seen);
        case "NOT_COMPLETED":
          return ok([step.kind, step.reason.code]);
        case "COMPLETED":
          return ok([step.kind, step.value]);
      }
    }),
    implement(hurriedFlow, async (ctx) => {
      const step = await ctx.runDatabaseStep(hurried, null);

      return ok(step.kind === "COMPLETED" ? step.value : step.kind);
    }),
  ],
});

async function withRuntime(body: (rt: TestRuntime, pg: Client) => Promise<void>): Promise<void> {
  await withTempDatabase("step_refused", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
    const pg = new Client({ connectionString: url });

    await pg.connect();

    try {
      await pg.query("CREATE TABLE app_orders (id text PRIMARY KEY)");
      await body(rt, pg);
    } finally {
      await pg.end();
      await rt.close();
    }
  });
}

/** The rows that the step stored, and the count of the runs that its calls made. */
async function storedOf(pg: Client): Promise<{ readonly rows: readonly unknown[]; readonly runs: number }> {
  const rows = await pg.query("SELECT id FROM app_orders ORDER BY id");
  const runs = await pg.query("SELECT count(*) AS n FROM perennial.perennial_task_runs WHERE workflow_run_id IS NULL");

  return { rows: rows.rows.map((row) => row.id), runs: Number(runs.rows[0]?.n) };
}

describe("a failure in the transaction of a database step", () => {
  for (const first of FAILURES) {
    test(`${first}: a later statement and a later call fail, and a declared error ends the step`, async () => {
      await withRuntime(async (rt, pg) => {
        const { run } = assertKind(await rt.app.start(flow, { first, after: "DECLARED_ERROR" }), "STARTED");

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const ended = assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

        assert.deepEqual(ended.value, ["failed", "NOT_SENT", "TRANSACTION_ALREADY_ABORTED"]);
        assert.deepEqual(await storedOf(pg), { rows: [], runs: 0 });
      });
    });

    test(`${first}: a step that returns a value ends with STEP_TRANSACTION_ABORTED, and nothing of it is stored`, async () => {
      await withRuntime(async (rt, pg) => {
        const { run } = assertKind(await rt.app.start(flow, { first, after: "RETURN" }), "STARTED");

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const ended = assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

        assert.deepEqual(ended.value, ["NOT_COMPLETED", "STEP_TRANSACTION_ABORTED"]);
        assert.deepEqual(await storedOf(pg), { rows: [], runs: 0 });
      });
    });
  }

  test("a statement and a call that the body did not await are a part of the step, and a later one is refused", async () => {
    await withRuntime(async (rt, pg) => {
      const { run } = assertKind(await rt.app.start(hurriedFlow, null), "STARTED");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      const ended = assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

      assert.equal(ended.value, "returned");
      assert.deepEqual(await storedOf(pg), { rows: ["hurried"], runs: 1 });
      assert.deepEqual(await lateStatement, { kind: "REFUSED_BY_ENGINE", code: "NO_OPEN_STEP" });
      ignore(await hurriedSend);
    });
  });
});
