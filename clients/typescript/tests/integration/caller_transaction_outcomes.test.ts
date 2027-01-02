import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { inspect } from "node:util";

import { Client } from "pg";

import {
  Definitions,
  Duration,
  PerennialDefect,
  Once,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type CallerConnection,
  type DurableRunRef,
  type TaskRunRef,
} from "../../perennial/src/index.ts";
import type { TransactionOutcome } from "../../perennial/src/sets.ts";
import { taskRunIdToUuid } from "../../perennial/src/engine/ids.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertDone } from "../support/outcomes.ts";

const DAY_KEY_WINDOW = Duration.hours(1);

const WORK = defineTask({
  name: "txv10_work",
  input: h.object({ label: h.string() }),
  output: h.object({ done: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const BROKEN = defineError("TXV10_BROKEN");

const FAILING = defineTask({
  name: "txv10_failing",
  input: h.object({ label: h.string() }),
  output: h.object({ done: h.string() }),
  errors: [BROKEN],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const PING = defineSignal({ name: "txv10_ping", payload: h.object({ note: h.string() }), bufferLimit: 8 });

const FLOW = defineDurableFunction({
  name: "txv10_flow",
  version: 1,
  input: h.object({ tag: h.string() }),
  output: h.object({ out: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  signals: [PING],
});

/** One workflow in two versions: the first one fails, so its run can be rerun. */
const REPORT_V1 = defineDurableFunction({
  name: "txv10_report",
  version: 1,
  input: h.object({ tag: h.string() }),
  output: h.object({ out: h.string() }),
  errors: [BROKEN],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
});

const REPORT_V2 = defineDurableFunction({
  name: "txv10_report",
  version: 2,
  input: h.object({ tag: h.string() }),
  output: h.object({ out: h.string() }),
  errors: [BROKEN],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(WORK, async (_attempt, input) => ok({ done: input.label })),
    implement(FAILING, async () => err(BROKEN())),
  ],
  workflows: [
    implement(FLOW, async (_ctx, input) => ok({ out: input.tag })),
    implement(REPORT_V1, async () => err(BROKEN())),
    implement(REPORT_V2, async (_ctx, input) => ok({ out: input.tag })),
  ],
});

function unwrap<T>(result: { readonly kind: string; readonly value?: T }): T {
  assert.equal(result.kind, "OK", JSON.stringify(result));

  // SAFETY: the kind is "OK", so the value is there.
  return result.value as T;
}

async function countRuns(pg: Client): Promise<{ readonly tasks: number; readonly workflows: number }> {
  const tasks = await pg.query("SELECT count(*)::int AS n FROM perennial.perennial_task_runs");
  const workflows = await pg.query("SELECT count(*)::int AS n FROM perennial.perennial_workflow_runs");

  return { tasks: Number(tasks.rows[0]?.n), workflows: Number(workflows.rows[0]?.n) };
}

async function withRuntime(
  label: string,
  body: (rt: TestRuntime, pg: Client) => Promise<void>,
): Promise<void> {
  await withTempDatabase(label, async (dbUrl) => {
    const rt = unwrap(await TestRuntime.create(DEFINITIONS, { url: dbUrl }));
    const pg = new Client({ connectionString: dbUrl });

    await pg.connect();

    try {
      await body(rt, pg);
    } finally {
      await pg.end();
      await rt.close();
    }
  });
}

/** A connection that runs a statement as it is, except the ones that `fail` names: those throw `error` instead. */
function failingConnection(
  inner: Client,
  fail: { readonly sql: string; readonly error: Error; readonly after?: boolean },
): CallerConnection {
  return {
    async query(text: string, params?: readonly unknown[]): Promise<unknown> {
      if (text === fail.sql) {
        if (fail.after === true) {
          await inner.query(text);
        }

        throw fail.error;
      }

      return inner.query(text, params === undefined ? undefined : [...params]);
    },
  };
}

function driverError(code: string): Error {
  return Object.assign(new Error(`driver failure ${code}`), { code });
}

describe("app.inTransaction (v10)", () => {
  test("COMMITTED: an unkeyed send, batch and start are written with the transaction, and a keyed call is held", async () => {
    await withRuntime("txv10_commit", async (rt, pg) => {
      let sent: TaskRunRef<unknown, unknown, unknown> | undefined;
      let heldRun: TaskRunRef<unknown, unknown, unknown> | undefined;

      const outcome = await rt.app.inTransaction(pg, async (tx) => {
        const one = await tx.now.send(WORK, { label: "one" });
        const batch = await tx.now.sendBatch(WORK, [{ input: { label: "b1" } }, { input: { label: "b2" } }]);
        const keyed = await tx.afterCommit.sendKeyed(WORK, { label: "k" }, { key: Once("txv10-k", { keep: DAY_KEY_WINDOW }) });
        const started = await tx.now.start(FLOW, { tag: "t" });

        assert.equal(one.kind, "SENT_ON_COMMIT");
        assert.equal(batch.kind, "BATCH_SENT_ON_COMMIT");
        assert.equal(keyed.kind, "SEND_HELD");
        assert.equal(started.kind, "STARTED_ON_COMMIT");

        if (keyed.kind === "SEND_HELD") {
          heldRun = keyed.run;
        }

        if (one.kind === "SENT_ON_COMMIT") {
          sent = one.run;
        }

        if (batch.kind === "BATCH_SENT_ON_COMMIT") {
          assert.equal(batch.runs.length, 2);
        }

        return "done";
      });

      assert.equal(outcome.kind, "COMMITTED");
      assert.equal(outcome.kind === "COMMITTED" ? outcome.value : undefined, "done");
      assert.notEqual(sent, undefined);

      unwrap(await rt.runUntilIdle({ maxItems: 200 }));

      const counts = await countRuns(pg);

      assert.equal(counts.tasks, 4, "one, two of the batch, the keyed send (applied after the commit)");
      assert.equal(counts.workflows, 1);

      // The pre-assigned run of a held call is the run that the apply makes.
      const held = await pg.query("SELECT 1 FROM perennial.perennial_task_runs WHERE id = $1", [taskRunIdToUuid((heldRun as TaskRunRef<unknown, unknown, unknown>).id)]);

      assert.equal(held.rowCount, 1);
    });
  });

  test("ROLLED_BACK: a failed call of the body rolls the transaction back, and the value of the body is kept", async () => {
    await withRuntime("txv10_failed_call", async (rt, pg) => {
      const outcome: TransactionOutcome<string> = await rt.app.inTransaction(pg, async (tx) => {
        assertDone(await tx.now.send(WORK, { label: "kept-out" }));
        // The input has the wrong type on purpose: the call fails with INPUT_REFUSED, nothing is written for it.
        const failed = await tx.now.send(WORK, { label: 5 } as unknown as { label: string });

        assert.equal(failed.kind, "NOT_SENT");

        return failed.kind === "NOT_SENT" ? failed.reason.code : "no failure";
      });

      assert.equal(outcome.kind, "ROLLED_BACK");
      assert.equal(outcome.kind === "ROLLED_BACK" ? outcome.value : undefined, "INPUT_REFUSED");
      assert.deepEqual(await countRuns(pg), { tasks: 0, workflows: 0 });
    });
  });

  test("ROLLED_BACK: a failed statement of the body turns the COMMIT into a rollback", async () => {
    await withRuntime("txv10_failed_sql", async (rt, pg) => {
      const outcome = await rt.app.inTransaction(pg, async (tx) => {
        assertDone(await tx.now.send(WORK, { label: "kept-out" }));

        try {
          await pg.query("SELECT * FROM table_that_does_not_exist");
        } catch {
          // The body forgets the failure: PostgreSQL still turns the COMMIT into a rollback.
        }

        return "forgot";
      });

      assert.equal(outcome.kind, "ROLLED_BACK");
      assert.deepEqual(await countRuns(pg), { tasks: 0, workflows: 0 });
    });
  });

  test("an exception of the body rolls back and is thrown again", async () => {
    await withRuntime("txv10_throws", async (rt, pg) => {
      const boom = new Error("boom");

      await assert.rejects(
        rt.app.inTransaction(pg, async (tx) => {
          assertDone(await tx.now.send(WORK, { label: "kept-out" }));

          throw boom;
        }),
        (caught: unknown) => caught === boom,
      );
      assert.deepEqual(await countRuns(pg), { tasks: 0, workflows: 0 });
    });
  });

  test("NOT_COMMITTED: BEGIN fails with a lost connection, and COMMIT fails with a serialization failure", async () => {
    await withRuntime("txv10_not_committed", async (rt, pg) => {
      const lostAtBegin = await rt.app.inTransaction(
        failingConnection(pg, { sql: "BEGIN", error: driverError("ECONNRESET") }),
        async () => "never runs",
      );

      assert.equal(lostAtBegin.kind, "NOT_COMMITTED");
      assert.equal(lostAtBegin.kind === "NOT_COMMITTED" ? lostAtBegin.reason.code : undefined, "DATABASE_CONNECTION_LOST");

      const conflictAtCommit = await rt.app.inTransaction(
        failingConnection(pg, { sql: "COMMIT", error: driverError("40001") }),
        async (tx) => {
          assertDone(await tx.now.send(WORK, { label: "kept-out" }));

          return "ran";
        },
      );

      assert.equal(conflictAtCommit.kind, "NOT_COMMITTED");
      assert.equal(
        conflictAtCommit.kind === "NOT_COMMITTED" ? conflictAtCommit.reason.code : undefined,
        "DATABASE_TRANSACTION_CONFLICT",
      );
      await pg.query("ROLLBACK");
      assert.deepEqual(await countRuns(pg), { tasks: 0, workflows: 0 });
    });
  });

  test("MAYBE_COMMITTED: the reply of COMMIT is lost after the commit; the reason names the runs of the body", async () => {
    await withRuntime("txv10_maybe", async (rt, pg) => {
      let written: TaskRunRef<unknown, unknown, unknown> | undefined;

      const outcome = await rt.app.inTransaction(
        failingConnection(pg, { sql: "COMMIT", error: driverError("ECONNRESET"), after: true }),
        async (tx) => {
          const one = await tx.now.send(WORK, { label: "one" });

          if (one.kind === "SENT_ON_COMMIT") {
            written = one.run;
          }

          return "ran";
        },
      );

      assert.equal(outcome.kind, "MAYBE_COMMITTED");

      if (outcome.kind === "MAYBE_COMMITTED") {
        assert.equal(outcome.reason.code, "OUTCOME_UNKNOWABLE");
        assert.equal(outcome.reason.retry, "RECONCILE_BY_IDS");
        assert.deepEqual(outcome.reason.runIds.map((id) => id.toText()), written === undefined ? [] : [written.id.toText()]);
        assert.equal(outcome.value, "ran");
      }

      assert.equal((await countRuns(pg)).tasks, 1, "the commit did happen");
    });
  });

  test("a failure of BEGIN that is no passing fault of the database is thrown as it is", async () => {
    await withRuntime("txv10_begin_throws", async (rt, pg) => {
      const denied = driverError("42501");

      await assert.rejects(
        rt.app.inTransaction(failingConnection(pg, { sql: "BEGIN", error: denied }), async () => "never"),
        (caught: unknown) => caught === denied,
      );
    });
  });

  test("held calls: signal, signal-or-start, keyed start batch and keyed rerun give their held outcomes; an unkeyed start batch and rerun are written with the transaction", async () => {
    await withRuntime("txv10_held", async (rt, pg) => {
      let parked: DurableRunRef<unknown, unknown, unknown> | undefined;
      let failed: TaskRunRef<unknown, unknown, unknown> | undefined;

      const setup = await rt.app.inTransaction(pg, async (tx) => {
        const started = await tx.now.start(FLOW, { tag: "target" });
        const sent = await tx.now.send(FAILING, { label: "to-rerun" });

        parked = started.kind === "STARTED_ON_COMMIT" ? started.run : undefined;
        failed = sent.kind === "SENT_ON_COMMIT" ? sent.run : undefined;

        return undefined;
      });

      assert.equal(setup.kind, "COMMITTED");
      assert.notEqual(parked, undefined);
      assert.notEqual(failed, undefined);
      unwrap(await rt.runUntilIdle({ maxItems: 200 }));

      const kinds: string[] = [];

      const outcome = await rt.app.inTransaction(pg, async (tx) => {
        const signaled = await tx.afterCommit.signal(parked as DurableRunRef<unknown, unknown, unknown>, PING, { note: "n" });
        const orStart = await tx.afterCommit.signalOrStart(FLOW, { tag: "s" }, PING, { note: "m" }, { key: Once("txv10-sos", { keep: DAY_KEY_WINDOW }) });
        const batch = await tx.now.startBatch(FLOW, [{ input: { tag: "b" } }]);

        const keyedBatch = await tx.afterCommit.startBatchKeyed(FLOW, [
          { input: { tag: "kb" }, key: Once("txv10-kb", { keep: DAY_KEY_WINDOW }) },
        ]);

        const keyedRerun = await tx.afterCommit.rerunKeyed(failed as TaskRunRef<unknown, unknown, unknown>, {
          reason: "again",
          key: Once("txv10-rr", { keep: DAY_KEY_WINDOW }),
        });

        const plainRerun = await tx.now.rerun(failed as TaskRunRef<unknown, unknown, unknown>, { reason: "once more" });

        kinds.push(signaled.kind, orStart.kind, batch.kind, keyedBatch.kind, keyedRerun.kind, plainRerun.kind);

        return kinds;
      });

      assert.equal(outcome.kind, "COMMITTED");
      assert.deepEqual(kinds, [
        "SIGNAL_HELD", "SIGNAL_OR_START_HELD", "BATCH_STARTED_ON_COMMIT", "START_BATCH_HELD", "RERUN_HELD", "RERUN_ON_COMMIT",
      ]);
    });
  });

  // A program that has version 2 makes the ref of a stored run id with version 2, and the run keeps version 1.
  for (const keyed of [false, true]) {
    test(`${keyed ? "a keyed rerun" : "a rerun"} by a ref of a newer version is a run of the version of its source`, async () => {
      await withRuntime(keyed ? "txv10_rerun_newer_keyed" : "txv10_rerun_newer", async (rt, pg) => {
        const started = await rt.app.start(REPORT_V1, { tag: "r" });

        assert.equal(started.kind, "STARTED");
        unwrap(await rt.runUntilIdle({ maxItems: 200 }));

        const source = REPORT_V2.ref(started.run.id);

        const done = await rt.app.inTransaction(pg, async (tx) =>
          keyed
            ? tx.afterCommit.rerunKeyed(source, { reason: "again", key: Once("txv10-newer", { keep: DAY_KEY_WINDOW }) })
            : tx.now.rerun(source, { reason: "again" }),
        );

        assert.equal(done.kind, "COMMITTED", inspect(done));

        const rerun = done.value;

        assert.ok(rerun.kind === "RERUN_HELD" || rerun.kind === "RERUN_ON_COMMIT", inspect(rerun));
        assert.deepEqual([rerun.run.workflowName, rerun.run.workflowVersion], ["txv10_report", 1]);
        unwrap(await rt.runUntilIdle({ maxItems: 200 }));

        const state = await rt.app.state(rerun.run);

        assert.equal(state.kind, "FOUND", inspect(state));
        assert.deepEqual([state.value.workflowName, state.value.workflowVersion], ["txv10_report", 1]);

        if (rerun.kind === "RERUN_HELD") {
          const answer = await rt.app.heldAnswer(rerun.call);

          assert.equal(answer.kind, "RERUN", inspect(answer));
          assert.equal(answer.run.id.toText(), rerun.run.id.toText());
          assert.equal(answer.run.workflowVersion, 1);
        }
      });
    });
  }

  test("a call of a transaction on an unknown app database is refused, and the transaction rolls back", async () => {
    await withRuntime("txv10_outbox_unknown", async (rt, pg) => {
      const outcome = await rt.app.inTransaction(pg, { database: "no_such_database" }, async (tx) => {
        const sent = await tx.afterCommit.send(WORK, { label: "x" });

        return sent.kind;
      });

      assert.equal(outcome.kind, "ROLLED_BACK");
      assert.equal(outcome.kind === "ROLLED_BACK" ? outcome.value : undefined, "NOT_SENT");
    });
  });

  test("a call with { database } and no body is a defect", async () => {
    await withRuntime("txv10_defect", async (rt, pg) => {
      await assert.rejects(
        // SAFETY: the missing body is the case under test; the types refuse it.
        (rt.app.inTransaction as unknown as (c: Client, o: { database: string }) => Promise<unknown>)(pg, { database: "x" }),
        (caught: unknown) => caught instanceof PerennialDefect,
      );
    });
  });
});
