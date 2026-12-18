// The caller transaction used when it is not open, and a statement of the driver that fails inside it. `test.failing`
// marks a promise of the stub that 0.9.0 does not keep: bun fails it when it starts to pass. Needs the addon
// (HORSIES_NATIVE_ADDON_PATH) and the test database (HORSIES_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import {
  Definitions,
  Duration,
  TestRuntime,
  defineTask,
  h,
  implement,
  ok,
  type CallerConnection,
  type CallerTransaction,
} from "../../horsies/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const WORK = defineTask({
  name: "oldtx_work",
  input: h.object({ label: h.string() }),
  output: h.object({ done: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const DEFINITIONS = Definitions({ tasks: [implement(WORK, async (_attempt, input) => ok({ done: input.label }))] });

async function withRuntime(label: string, body: (rt: TestRuntime, pg: Client) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (dbUrl) => {
    const created = await TestRuntime.create(DEFINITIONS, { url: dbUrl });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      return;
    }

    const pg = new Client({ connectionString: dbUrl });

    await pg.connect();

    try {
      await body(created.value, pg);
    } finally {
      await pg.end();
      await created.value.close();
    }
  });
}

async function taskRunCount(pg: Client): Promise<number> {
  const counted = await pg.query("SELECT count(*)::int AS n FROM horsies.horsies_task_runs");

  return Number(counted.rows[0]?.n);
}

describe("a caller transaction that is not open", () => {
  test.failing("a call on it after the commit is NOT_SENT with CALLER_TRANSACTION_NOT_OPEN and writes nothing", async () => {
    await withRuntime("oldtx1", async (rt, pg) => {
      let leaked: CallerTransaction | undefined;

      const outcome = await rt.app.inTransaction(pg, async (tx) => {
        leaked = tx;

        return "done";
      });

      assert.equal(outcome.kind, "COMMITTED");
      assert.ok(leaked !== undefined);

      const late = await leaked.send(WORK, { label: "late" });

      assert.equal(late.kind, "NOT_SENT");
      assert.equal(late.kind === "NOT_SENT" ? late.reason.code : undefined, "CALLER_TRANSACTION_NOT_OPEN");
      assert.equal(await taskRunCount(pg), 0);
    });
  });

  test.failing("a call on it after the rollback is NOT_SENT with CALLER_TRANSACTION_NOT_OPEN and writes nothing", async () => {
    await withRuntime("oldtx2", async (rt, pg) => {
      let leaked: CallerTransaction | undefined;

      await assert.rejects(
        rt.app.inTransaction(pg, async (tx) => {
          leaked = tx;

          throw new Error("rolled back");
        }),
      );

      assert.ok(leaked !== undefined);

      const late = await leaked.send(WORK, { label: "late" });

      assert.equal(late.kind, "NOT_SENT");
      assert.equal(late.kind === "NOT_SENT" ? late.reason.code : undefined, "CALLER_TRANSACTION_NOT_OPEN");
      assert.equal(await taskRunCount(pg), 0);
    });
  });
});

describe("a statement of the driver that fails inside the transaction", () => {
  test.failing("a write that the server fails with an unclassified SQLSTATE ends the transaction as an outcome, not as a core panic", async () => {
    await withRuntime("oldtx3", async (rt, pg) => {
      const failing: CallerConnection = {
        async query(text: string, params?: readonly unknown[]): Promise<unknown> {
          if (/INSERT INTO horsies\.horsies_task_runs/u.test(text)) {
            throw Object.assign(new Error("internal error"), { code: "XX000" });
          }

          return pg.query(text, params === undefined ? undefined : [...params]);
        },
      };

      const outcome = await rt.app.inTransaction(failing, async (tx) => {
        const sent = await tx.send(WORK, { label: "never written" });

        return sent.kind;
      });

      assert.ok(outcome.kind === "ROLLED_BACK" || outcome.kind === "NOT_COMMITTED", outcome.kind);
      assert.equal(await taskRunCount(pg), 0);
    });
  });
});
