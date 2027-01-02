// The end of a caller transaction: what the app does with a call that the body left running, with a call that the client
// refuses itself, with a COMMIT whose reply the driver did not give, with a driver that tells no command tag, with a pool in
// place of one connection, and with a connection that already has an open transaction.

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

import { Client, Pool } from "pg";

import {
  Definitions,
  Duration,
  PerennialDefect,
  Queue,
  TestRuntime,
  defineTask,
  h,
  implement,
  ok,
  type CallerConnection,
  ignore,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const work = defineTask({
  name: "tx_end_work",
  input: h.object({ label: h.string() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: Queue("tx_end_q", { priority: 50 }),
});

const DEFINITIONS = Definitions({ tasks: [implement(work, async () => ok(null))], workflows: [] });

async function withRuntime(body: (rt: TestRuntime, pg: Client) => Promise<void>): Promise<void> {
  await withTempDatabase("tx_end", async (url) => {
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

async function countOf(pg: Client, table: string): Promise<number> {
  return Number((await pg.query(`SELECT count(*)::int AS n FROM ${table}`)).rows[0]?.n);
}

/** Whether the statement is one of Perennial and not one of the test or a transaction command. */
function isStatementOfACall(text: string): boolean {
  return text.includes("perennial.");
}

/** A connection that runs each statement of a Perennial call after a pause, and records every text in order. */
function slowCalls(inner: Client, seen: string[]): CallerConnection {
  return {
    async query(text: string, params?: readonly unknown[]): Promise<unknown> {
      if (isStatementOfACall(text)) {
        await delay(50);
      }

      seen.push(isStatementOfACall(text) ? "CALL" : text);

      return inner.query(text, params === undefined ? undefined : [...params]);
    },
  };
}

describe("a call that the body of a caller transaction left running", () => {
  test("ends before the rollback, so nothing of it is stored when the body throws", async () => {
    await withRuntime(async (rt, pg) => {
      const seen: string[] = [];

      await assert.rejects(
        rt.app.inTransaction(slowCalls(pg, seen), async (tx) => {
          await tx.connection.query("INSERT INTO app_orders (id) VALUES ('o-1')");

          const [sent] = await Promise.all([
            tx.now.send(work, { label: "of an order that is rolled back" }),
            Promise.reject(new Error("the order is refused")),
          ]);

          ignore(sent);
        }),
        /the order is refused/,
      );
      await delay(500);

      assert.equal(await countOf(pg, "app_orders"), 0);
      assert.equal(await countOf(pg, "perennial.perennial_task_runs"), 0);
      assert.equal(seen.at(-1), "ROLLBACK");
    });
  });

  test("ends before the commit, so its run is stored with the rows of the body", async () => {
    await withRuntime(async (rt, pg) => {
      const seen: string[] = [];

      const ended = await rt.app.inTransaction(slowCalls(pg, seen), async (tx) => {
        await tx.connection.query("INSERT INTO app_orders (id) VALUES ('o-1')");

        return { sent: tx.now.send(work, { label: "not awaited by the body" }) };
      });

      assert.equal(ended.kind, "COMMITTED");
      assert.equal(seen.at(-1), "COMMIT");
      ignore(assertKind(await assertKind(ended, "COMMITTED").value.sent, "SENT_ON_COMMIT"));
      assert.equal(await countOf(pg, "perennial.perennial_task_runs"), 1);
    });
  });

  test("rolls the transaction back when it is refused", async () => {
    await withRuntime(async (rt, pg) => {
      const ended = await rt.app.inTransaction(slowCalls(pg, []), async (tx) => {
        await tx.connection.query("INSERT INTO app_orders (id) VALUES ('o-1')");

        // The core refuses this priority.
        return { sent: tx.now.send(work, { label: "refused" }, { priority: 0 }) };
      });

      assert.equal(ended.kind, "ROLLED_BACK");
      assert.equal(await countOf(pg, "app_orders"), 0);
    });
  });
});

/** A connection whose answer to the clock statement of a call has a second row that reads as no row of it: a statement of
 * one row that every call in the transaction runs. */
function clockRowTwice(inner: Client): CallerConnection {
  return {
    async query(text: string, params?: readonly unknown[]): Promise<unknown> {
      const result = await inner.query(text, params === undefined ? undefined : [...params]);

      return text.includes("perennial_clock_timestamp") ? { ...result, rows: [...result.rows, {}] } : result;
    },
  };
}

describe("a call that ends with a defect", () => {
  test("leaves the transaction able only to roll back, and the count of rows names the defect", async () => {
    await withRuntime(async (rt, pg) => {
      const ended = await rt.app.inTransaction(clockRowTwice(pg), async (tx) => {
        await tx.connection.query("INSERT INTO app_orders (id) VALUES ('o-1')");
        // A batch: a send of one item runs one statement of another shape.
        await assert.rejects(
          tx.now.sendBatch(work, [{ input: { label: "first" } }, { input: { label: "second" } }]),
          (error: unknown) => error instanceof PerennialDefect && error.message.includes("OneRowStatementGaveRows"),
        );
        // The core made the transaction able only to roll back before it raised the defect.
        await assert.rejects(tx.connection.query("SELECT 1"), { code: "25P02" });
      });

      assert.equal(ended.kind, "ROLLED_BACK");
      assert.equal(await countOf(pg, "app_orders"), 0);
      assert.equal(await countOf(pg, "perennial.perennial_task_runs"), 0);
    });
  });
});

describe("a call that the client refuses itself", () => {
  test("aborts the transaction, as a call that the core refuses", async () => {
    await withRuntime(async (rt, pg) => {
      for (const priority of [0.5, 0]) {
        const ended = await rt.app.inTransaction(pg, async (tx) => {
          await tx.connection.query("INSERT INTO app_orders (id) VALUES ('o-1')");
          ignore(assertKind(await tx.now.send(work, { label: "refused" }, { priority }), "NOT_SENT"));
          await assert.rejects(tx.connection.query("SELECT 1"), { code: "25P02" });
        });

        assert.equal(ended.kind, "ROLLED_BACK");
        assert.equal(await countOf(pg, "app_orders"), 0);
      }
    });
  });
});

describe("a pool as the connection of a transaction", () => {
  test("is a defect, and the body does not run", async () => {
    await withRuntime(async (rt) => {
      // The pool opens no connection before its first statement, so it needs no address.
      const pool = new Pool();
      let ran = false;

      const call = rt.app.inTransaction(pool, async () => {
        ran = true;
      });

      await assert.rejects(call, (error: unknown) => error instanceof PerennialDefect && error.message.includes("the connection is a pool"));
      assert.equal(ran, false);
      await pool.end();
    });
  });
});

/** The connection as a driver that reports no transaction status, and the texts that it ran. */
function withNoStatus(inner: Client, seen: string[]): CallerConnection {
  return {
    query(text: string, params?: readonly unknown[]): Promise<unknown> {
      seen.push(text);

      return inner.query(text, params === undefined ? undefined : [...params]);
    },
  };
}

/** The connection as a driver that prepares each statement and reports no transaction status. */
function withExtendedProtocol(inner: Client): CallerConnection {
  return {
    query(text: string, params?: readonly unknown[]): Promise<unknown> {
      const statement = { text, values: params === undefined ? [] : [...params], queryMode: "extended" };

      return inner.query(statement);
    },
  };
}

describe("a connection that already has an open transaction", () => {
  for (const [driver, connectionOf] of [
    ["a driver that reports its status", (pg: Client): CallerConnection => pg],
    ["a driver that reports no status", (pg: Client): CallerConnection => withNoStatus(pg, [])],
    ["a driver with the extended query protocol", withExtendedProtocol],
  ] as const) {
    test(`is a defect with ${driver}: the body does not run, and the outer transaction stays with the caller`, async () => {
      await withRuntime(async (rt, pg) => {
        const isDefect = (error: unknown): boolean => error instanceof PerennialDefect && error.message.includes("already has an open transaction");
        let ran = false;

        const call = async (): Promise<void> => {
          ignore(
            await rt.app.inTransaction(connectionOf(pg), async () => {
              ran = true;
            }),
          );
        };

        await pg.query("BEGIN");
        await pg.query("INSERT INTO app_orders (id) VALUES ('outer')");
        await assert.rejects(call(), isDefect);
        // The outer transaction still takes statements, and its rollback still removes its row.
        assert.equal(await countOf(pg, "app_orders"), 1);
        await pg.query("ROLLBACK");
        assert.equal(await countOf(pg, "app_orders"), 0);

        await pg.query("BEGIN");
        await assert.rejects(pg.query("SELECT 1 / 0"), { code: "22012" });
        await assert.rejects(call(), isDefect);
        await pg.query("ROLLBACK");
        assert.equal(ran, false);
      });
    });
  }

  test("is not seen on an idle connection of a driver with the extended query protocol", async () => {
    await withRuntime(async (rt, pg) => {
      const ended = await rt.app.inTransaction(withExtendedProtocol(pg), async (tx) => {
        await tx.connection.query("INSERT INTO app_orders (id) VALUES ('extended')");
      });

      assert.equal(ended.kind, "COMMITTED");
      assert.equal(await countOf(pg, "app_orders"), 1);
    });
  });

  test("is asked of the server only when the driver reports no status", async () => {
    await withRuntime(async (rt, pg) => {
      const seen: string[] = [];
      const reported: string[] = [];
      const status = { ...withNoStatus(pg, reported), getTransactionStatus: () => pg.getTransactionStatus() };

      for (const connection of [withNoStatus(pg, seen), status]) {
        const ended = await rt.app.inTransaction(connection, async (tx) => {
          await tx.connection.query("SELECT 1");
        });

        assert.equal(ended.kind, "COMMITTED");
      }

      assert.deepEqual(
        seen.map((text) => text.replace(/'[0-9a-f-]{36}'/u, "TOKEN")),
        [
          "SELECT set_config('perennial.open_transaction', TOKEN, true)",
          "SELECT 1 AS open WHERE current_setting('perennial.open_transaction', true) = TOKEN",
          "BEGIN",
          "SELECT 1",
          "COMMIT",
        ],
      );
      assert.deepEqual(reported, ["BEGIN", "SELECT 1", "COMMIT"]);
    });
  });
});

/** A connection whose driver stops to wait for the answer of `COMMIT`, after the server committed (or before it). */
function commitWithNoAnswer(inner: Client, error: Error): CallerConnection {
  return {
    async query(text: string, params?: readonly unknown[]): Promise<unknown> {
      const result = await inner.query(text, params === undefined ? undefined : [...params]);

      if (text === "COMMIT") {
        throw error;
      }

      return result;
    },
  };
}

describe("a COMMIT with no answer of the server", () => {
  const cases: readonly { readonly name: string; readonly error: Error }[] = [
    { name: "the read timeout of node-postgres", error: new Error("Query read timeout") },
    { name: "a socket error code that says the network is gone", error: Object.assign(new Error("read ENETDOWN"), { code: "ENETDOWN" }) },
    { name: "a server that does not know if it committed", error: Object.assign(new Error("statement completion unknown"), { code: "40003" }) },
  ];

  for (const { name, error } of cases) {
    test(`gives MAYBE_COMMITTED with the runs of the body: ${name}`, async () => {
      await withRuntime(async (rt, pg) => {
        const ended = await rt.app.inTransaction(commitWithNoAnswer(pg, error), async (tx) =>
          assertKind(await tx.now.send(work, { label: "a" }), "SENT_ON_COMMIT"));

        const maybe = assertKind(ended, "MAYBE_COMMITTED");

        assert.equal(maybe.reason.code, "OUTCOME_UNKNOWABLE");
        assert.deepEqual(maybe.reason.runIds.map((id) => id.toText()), [maybe.value.run.id.toText()]);
        assert.equal(await countOf(pg, "perennial.perennial_task_runs"), 1);
      });
    });
  }
});

/** An answer of the server to `COMMIT` and the outcome of the transaction. `severity`: the word that the driver gives, in
 * the language of the server; absent when the driver gives none. */
const COMMIT_ANSWERS: readonly {
  readonly code: string;
  readonly severity?: string;
  readonly kind: "NOT_COMMITTED" | "MAYBE_COMMITTED";
}[] = [
  { code: "40001", severity: "ERROR", kind: "NOT_COMMITTED" },
  { code: "58030", severity: "ERROR", kind: "NOT_COMMITTED" },
  { code: "57P01", severity: "FATAL", kind: "MAYBE_COMMITTED" },
  { code: "58030", severity: "PANIC", kind: "MAYBE_COMMITTED" },
  { code: "53100", severity: "PANIC", kind: "MAYBE_COMMITTED" },
  // The server ended the session while it waited for the next statement, before it got the `COMMIT`.
  { code: "25P03", severity: "FATAL", kind: "NOT_COMMITTED" },
  { code: "40001", severity: "FEHLER", kind: "NOT_COMMITTED" },
  { code: "58030", severity: "PANIK", kind: "MAYBE_COMMITTED" },
  { code: "XX000", kind: "MAYBE_COMMITTED" },
];

describe("a COMMIT that the server answers with an error", () => {
  test("gives NOT_COMMITTED only when the answer says that nothing is stored", async () => {
    await withRuntime(async (rt) => {
      for (const { kind, ...answer } of COMMIT_ANSWERS) {
        const refusesCommit = {
          // It answers every statement, so it reports itself that no transaction is open.
          getTransactionStatus: () => "I",
          async query(text: string): Promise<unknown> {
            if (text === "COMMIT") {
              throw Object.assign(new Error("the commit failed"), answer);
            }

            return { command: text, rows: [], rowCount: 0 };
          },
        };

        const ended = await rt.app.inTransaction(refusesCommit, async () => null);

        assert.equal(ended.kind, kind, JSON.stringify(answer));
      }
    });
  });
});

/** Each SQLSTATE of the core table (`classify_transient_or_deploy`) that names a passing fault, with its code. */
const PASSING_FAULTS = {
  "08000": "DATABASE_CONNECTION_EXCEPTION",
  "08001": "DATABASE_UNREACHABLE",
  "08003": "DATABASE_CONNECTION_CLOSED",
  "08004": "DATABASE_CONNECTION_REJECTED",
  "08006": "DATABASE_CONNECTION_LOST",
  "08007": "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN",
  "08P01": "DATABASE_PROTOCOL_VIOLATION",
  "25P03": "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT",
  "40000": "DATABASE_TRANSACTION_ROLLED_BACK",
  "40001": "DATABASE_TRANSACTION_CONFLICT",
  "40002": "DATABASE_TRANSACTION_INTEGRITY_VIOLATION",
  "40P01": "DATABASE_DEADLOCK_DETECTED",
  "53000": "DATABASE_SERVER_RESOURCES_EXHAUSTED",
  "53200": "DATABASE_SERVER_OUT_OF_MEMORY",
  "53300": "DATABASE_CONNECTION_LIMIT_REACHED",
  "55000": "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE",
  "55006": "DATABASE_OBJECT_IN_USE",
  "55P03": "DATABASE_LOCK_WAIT_TIMED_OUT",
  "57014": "DATABASE_STATEMENT_TIMED_OUT",
  "57P01": "DATABASE_SERVER_ADMIN_SHUTDOWN",
  "57P02": "DATABASE_SERVER_CRASH_SHUTDOWN",
  "57P03": "DATABASE_SERVER_UNAVAILABLE",
  "58030": "DATABASE_STORAGE_FAILED",
  XX000: "DATABASE_SERVER_INTERNAL_ERROR",
};

describe("a BEGIN that fails with a passing fault of the database", () => {
  test("gives NOT_COMMITTED with the code of the fault, also when the driver error is a cause of another error", async () => {
    await withRuntime(async (rt) => {
      const codeOf = async (error: Error): Promise<string> => {
        const ended = await rt.app.inTransaction({ query: () => Promise.reject(error) }, async () => null);

        return assertKind(ended, "NOT_COMMITTED").reason.code;
      };

      const found: Record<string, string> = {};

      for (const sqlstate of Object.keys(PASSING_FAULTS)) {
        found[sqlstate] = await codeOf(Object.assign(new Error("refused"), { code: sqlstate }));
      }

      assert.deepEqual(found, PASSING_FAULTS);

      for (const error of [
        Object.assign(new Error("write EPIPE"), { code: "EPIPE" }),
        Object.assign(new Error("write CONNECT_TIMEOUT 127.0.0.1:5432"), { code: "CONNECT_TIMEOUT" }),
        new Error("Client was closed and is not queryable"),
        new Error("Failed query: BEGIN", { cause: new Error("Connection terminated unexpectedly") }),
      ]) {
        assert.equal(await codeOf(error), "DATABASE_CONNECTION_LOST", error.message);
      }
    });
  });
});

describe("a driver whose results hold no command tag", () => {
  test("gives no COMMITTED for a transaction that a failed statement aborted", async () => {
    await withRuntime(async (rt, pg) => {
      const rowsOnly: CallerConnection = {
        async query(text: string, params?: readonly unknown[]): Promise<unknown> {
          const result = await pg.query(text, params === undefined ? undefined : [...params]);

          return { rows: result.rows, rowCount: result.rowCount };
        },
      };

      const ended = await rt.app.inTransaction(rowsOnly, async (tx) => {
        await tx.connection.query("INSERT INTO app_orders (id) VALUES ('o-1')");
        await tx.connection.query("INSERT INTO app_orders (id) VALUES ('o-1')").catch(() => undefined);
      });

      assert.equal(ended.kind, "ROLLED_BACK");
      assert.equal(await countOf(pg, "app_orders"), 0);
    });
  });
});
