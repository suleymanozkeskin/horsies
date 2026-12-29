// The SQL statement log setting: `logStatements: true` logs each statement on the `perennial.sql` logger.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { configureLogging, Definitions, Perennial, TestRuntime } from "../../perennial/src/index.ts";
import type { LogRecord } from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

async function waitFor(predicate: () => boolean, milliseconds: number): Promise<void> {
  const until = Date.now() + milliseconds;

  while (!predicate() && Date.now() < until) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe("the SQL statement log setting", () => {
  test("logStatements logs SQL on perennial.sql and the default logs none", async () => {
    await withTempDatabase("stmt_log", async (dbUrl) => {
      const records: LogRecord[] = [];
      configureLogging({
        levels: { default: "WARNING", loggers: { "perennial.sql": "INFO" } },
        sink: {
          kind: "FUNCTION",
          sink: (batch) => {
            records.push(...batch.filter((record) => record.logger === "perennial.sql"));
          },
        },
      });

      const runtime = await TestRuntime.create(Definitions({}), { url: dbUrl });

      assert.equal(runtime.kind, "OK", JSON.stringify(runtime));
      assert.ok(runtime.kind === "OK");

      try {
        const loud = Perennial.create(Definitions({}), { database: { url: dbUrl, logStatements: true } });

        assert.equal(loud.kind, "OK", JSON.stringify(loud));
        assert.ok(loud.kind === "OK");
        const loudTime = await loud.value.ops.databaseTime();

        assert.equal(loudTime.kind, "FOUND", JSON.stringify(loudTime));

        await waitFor(() => records.length > 0, 2_000);
        assert.ok(records.length > 0, "the statement log is on");
        assert.ok(
          records.some((record) => record.message.toUpperCase().includes("SELECT")),
          records.map((record) => record.message).join("\n"),
        );
        await loud.value.close();
        records.length = 0;

        const quiet = Perennial.create(Definitions({}), { database: { url: dbUrl } });

        assert.ok(quiet.kind === "OK");
        const quietTime = await quiet.value.ops.databaseTime();

        assert.equal(quietTime.kind, "FOUND", JSON.stringify(quietTime));
        await quiet.value.close();
        await new Promise((resolve) => setTimeout(resolve, 100));
        assert.deepEqual(records, []);
      } finally {
        configureLogging({ levels: { default: "WARNING" }, sink: { kind: "STDERR" } });
        await runtime.value.close();
      }
    });
  });
});
