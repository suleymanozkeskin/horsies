// The SQL statement log setting: `logStatements: true` logs each statement on the `horsies.sql` logger.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Horsies, TestRuntime } from "../../horsies/src/index.ts";
import { getAddon, unwrapSync } from "../../horsies/src/engine/bridge.ts";
import type { NativeEnvelope } from "../../horsies/src/native/call/envelope.ts";
import { withTempDatabase } from "../support/pg.ts";

type LogRecord = {
  readonly logger: string;
  readonly message: string;
};

type LogAddon = {
  setLogLevels(levels: {
    readonly defaultLevel: "WARNING";
    readonly loggers: ReadonlyArray<{ readonly logger: "horsies.sql"; readonly level: "INFO" }>;
  }): NativeEnvelope<undefined>;
  setLogSink(sink: (records: ReadonlyArray<LogRecord>) => boolean): NativeEnvelope<undefined>;
  resetLogSink(): NativeEnvelope<undefined>;
};

function logAddon(): LogAddon {
  return getAddon() as unknown as LogAddon;
}

async function waitFor(predicate: () => boolean, milliseconds: number): Promise<void> {
  const until = Date.now() + milliseconds;

  while (!predicate() && Date.now() < until) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe("the SQL statement log setting", () => {
  test("logStatements logs SQL on horsies.sql and the default logs none", async () => {
    await withTempDatabase("stmt_log", async (dbUrl) => {
      const records: LogRecord[] = [];
      const addon = logAddon();

      unwrapSync("setLogLevels", () =>
        addon.setLogLevels({ defaultLevel: "WARNING", loggers: [{ logger: "horsies.sql", level: "INFO" }] }),
      );

      const sinkAccepted = unwrapSync("setLogSink", () =>
        addon.setLogSink((batch) => {
          for (const record of batch) {
            if (record.logger === "horsies.sql") {
              records.push(record);
            }
          }

          return true;
        }),
      );

      assert.equal(sinkAccepted, undefined);

      const runtime = await TestRuntime.create(Definitions({}), { url: dbUrl });

      assert.equal(runtime.kind, "OK", JSON.stringify(runtime));
      assert.ok(runtime.kind === "OK");

      try {
        const loud = Horsies.create(Definitions({}), { database: { url: dbUrl, logStatements: true } });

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

        const quiet = Horsies.create(Definitions({}), { database: { url: dbUrl } });

        assert.ok(quiet.kind === "OK");
        const quietTime = await quiet.value.ops.databaseTime();

        assert.equal(quietTime.kind, "FOUND", JSON.stringify(quietTime));
        await quiet.value.close();
        await new Promise((resolve) => setTimeout(resolve, 100));
        assert.deepEqual(records, []);
      } finally {
        unwrapSync("resetLogSink", () => addon.resetLogSink());
        unwrapSync("setLogLevels", () =>
          addon.setLogLevels({ defaultLevel: "WARNING", loggers: [] }),
        );
        await runtime.value.close();
      }
    });
  });
});
