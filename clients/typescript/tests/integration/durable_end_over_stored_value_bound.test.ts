// A durable body whose output or error data is too large ends its run `RESULT_TOO_LARGE`: one code for a value that the
// core refuses (over the stored value limit of 8 MiB) and for one that the client does not send (over the bound of
// 255 MiB). Needs Postgres (PERENNIAL_TEST_DATABASE_URL) and the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Retention,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  err,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const MEBIBYTE_TEXT = "x".repeat(1024 * 1024);
const Rows = h.array(h.string());
const TooMuch = defineError("DURABLE_END_TOO_MUCH", h.object({ rows: Rows }));

const EndsLarge = defineDurableFunction({
  name: "durable_end_large",
  version: 1,
  input: h.object({ fails: h.bool(), mebibytes: h.int() }),
  output: Rows,
  errors: [TooMuch],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

const endsLarge = implement(EndsLarge, async (_ctx, { fails, mebibytes }) => {
  // References to one text: small in memory, and `mebibytes` large as JSON text.
  const rows = Array.from({ length: mebibytes }, () => MEBIBYTE_TEXT);

  return fails ? err(TooMuch({ rows })) : ok(rows);
});

describe("a durable body whose value is too large", () => {
  for (const mebibytes of [9, 257]) {
    test(`of ${mebibytes} MiB ends RESULT_TOO_LARGE, and the end names the error whose data is not stored`, async () => {
      await withTempDatabase("durable_end_bound", async (url) => {
        const runtime = assertOk(await TestRuntime.create(Definitions({ workflows: [endsLarge] }), { url }));

        try {
          for (const fails of [false, true]) {
            const { run } = assertKind(await runtime.app.start(EndsLarge, { fails, mebibytes }), "STARTED");

            assertOk(await runtime.runUntilIdle({ maxItems: 100 }));

            const { reason } = assertKind(await runtime.app.wait(run, { maxWait: Duration.seconds(5) }), "NOT_COMPLETED");

            assert.equal(reason.code, "RESULT_TOO_LARGE");
            assert.equal(JSON.stringify(reason).includes("DURABLE_END_TOO_MUCH"), fails);
          }
        } finally {
          await runtime.close();
        }
      });
    });
  }
});
