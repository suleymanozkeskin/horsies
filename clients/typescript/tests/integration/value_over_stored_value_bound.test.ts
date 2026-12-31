// A value over the stored value bound, at each place that takes one: a call answers `VALUE_TOO_LARGE`, `ctx.record`
// answers it and the body goes on, and a body that returns one ends `RESULT_TOO_LARGE`. No call throws.
// Needs Postgres (PERENNIAL_TEST_DATABASE_URL) and the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  Definitions,
  Duration,
  Once,
  Retention,
  Retry,
  RunDeadline,
  SchedulePattern,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  ignore,
  implement,
  ok,
} from "perennial-engine";

import { assertDone, assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** 512 references to one text of a mebibyte: small in memory, and twice the stored value bound as JSON text. */
const MEBIBYTE_TEXT = "x".repeat(1024 * 1024);
const OVER_BOUND: readonly string[] = Array.from({ length: 512 }, () => MEBIBYTE_TEXT);

const Rows = h.array(h.string());
const TooMuch = defineError("TOO_MUCH", h.object({ rows: Rows }));

const common = { execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) } as const;

const Takes = defineTask({ name: "bound_takes", input: Rows, output: h.int(), ...common });
const Returns = defineTask({ name: "bound_returns", input: h.int(), output: Rows, ...common });
const Fails = defineTask({ name: "bound_fails", input: h.int(), output: h.int(), errors: [TooMuch], ...common });

const Records = defineDurableFunction({
  name: "bound_records",
  version: 1,
  input: h.int(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

function codeOf(outcome: { readonly kind: string; readonly reason?: unknown }): string {
  const reason = outcome.reason;

  return typeof reason === "object" && reason !== null && "code" in reason ? `${outcome.kind}/${String(reason.code)}` : outcome.kind;
}

describe("a value over the stored value bound", () => {
  test("each call answers it, and each body end that holds it is RESULT_TOO_LARGE", async () => {
    const takes = implement(Takes, async (_attempt, rows) => ok(rows.length));
    const returns = implement(Returns, async () => ok([...OVER_BOUND]));
    const fails = implement(Fails, async () => err(TooMuch({ rows: [...OVER_BOUND] })));

    const records = implement(Records, async (ctx) => {
      const refused = await ctx.record(Rows, () => [...OVER_BOUND]);
      const code = refused.kind === "OK" ? "OK" : refused.error.code;
      // The slot of the refused record is closed: the next recorded call works.
      const next = assertOk(await ctx.record(h.string(), () => "next"));

      return ok(`${code}/${next}`);
    });

    await withTempDatabase("value_over_bound", async (url) => {
      const runtime = assertOk(await TestRuntime.create(Definitions({ tasks: [takes, returns, fails], workflows: [records] }), { url }));
      const connection = new Client({ connectionString: url });

      await connection.connect();
      // The body of the transaction below encodes up to the stored value bound, and the event loop does not turn meanwhile. On a
      // slow machine that takes longer than the idle limit of the test databases, and the server would end the session.
      await connection.query("SET idle_in_transaction_session_timeout = 0");

      try {
        assert.equal(codeOf(await runtime.app.send(Takes, OVER_BOUND)), "NOT_SENT/VALUE_TOO_LARGE");

        const schedule = await runtime.app.schedules.create({
          name: "bound_schedule",
          target: Takes,
          input: OVER_BOUND,
          pattern: SchedulePattern.hourly({ minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
          reason: "bound",
        });

        assert.equal(codeOf(schedule), "SCHEDULE_NOT_CREATED/VALUE_TOO_LARGE");

        let inTransaction = "";

        ignore(await runtime.app.inTransaction(connection, async (tx) => {
          inTransaction = codeOf(await tx.afterCommit.sendKeyed(Takes, OVER_BOUND, { key: Once("bound_key", { keep: Duration.days(1) }) }));

          return inTransaction;
        }));
        assert.equal(inTransaction, "NOT_SENT/VALUE_TOO_LARGE");

        const returned = assertKind(await runtime.app.send(Returns, 1), "SENT");
        const failed = assertKind(await runtime.app.send(Fails, 1), "SENT");
        const recorded = assertOk(await runtime.app.start(Records, 1));

        assertDone(await runtime.runUntilIdle({ maxItems: 100 }));

        const returnedEnd = await runtime.app.wait(returned.run, { maxWait: Duration.seconds(5) });
        const failedEnd = await runtime.app.wait(failed.run, { maxWait: Duration.seconds(5) });

        assert.match(JSON.stringify(returnedEnd), /RESULT_TOO_LARGE/u);
        assert.match(JSON.stringify(failedEnd), /RESULT_TOO_LARGE/u);

        const output = await runtime.app.wait(recorded.run, { maxWait: Duration.seconds(5) });

        assert.match(JSON.stringify(output), /VALUE_TOO_LARGE\/next/u);
      } finally {
        await connection.end();
        await runtime.close();
      }
    });
  });
});
