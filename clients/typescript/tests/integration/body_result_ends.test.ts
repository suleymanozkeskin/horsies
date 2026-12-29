// How a task body ends when its value or its stored input does not fit its declared type, on the test runtime.
// The ends have three codes: a return value that does not fit the output type and a return value that cannot be
// encoded end `RETURN_TYPE_MISMATCH`, a body that returns no `ok(...)` or `err(...)` ends `RETURN_NOT_A_TASK_RESULT`,
// a stored input that does not decode ends `STORED_INPUT_UNREADABLE` and the body does not run. Nothing is stored for
// a failed end. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL). The addon
// must accept these three built-in codes from a body (`bridge/src/app_code.rs`, `body_built_in_end`).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { Definitions, defineTask, implement, Retention, Retry } from "../../perennial/src/engine/definitions.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { TestRuntime } from "../../perennial/src/engine/test_runtime.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import type { TaskResult } from "../../perennial/src/engine/types.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const IntOut = defineTask({
  name: "end_int_out",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(7),
  retry: Retry.none(),
});

const DateOut = defineTask({
  name: "end_date_out",
  input: h.object({ n: h.int() }),
  output: h.instant(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(7),
  retry: Retry.none(),
});

const TextOut = defineTask({
  name: "end_text_out",
  input: h.object({ n: h.int() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(7),
  retry: Retry.none(),
});

const Point = defineTask({
  name: "end_point",
  input: h.object({ x: h.int(), y: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(7),
  retry: Retry.none(),
});

const bodyRuns: string[] = [];

const WRONG_TYPE = implement(IntOut, async (): Promise<TaskResult<number>> => ok("not an int" as never));

const UNENCODABLE = implement(DateOut, async () => ok(new Date("invalid") as never));

const NOT_UTF8 = implement(TextOut, async () => ok("half of a pair: \ud800"));

const NO_RESULT = implement(IntOut, async (): Promise<TaskResult<number>> => undefined as never);

const POINT_BODY = implement(Point, async (): Promise<TaskResult<number>> => {
  bodyRuns.push("ran");

  return ok(1);
});

interface Ended {
  readonly kind: string;
  readonly code: string | undefined;
  readonly detail: string | undefined;
  readonly text: string;
}

async function endOf(
  label: string,
  definitions: ReturnType<typeof Definitions>,
  send: (rt: TestRuntime) => Promise<unknown>,
  beforeRun?: (pg: Client) => Promise<void>,
): Promise<Ended> {
  return withTempDatabase(label, async (url) => {
    const created = await TestRuntime.create(definitions, { url });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      throw new Error("unreachable");
    }

    const rt = created.value;
    const pg = new Client({ connectionString: url });

    await pg.connect();

    try {
      const sent = (await send(rt)) as { readonly run: never };

      if (beforeRun !== undefined) {
        await beforeRun(pg);
      }

      const ran = await rt.runUntilIdle({ maxItems: 200 });

      assert.equal(ran.kind, "OK");

      const answer = (await rt.app.wait(sent.run, { maxWait: Duration.seconds(5) })) as unknown as {
        readonly kind: string;
        readonly reason?: { readonly code?: string; readonly detail?: string };
      };

      return {
        kind: answer.kind,
        code: answer.reason?.code,
        detail: answer.reason?.detail,
        text: JSON.stringify(answer, (_k, v) => (typeof v === "bigint" ? String(v) : v)),
      };
    } finally {
      await pg.end();
      await rt.close();
    }
  });
}

describe("how a task body ends when a value does not fit", () => {
  test("a return value of the wrong type ends RETURN_TYPE_MISMATCH and the run stores nothing", async () => {
    const ended = await endOf("wrong_type", Definitions({ tasks: [WRONG_TYPE] }), (rt) => rt.app.send(IntOut, { n: 1 }));

    assert.equal(ended.kind, "NOT_COMPLETED", ended.text);
    assert.equal(ended.code, "RETURN_TYPE_MISMATCH", ended.text);
  });

  test("a return value of another kind that has no text ends RETURN_TYPE_MISMATCH", async () => {
    const ended = await endOf("unencodable", Definitions({ tasks: [UNENCODABLE] }), (rt) => rt.app.send(DateOut, { n: 1 }));

    assert.equal(ended.kind, "NOT_COMPLETED", ended.text);
    assert.equal(ended.code, "RETURN_TYPE_MISMATCH", ended.text);
  });

  test("a text that UTF-8 cannot encode ends RETURN_VALUE_NOT_STORABLE, so no run completes with a value that nobody can read", async () => {
    const ended = await endOf("not_utf8", Definitions({ tasks: [NOT_UTF8] }), (rt) => rt.app.send(TextOut, { n: 1 }));

    assert.equal(ended.kind, "NOT_COMPLETED", ended.text);
    assert.equal(ended.code, "RETURN_VALUE_NOT_STORABLE", ended.text);
  });

  test("a body that returns no result ends RETURN_NOT_A_TASK_RESULT", async () => {
    const ended = await endOf("no_result", Definitions({ tasks: [NO_RESULT] }), (rt) => rt.app.send(IntOut, { n: 1 }));

    assert.equal(ended.kind, "NOT_COMPLETED", ended.text);
    assert.equal(ended.code, "RETURN_NOT_A_TASK_RESULT", ended.text);
  });

  test("a stored input that does not decode ends STORED_INPUT_UNREADABLE and the body does not run", async () => {
    bodyRuns.length = 0;

    const ended = await endOf(
      "stored_input",
      Definitions({ tasks: [POINT_BODY] }),
      (rt) => rt.app.send(Point, { x: 1, y: 2 }),
      async (pg) => {
        await pg.query("UPDATE perennial.perennial_task_runs SET input = '\\x00'::bytea || convert_to($1, 'UTF8')", [
          '{"x": "left", "y": 2}',
        ]);
      },
    );

    assert.equal(ended.kind, "NOT_COMPLETED", ended.text);
    assert.equal(ended.code, "STORED_INPUT_UNREADABLE", ended.text);
    assert.deepEqual(bodyRuns, []);
  });
});
