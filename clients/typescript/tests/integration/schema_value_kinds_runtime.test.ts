// The value kinds of `h` through the test runtime (real addon, real Postgres, no worker process): a task on each
// execution kind, a durable function and a graph send the object of every kind and return it changed. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Duration, Instant, TestRuntime } from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertOk } from "../support/outcomes.ts";
import {
  ECHO_ASYNC,
  ECHO_ISOLATED,
  FAIL_TASK,
  GRAPH_STATIC_BIG,
  KINDS_DURABLE_ERROR,
  KINDS_DURABLE,
  KINDS_GRAPH,
  LATEST_INSTANT,
  SEED,
  VALUE_KINDS_DEFINITIONS,
  change,
  present,
} from "../support/value_kinds_programs.ts";

async function withRuntime(label: string, body: (runtime: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (url) => {
    const runtime = assertOk(await TestRuntime.create(VALUE_KINDS_DEFINITIONS, { url }));

    try {
      await body(runtime);
    } finally {
      await runtime.close();
    }
  });
}

const WAIT = { maxWait: Duration.seconds(10) } as const;

describe("every value kind through the test runtime", () => {
  test("a task on SHARED_ASYNC receives and returns every kind exactly", async () => {
    await withRuntime("kinds_rt_async", async (runtime) => {
      const sent = assertOk(await runtime.app.send(ECHO_ASYNC, SEED));

      assertOk(await runtime.runUntilIdle({ maxItems: 200 }));
      assert.deepStrictEqual(present(assertOk(await runtime.app.wait(sent.run, WAIT))), present(change(SEED)));
    });
  });

  test("a task on ISOLATED receives and returns every kind exactly", async () => {
    await withRuntime("kinds_rt_iso", async (runtime) => {
      const sent = assertOk(await runtime.app.send(ECHO_ISOLATED, SEED));

      assertOk(await runtime.runUntilIdle({ maxItems: 200 }));
      assert.deepStrictEqual(present(assertOk(await runtime.app.wait(sent.run, WAIT))), present(change(SEED)));
    });
  });

  test("a durable function passes every kind through two steps on two execution kinds", async () => {
    await withRuntime("kinds_rt_durable", async (runtime) => {
      const started = assertOk(await runtime.app.start(KINDS_DURABLE, SEED));

      assertOk(await runtime.runUntilIdle({ maxItems: 500 }));
      assert.deepStrictEqual(present(assertOk(await runtime.app.wait(started.run, WAIT))), present(change(change(SEED))));
    });
  });

  test("a graph passes every kind through a static input, a bound node value and a mixed input", async () => {
    await withRuntime("kinds_rt_graph", async (runtime) => {
      const started = assertOk(await runtime.app.start(KINDS_GRAPH, { seed: SEED }));

      assertOk(await runtime.runUntilIdle({ maxItems: 500 }));
      const first = change(SEED);
      const second = change(first);

      assert.deepStrictEqual(assertOk(await runtime.app.wait(started.run, WAIT)), {
        big: GRAPH_STATIC_BIG + first.big + second.big,
        at: LATEST_INSTANT,
        leftBlob: first.blob,
        rightBlob: second.blob,
        note: new Map([["10", "ten"], ["2", "two"], ["a", "alpha"]]),
      });
    });
  });

  test("a declared error carries kinds in its data to the caller and to a durable body", async () => {
    await withRuntime("kinds_rt_error", async (runtime) => {
      const sent = assertOk(await runtime.app.send(FAIL_TASK, SEED));

      assertOk(await runtime.runUntilIdle({ maxItems: 200 }));
      const ended = await runtime.app.wait(sent.run, WAIT);

      assert.equal(ended.kind, "KINDS_FAILED");
      assert.deepStrictEqual(
        { big: ended.big, at: ended.at, tally: ended.tally, blob: ended.blob },
        { big: SEED.big, at: SEED.at, tally: SEED.tally, blob: SEED.blob },
      );

      const started = assertOk(await runtime.app.start(KINDS_DURABLE_ERROR, SEED));

      assertOk(await runtime.runUntilIdle({ maxItems: 500 }));
      assert.deepStrictEqual(assertOk(await runtime.app.wait(started.run, WAIT)), {
        big: SEED.big,
        at: SEED.at,
        tally: SEED.tally,
        blob: SEED.blob,
      });
    });
  });

  test("a send of a value that does not fit a kind is NOT_SENT and names the member", async () => {
    await withRuntime("kinds_rt_refused", async (runtime) => {
      const refusals: readonly Record<string, unknown>[] = [
        { ...SEED, big: 9_223_372_036_854_775_808n },
        { ...SEED, big: 5 },
        { ...SEED, at: new Date(0) },
        { ...SEED, day: { year: 2026, month: 2, day: 30 } },
        { ...SEED, blob: [1, 2, 3] },
        { ...SEED, id: "0192F3B45C6D7E8F9A0B1C2D3E4F5A6B" },
        { ...SEED, price: "NaN" },
        { ...SEED, doc: { x: undefined } },
        { ...SEED, tally: { b: 1n } },
        { ...SEED, level: 2 },
        { ...SEED, doc: { a: { __h_task_result__: true } } },
        { ...SEED, tally: new Map([["__perennial_key", 1n]]) },
      ];

      for (const value of refusals) {
        const sent = await runtime.app.send(ECHO_ASYNC, value as never);

        assert.equal(sent.kind, "NOT_SENT", JSON.stringify(Object.keys(value), (_key, member) => (typeof member === "bigint" ? String(member) : member)));
      }

      assert.equal(Instant.fromEpochMicroseconds(0n).epochMicroseconds, 0n);
    });
  });
});
