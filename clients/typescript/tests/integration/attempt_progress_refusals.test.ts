// A progress write of a task body (`attempt.output.write`, `attempt.publish`) that the call does not take, on the test
// runtime: the write gives no outcome, so the refusal is a defect that ends the attempt. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Retention,
  TestRuntime,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import type { Attempt } from "../../perennial/src/index.ts";
import { assertDone, assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;

/** The documented bound of one chunk (`spec/model/calls-bodies.toml`, `output_writer.write`). */
const CHUNK_BYTES_MAXIMUM = 65_536;

const DECLARED = definePublishedValue({ name: "progress_declared", value: h.int() });
const NOT_DECLARED = definePublishedValue({ name: "progress_not_declared", value: h.int() });

const writing = defineTask({
  name: "progress_writing_task",
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
  published: [DECLARED],
});

/** Runs one attempt of `write` and gives how the run ended. */
async function endOf(write: (attempt: Attempt) => Promise<void>): Promise<{ readonly code: string; readonly detail: string }> {
  return withTempDatabase("progress_refusal", async (url) => {
    const definitions = Definitions({
      tasks: [
        implement(writing, async (attempt) => {
          await write(attempt);

          return ok("done");
        }),
      ],
    });

    const rt = assertOk(await TestRuntime.create(definitions, { url }));

    try {
      const sent = assertOk(await rt.app.send(writing, null));

      assertDone(await rt.runUntilIdle({ maxItems: 50 }));

      const { reason } = assertKind(await rt.app.wait(sent.run, { maxWait: Duration.seconds(5) }), "NOT_COMPLETED");

      return { code: reason.code, detail: reason.detail ?? "" };
    } finally {
      await rt.close();
    }
  });
}

describe("a progress write that the call does not take", () => {
  for (const [name, size] of [
    ["no byte", 0],
    ["more bytes than one chunk may have", CHUNK_BYTES_MAXIMUM + 1],
  ] as const) {
    test(`a chunk of ${name} ends the attempt with a defect of output.write`, { timeout: TEST_TIMEOUT_MS }, async () => {
      const end = await endOf((attempt) => attempt.output.write(new Uint8Array(size).fill(97)));

      assert.equal(end.code, "UNHANDLED_EXCEPTION");
      assert.match(end.detail, /PerennialDefect.*output\.write/u);
    });
  }

  test("a value that the task does not declare ends the attempt with a defect of attempt.publish", { timeout: TEST_TIMEOUT_MS }, async () => {
    const end = await endOf(async (attempt) => {
      await attempt.publish(DECLARED, 1);
      await attempt.publish(NOT_DECLARED, 2);
    });

    assert.equal(end.code, "UNHANDLED_EXCEPTION");
    assert.match(end.detail, /PerennialDefect.*attempt\.publish/u);
  });
});
