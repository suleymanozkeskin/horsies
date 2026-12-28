// The live output of one attempt holds every chunk in the order of the calls, also when the body starts a write before
// the write before it ended. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, defineTask, Duration, h, implement, ok, Retention, TestRuntime } from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertOk } from "../support/outcomes.ts";

requireDevAddon();

const TEXT = new TextEncoder();
const CHUNK_TEXT = new TextDecoder();

const WRITES_AT_ONCE = defineTask({
  name: "writes_at_once",
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

const REUSES_ITS_BUFFER = defineTask({
  name: "reuses_its_buffer",
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

const WRITES_A_TEXT = defineTask({
  name: "writes_a_text",
  input: h.none(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(WRITES_AT_ONCE, async (attempt) => {
      await Promise.all(["a", "b", "c"].map((text) => attempt.output.write(TEXT.encode(text))));
      await attempt.output.write(TEXT.encode("d"));

      return ok("written");
    }),
    implement(REUSES_ITS_BUFFER, async (attempt) => {
      const buffer = TEXT.encode("1");
      const first = attempt.output.write(buffer);

      buffer.set(TEXT.encode("2"));

      const second = attempt.output.write(buffer);

      buffer.set(TEXT.encode("x"));
      await Promise.all([first, second]);

      return ok("written");
    }),
    implement(WRITES_A_TEXT, async (attempt) => {
      // A call from JavaScript, where nothing checks the type. As a length, "5" would be five zero bytes.
      const refused: unknown = await Reflect.apply(attempt.output.write, attempt.output, ["5"]).then(
        () => "nothing",
        () => "the text",
      );

      await attempt.output.write(TEXT.encode("bytes"));

      return ok(`refused ${String(refused)}`);
    }),
  ],
});

/** Runs `task` once and gives its end and the texts of its output chunks. */
async function outputOf(
  label: string,
  task: typeof WRITES_AT_ONCE,
): Promise<{ readonly end: string; readonly chunks: readonly string[] }> {
  return withTempDatabase(label, async (databaseUrl) => {
    const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url: databaseUrl }));

    try {
      const sent = await runtime.app.send(task, null);

      assert.ok(sent.kind === "SENT", JSON.stringify(sent));
      assertOk(await runtime.runUntilIdle({ maxItems: 50 }));

      const end = await runtime.app.wait(sent.run, { maxWait: Duration.seconds(5) });
      const read = await runtime.app.waitOutput(sent.run, { maxWait: Duration.seconds(5) });
      const chunks = read.kind === "OUTPUT_READ" ? read.chunks.map((chunk) => CHUNK_TEXT.decode(chunk.data)) : [];

      return { end: end.kind === "COMPLETED" ? `COMPLETED ${end.value}` : JSON.stringify(end), chunks };
    } finally {
      await runtime.close();
    }
  });
}

describe("the live output of an attempt", () => {
  test("holds every chunk of writes that run at once, in the order of the calls, and the next write follows them", async () => {
    assert.deepEqual(await outputOf("output_at_once", WRITES_AT_ONCE), { end: "COMPLETED written", chunks: ["a", "b", "c", "d"] });
  });

  test("holds the bytes that a chunk had when the body called write", async () => {
    assert.deepEqual(await outputOf("output_buffer", REUSES_ITS_BUFFER), { end: "COMPLETED written", chunks: ["1", "2"] });
  });

  test("holds nothing of a chunk that is no byte array: the call throws, and the next write follows", async () => {
    assert.deepEqual(await outputOf("output_text", WRITES_A_TEXT), { end: "COMPLETED refused the text", chunks: ["bytes"] });
  });
});
