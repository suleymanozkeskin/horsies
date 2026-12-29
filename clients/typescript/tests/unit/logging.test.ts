// The pure parts of `configureLogging`: the thresholds that the addon takes, the public form of a record, and the
// wrapper of the program's sink. No addon.

import assert from "node:assert/strict";
import { test } from "node:test";

import type { NativeLogRecord } from "../../perennial/src/engine/bridge.ts";
import { guardedSink, levelsArgument, publicRecord } from "../../perennial/src/engine/logging.ts";
import type { LogRecord } from "../../perennial/src/index.ts";

const RECORD: NativeLogRecord = {
  logger: "perennial.worker",
  level: "INFO",
  message: "the worker started",
  fields: [{ name: "seats", value: { kind: "integer", value: 4n } }],
  epochMicros: 1_000_000n,
  thread: "perennial-worker",
  source: { kind: "unknown" },
};

test("a threshold of a dotted parent applies to the loggers below it, and the longest key wins", () => {
  const { defaultLevel, loggers } = levelsArgument({
    default: "ERROR",
    loggers: { "perennial.workflow": "DEBUG", "perennial.workflow.handle": "CRITICAL" },
  });

  assert.equal(defaultLevel, "ERROR");
  assert.deepEqual(loggers, [
    { logger: "perennial.workflow.engine", level: "DEBUG" },
    { logger: "perennial.workflow.handle", level: "CRITICAL" },
    { logger: "perennial.workflow.recovery", level: "DEBUG" },
  ]);
});

test("a record has the public kinds and its time as an instant", () => {
  const record = publicRecord(RECORD);

  assert.deepEqual(record.fields, [{ name: "seats", value: { kind: "INTEGER", value: 4n } }]);
  assert.deepEqual(record.source, { kind: "UNKNOWN" });
  assert.equal(record.time.valueOf(), 1_000_000n);
});

test("the wrapper gives the sink each batch, and an empty batch does not reach it", () => {
  const batches: (readonly LogRecord[])[] = [];

  const guarded = guardedSink(
    (records) => void batches.push(records),
    (line) => assert.fail(line),
  );

  assert.equal(guarded([]), true);
  assert.equal(guarded([RECORD]), true);
  assert.equal(batches.length, 1);
});

test("a batch that the sink throws on is not taken, and one line names the cause", () => {
  const lines: string[] = [];

  const guarded = guardedSink(
    () => {
      throw new Error("sink down");
    },
    (line) => lines.push(line),
  );

  assert.equal(guarded([RECORD]), false);
  assert.deepEqual(lines, ["perennial: the log sink threw: Error: sink down\n"]);
});

test("a sink that gives a rejecting Promise is reported with the count, and the wrapper takes the batch", async () => {
  const lines: string[] = [];

  // SAFETY: the type of a sink refuses an async function; a program in JavaScript can still give one.
  const asyncSink = (async () => {
    throw new Error("sink down");
  }) as unknown as () => undefined;

  const guarded = guardedSink(asyncSink, (line) => lines.push(line));

  assert.equal(guarded([RECORD]), true);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(lines.length, 1);
  assert.match(lines[0] ?? "", /rejected batches: 1\); the records are lost: Error: sink down/);
});
