// One bounded run of a tool: one case per outcome.

import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import { describe, test } from "node:test";

import { runTool, TOOL_LIMITS, toolFailedText } from "./tools.ts";

/** The runtime that runs this test: `-e` runs a script on Node and on Bun. */
const RUNTIME = process.execPath;

describe("runTool", () => {
  test("a tool that ends gives its exit code and its output", () => {
    const run = runTool(RUNTIME, ["-e", "console.log('out'); console.error('err'); process.exit(3)"], tmpdir());

    assert.deepEqual(run, { ok: true, value: { code: 3, output: "out\nerr\n" } });
  });

  test("NotStarted: a command that does not exist", () => {
    const run = runTool("perennial-no-such-command", [], tmpdir());

    assert.ok(!run.ok && run.error.kind === "NotStarted");
    assert.match(toolFailedText(run.error), /did not start/u);
  });

  test("TimedOut: a tool that runs past the time bound is stopped", () => {
    const limits = { ...TOOL_LIMITS, timeMilliseconds: 200 };
    const run = runTool(RUNTIME, ["-e", "setTimeout(() => {}, 10_000)"], tmpdir(), limits);

    assert.ok(!run.ok && run.error.kind === "TimedOut");
  });

  test("OutputTooLarge: a tool that writes more than the output bound is stopped", () => {
    const limits = { ...TOOL_LIMITS, outputBytes: 1024 };
    const run = runTool(RUNTIME, ["-e", "process.stdout.write('x'.repeat(65536))"], tmpdir(), limits);

    assert.ok(!run.ok && run.error.kind === "OutputTooLarge");
  });

  test("Signalled: a tool that a signal ends", () => {
    const run = runTool(RUNTIME, ["-e", "process.kill(process.pid, 'SIGKILL')"], tmpdir());

    assert.ok(!run.ok && run.error.kind === "Signalled" && run.error.signal === "SIGKILL");
  });
});
