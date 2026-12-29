// A check problem carries the source file, line and column of the definition that the app declared.

import assert from "node:assert/strict";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";

import {
  check,
  Definitions,
  defineTask,
  Duration,
  h,
  implement,
  ok,
  Queue,
} from "../../perennial/src/index.ts";

const THIS_FILE = path.relative(process.cwd(), fileURLToPath(import.meta.url)).replaceAll("\\", "/");

describe("check problem locations", () => {
  it("a definition problem carries the defineTask call file and line", () => {
    const stackLine = new Error().stack?.split("\n")[1] ?? "";
    const definitionLine = Number.parseInt(stackLine.match(/:(\d+):\d+\)?$/u)?.[1] ?? "0", 10) + 3;

    const task = defineTask({
      name: "captured_timeout",
      input: h.int(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      timeout: Duration.seconds(0),
      queue: Queue("captured_q", { priority: 1 }),
    });

    const result = check(Definitions({ tasks: [implement(task, async (_attempt, value) => ok(value))] }));

    assert.equal(result.kind, "ERR");

    if (result.kind !== "ERR") {
      return;
    }

    const problem = result.error.problems[0];
    assert.ok(problem !== undefined);
    assert.equal(problem.code, "DURATION_NOT_ABOVE_ZERO");
    const location = problem.location;

    if (!("file" in location)) {
      assert.fail(`the problem has no source location: ${location.cause}`);
    }

    assert.equal(location.file, THIS_FILE);
    assert.equal(location.line, definitionLine);
    assert.ok(location.column >= 1);
  });
});
