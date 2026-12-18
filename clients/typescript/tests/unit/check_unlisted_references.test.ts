import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  AllOf,
  check,
  defineDurableFunction,
  defineGraph,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Retention,
} from "../../horsies/src/index.ts";

const LISTED = defineTask({ name: "ref_listed", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });
const UNLISTED = defineTask({ name: "ref_unlisted", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });

const WORKFLOW_OPTIONS = {
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(1),
  retention: Retention.days(1),
} as const;

function problemCodes(result: ReturnType<typeof check>): readonly string[] {
  return result.kind === "ERR" ? result.error.problems.map((problem) => problem.code) : [];
}

describe("check flags a task that a definition names and the definitions do not list", () => {
  it("a graph node on a task that is not listed", () => {
    const graph = defineGraph({ name: "ref_graph", ...WORKFLOW_OPTIONS });

    const result = check(
      Definitions({
        tasks: [implement(LISTED, async (_a, i) => ok(i))],
        workflows: [
          implement(graph, {
            checkInputs: [1],
            build(g, input) {
              const step = g.task("ghost", UNLISTED, input);

              return g.end({ output: step, completesWhen: AllOf([step]) });
            },
          }),
        ],
      }),
    );

    assert.ok(problemCodes(result).includes("DEFINITION_REFERENCED_NOT_LISTED"), JSON.stringify(result));
  });

  it("a durable function that declares a wait on a task that is not listed", () => {
    const durable = defineDurableFunction({ name: "ref_durable_declared", ...WORKFLOW_OPTIONS, waitsOn: [UNLISTED] });

    const result = check(
      Definitions({
        tasks: [implement(LISTED, async (_a, i) => ok(i))],
        workflows: [implement(durable, async (_ctx, input) => ok(input))],
      }),
    );

    assert.ok(problemCodes(result).includes("DEFINITION_REFERENCED_NOT_LISTED"), JSON.stringify(result));
  });
});
