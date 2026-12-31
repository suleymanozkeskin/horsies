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
  RunDeadline,
} from "../../perennial/src/index.ts";

const LISTED = defineTask({ name: "ref_listed", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });
const UNLISTED = defineTask({ name: "ref_unlisted", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });

const WORKFLOW_OPTIONS = {
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(1)),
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

    assert.deepEqual(problemCodes(result), ["NODE_DEFINITION_NOT_IN_DEFINITIONS"], JSON.stringify(result));
  });

  it("a step and a child that a durable body calls and that are not listed, once each", () => {
    const parent = defineDurableFunction({ name: "ref_calls", ...WORKFLOW_OPTIONS });
    const childFlow = defineDurableFunction({ name: "ref_child_flow", ...WORKFLOW_OPTIONS });

    const result = check(
      Definitions({
        tasks: [implement(LISTED, async (_a, i) => ok(i))],
        workflows: [
          implement(parent, async (ctx, input) => {
            const first = await ctx.runStep(UNLISTED, input);
            const second = await ctx.runStep(UNLISTED, input);
            const child = await ctx.runChild(childFlow, input);

            return ok([first, second, child].filter((outcome) => outcome.kind === "COMPLETED").length);
          }),
        ],
      }),
    );

    assert.equal(result.kind, "ERR");
    assert.deepEqual(result.error.problems.map((problem) => [problem.code, problem.detail]), [
      ["STEP_CALL_NOT_IN_DEFINITIONS", "the body calls task `UNLISTED`, and the definitions do not list it"],
      ["STEP_CALL_NOT_IN_DEFINITIONS", "the body calls workflow `childFlow`, and the definitions do not list it"],
    ]);
  });

  it("a durable function that declares a wait on a task that is not listed", () => {
    const durable = defineDurableFunction({ name: "ref_durable_declared", ...WORKFLOW_OPTIONS, otherTargets: [UNLISTED] });

    const result = check(
      Definitions({
        tasks: [implement(LISTED, async (_a, i) => ok(i))],
        workflows: [implement(durable, async (_ctx, input) => ok(input))],
      }),
    );

    assert.ok(problemCodes(result).includes("DEFINITION_REFERENCED_NOT_LISTED"), JSON.stringify(result));
  });
});
