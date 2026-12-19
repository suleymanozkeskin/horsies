// The blueprint mistakes that the builder can make and that `check` names with their own code: an empty join, a join
// that names a node twice, an output node or a node value of a node that gives no value (each was a panic of the core,
// `CORE_PANIC`), and a retry policy outside 2 to 32,767 attempts (the client coerced the count).
// Needs the addon: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  AllOf,
  check,
  defineGraph,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  valuesOf,
} from "../../horsies/src/index.ts";
import type { GraphBuilder, GraphEnd, JoinMembers, WorkNode } from "../../horsies/src/index.ts";

const queue = Queue("default", { priority: 1 });

const stepTask = defineTask({
  name: "ccc_step",
  input: h.object({ id: h.string(), upstream: h.optional(h.array(h.int())) }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const stepImpl = implement(stepTask, async () => ok(1));

type Build = (g: GraphBuilder) => GraphEnd<number>;

/** The codes of `check` for one graph built by `build`, in their order. */
function codesOf(name: string, build: Build): readonly string[] {
  const graph = defineGraph({
    name,
    version: 1,
    input: h.object({ id: h.string() }),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue,
    deadline: Duration.minutes(5),
    retention: Retention.days(7),
  });

  const result = check(
    Definitions({ tasks: [stepImpl], workflows: [implement(graph, { checkInputs: [{ id: "x" }], build })] }),
  );

  assert.equal(result.kind, "ERR", JSON.stringify(result));

  return result.error.problems.map((problem) => problem.code);
}

/** An empty member list, which the type `JoinMembers` refuses: a program that bypasses the type. */
const noMembers = [] as unknown as JoinMembers;
const second = Duration.seconds(1);

describe("check names each blueprint mistake with its own code", () => {
  it("an end join without members is GRAPH_JOIN_WITHOUT_MEMBERS", () => {
    const codes = codesOf("ccc_empty_end_join", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });

      return g.end({ output: a, completesWhen: AllOf(noMembers) });
    });

    assert.deepEqual(codes, ["GRAPH_JOIN_WITHOUT_MEMBERS"]);
  });

  it("a join node without members is GRAPH_JOIN_WITHOUT_MEMBERS", () => {
    const codes = codesOf("ccc_empty_join_node", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });
      const empty = g.join("j", AllOf(noMembers));

      return g.end({ output: a, completesWhen: AllOf([a, empty]) });
    });

    assert.deepEqual(codes, ["GRAPH_JOIN_WITHOUT_MEMBERS"]);
  });

  it("a dependency named twice is GRAPH_JOIN_MEMBER_REPEATED", () => {
    const codes = codesOf("ccc_dependency_twice", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });
      const b = g.task("b", stepTask, { id: "b", upstream: undefined }, { waitsFor: AllOf([a, a]) });

      return g.end({ output: b, completesWhen: AllOf([b]) });
    });

    assert.deepEqual(codes, ["GRAPH_JOIN_MEMBER_REPEATED"]);
  });

  it("an end join member named twice is GRAPH_JOIN_MEMBER_REPEATED", () => {
    const codes = codesOf("ccc_end_member_twice", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });

      return g.end({ output: a, completesWhen: AllOf([a, a]) });
    });

    assert.deepEqual(codes, ["GRAPH_JOIN_MEMBER_REPEATED"]);
  });

  it("an output node without a value is OUTPUT_NODE_HAS_NO_VALUE", () => {
    const codes = codesOf("ccc_output_sleep", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });
      const pause = g.sleep("s", second, { waitsFor: AllOf([a]) });

      // SAFETY: a sleep as the output, which the type refuses: the mistake under test.
      return g.end({ output: pause as unknown as WorkNode<number, never>, completesWhen: AllOf([pause]) });
    });

    assert.deepEqual(codes, ["OUTPUT_NODE_HAS_NO_VALUE"]);
  });

  it("a node value of a node without a value is NODE_VALUE_OF_NODE_WITHOUT_VALUE", () => {
    const codes = codesOf("ccc_value_of_sleep", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });
      const pause = g.sleep("s", second, { waitsFor: AllOf([a]) });
      // SAFETY: the value of a sleep, which the type refuses: the mistake under test.
      const values = valuesOf([pause as unknown as WorkNode<number, never>]);
      // SAFETY: the stand-in of the values is bound whole to the field; reading it (a spread) is NODE_VALUE_USED_OUTSIDE_INPUT.
      const upstream = values as unknown as number[];
      const reader = g.task("r", stepTask, { id: "r", upstream }, { waitsFor: AllOf([pause]) });

      return g.end({ output: reader, completesWhen: AllOf([reader]) });
    });

    assert.deepEqual(codes, ["NODE_VALUE_OF_NODE_WITHOUT_VALUE"]);
  });
});

describe("check names a retry policy outside 2 to 32,767 attempts once", () => {
  for (const maxAttempts of [1, 0, 32_768]) {
    it(`a policy of ${maxAttempts} attempts is VALUE_OUT_OF_BOUND`, () => {
      const retrying = defineTask({
        name: "ccc_retrying",
        input: h.object({ id: h.string() }),
        output: h.int(),
        execution: "SHARED_ASYNC",
        cancelGrace: Duration.seconds(5),
        queue,
        timeout: Duration.seconds(30),
        retry: Retry.fixed({ maxAttempts, delay: Duration.seconds(1), on: ["TASK_TIMEOUT"] }),
        retention: Retention.days(7),
      });

      const result = check(Definitions({ tasks: [implement(retrying, async () => ok(1))] }));

      assert.equal(result.kind, "ERR", JSON.stringify(result));
      assert.deepEqual(
        result.error.problems.map((problem) => [problem.code, problem.subject.text]),
        [["VALUE_OUT_OF_BOUND", "task ccc_retrying"]],
      );
    });
  }
});
