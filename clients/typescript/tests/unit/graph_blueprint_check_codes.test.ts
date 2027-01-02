// The blueprint mistakes that the builder can make and that `check` names with their own code: an empty join, a join
// that names a node twice, an output node or a node value of a node that gives no value (each was a panic of the core,
// `CORE_PANIC`), a quorum, a deadline and a child version that the blueprint cannot hold, a graph that starts itself, and
// a retry policy outside 2 to 32,767 attempts (the client coerced the count).
// Needs the addon: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  AllOf,
  check,
  FirstAttempt,
  defineGraph,
  defineTask,
  Definitions,
  Duration,
  EndHook,
  h,
  implement,
  ok,
  Queue,
  QuorumOf,
  Retention,
  Retry,
  RunDeadline,
  valuesOf,
} from "../../perennial/src/index.ts";
import type { GraphBuilder, GraphEnd, JoinMembers, WorkNode } from "../../perennial/src/index.ts";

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

interface CheckInput {
  readonly id: string;
}

/** The codes of `check` for one graph built by `build`, in their order. */
function codesOf(name: string, build: Build, checkInputs: readonly [CheckInput, ...CheckInput[]] = [{ id: "x" }]): readonly string[] {
  const graph = defineGraph({
    name,
    version: 1,
    input: h.object({ id: h.string() }),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue,
    deadline: RunDeadline.after(Duration.minutes(5)),
    retention: Retention.days(7),
  });

  const result = check(
    Definitions({ tasks: [stepImpl], workflows: [implement(graph, { checkInputs, build })] }),
  );

  assert.equal(result.kind, "ERR", JSON.stringify(result));

  return result.error.problems.map((problem) => problem.code);
}

/** An empty member list, which the type `JoinMembers` refuses: a program that bypasses the type. */
const noMembers = [] as unknown as JoinMembers;
const second = Duration.seconds(1);

describe("check names each blueprint mistake with its own code", () => {
  it("a graph has 1 to 100 check inputs", () => {
    const build: Build = (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });

      return g.end({ output: a, completesWhen: AllOf([a]) });
    };

    const input: CheckInput = { id: "x" };
    const none: [CheckInput, ...CheckInput[]] = [input];

    // The type refuses an empty list: a program without types gives one.
    none.length = 0;
    assert.deepEqual(codesOf("ccc_no_check_input", build, none), ["VALUE_OUT_OF_BOUND"]);
    assert.deepEqual(codesOf("ccc_many_check_inputs", build, [input, ...Array.from({ length: 100 }, () => input)]), ["DEFINITION_LIST_ABOVE_MAXIMUM"]);
  });

  it("a graph whose data is above the 64 MiB that the core reads is GRAPH_TOO_LARGE", () => {
    // Nine node inputs, each one below the stored value limit of 8 MiB.
    const id = "x".repeat(8_000_000);

    const codes = codesOf("ccc_too_large", (g) => {
      const first = g.task("n0", stepTask, { id, upstream: undefined });
      const rest = [1, 2, 3, 4, 5, 6, 7, 8].map((at) => g.task(`n${String(at)}`, stepTask, { id, upstream: undefined }));

      return g.end({ output: first, completesWhen: AllOf([first, ...rest]) });
    });

    assert.deepEqual(codes, ["GRAPH_TOO_LARGE"]);
  });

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

describe("check answers for a number that the blueprint cannot hold", () => {
  /** The codes for a node that waits for `minCompleted` of two nodes. */
  const quorumCodes = (minCompleted: number): readonly string[] =>
    codesOf("ccc_quorum", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined });
      const b = g.task("b", stepTask, { id: "b", upstream: undefined });
      const last = g.task("last", stepTask, { id: "last", upstream: undefined }, { waitsFor: QuorumOf(minCompleted, [a, b]) });

      return g.end({ output: last, completesWhen: AllOf([last]) });
    });

  for (const minCompleted of [0, -1, -70_000]) {
    it(`a quorum of ${minCompleted} is QUORUM_NOT_ABOVE_ZERO`, () => {
      assert.deepEqual(quorumCodes(minCompleted), ["QUORUM_NOT_ABOVE_ZERO"]);
    });
  }

  for (const minCompleted of [3, 70_000, Number.MAX_SAFE_INTEGER]) {
    it(`a quorum of ${minCompleted} of two members is QUORUM_ABOVE_DEPENDENCY_COUNT`, () => {
      assert.deepEqual(quorumCodes(minCompleted), ["QUORUM_ABOVE_DEPENDENCY_COUNT"]);
    });
  }

  for (const minCompleted of [1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
    it(`a quorum of ${minCompleted} is a mistake of the builder`, () => {
      assert.deepEqual(quorumCodes(minCompleted), ["GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"]);
    });
  }

  /** The codes for one task node that has to start `startBy` after its due time. */
  const deadlineCodes = (startBy: Duration): readonly string[] =>
    codesOf("ccc_node_deadline", (g) => {
      const a = g.task("a", stepTask, { id: "a", upstream: undefined }, { startBy: FirstAttempt(startBy) });

      return g.end({ output: a, completesWhen: AllOf([a]) });
    });

  it("a node deadline below zero has the code of a node deadline of zero", () => {
    assert.deepEqual(deadlineCodes(Duration.seconds(0)), ["DURATION_NOT_ABOVE_ZERO"]);
    assert.deepEqual(deadlineCodes(Duration.seconds(-5)), ["DURATION_NOT_ABOVE_ZERO"]);
  });

  it("the deadline of a node hook below zero has the code of a deadline of zero", () => {
    const hookTask = defineTask({
      name: "ccc_hook",
      input: h.stepEndHookInput(stepTask),
      output: h.none(),
      execution: "SHARED_ASYNC",
      timeout: second,
    });

    const hookCodes = (deadline: Duration): readonly string[] =>
      codesOf("ccc_node_hook", (g) => {
        const endHooks = [EndHook.task(hookTask, { startWithin: deadline })];
        const a = g.task("a", stepTask, { id: "a", upstream: undefined }, { endHooks });

        return g.end({ output: a, completesWhen: AllOf([a]) });
      });

    assert.ok(hookCodes(Duration.seconds(0)).includes("DURATION_NOT_ABOVE_ZERO"));
    assert.deepEqual(hookCodes(Duration.seconds(-5)), hookCodes(Duration.seconds(0)));
  });

  it("a child version that no workflow can have is a problem of its version and of the builder", () => {
    const child = defineGraph({ name: "ccc_far_version", version: 70_000, input: h.none(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });
    const parent = defineGraph({ name: "ccc_far_parent", version: 1, input: h.none(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });

    const result = check(
      Definitions({
        tasks: [stepImpl],
        workflows: [
          implement(child, {
            checkInputs: [null],
            build(g) {
              const a = g.task("a", stepTask, { id: "a", upstream: undefined });

              return g.end({ output: a, completesWhen: AllOf([a]) });
            },
          }),
          implement(parent, {
            checkInputs: [null],
            build(g) {
              const inner = g.child("inner", child, null);

              return g.end({ output: inner, completesWhen: AllOf([inner]) });
            },
          }),
        ],
      }),
    );

    assert.equal(result.kind, "ERR");
    const found = result.error.problems.map((problem) => `${problem.code} ${problem.subject.text}`);
    assert.ok(found.includes("VALUE_OUT_OF_BOUND workflow ccc_far_version version 70000"), found.join(" / "));
    assert.ok(found.includes("GRAPH_BUILDER_RAISED_ON_CHECK_INPUT workflow ccc_far_parent version 1 check input 0"), found.join(" / "));
  });
});

describe("check of a graph that starts itself", () => {
  const Pair = h.object({ left: h.int(), right: h.string() });

  const loop = defineGraph({ name: "ccc_loop", version: 1, input: Pair, output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });

  /** The problems of the graph `loop` whose node `inner` starts `loop` on the input that `next` gives. */
  function problemsOf(next: (input: h.infer<typeof Pair>) => h.infer<typeof Pair>): readonly string[] {
    const body = implement(loop, {
      checkInputs: [{ right: "r", left: 1 }],
      build(g, input) {
        const inner = g.child("inner", loop, next(input));

        return g.end({ output: inner, completesWhen: AllOf([inner]) });
      },
    });

    const result = check(Definitions({ workflows: [body] }));

    return result.kind === "ERR" ? result.error.problems.map((problem) => `${problem.code} ${problem.subject.text}`) : [];
  }

  const NESTS = ["GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR workflow ccc_loop version 1 node inner"];

  it("with its own input is GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR", () => {
    assert.deepEqual(problemsOf((input) => input), NESTS);
  });

  it("with an equal input is the same problem, in any order of the members", () => {
    assert.deepEqual(problemsOf((input) => ({ right: input.right, left: input.left })), NESTS);
    assert.deepEqual(problemsOf((input) => ({ left: input.left, right: input.right })), NESTS);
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
