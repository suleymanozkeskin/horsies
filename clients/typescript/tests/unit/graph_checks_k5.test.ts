// The checks of the graph builder run: builder identity (NODE_OF_ANOTHER_BUILDER), the stand-in that throws
// (NODE_VALUE_USED_OUTSIDE_INPUT) and the nesting walk (CHILD_NESTING_CANNOT_END).
// Needs the addon: set PERENNIAL_NATIVE_ADDON_PATH.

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
  RunDeadline,
} from "../../perennial/src/index.ts";
import { buildGraphBlueprintJson, GraphBuildMistake } from "../../perennial/src/engine/graph.ts";
import type { GraphBody, Node } from "../../perennial/src/index.ts";

const queue = Queue("default", { priority: 1 });

const stepTask = defineTask({
  name: "k5_step",
  input: h.object({ id: h.string(), upstream: h.optional(h.int()) }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const stepImpl = implement(stepTask, async () => ok(1));

function graphDefinition(name: string) {
  return defineGraph({
    name,
    version: 1,
    input: h.object({ id: h.string() }),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue,
    deadline: RunDeadline.after(Duration.minutes(5)),
    retention: Retention.days(7),
  });
}

function bodyOf(build: GraphBody<null, number>["build"]): GraphBody<null, number> {
  return { checkInputs: [null], build };
}

const origin = { kind: "SENT_BY_CALLER" } as const;

function mistakeOf(run: () => unknown): GraphBuildMistake {
  try {
    run();
  } catch (error) {
    assert.ok(error instanceof GraphBuildMistake, `expected a GraphBuildMistake, got ${String(error)}`);

    return error;
  }

  return assert.fail("the builder did not throw");
}

describe("builder identity", () => {
  it("a node of an earlier run of the builder in waitsFor is NODE_OF_ANOTHER_BUILDER", () => {
    let kept: Node | undefined;

    const body = bodyOf((g) => {
        const own = g.task("a", stepTask, { id: "a", upstream: undefined });

        if (kept === undefined) {
          kept = own;
        }

        const next = g.task("b", stepTask, { id: "b", upstream: undefined }, { waitsFor: AllOf([kept]) });

        return g.end({ output: next, completesWhen: AllOf([next]) });
    });

    buildGraphBlueprintJson(body, null, origin, origin);
    assert.equal(mistakeOf(() => buildGraphBlueprintJson(body, null, origin, origin)).code, "NODE_OF_ANOTHER_BUILDER");
  });

  it("a node of an earlier run in a join is NODE_OF_ANOTHER_BUILDER", () => {
    let kept: Node | undefined;

    const body = bodyOf((g) => {
        const own = g.task("a", stepTask, { id: "a", upstream: undefined });

        kept ??= own;

        return g.end({ output: own, completesWhen: AllOf([kept]) });
    });

    buildGraphBlueprintJson(body, null, origin, origin);
    assert.equal(mistakeOf(() => buildGraphBlueprintJson(body, null, origin, origin)).code, "NODE_OF_ANOTHER_BUILDER");
  });

  it("a value of an earlier run bound to an input is NODE_OF_ANOTHER_BUILDER", () => {
    let kept: number | undefined;

    const body = bodyOf((g) => {
        const own = g.task("a", stepTask, { id: "a", upstream: undefined });

        kept ??= own.value();

        const next = g.task("b", stepTask, { id: "b", upstream: kept }, { waitsFor: AllOf([own]) });

        return g.end({ output: next, completesWhen: AllOf([next]) });
    });

    buildGraphBlueprintJson(body, null, origin, origin);
    assert.equal(mistakeOf(() => buildGraphBlueprintJson(body, null, origin, origin)).code, "NODE_OF_ANOTHER_BUILDER");
  });
});

describe("the stand-in of a node value", () => {
  it("reading a member of a node value is NODE_VALUE_USED_OUTSIDE_INPUT", () => {
    const body = bodyOf((g) => {
        const own = g.task("a", stepTask, { id: "a", upstream: undefined });
        void `${String(own.value())}`;

        return g.end({ output: own, completesWhen: AllOf([own]) });
    });

    assert.equal(mistakeOf(() => buildGraphBlueprintJson(body, null, origin, origin)).code, "NODE_VALUE_USED_OUTSIDE_INPUT");
  });

  it("a stand-in inside a nested value of an input is NODE_VALUE_USED_OUTSIDE_INPUT", () => {
    const body = bodyOf((g) => {
        const own = g.task("a", stepTask, { id: "a", upstream: undefined });
        // SAFETY: the test passes a stand-in inside a nested value on purpose.
        const nested = { id: "b", upstream: { deeper: own.value() } } as unknown as { id: string; upstream: undefined };
        const next = g.task("b", stepTask, nested, { waitsFor: AllOf([own]) });

        return g.end({ output: next, completesWhen: AllOf([next]) });
    });

    assert.equal(mistakeOf(() => buildGraphBlueprintJson(body, null, origin, origin)).code, "NODE_VALUE_USED_OUTSIDE_INPUT");
  });

  it("a stand-in passed whole as a member of an input is a binding, with no mistake", () => {
    const body = bodyOf((g) => {
        const own = g.task("a", stepTask, { id: "a", upstream: undefined });
        const next = g.task("b", stepTask, { id: "b", upstream: own.value() }, { waitsFor: AllOf([own]) });

        return g.end({ output: next, completesWhen: AllOf([next]) });
    });

    assert.doesNotThrow(() => buildGraphBlueprintJson(body, null, origin, origin));
  });
});

describe("check reports the builder mistakes and the nesting", () => {
  it("check names NODE_OF_ANOTHER_BUILDER with the check input as subject", () => {
    const graph = graphDefinition("k5_identity_graph");
    let kept: Node | undefined;

    const result = check(
      Definitions({
        tasks: [stepImpl],
        workflows: [
          implement(graph, {
            checkInputs: [{ id: "x" }, { id: "y" }],
            build(g) {
              const own = g.task("a", stepTask, { id: "a", upstream: undefined });

              kept ??= own;

              return g.end({ output: own, completesWhen: AllOf([kept]) });
            },
          }),
        ],
      }),
    );

    assert.equal(result.kind, "ERR");

    const problem = result.error.problems.find((p) => p.code === "NODE_OF_ANOTHER_BUILDER");

    assert.ok(problem !== undefined);
    assert.equal(JSON.stringify(problem.subject).includes("k5_identity_graph"), true);
  });

  it("check names CHILD_NESTING_CANNOT_END for two graphs that start each other with no wait", () => {
    const left = graphDefinition("k5_left_graph");
    const right = graphDefinition("k5_right_graph");

    const result = check(
      Definitions({
        tasks: [stepImpl],
        workflows: [
          implement(left, {
            checkInputs: [{ id: "x" }],
            build(g) {
              const child = g.child("c", right, { id: "x" });

              return g.end({ output: child, completesWhen: AllOf([child]) });
            },
          }),
          implement(right, {
            checkInputs: [{ id: "x" }],
            build(g) {
              const child = g.child("c", left, { id: "x" });

              return g.end({ output: child, completesWhen: AllOf([child]) });
            },
          }),
        ],
      }),
    );

    assert.equal(result.kind, "ERR");

    assert.equal(result.error.problems.some((p) => p.code === "CHILD_NESTING_CANNOT_END"), true);
  });

  it("check refuses a cleanup node behind a node that the end needs, and accepts one behind a node that may fail", () => {
    const graph = graphDefinition("k5_cleanup_graph");

    const codesOf = (body: GraphBody<{ readonly id: string }, number>): readonly string[] => {
      const result = check(Definitions({ tasks: [stepImpl], workflows: [implement(graph, body)] }));

      return result.kind === "OK" ? [] : result.error.problems.map((problem) => problem.code);
    };

    const neverCleansUp = codesOf({
      checkInputs: [{ id: "x" }],
      build(g) {
        const work = g.task("work", stepTask, { id: "work", upstream: undefined });
        const report = g.task("report", stepTask, { id: "report", upstream: undefined }, { waitsFor: AllOf([work]) });
        const cleanup = g.task("cleanup", stepTask, { id: "cleanup", upstream: undefined }, { waitsFor: AllOf([work.ended()]) });

        return g.end({ output: report, completesWhen: AllOf([report, cleanup]) });
      },
    });

    const cleansUp = codesOf({
      checkInputs: [{ id: "x" }],
      build(g) {
        const work = g.task("work", stepTask, { id: "work", upstream: undefined });
        const report = g.task("report", stepTask, { id: "report", upstream: undefined }, { waitsFor: AllOf([work]) });
        const cleanup = g.task("cleanup", stepTask, { id: "cleanup", upstream: undefined }, { waitsFor: AllOf([work.ended()]) });

        return g.end({ output: cleanup, completesWhen: AllOf([cleanup, report.ended()]) });
      },
    });

    assert.deepEqual(neverCleansUp, ["ENDED_NODE_REQUIRED_BY_END_JOIN"]);
    assert.deepEqual(cleansUp, []);
  });

  it("check names no nesting problem for a child that has an end", () => {
    const parent = graphDefinition("k5_parent_graph");
    const leaf = graphDefinition("k5_leaf_graph");

    const result = check(
      Definitions({
        tasks: [stepImpl],
        workflows: [
          implement(parent, {
            checkInputs: [{ id: "x" }],
            build(g) {
              const child = g.child("c", leaf, { id: "x" });

              return g.end({ output: child, completesWhen: AllOf([child]) });
            },
          }),
          implement(leaf, {
            checkInputs: [{ id: "x" }],
            build(g) {
              const own = g.task("a", stepTask, { id: "a", upstream: undefined });

              return g.end({ output: own, completesWhen: AllOf([own]) });
            },
          }),
        ],
      }),
    );

    const problems = result.kind === "OK" ? [] : result.error.problems;

    assert.equal(problems.some((p) => p.code === "CHILD_NESTING_CANNOT_END"), false);
  });
});
