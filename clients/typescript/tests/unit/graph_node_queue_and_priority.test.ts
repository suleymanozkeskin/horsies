// `queue` and `priority` of a graph task node, and `priority` of a child node.

import assert from "node:assert/strict";
import { test } from "node:test";

import { AllOf, check, defineDurableFunction, defineGraph, Definitions, defineTask, Duration, h, HorsiesDefect, implement, ok, Queue } from "../../horsies/src/index.ts";
import type { GraphBuilder, GraphEnd } from "../../horsies/src/index.ts";
import { buildGraphBlueprintJson } from "../../horsies/src/engine/graph.ts";

const step = defineTask({ name: "node_step", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) });

const child = defineDurableFunction({ name: "node_child", version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: Duration.minutes(5) });

const OTHER = Queue("node_other", { priority: 9 });

type Bodies = Record<string, { readonly TASK?: Record<string, unknown>; readonly CHILD_WORKFLOW?: Record<string, unknown> }>;

function bodiesOf(build: (g: GraphBuilder, input: number) => GraphEnd<number>): Bodies {
  const caller = { kind: "SENT_BY_CALLER" } as const;
  const text = buildGraphBlueprintJson({ checkInputs: [1], build }, 1, caller, caller);
  // SAFETY: the blueprint JSON of the builder has this shape.
  const blueprint = JSON.parse(text) as { readonly nodes: readonly { readonly node_id: string; readonly body: Bodies[string] }[] };

  return Object.fromEntries(blueprint.nodes.map((node) => [node.node_id, node.body]));
}

test("a node carries the queue and the priority that it names", () => {
  const bodies = bodiesOf((g, input) => {
    const named = g.task("named", step, input, { queue: OTHER, priority: 1 });
    const run = g.child("child", child, input, { priority: 100 });

    return g.end({ output: named, completesWhen: AllOf([named, run]) });
  });

  assert.equal(bodies["named"]?.TASK?.["queue_override"], "node_other");
  assert.equal(bodies["named"]?.TASK?.["priority_override"], 1);
  assert.equal(bodies["child"]?.CHILD_WORKFLOW?.["priority_override"], 100);
});

test("a node that names no queue and no priority carries neither", () => {
  const bodies = bodiesOf((g, input) => {
    const plain = g.task("plain", step, input);
    const run = g.child("child", child, input);

    return g.end({ output: plain, completesWhen: AllOf([plain, run]) });
  });

  assert.equal(bodies["plain"]?.TASK?.["queue_override"], null);
  assert.equal(bodies["plain"]?.TASK?.["priority_override"], null);
  assert.equal(bodies["child"]?.CHILD_WORKFLOW?.["priority_override"], null);
});

const NOT_CARRIED = [1.5, Number.NaN, -32_769, 32_768, 40_000];

function problemsOfNodePriority(priority: number): readonly { readonly code: string; readonly detail: string }[] {
  const graph = defineGraph({ name: "node_priority", version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: Duration.minutes(5) });

  const body = implement(graph, {
    checkInputs: [1],
    build: (g, input) => {
      const a = g.task("a", step, input, { priority });

      return g.end({ output: a, completesWhen: AllOf([a]) });
    },
  });

  const checked = check(Definitions({ tasks: [implement(step, async (_attempt, n) => ok(n))], workflows: [body] }));

  assert.ok(checked.kind === "ERR", JSON.stringify(checked));

  return checked.error.problems;
}

test("the core answers VALUE_OUT_OF_BOUND for a whole priority outside 1 to 100", () => {
  for (const priority of [-32_768, -1, 0, 101, 256, 32_767]) {
    assert.deepEqual(problemsOfNodePriority(priority).map((problem) => problem.code), ["VALUE_OUT_OF_BOUND"], String(priority));
  }
});

test("a priority that the blueprint cannot carry is a mistake of the builder in check", () => {
  for (const priority of NOT_CARRIED) {
    const problems = problemsOfNodePriority(priority);

    assert.deepEqual(problems.map((problem) => problem.code), ["GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"], String(priority));
    assert.match(problems[0]?.detail ?? "", new RegExp(`is ${String(priority)}, not 1 to 100`));
  }
});

test("a build outside check raises for a priority that the blueprint cannot carry", () => {
  for (const priority of NOT_CARRIED) {
    assert.throws(
      () =>
        bodiesOf((g, input) => {
          const a = g.task("a", step, input, { priority });

          return g.end({ output: a, completesWhen: AllOf([a]) });
        }),
      (thrown) => thrown instanceof HorsiesDefect,
    );
  }
});
