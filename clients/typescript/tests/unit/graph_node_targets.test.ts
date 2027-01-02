// The scan of a graph builder: the targets of its node calls are step definitions of the version, on each branch of the
// builder. A call whose target the scan cannot name lists its candidates in `among`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { AllOf, defineDurableFunction, defineGraph, defineTask, Definitions, Duration, h, implement, ok, RunDeadline } from "../../perennial/src/index.ts";
import type { GraphBody } from "../../perennial/src/index.ts";
import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import { readSourceFile } from "../../perennial/src/engine/source_text.ts";

const TASK = { input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) } as const;
const WORKFLOW = { version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE } as const;

const Small = defineTask({ name: "gnt_small", ...TASK });
const Large = defineTask({ name: "gnt_large", ...TASK });
const Unlisted = defineTask({ name: "gnt_unlisted", ...TASK });

/** One fixed name that is not the one of the declaration, as a renamed import gives it. */
const RenamedLarge = Large;
const Review = defineDurableFunction({ name: "gnt_review", ...WORKFLOW });
const Plain = defineGraph({ name: "gnt_plain", ...WORKFLOW });
const Declared = defineGraph({ name: "gnt_declared", ...WORKFLOW, otherTargets: [Small, Large] });

interface Checked {
  readonly stepDefinitions: readonly string[];
  readonly problems: readonly (readonly [string, string])[];
}

/** The step definitions of the graph, and its host problems, as the check sends them to the core. */
function checked(graph: typeof Plain, build: GraphBody<number, number>["build"]): Checked {
  const definitions = Definitions({
    tasks: [Small, Large].map((task) => implement(task, async (_attempt, value) => ok(value))),
    workflows: [implement(Review, async (_ctx, value) => ok(value)), implement(graph, { checkInputs: [1], build })],
  });

  const { bundleJson } = serializeDefinitions(definitions, { parseProgram: parseWithAcorn, readSource: readSourceFile });

  // SAFETY: the bundle is the JSON object that the serializer writes.
  const bundle = JSON.parse(bundleJson) as {
    readonly definitions: {
      readonly workflow_versions: readonly {
        readonly workflow_name: string;
        readonly step_definitions: readonly { readonly kind: string; readonly name: string }[];
      }[];
    };
    readonly host_problems: readonly { readonly code: string; readonly detail: string }[];
  };

  const version = bundle.definitions.workflow_versions.find((entry) => entry.workflow_name === graph.name);

  return {
    stepDefinitions: (version?.step_definitions ?? []).map((target) => `${target.kind}:${target.name}`).toSorted(),
    problems: bundle.host_problems.map((problem) => [problem.code, problem.detail]),
  };
}

describe("the targets of a graph builder", () => {
  it("are step definitions also on a branch that no check input takes", () => {
    const { stepDefinitions, problems } = checked(Plain, (g, value) => {
      if (value > 100) {
        const large = g.task("large", Large, value);
        const reviewed = g.child("reviewed", Review, value, { waitsFor: AllOf([large]) });

        return g.end({ output: reviewed, completesWhen: AllOf([reviewed]) });
      }

      const small = g.task("small", Small, value);

      return g.end({ output: small, completesWhen: AllOf([small]) });
    });

    assert.deepEqual(stepDefinitions, ["TASK:gnt_large", "TASK:gnt_small", "WORKFLOW:gnt_review"]);
    assert.deepEqual(problems, []);
  });

  it("are refused with no otherTargets when the scan cannot name one", () => {
    const { problems } = checked(Plain, (g, value) => {
      const picked = value > 100 ? Large : Small;
      const work = g.task("work", picked, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    });

    assert.deepEqual(problems.map(([code]) => code), ["WAIT_TARGETS_NOT_DECLARED"]);
    assert.match(problems[0]?.[1] ?? "", /^the builder calls task at .* with `picked`, a name that the builder sets itself/u);
  });

  it("are refused with no otherTargets when the builder object goes to other code", () => {
    const { problems } = checked(Plain, (g, value) => {
      const held = { builder: g };
      const work = held.builder.task("work", Small, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    });

    assert.deepEqual(problems.map(([code]) => code), ["WAIT_TARGETS_NOT_DECLARED"]);
  });

  it("are one problem for each call that the scan cannot name, also beside an otherTargets", () => {
    const { problems } = checked(Declared, (g, value) => {
      const picked = value > 100 ? Large : Small;
      const before = g.task("before", Small, value);
      const work = g.task("work", picked, value, { waitsFor: AllOf([before]) });
      const after = g.task("after", picked, value, { waitsFor: AllOf([work]) });

      return g.end({ output: after, completesWhen: AllOf([after]) });
    });

    assert.deepEqual(problems.map(([code]) => code), ["WAIT_TARGETS_NOT_DECLARED", "WAIT_TARGETS_NOT_DECLARED"]);
    assert.notEqual(problems[0]?.[1], problems[1]?.[1]);
  });

  it("are one finding beside an otherTargets for a fixed name that the scan does not follow, such as a renamed import", () => {
    const { problems } = checked(Declared, (g, value) => {
      const work = g.task("work", RenamedLarge, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    });

    assert.deepEqual(problems.map(([code]) => code), ["WAIT_TARGET_NOT_NAMED"]);
  });

  it("are the definitions in the among of a node", () => {
    const { problems } = checked(Plain, (g, value) => {
      const work = g.task("work", value > 100 ? Large : Small, value, { among: [Small, Large] });

      return g.end({ output: work, completesWhen: AllOf([work]) });
    });

    assert.deepEqual(problems, []);
  });

  it("give no finding beside an otherTargets when the scan names each one", () => {
    const { problems } = checked(Declared, (g, value) => {
      const work = g.task("work", Small, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    });

    assert.deepEqual(problems, []);
  });

  it("are refused on a branch that no check input takes when the definitions do not list one, and not twice on a checked branch", () => {
    const onAnotherBranch = checked(Plain, (g, value) => {
      const work = value > 100 ? g.task("work", Unlisted, value) : g.task("work", Small, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    });

    assert.deepEqual(onAnotherBranch.problems.map(([code]) => code), ["WAIT_TARGETS_NOT_DECLARED"]);

    // The core refuses the node of a checked graph at its place.
    const onACheckedBranch = checked(Plain, (g, value) => {
      const work = g.task("work", Unlisted, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    });

    assert.deepEqual(onACheckedBranch.problems, []);
  });
});
