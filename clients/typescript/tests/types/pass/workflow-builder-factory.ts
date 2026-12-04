// Compile-pass case of graph workflow builders from a user's factory function: the function returns a builder with a
// computed name, the app lists the builders that it returns, and a child graph node and a handle take them with their
// own types.

import {
  AllowFailed,
  defineGraphWorkflowBuilder,
  defineTask,
  h,
  type AnyGraphWorkflowBuilder,
  type GraphWorkflowBuilder,
  type GraphWorkflowHandleById,
  type GraphWorkflowOutput,
  type Horsies,
  type HorsiesConfig,
  type RunId,
} from "../../../horsies/src/index.ts";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

function expectType<T extends true>(): T | undefined {
  return undefined;
}

const countRows = defineTask({ name: "count_rows", input: { region: h.string(), day: h.string() }, output: h.int() });

const sumCounts = defineTask({
  name: "sum_counts",
  input: { first: h.taskOutcome(countRows), second: h.taskOutcome(countRows) },
  output: h.int(),
});

/** The daily count of `region`: one builder per region, named by the region. */
function dailyCount(region: string) {
  return defineGraphWorkflowBuilder(
    {
      name: `daily_count_${region}`,
      outputType: h.int(),
      parameters: { day: h.string() },
      checkCases: [{ day: "2026-12-04" }],
    },
    (g, { day }) => ({ output: g.task(countRows, { region, day }, { nodeId: `count_${region}` }) }),
  );
}

const eu = dailyCount("eu");
const us = dailyCount("us");

/** A parent of two factory builders: each child graph node has the factory builder's output type. */
const bothRegions = defineGraphWorkflowBuilder(
  {
    name: "daily_count_both",
    outputType: h.int(),
    parameters: { day: h.string() },
    checkCases: [{ day: "2026-12-04" }],
  },
  (g, { day }) => {
    const first = g.graphWorkflow(eu, { day }, { nodeId: "eu" });
    const second = g.graphWorkflow(us, { day }, { nodeId: "us" });

    return {
      output: g.task(sumCounts, { first, second }, { nodeId: "sum", allowFailedDependencies: AllowFailed.none }),
    };
  },
);

/** The builders of the app, from the factory and one by hand. */
export const builders: readonly AnyGraphWorkflowBuilder[] = [eu, us, bothRegions];

/** The part of the app config that lists the builders. */
export const listed: Pick<HorsiesConfig, "graphWorkflowBuilders" | "tasks"> = {
  tasks: [countRows, sumCounts],
  graphWorkflowBuilders: [eu, us, bothRegions],
};

/** A handle of a run of a factory builder reads the builder's output type. */
export function handleOf(app: Horsies, runId: RunId): GraphWorkflowHandleById<GraphWorkflowBuilderReturn<typeof eu>> {
  return app.graphWorkflowHandle(eu, runId);
}

type GraphWorkflowBuilderReturn<B> = B extends GraphWorkflowBuilder<infer _P, infer R> ? R : never;

expectType<Equal<GraphWorkflowOutput<GraphWorkflowBuilderReturn<typeof eu>>, number>>();

expectType<Equal<GraphWorkflowOutput<GraphWorkflowBuilderReturn<typeof bothRegions>>, number>>();
