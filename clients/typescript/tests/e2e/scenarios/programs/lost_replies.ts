// Scenario FLT-08: lost replies of write calls, on the test runtime.

import {
  AllOf,
  Duration,
  Retry,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import { BODY_TIMEOUT, RETENTION, factsOf,
  scenarioDefinitions,
} from "./common.ts";

export const WORKFLOW_DEADLINE = Duration.hours(3);
export const NUDGE_WINDOW = Duration.hours(1);

export const Nudge = defineSignal({
  name: "flt08_nudge",
  payload: h.object({ note: h.string() }),
  bufferLimit: 4,
});

export interface Label {
  readonly label: string;
}

export interface Done {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly echo: TaskDefinition<Label, Done, never>;
  readonly quick: DurableFunctionDefinition<Label, Done, never>;
  readonly collector: DurableFunctionDefinition<Label, Done, never>;
  readonly oneNode: GraphDefinition<Label, Done>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const echo = defineTask({
    name: "flt08_echo",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "ISOLATED",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const echoBody = implement(echo, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("echo", value.label, facts);
    await ledger.applyEffect("echo", value.label, facts);

    return ok({ label: value.label });
  });

  const quick = defineDurableFunction({
    name: "flt08_quick",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "ISOLATED",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const quickBody = implement(quick, async (_ctx, value) => ok({ label: value.label }));

  const collector = defineDurableFunction({
    name: "flt08_collector",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "ISOLATED",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Nudge],
  });

  const collectorBody = implement(collector, async (ctx, value) => {
    for (let index = 0; index < 2; index += 1) {
      const waited = await ctx.wait(Nudge.arrival(), { until: NUDGE_WINDOW });

      if (waited.kind === "TIME_REACHED") {
        return ok({ label: `${value.label} expired` });
      }

      if (waited.kind !== "SIGNAL_RECEIVED") {
        throw new Error(`collector: unexpected wait ${JSON.stringify(waited)}`);
      }
    }

    return ok({ label: value.label });
  });

  const oneNode = defineGraph({
    name: "flt08_one_node",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "ISOLATED",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const oneNodeBody = implement(oneNode, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const node = g.task("echo", echo, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [echoBody],
      workflows: [quickBody, collectorBody, oneNodeBody],
    }),
    echo,
    quick,
    collector,
    oneNode,
  };

  return cached;
}
