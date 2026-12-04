// expect: TS2353 at 11, TS2353 at 18
// `defineGraphWorkflowBuilder` declares its input as `parameters` and its result as `outputType`; the build returns the output
// node as `output`. The keys `params` and `output` of the definition are gone.

import { defineTask, defineGraphWorkflowBuilder, h } from "../../../horsies/src/index.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const withParams = defineGraphWorkflowBuilder(
  {
    params: { region: h.string() },
    name: "with_params",
    outputType: h.null(),
  },
  (w) => ({ output: w.task(ping, {}, { nodeId: "a" }) }),
);

export const withOutput = defineGraphWorkflowBuilder({ output: h.null(), name: "o", parameters: {} }, (w) => ({
  output: w.task(ping, {}, { nodeId: "a" }),
}));
