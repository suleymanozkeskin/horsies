// expect: TS2322 at 18
// A child param of another type than the child's params declare.

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const ping = defineTask({ name: "ping", input: { region: h.string() }, output: h.null() });

const child = defineGraphWorkflowBuilder(
  { name: "child", outputType: h.null(), parameters: { region: h.string() }, checkCases: [{ region: "eu" }] },
  (w, { region }) => ({ output: w.task(ping, { region }, { nodeId: "ping" }) }),
);

export const parent = defineGraphWorkflowBuilder(
  { name: "parent", outputType: h.null(), parameters: {} },
  (w) => ({
    output: w.graphWorkflow(child,
      { region: 7 },
      { nodeId: "child" }),
  }),
);
