// expect: TS2322 at 11
// A definition with no `outputType` whose build returns an output node: a workflow with no `outputType` has no output
// node.

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const flow = defineGraphWorkflowBuilder({ name: "flow", parameters: {} }, (w) => ({
  output: w.task(ping, {}, { nodeId: "ping" }),
}));
