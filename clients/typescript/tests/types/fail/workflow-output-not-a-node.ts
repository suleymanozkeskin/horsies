// expect: TS2322 at 10
// The output of a build is a node.

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.null(), parameters: {} }, (_w) => ({
  output: "ping",
}));

export const used = ping;
