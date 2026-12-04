// expect: TS2353 at 14
// A child workflow with params: {} takes {} only.

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

const child = defineGraphWorkflowBuilder({ name: "child", outputType: h.null(), parameters: {} }, (w) => ({
  output: w.task(ping, {}, { nodeId: "ping" }),
}));

export const parent = defineGraphWorkflowBuilder({ name: "parent", outputType: h.null(), parameters: {} }, (w) => ({
  output: w.graphWorkflow(child, { region: "eu" }, { nodeId: "child" }),
}));
