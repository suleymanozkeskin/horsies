// expect: TS2345 at 10
// A node with no node id: every node names its `nodeId`.

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.null(), parameters: {} }, (w) => ({
  output: w.task(ping, {}, {}),
}));
