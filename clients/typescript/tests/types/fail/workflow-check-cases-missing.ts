// expect: TS2345 at 9
// A workflow with params and no check cases.

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const ping = defineTask({ name: "ping", input: { n: h.int() }, output: h.null() });

export const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.null(), parameters: { n: h.int() } },
  (w, { n }) => ({ output: w.task(ping, { n }, { nodeId: "ping" }) }),
);
