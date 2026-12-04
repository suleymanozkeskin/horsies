// expect: TS2353 at 10
// A node input with a member that the task does not declare.

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const report = defineTask({ name: "report", input: { day: h.string() }, output: h.null() });

export const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.null(), parameters: {} }, (w) => ({
  output: w.task(report, { day: "2026-11-26", extra: 1 }, { nodeId: "report" }),
}));
