// expect: TS2353 at 10
// The id of a node is `nodeId`; `id` is no node option.

import { defineTask, defineGraphWorkflowBuilder, h } from "../../../horsies/src/index.ts";

const count = defineTask({ name: "count", input: {}, output: h.int() });

export const flow = defineGraphWorkflowBuilder(
  { name: "flow", outputType: h.int(), parameters: {} },
  (w) => ({ output: w.task(count, {}, { id: "count" }) }),
);
