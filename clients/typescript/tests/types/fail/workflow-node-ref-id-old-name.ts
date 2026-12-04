// expect: TS2339 at 12
// A node reference holds its node id as `nodeId`; it has no `id` member.

import { defineTask, defineGraphWorkflowBuilder, h } from "../../../horsies/src/index.ts";

const count = defineTask({ name: "count", input: {}, output: h.int() });

export const flow = defineGraphWorkflowBuilder(
  { name: "flow", outputType: h.int(), parameters: {} },
  (w) => {
    const counted = w.task(count, {}, { nodeId: "count" });
    const id: string = counted.id;

    return { output: id === "count" ? counted : counted };
  },
);
