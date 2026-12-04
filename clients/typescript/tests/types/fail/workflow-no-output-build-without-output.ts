// expect: TS2345 at 10
// A build of a builder with no `outputType` returns `output: noGraphOutput`; an object without the member is refused.
// The compiler reports a wrong return value of a block-bodied function argument at the function's first line.

import { defineGraphWorkflowBuilder, defineTask, h } from "../../../horsies/src/index.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const flow = defineGraphWorkflowBuilder({ name: "flow", parameters: {} },
  (g) => {
    const pinged = g.task(ping, {}, { nodeId: "ping" });

    return { successPolicy: { cases: [{ required: [pinged] }] } };
  },
);
