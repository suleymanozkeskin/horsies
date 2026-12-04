// expect: TS2345 at 11
// A build that returns no output node for a declared outputType. The compiler reports a wrong return value of a
// block-bodied function argument at the function's first line, not at the return line (the accepted position).

import { defineTask, h } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder } from "../../../horsies/src/workflow/public.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.null(), parameters: {} },
  (w) => {
    const pinged = w.task(ping, {}, { nodeId: "ping" });

    return { successPolicy: { cases: [{ required: [pinged] }] } };
  },
);
