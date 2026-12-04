// expect: TS2322 at 13, TS2322 at 14
// The failure tolerance of a node is `AllowFailed.none` or `AllowFailed.all`; the old `true` and `false` are refused.

import { defineTask, defineGraphWorkflowBuilder, h } from "../../../horsies/src/index.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const flow = defineGraphWorkflowBuilder(
  { name: "flow", outputType: h.null(), parameters: {} },
  (g) => {
    const pinged = g.task(ping, {}, { nodeId: "first" });

    g.task(ping, {}, { nodeId: "second", waitsFor: [pinged], allowFailedDependencies: true });
    const after = g.task(ping, {}, { nodeId: "third", waitsFor: [pinged], allowFailedDependencies: false });

    return { output: after };
  },
);
