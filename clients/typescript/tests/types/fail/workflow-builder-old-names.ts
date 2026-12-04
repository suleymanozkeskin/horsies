// expect: TS2305 at 6, TS2305 at 7, TS2353 at 13, TS2353 at 18, TS2339 at 23
// A graph workflow builder is `defineGraphWorkflowBuilder`; `defineWorkflow` and `WorkflowContract` are gone. The builder
// name identifies the graph, so a definition has no `definitionKey`; the error rule `onError` is a member of the object
// that the build returns, not of the definition; a child graph node is `g.graphWorkflow`, not `w.subWorkflow`.

import { defineWorkflow } from "../../../horsies/src/index.ts";
import type { WorkflowContract } from "../../../horsies/src/index.ts";
import { defineGraphWorkflowBuilder, defineTask, h } from "../../../horsies/src/index.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

export const keyed = defineGraphWorkflowBuilder(
  { name: "keyed", definitionKey: "tests.keyed.v1", outputType: h.null(), parameters: {} },
  (g) => ({ output: g.task(ping, {}, { nodeId: "ping" }) }),
);

export const paused = defineGraphWorkflowBuilder(
  { name: "paused", onError: "pause", outputType: h.null(), parameters: {} },
  (g) => ({ output: g.task(ping, {}, { nodeId: "ping" }) }),
);

export const parent = defineGraphWorkflowBuilder({ name: "parent", outputType: h.null(), parameters: {} }, (g) => ({
  output: g.subWorkflow(paused, {}, { nodeId: "child" }),
}));

export type Old = WorkflowContract | typeof defineWorkflow;
