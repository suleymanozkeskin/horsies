// expect: TS2353 at 10, TS2305 at 6, TS2339 at 15
// A task takes the graph context with `graphContext: true`, and its runtime reads it as `runtime.graphContext`;
// `workflowContext` and the type `WorkflowContext` are gone.

import { defineTask, h, type Horsies } from "../../../horsies/src/index.ts";
import type { WorkflowContext } from "../../../horsies/src/index.ts";

declare const app: Horsies;

const old = defineTask({ name: "old", input: {}, output: h.null(), workflowContext: true });

const audit = defineTask({ name: "audit", input: {}, output: h.null(), graphContext: true });

export const implementation = app.implement(audit, (_input, runtime) => {
  void runtime.workflowContext;

  return runtime.ok(null);
});

export type Old = WorkflowContext | typeof old;
