// expect: TS2345 at 15, TS2339 at 17, TS2339 at 19, TS2339 at 21, TS2678 at 26
// The handle of a graph run is `app.graphWorkflowHandle(builder, runId)`; `app.workflowHandle` is gone. A handle names
// its run `runId` and its state `state()`; `workflowId` and `status()` are gone. A read error of a run that does not
// exist has the kind `runNotFound`, not `workflowNotFound`. The run id is a parsed `RunId`, not a plain string.

import { defineGraphWorkflowBuilder, defineTask, h, type GraphWorkflowReadError, type Horsies } from "../../../horsies/src/index.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.null(), parameters: {} }, (g) => ({
  output: g.task(ping, {}, { nodeId: "ping" }),
}));

export async function reads(app: Horsies): Promise<string> {
  const handle = app.graphWorkflowHandle(flow, "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a5b");

  void app.workflowHandle;

  await handle.status();

  return String(handle.workflowId);
}

export function textOf(error: GraphWorkflowReadError): string {
  switch (error.kind) {
    case "workflowNotFound":
      return "no run";
    default:
      return error.kind;
  }
}
