// N5: `requestEnd` on a graph run fails. A durable-function run and a graph run have two ref types; `requestEnd`
// takes only a `DurableRunRef`.
//
// Expected error (the line carries its `expect:` marker):
// - TS2379 "Argument of type 'GraphRunRef<...>' is not assignable to parameter of type 'AnyDurableRunRef' with
//   'exactOptionalPropertyTypes: true'" (TS2345 with that option off), elaborated as "Types of property 'form' are
//   incompatible: '"GRAPH"' is not assignable to '"DURABLE_FUNCTION"'".

import { Duration, WorkflowRunId } from "perennial-engine";

import { app, restockAll } from "./fixture";

export async function endRestock(runId: string): Promise<string> {
  const parsed = WorkflowRunId.parse(runId);
  if (parsed.kind !== "OK") return parsed.error.code;
  const run = restockAll.ref(parsed.value);
  const ended = await app.requestEnd(run, { window: Duration.hours(1), reason: "stop" }); // expect: TS2379
  return ended.kind;
}
