// expect: TS2353 at 17
// `Horsies.create` lists the graph workflow builders of the app as `graphWorkflowBuilders`; `workflows` is gone.

import { defineGraphWorkflowBuilder, defineTask, h, Horsies, OutageTolerance } from "../../../horsies/src/index.ts";

const ping = defineTask({ name: "ping", input: {}, output: h.null() });

const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.null(), parameters: {} }, (g) => ({
  output: g.task(ping, {}, { nodeId: "ping" }),
}));

export const created = Horsies.create({
  database: { databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" } },
  databaseOutageTolerance: OutageTolerance.none(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  tasks: [ping],
  workflows: [flow],
});
