// expect: TS2345 at 22
// resendStart does not take RELEASE_LINE_SUPERSEDED: an advance away from the release line of this build is migrating.

import { defineTask, defineGraphWorkflowBuilder, h, type Horsies } from "../../../horsies/src/index.ts";

declare const app: Horsies;

const count = defineTask({ name: "count", input: {}, output: h.int() });

const flow = defineGraphWorkflowBuilder({ name: "flow", outputType: h.int(), parameters: { n: h.int() }, checkCases: [{ n: 1 }] }, (w) => {
  const counted = w.task(count, {}, { nodeId: "count" });

  w.task(count, {}, { nodeId: "hidden", waitsFor: [counted] });

  return { output: counted };
});

export async function retry(): Promise<void> {
  const started = await app.start(flow, { n: 1 });

  if (!started.ok && started.error.code === "RELEASE_LINE_SUPERSEDED") {
    void (await app.resendStart(started.error));
  }
}
