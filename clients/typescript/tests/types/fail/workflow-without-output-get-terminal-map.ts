// expect: TS2339 at 21
// The result of `get` of a graph with no output node is NoGraphOutput: it holds no map of terminal nodes.

import { defineTask, defineGraphWorkflowBuilder, h, type Horsies, noGraphOutput } from "../../../horsies/src/index.ts";

declare const app: Horsies;

const ping = defineTask({ name: "ping", input: {}, output: h.int() });

const fanout = defineGraphWorkflowBuilder({ name: "fanout", parameters: {} }, (w) => {
  w.task(ping, {}, { nodeId: "only" });

  return { output: noGraphOutput };
});

export async function terminalMap(): Promise<void> {
  const started = await app.start(fanout, {});
  const read = started.ok ? await started.value.get() : undefined;

  if (read?.ok && read.value.kind === "succeeded") {
    void read.value.value.byNodeId;
  }
}
