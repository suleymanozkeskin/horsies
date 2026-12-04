// Compile-pass cases of a builder with no outputType: the build returns output: noGraphOutput; get reads
// NoGraphOutput; a child graph node of it gives NoGraphOutput, which an h.taskOutcome parameter of the
// builder takes; resultFor of that node by a handle of the id gives NoGraphOutput.

import {
  defineTask,
  defineGraphWorkflowBuilder,
  h,
  type Horsies,
  type NodeRef,
  noGraphOutput,
  type NoGraphOutput,
  type ParameterSchemas,
  type GraphWorkflowOutput,
  type GraphWorkflowBuilder,
  WorkflowId,
} from "../../../horsies/src/index.ts";

declare const app: Horsies;

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

function expectType<T extends true>(): T | undefined {
  return undefined;
}

const ping = defineTask({ name: "ping", input: {}, output: h.int() });

export const fanout = defineGraphWorkflowBuilder({ name: "fanout", parameters: {} }, (w) => {
  const root = w.task(ping, {}, { nodeId: "root" });
  const left = w.task(ping, {}, { nodeId: "left", waitsFor: [root] });

  w.task(ping, {}, { nodeId: "right", waitsFor: [root] });

  return { output: noGraphOutput, successPolicy: { cases: [{ required: [left] }] } };
});

/** A build with no output node returns output: noGraphOutput and nothing else. */
export const bare = defineGraphWorkflowBuilder({ name: "bare", parameters: {} }, (w) => {
  w.task(ping, {}, { nodeId: "only" });

  return { output: noGraphOutput };
});

type BuildOf<W> = W extends GraphWorkflowBuilder<ParameterSchemas, infer R> ? R : never;

expectType<Equal<GraphWorkflowOutput<BuildOf<typeof fanout>>, NoGraphOutput>>();

expectType<Equal<GraphWorkflowOutput<BuildOf<typeof bare>>, NoGraphOutput>>();

const afterFanout = defineTask({ name: "after_fanout", input: { done: h.taskOutcome(fanout) }, output: h.int() });

export const parent = defineGraphWorkflowBuilder(
  { name: "parent", outputType: h.int(), parameters: {} },
  (w) => {
    const child = w.graphWorkflow(fanout, {}, { nodeId: "child" });

    expectType<Equal<typeof child, NodeRef<NoGraphOutput, string, "child">>>();

    return { output: w.task(afterFanout, { done: child }, { nodeId: "after" }) };
  },
);

export async function readResults(workflowId: WorkflowId): Promise<void> {
  const started = await app.start(fanout, {});

  if (started.ok) {
    const read = await started.value.get({ waitMs: 1_000 });

    expectType<Equal<typeof read, Awaited<ReturnType<typeof started.value.get>>>>();

    if (read.ok && read.value.kind === "succeeded") {
      expectType<Equal<typeof read.value.value, NoGraphOutput>>();
    }
  }

  const byId = app.workflowHandle(parent, workflowId);
  const child = await byId.resultFor("child", fanout);

  if (child.ok && child.value.kind === "succeeded") {
    expectType<Equal<typeof child.value.value, NoGraphOutput>>();
  }
}
