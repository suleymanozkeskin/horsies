// Graph process_batch: run-time fan-out over fileNames, fan-in into summarize after all file nodes end.

import { AllOf, defineGraph, Duration, h, implement, outcomesOf, Retention, RunDeadline, type Schema } from "perennial-engine";

import type { BatchInput } from "./domain";
import { batchSummarySchema, processFile, summarize, WORKFLOWS } from "./tasks";

const batchInputSchema: Schema<BatchInput> = h.object({
  fileNames: h.array(h.string()),
});

export const processBatch = defineGraph({
  name: "process_batch",
  version: 1,
  input: batchInputSchema,
  output: batchSummarySchema,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  queue: WORKFLOWS,
  retention: Retention.days(14),
});

export const processBatchBody = implement(processBatch, {
  checkInputs: [{ fileNames: ["a.csv", "b.csv"] }, { fileNames: [] }],
  build(g, input) {
    const fileNodes = input.fileNames.map((fileName, i) => g.task(`file_${i}`, processFile, { fileName }));
    // The summary waits for every file node to end, with any outcome. With no file it waits for nothing.
    const [firstFile, ...otherFiles] = fileNodes;
    const allEnded =
      firstFile === undefined ? undefined : AllOf([firstFile.ended(), ...otherFiles.map((node) => node.ended())]);

    const summaryNode = g.task("summarize", summarize, { outcomes: outcomesOf(fileNodes) }, { waitsFor: allEnded });
    return g.end({ output: summaryNode, completesWhen: AllOf([summaryNode]) });
  },
});
