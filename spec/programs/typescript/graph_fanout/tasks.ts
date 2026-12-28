// Tasks for graph_fanout: process_file (fan-out) and summarize (fan-in).

import {
  defineError,
  defineTask,
  Duration,
  err,
  h,
  implement,
  ok,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  type Schema,
  type TaskResult,
} from "perennial-engine";

import { fileProcessor } from "./clients";
import type { BatchSummary, ProcessFileInput, ProcessFileOutput } from "./domain";

export const FILES = Queue("files", { priority: 1 });
export const WORKFLOWS = Queue("workflows", { priority: 2 });

const processFileInputSchema: Schema<ProcessFileInput> = h.object({
  fileName: h.string(),
});

const processFileOutputSchema: Schema<ProcessFileOutput> = h.object({
  byteCount: h.int(),
});

export const batchSummarySchema: Schema<BatchSummary> = h.object({
  goodFiles: h.int(),
  corruptFiles: h.int(),
  unfinishedFiles: h.int(),
  totalBytes: h.int(),
});

export const FileCorrupt = defineError("FILE_CORRUPT", h.object({ fileName: h.string(), reason: h.string() }));
export type FileCorrupt = h.infer<typeof FileCorrupt>;

const FILE_RETRY = Retry.fixed({
  maxAttempts: 3,
  delay: Duration.seconds(2),
  on: PROCESS_LOSS_CODES,
});
const FILE_TIMEOUT = Duration.seconds(30);
const FILE_RETENTION = Retention.days(14);

export const processFile = defineTask({
  name: "process_file",
  input: processFileInputSchema,
  output: processFileOutputSchema,
  errors: [FileCorrupt],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: FILE_TIMEOUT,
  queue: FILES,
  retry: FILE_RETRY,
  retention: FILE_RETENTION,
});

export const processFileBody = implement(
  processFile,
  async (_attempt, input): Promise<TaskResult<ProcessFileOutput, FileCorrupt>> => {
    const result = await fileProcessor.process(input.fileName);
    switch (result.kind) {
      case "PROCESSED":
        return ok({ byteCount: result.byteCount });
      case "CORRUPT":
        return err(FileCorrupt({ fileName: input.fileName, reason: result.reason }));
      default:
        return result satisfies never;
    }
  },
);

// The input of the summary node holds the outcome of every file node. `h.nodeOutcome` reads the task definition, so
// this schema lives after `processFile`.
export const SummarizeInput = h.object({
  outcomes: h.array(h.nodeOutcome(processFile)),
});
export type SummarizeInput = h.infer<typeof SummarizeInput>;

export const summarize = defineTask({
  name: "summarize",
  input: SummarizeInput,
  output: batchSummarySchema,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: FILE_TIMEOUT,
  queue: FILES,
  retry: FILE_RETRY,
  retention: FILE_RETENTION,
});

export const summarizeBody = implement(summarize, async (_attempt, input): Promise<TaskResult<BatchSummary>> => {
  let goodFiles = 0;
  let corruptFiles = 0;
  let unfinishedFiles = 0;
  let totalBytes = 0;

  for (const outcome of input.outcomes) {
    switch (outcome.kind) {
      case "COMPLETED":
        goodFiles += 1;
        totalBytes += outcome.value.byteCount;
        break;
      case "FILE_CORRUPT":
        corruptFiles += 1;
        break;
      case "NOT_COMPLETED":
      case "NODE_NOT_ENDED":
        // Any other end, a skipped node included, or a node that had not ended.
        unfinishedFiles += 1;
        break;
      default:
        return outcome satisfies never;
    }
  }

  return ok({ goodFiles, corruptFiles, unfinishedFiles, totalBytes });
});
