// Task definition and implementation for keyed_send.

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

import { reportService } from "./clients";
import { REPORT_FORMATS, type ReportFormat, type ReportInput, type ReportOutput } from "./domain";

export const REPORTS = Queue("reports", { priority: 1 });

const reportFormatSchema: Schema<ReportFormat> = h.enumOf(REPORT_FORMATS);

const reportInputSchema: Schema<ReportInput> = h.object({
  reportId: h.string(),
  format: reportFormatSchema,
});

const reportOutputSchema: Schema<ReportOutput> = h.object({
  downloadUrl: h.string(),
});

export const SourceUnavailable = defineError("SOURCE_UNAVAILABLE", h.object({ code: h.string() }));
export type SourceUnavailable = h.infer<typeof SourceUnavailable>;

export const generateReport = defineTask({
  name: "generate_report",
  input: reportInputSchema,
  output: reportOutputSchema,
  errors: [SourceUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: Duration.seconds(30),
  queue: REPORTS,
  retry: Retry.exponential({
    maxAttempts: 4,
    base: Duration.seconds(1),
    maxDelay: Duration.seconds(30),
    jitterPct: 20,
    on: [SourceUnavailable, ...PROCESS_LOSS_CODES],
  }),
  retention: Retention.days(14),
});

export const generateReportBody = implement(
  generateReport,
  async (attempt, input): Promise<TaskResult<ReportOutput, SourceUnavailable>> => {
    const outcome = await reportService.generate({
      reportId: input.reportId,
      format: input.format,
      idempotencyKey: attempt.operationKey,
    });
    switch (outcome.kind) {
      case "GENERATED":
        return ok({ downloadUrl: outcome.downloadUrl });
      case "SOURCE_UNAVAILABLE":
        return err(SourceUnavailable({ code: outcome.code }));
      default:
        return outcome satisfies never;
    }
  },
);
