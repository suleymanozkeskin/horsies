// Plain domain types for keyed_send. No Perennial name.

export const REPORT_FORMATS = ["PDF", "CSV", "JSON"] as const;
export type ReportFormat = (typeof REPORT_FORMATS)[number];

export interface ReportInput {
  readonly reportId: string;
  readonly format: ReportFormat;
}

export interface ReportOutput {
  readonly downloadUrl: string;
}
