// Outside report service client and process helpers for keyed_send. Declared, not implemented. No Perennial name.

import type { ReportFormat } from "./domain";

export type ReportGenerateOutcome =
  | { readonly kind: "GENERATED"; readonly downloadUrl: string }
  | { readonly kind: "SOURCE_UNAVAILABLE"; readonly code: string };

export interface ReportServiceClient {
  generate(request: {
    readonly reportId: string;
    readonly format: ReportFormat;
    readonly idempotencyKey: string;
  }): Promise<ReportGenerateOutcome>;
}

export declare const reportService: ReportServiceClient;

export declare function readSetting(name: string): string;
export declare function printLine(text: string): void;
export declare function exitProcess(message: string): never;
