import type { Instant } from "perennial-engine";

export interface WebhookDeliveryRequest {
  readonly eventId: string;
  readonly customerId: string;
  readonly url: string;
  readonly bodyJson: string;
}

export interface WebhookReceipt {
  readonly eventId: string;
  readonly status: number;
  readonly deliveredAt: Date;
}

export type HttpStatusClass = "SUCCESS" | "CLIENT_ERROR" | "SERVER_ERROR";

export function classifyHttpStatus(status: number): HttpStatusClass {
  if (status >= 200 && status < 300) {
    return "SUCCESS";
  }
  if (status >= 400 && status < 500) {
    return "CLIENT_ERROR";
  }
  return "SERVER_ERROR";
}

export type DispatchOutcome =
  | { readonly kind: "DELIVERED"; readonly runId: string; readonly receipt: WebhookReceipt }
  | { readonly kind: "FINAL_CLIENT_ERROR"; readonly runId: string; readonly status: number; readonly bodySnippet: string }
  | { readonly kind: "RETRY_EXHAUSTED_SERVER"; readonly runId: string; readonly status: number; readonly bodySnippet: string }
  | { readonly kind: "RETRY_EXHAUSTED_TIMEOUT"; readonly runId: string; readonly elapsedMs: number }
  | { readonly kind: "IN_PROGRESS"; readonly runId: string; readonly state: string }
  | { readonly kind: "SYSTEM_OR_CANCEL"; readonly runId: string; readonly reason: string }
  | { readonly kind: "SEND_REFUSED"; readonly reason: string };

export interface AttemptAuditRow {
  readonly attemptNumber: number;
  readonly workerId: string;
  readonly claimedAt: Instant;
  readonly beganAt: Instant | undefined;
  readonly status: "RUNNING" | "RELEASED_AT_DRAIN" | "COMPLETED" | "FAILED_DECLARED" | "FAILED_PERENNIAL";
  readonly detail: string;
  readonly endedAt: Instant | undefined;
}

export type SupportLookupResult =
  | { readonly kind: "FOUND"; readonly runId: string; readonly state: string; readonly attempts: readonly AttemptAuditRow[] }
  | { readonly kind: "ERROR"; readonly reason: string };

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
