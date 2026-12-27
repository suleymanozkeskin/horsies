import type { Instant } from "perennial-engine";

export interface CampaignReportRequest {
  readonly batchId: string;
  readonly campaignId: string;
  readonly advertiserId: string;
  readonly windowDays: number;
}

export interface CampaignReportResult {
  readonly campaignId: string;
  readonly advertiserId: string;
  readonly impressions: number;
  readonly spendCents: number;
  readonly reportUrl: string;
}

export type BatchValidationResult =
  | { readonly kind: "VALID" }
  | { readonly kind: "INVALID_CAMPAIGN"; readonly index: number; readonly campaignId: string; readonly reason: string }
  | { readonly kind: "DUPLICATE_KEY"; readonly index: number; readonly campaignId: string };

export function campaignIdempotencyKey(req: CampaignReportRequest): string {
  return `campaign-report:${req.batchId}:${req.campaignId}`;
}

export function validateCampaignBatch(
  requests: readonly CampaignReportRequest[],
): BatchValidationResult {
  const seenKeys = new Set<string>();
  for (let i = 0; i < requests.length; i += 1) {
    const req = requests[i];
    if (req === undefined) {
      continue;
    }
    if (req.campaignId.trim().length === 0) {
      return { kind: "INVALID_CAMPAIGN", index: i, campaignId: req.campaignId, reason: "campaignId is empty" };
    }
    if (req.advertiserId.trim().length === 0) {
      return { kind: "INVALID_CAMPAIGN", index: i, campaignId: req.campaignId, reason: "advertiserId is empty" };
    }
    if (!Number.isInteger(req.windowDays) || req.windowDays < 1 || req.windowDays > 365) {
      return { kind: "INVALID_CAMPAIGN", index: i, campaignId: req.campaignId, reason: "windowDays out of range 1..365" };
    }
    const key = campaignIdempotencyKey(req);
    if (seenKeys.has(key)) {
      return { kind: "DUPLICATE_KEY", index: i, campaignId: req.campaignId };
    }
    seenKeys.add(key);
  }
  return { kind: "VALID" };
}

export function chunkArray<T>(items: readonly T[], size: number): readonly (readonly T[])[] {
  const chunks: (readonly T[])[] = [];
  for (let i = 0; i < items.length; i += size) {
    chunks.push(items.slice(i, i + size));
  }
  return chunks;
}

export type StartBatchOutcome =
  | { readonly kind: "STARTED"; readonly runIds: readonly string[]; readonly replayedCount: number }
  | { readonly kind: "ITEM_REJECTED"; readonly index: number; readonly campaignId: string; readonly reason: string }
  | { readonly kind: "REFUSED"; readonly reason: string };

export type DeferredBatchOutcome =
  | { readonly kind: "DEFERRED_IN_TX"; readonly deferredTokens: readonly string[]; readonly totalCampaigns: number }
  | { readonly kind: "ITEM_REJECTED"; readonly index: number; readonly campaignId: string; readonly reason: string }
  | { readonly kind: "REFUSED"; readonly reason: string };

export interface LimitEntryView {
  readonly runId: string;
  readonly state: string;
  readonly sentAt: Instant;
  readonly approximateSlot: "HOLDER" | "WAITER";
}

export type LimitDashboardOutcome =
  | {
      readonly kind: "DASHBOARD";
      readonly advertiserId: string;
      readonly maxOpen: number;
      readonly whenFull: string;
      readonly entries: readonly LimitEntryView[];
    }
  | { readonly kind: "ERROR"; readonly reason: string };

export type ReportWaitOutcome =
  | { readonly kind: "COMPLETED"; readonly report: CampaignReportResult }
  | { readonly kind: "TIMED_OUT"; readonly state: string }
  | { readonly kind: "EXPIRED_WAITING"; readonly cause: string }
  | { readonly kind: "FAILED"; readonly reason: string };

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
