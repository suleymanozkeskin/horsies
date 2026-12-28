import type { Instant } from "perennial-engine";

export interface DisputeRequest {
  readonly disputeId: string;
  readonly orderId: string;
  readonly payoutRunId: string;
  readonly buyerId: string;
  readonly sellerId: string;
  readonly amountCents: number;
  readonly evidenceImageKey: string;
}

export interface ProofSubmission {
  readonly submittedBy: "BUYER" | "SELLER";
  readonly evidenceNotes: string;
  readonly supportsBuyer: boolean;
}

export interface DisputeOutcome {
  readonly disputeId: string;
  readonly resolution: "REFUND_BUYER" | "RELEASE_SELLER";
  readonly imageVerified: boolean;
  readonly surveyRunId: string | undefined;
}

export type EndRequestOutcome =
  | { readonly kind: "RECORDED"; readonly windowEndsAt: Instant; readonly earlierRequestKept: boolean }
  | { readonly kind: "ALREADY_ENDED"; readonly end: string }
  | { readonly kind: "REFUSED"; readonly reason: string };

export interface HookRunView {
  readonly runId: string;
  readonly state: string;
  readonly cancelledByOperator: boolean;
}

export type DisputeLinksOutcome =
  | {
      readonly kind: "LINKS";
      readonly disputeRunId: string;
      readonly disputeState: string;
      readonly surveyRunIds: readonly string[];
      readonly endHookRuns: readonly HookRunView[];
    }
  | { readonly kind: "ERROR"; readonly reason: string };

export interface IncidentSuspectReport {
  readonly runId: string;
  readonly taskName: string;
  readonly role: "CULPRIT" | "NEIGHBOUR_VICTIM" | "UNKNOWN";
  readonly detail: string;
}

export type IncidentScanOutcome =
  | { readonly kind: "SCANNED"; readonly lastPosition: string; readonly findings: readonly IncidentSuspectReport[] }
  | { readonly kind: "NO_NEW_EVENTS"; readonly position: string }
  | { readonly kind: "FEED_GAP"; readonly lowestPosition: string }
  | { readonly kind: "ERROR"; readonly reason: string };

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
