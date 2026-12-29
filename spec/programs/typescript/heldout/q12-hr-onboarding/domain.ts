import type { Instant } from "perennial-engine";

export interface HireOnboardingRequest {
  readonly hireId: string;
  readonly fullName: string;
  readonly email: string;
  readonly department: string;
  readonly laptopModel: string;
  readonly shippingAddress: string;
  readonly startDate: Date;
}

export interface OnboardingSummary {
  readonly hireId: string;
  readonly accountId: string;
  readonly equipmentStatus: "PROVISIONED" | "FAILED";
  readonly assetTag: string | undefined;
  readonly trackingNumber: string | undefined;
  readonly equipmentErrorCode: string | undefined;
  readonly equipmentErrorDetail: string | undefined;
  readonly dayOneMailSent: boolean;
}

export type StartOnboardingOutcome =
  | { readonly kind: "STARTED"; readonly runId: string; readonly replayed: boolean }
  | { readonly kind: "REFUSED"; readonly reason: string };

export type ControlOutcome =
  | { readonly kind: "APPLIED"; readonly appliedAt: Instant }
  | { readonly kind: "ALREADY_IN_TARGET_STATE" }
  | { readonly kind: "REFUSED"; readonly reason: string };

export interface ChildRunSummary {
  readonly runId: string;
  readonly state: string;
  readonly end: string | undefined;
}

export type OnboardingStateView =
  | {
      readonly kind: "STATE";
      readonly runId: string;
      readonly state: string;
      readonly allowedCommands: readonly string[];
      readonly end: string | undefined;
      readonly children: readonly ChildRunSummary[];
    }
  | { readonly kind: "ERROR"; readonly reason: string };

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
