import type { Instant } from "perennial-engine";

export interface SubscriptionStateInput {
  readonly customerId: string;
  readonly activePlanId: string | undefined;
  readonly priceCents: number;
  readonly taxRegion: string;
  readonly taxRuleVersion: string;
  readonly taxRateBps: number;
  readonly awaitingTaxRuleChange: boolean;
  readonly lastChargedMonth: string | undefined;
  readonly nextChargeAt: Date | undefined;
  readonly nextTaxCheckAt: Date | undefined;
}

export interface SignupEvent {
  readonly planId: string;
  readonly priceCents: number;
  readonly taxRegion: string;
}

export interface PlanChangedEvent {
  readonly newPlanId: string;
  readonly newPriceCents: number;
  readonly effectiveAt: Date;
}

export function customerSubscriptionKey(customerId: string): string {
  return `customer-subscription:${customerId}`;
}

/**
 * Canonical initial input shared by all `signalOrStart` callers for a customer
 * so concurrent signup and plan-change calls never collide with KEY_CONFLICT.
 */
export function initialSubscriptionInput(customerId: string): SubscriptionStateInput {
  return {
    customerId,
    activePlanId: undefined,
    priceCents: 0,
    taxRegion: "US-DEFAULT",
    taxRuleVersion: "v1",
    taxRateBps: 0,
    awaitingTaxRuleChange: true,
    lastChargedMonth: undefined,
    nextChargeAt: undefined,
    nextTaxCheckAt: undefined,
  };
}

export function formatBillingMonth(date: Date): string {
  const year = date.getUTCFullYear();
  const month = String(date.getUTCMonth() + 1).padStart(2, "0");
  return `${year}-${month}`;
}

export function addOneMonthUtc(date: Date): Date {
  return new Date(
    Date.UTC(
      date.getUTCFullYear(),
      date.getUTCMonth() + 1,
      date.getUTCDate(),
      date.getUTCHours(),
      date.getUTCMinutes(),
      date.getUTCSeconds(),
    ),
  );
}

export function addHours(date: Date, hours: number): Date {
  return new Date(date.getTime() + hours * 60 * 60 * 1000);
}

export function computeTotalCents(priceCents: number, taxRateBps: number): number {
  return priceCents + Math.round((priceCents * taxRateBps) / 10_000);
}

export function pickEarlierDate(a: Date | undefined, b: Date | undefined, fallback: Date): Date {
  if (a !== undefined && b !== undefined) {
    return a.getTime() <= b.getTime() ? a : b;
  }
  if (a !== undefined) {
    return a;
  }
  if (b !== undefined) {
    return b;
  }
  return fallback;
}

export type SignalOrStartOutcome =
  | { readonly kind: "DELIVERED"; readonly runId: string; readonly startedNewRun: boolean; readonly delivery: string }
  | { readonly kind: "REFUSED"; readonly reason: string };

export type CustomerRunLookup =
  | { readonly kind: "OPEN"; readonly runId: string; readonly state: string; readonly deadline: Instant | undefined }
  | { readonly kind: "ENDED"; readonly runId: string; readonly end: string }
  | { readonly kind: "NO_LONGER_KEPT"; readonly runId: string }
  | { readonly kind: "NO_ACTIVE_KEY_ROW"; readonly detail: string }
  | { readonly kind: "ERROR"; readonly reason: string };

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
