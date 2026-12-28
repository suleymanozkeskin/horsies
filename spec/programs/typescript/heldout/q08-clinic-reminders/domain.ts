import type { Instant } from "perennial-engine";

export interface VisitBookingRequest {
  readonly visitId: string;
  readonly patientPhone: string;
  readonly clinicName: string;
  readonly visitTimeIso: string;
}

export interface ParsedVisitBooking {
  readonly visitId: string;
  readonly patientPhone: string;
  readonly clinicName: string;
  readonly visitAt: Date;
}

export type BookingValidation =
  | { readonly kind: "VALID"; readonly booking: ParsedVisitBooking }
  | { readonly kind: "MISSING_TIMEZONE"; readonly raw: string }
  | { readonly kind: "INVALID_TIMESTAMP"; readonly raw: string }
  | { readonly kind: "VISIT_IN_THE_PAST"; readonly visitAt: Date };

const ISO_WITH_TIMEZONE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})$/;
const TWENTY_FOUR_HOURS_MS = 24 * 60 * 60 * 1000;

export function validateVisitBooking(
  request: VisitBookingRequest,
  now: Date,
): BookingValidation {
  if (!ISO_WITH_TIMEZONE.test(request.visitTimeIso)) {
    const looksLikeNaiveIso = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(request.visitTimeIso);
    if (looksLikeNaiveIso) {
      return { kind: "MISSING_TIMEZONE", raw: request.visitTimeIso };
    }
    return { kind: "INVALID_TIMESTAMP", raw: request.visitTimeIso };
  }
  const parsedMs = Date.parse(request.visitTimeIso);
  if (Number.isNaN(parsedMs)) {
    return { kind: "INVALID_TIMESTAMP", raw: request.visitTimeIso };
  }
  const visitAt = new Date(parsedMs);
  if (visitAt.getTime() <= now.getTime()) {
    return { kind: "VISIT_IN_THE_PAST", visitAt };
  }
  return {
    kind: "VALID",
    booking: {
      visitId: request.visitId,
      patientPhone: request.patientPhone,
      clinicName: request.clinicName,
      visitAt,
    },
  };
}

export function computeReminderDueAt(visitAt: Date, now: Date): Date | undefined {
  const targetMs = visitAt.getTime() - TWENTY_FOUR_HOURS_MS;
  if (targetMs <= now.getTime()) {
    return undefined;
  }
  return new Date(targetMs);
}

export type ScheduleReminderResult =
  | { readonly kind: "SCHEDULED"; readonly runId: string; readonly replayed: boolean; readonly dueAt: Date | undefined }
  | { readonly kind: "REJECTED_TIMEZONE"; readonly detail: string }
  | { readonly kind: "REJECTED"; readonly reason: string };

export type ReminderStatus =
  | { readonly kind: "SENT"; readonly providerMessageId: string; readonly sentAt: Date }
  | { readonly kind: "EXPIRED"; readonly cause: string; readonly expiredAt: Instant }
  | { readonly kind: "FAILED"; readonly reason: string }
  | { readonly kind: "CANCELLED"; readonly cause: string }
  | { readonly kind: "PENDING"; readonly state: string }
  | { readonly kind: "DROPPED_AFTER_RETENTION" }
  | { readonly kind: "UNAVAILABLE"; readonly reason: string };

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
