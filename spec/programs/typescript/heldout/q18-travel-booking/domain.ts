export const AIRLINES = ["ALPHA_AIR", "BETA_AIR", "GAMMA_AIR"] as const;
export type AirlineCode = (typeof AIRLINES)[number];

export interface TravelBookingRequest {
  readonly bookingId: string;
  readonly passengerName: string;
  readonly route: string;
  readonly travelDate: string;
  readonly hotelCity: string;
  readonly nights: number;
}

export interface ConfirmedSeat {
  readonly airline: AirlineCode;
  readonly confirmationCode: string;
  readonly seatNumber: string;
  readonly priceCents: number;
}

export interface AirlineFailureRecord {
  readonly airline: AirlineCode;
  readonly reason: string;
}

export interface TravelBookingConfirmation {
  readonly bookingId: string;
  readonly airline: AirlineCode;
  readonly confirmationCode: string;
  readonly seatNumber: string;
  readonly hotelReservationId: string;
}

export type BookingValidation =
  | { readonly kind: "VALID" }
  | { readonly kind: "INVALID"; readonly reason: string };

export function validateBookingFields(req: TravelBookingRequest): BookingValidation {
  if (req.bookingId.trim().length === 0) {
    return { kind: "INVALID", reason: "bookingId is required" };
  }
  if (req.passengerName.trim().length === 0) {
    return { kind: "INVALID", reason: "passengerName is required" };
  }
  if (req.route.trim().length === 0) {
    return { kind: "INVALID", reason: "route is required" };
  }
  if (!Number.isInteger(req.nights) || req.nights < 1 || req.nights > 30) {
    return { kind: "INVALID", reason: "nights must be 1..30" };
  }
  return { kind: "VALID" };
}

export type BookTravelOutcome =
  | { readonly kind: "CONFIRMED"; readonly runId: string; readonly confirmation: TravelBookingConfirmation }
  | { readonly kind: "ALL_AIRLINES_FAILED"; readonly runId: string; readonly failures: readonly AirlineFailureRecord[] }
  | { readonly kind: "HOTEL_FAILED_SEAT_CLEANUP_SCHEDULED"; readonly runId: string; readonly reason: string }
  | { readonly kind: "INVALID"; readonly runId: string; readonly reason: string }
  | { readonly kind: "TIMED_OUT"; readonly runId: string; readonly state: string }
  | { readonly kind: "FAILED"; readonly runId: string; readonly reason: string };

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
