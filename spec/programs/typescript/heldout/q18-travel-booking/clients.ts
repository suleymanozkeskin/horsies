import type { AirlineCode } from "./domain.js";

export type SeatReserveResult =
  | { readonly kind: "CONFIRMED"; readonly confirmationCode: string; readonly seatNumber: string; readonly priceCents: number }
  | { readonly kind: "SOLD_OUT"; readonly detail: string }
  | { readonly kind: "REJECTED"; readonly detail: string };

export type HotelReserveResult =
  | { readonly kind: "CONFIRMED"; readonly reservationId: string }
  | { readonly kind: "SOLD_OUT"; readonly detail: string };

export interface AirlineClient {
  reserveSeat(
    airline: AirlineCode,
    bookingId: string,
    passengerName: string,
    route: string,
    travelDate: string,
    idempotencyKey: string,
  ): Promise<SeatReserveResult>;
  cancelSeat(
    airline: AirlineCode,
    confirmationCode: string,
    idempotencyKey: string,
  ): Promise<void>;
  cancelAnyHoldForBooking(
    airline: AirlineCode,
    bookingId: string,
    idempotencyKey: string,
  ): Promise<void>;
}

export interface HotelClient {
  reserveRoom(
    bookingId: string,
    hotelCity: string,
    travelDate: string,
    nights: number,
    idempotencyKey: string,
  ): Promise<HotelReserveResult>;
}
