// Plain domain types for durable_order. No Perennial name, except the `Instant` type of a stored time.

import type { Instant } from "perennial-engine";

export interface OrderItem {
  readonly sku: string;
  readonly quantity: number;
}

export interface OrderInput {
  readonly orderId: string;
  readonly customerId: string;
  readonly items: readonly OrderItem[];
  readonly totalCents: number;
  readonly shippingAddress: string;
}

export interface ReserveStockInput {
  readonly orderId: string;
  readonly items: readonly OrderItem[];
}

export interface StockReservation {
  readonly reservationId: string;
}

export interface ReleaseStockInput {
  readonly reservationId: string;
  readonly reason: string;
}

export interface PaymentConfirmation {
  readonly paymentId: string;
}

export interface PaymentAck {
  readonly orderId: string;
  readonly recordedAt: Instant;
}

export interface ShipOrderInput {
  readonly orderId: string;
  readonly reservationId: string;
  readonly shippingAddress: string;
}

export interface ShipmentRecord {
  readonly orderId: string;
  readonly trackingNumber: string;
  readonly carrier: string;
}

export interface RefundPaymentInput {
  readonly paymentId: string;
  readonly amountCents: number;
  readonly reason: string;
}

export interface RefundRecord {
  readonly refundId: string;
}
