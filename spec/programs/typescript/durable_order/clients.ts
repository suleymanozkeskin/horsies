// Outside clients and process helpers for durable_order. Declared, not implemented. No Perennial name.

import type { OrderItem } from "./domain";

export type ReserveStockOutcome =
  | { readonly kind: "RESERVED"; readonly reservationId: string }
  | { readonly kind: "OUT_OF_STOCK"; readonly sku: string };

export type ShipOrderOutcome =
  | { readonly kind: "SHIPPED"; readonly trackingNumber: string; readonly carrier: string }
  | { readonly kind: "CARRIER_REJECTED"; readonly reason: string };

export interface InventoryClient {
  reserve(request: {
    readonly orderId: string;
    readonly items: readonly OrderItem[];
    readonly idempotencyKey: string;
  }): Promise<ReserveStockOutcome>;
  release(request: { readonly reservationId: string; readonly reason: string; readonly idempotencyKey: string }): Promise<void>;
}

export interface ShippingClient {
  ship(request: {
    readonly orderId: string;
    readonly reservationId: string;
    readonly shippingAddress: string;
    readonly idempotencyKey: string;
  }): Promise<ShipOrderOutcome>;
}

export interface PaymentClient {
  refund(request: {
    readonly paymentId: string;
    readonly amountCents: number;
    readonly reason: string;
    readonly idempotencyKey: string;
  }): Promise<{ readonly refundId: string }>;
}

export declare const inventoryClient: InventoryClient;
export declare const shippingClient: ShippingClient;
export declare const paymentClient: PaymentClient;

export declare function readSetting(name: string): string;
export declare function printLine(text: string): void;
export declare function exitProcess(message: string): never;
