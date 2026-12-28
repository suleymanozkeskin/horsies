// Shared Perennial declarations (queues, schemas, signal, errors) for durable_order.

import { defineError, defineSignal, h, Queue, type Schema } from "perennial-engine";

import type {
  OrderInput,
  OrderItem,
  PaymentAck,
  PaymentConfirmation,
  RefundPaymentInput,
  RefundRecord,
  ReleaseStockInput,
  ReserveStockInput,
  ShipmentRecord,
  ShipOrderInput,
  StockReservation,
} from "./domain";

export const ORDERS = Queue("orders", { priority: 1 });
export const WORKFLOWS = Queue("workflows", { priority: 2 });

const orderItemSchema: Schema<OrderItem> = h.object({
  sku: h.string(),
  quantity: h.int(),
});

const orderItemsSchema = h.array(orderItemSchema);

export const orderInputSchema: Schema<OrderInput> = h.object({
  orderId: h.string(),
  customerId: h.string(),
  items: orderItemsSchema,
  totalCents: h.int(),
  shippingAddress: h.string(),
});

export const reserveStockInputSchema: Schema<ReserveStockInput> = h.object({
  orderId: h.string(),
  items: orderItemsSchema,
});

export const stockReservationSchema: Schema<StockReservation> = h.object({
  reservationId: h.string(),
});

export const releaseStockInputSchema: Schema<ReleaseStockInput> = h.object({
  reservationId: h.string(),
  reason: h.string(),
});

export const paymentConfirmationSchema: Schema<PaymentConfirmation> = h.object({
  paymentId: h.string(),
});

export const paymentAckSchema: Schema<PaymentAck> = h.object({
  orderId: h.string(),
  recordedAt: h.instant(),
});

export const shipOrderInputSchema: Schema<ShipOrderInput> = h.object({
  orderId: h.string(),
  reservationId: h.string(),
  shippingAddress: h.string(),
});

export const shipmentRecordSchema: Schema<ShipmentRecord> = h.object({
  orderId: h.string(),
  trackingNumber: h.string(),
  carrier: h.string(),
});

export const refundPaymentInputSchema: Schema<RefundPaymentInput> = h.object({
  paymentId: h.string(),
  amountCents: h.int(),
  reason: h.string(),
});

export const refundRecordSchema: Schema<RefundRecord> = h.object({
  refundId: h.string(),
});

export const paymentConfirmed = defineSignal({
  name: "payment_confirmed",
  payload: paymentConfirmationSchema,
  reply: paymentAckSchema,
  bufferLimit: 10,
});

export const OutOfStock = defineError("OUT_OF_STOCK", h.object({ sku: h.string() }));
export type OutOfStock = h.infer<typeof OutOfStock>;

export const CarrierRejected = defineError("CARRIER_REJECTED", h.object({ reason: h.string() }));
export type CarrierRejected = h.infer<typeof CarrierRejected>;

// The errors of an order run. Each one says what happened to the order, not to a step.
export const OrderOutOfStock = defineError("ORDER_OUT_OF_STOCK", h.object({ sku: h.string() }));
export const PaymentExpired = defineError("PAYMENT_EXPIRED", h.object({ orderId: h.string() }));
export const ShippingFailed = defineError("SHIPPING_FAILED", h.object({ reason: h.string() }));
export const OrderStepFailed = defineError("ORDER_STEP_FAILED", h.object({ step: h.string(), detail: h.string() }));

export const ORDER_ERRORS = [OrderOutOfStock, PaymentExpired, ShippingFailed, OrderStepFailed] as const;
export type OrderError = h.infer<(typeof ORDER_ERRORS)[number]>;
