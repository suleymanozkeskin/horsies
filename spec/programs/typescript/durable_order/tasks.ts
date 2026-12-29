// Order step and compensation tasks: reserve_stock, release_stock, ship_order, refund_payment.

import {
  defineTask,
  Duration,
  err,
  h,
  implement,
  ok,
  PROCESS_LOSS_CODES,
  Retention,
  Retry,
  type TaskResult,
} from "perennial-engine";

import { inventoryClient, paymentClient, shippingClient } from "./clients";
import type { RefundRecord, ShipmentRecord, StockReservation } from "./domain";
import {
  CarrierRejected,
  ORDERS,
  OutOfStock,
  refundPaymentInputSchema,
  refundRecordSchema,
  releaseStockInputSchema,
  reserveStockInputSchema,
  shipmentRecordSchema,
  shipOrderInputSchema,
  stockReservationSchema,
} from "./shared";

const STEP_TIMEOUT = Duration.seconds(30);
const STEP_RETENTION = Retention.days(30);
const PROCESS_LOSS_RETRY = Retry.exponential({
  maxAttempts: 3,
  base: Duration.seconds(1),
  maxDelay: Duration.minutes(1),
  jitterPct: 20,
  on: PROCESS_LOSS_CODES,
});

export const reserveStock = defineTask({
  name: "reserve_stock",
  input: reserveStockInputSchema,
  output: stockReservationSchema,
  errors: [OutOfStock],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: STEP_TIMEOUT,
  queue: ORDERS,
  retry: PROCESS_LOSS_RETRY,
  retention: STEP_RETENTION,
});

export const reserveStockBody = implement(
  reserveStock,
  async (attempt, input): Promise<TaskResult<StockReservation, OutOfStock>> => {
    const outcome = await inventoryClient.reserve({
      orderId: input.orderId,
      items: input.items,
      idempotencyKey: attempt.operationKey,
    });
    switch (outcome.kind) {
      case "RESERVED":
        return ok({ reservationId: outcome.reservationId });
      case "OUT_OF_STOCK":
        return err(OutOfStock({ sku: outcome.sku }));
      default:
        return outcome satisfies never;
    }
  },
);

export const releaseStock = defineTask({
  name: "release_stock",
  input: releaseStockInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: STEP_TIMEOUT,
  queue: ORDERS,
  retry: PROCESS_LOSS_RETRY,
  retention: STEP_RETENTION,
});

export const releaseStockBody = implement(releaseStock, async (attempt, input): Promise<TaskResult<null>> => {
  await inventoryClient.release({
    reservationId: input.reservationId,
    reason: input.reason,
    idempotencyKey: attempt.operationKey,
  });
  return ok(null);
});

export const shipOrder = defineTask({
  name: "ship_order",
  input: shipOrderInputSchema,
  output: shipmentRecordSchema,
  errors: [CarrierRejected],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: STEP_TIMEOUT,
  queue: ORDERS,
  retry: PROCESS_LOSS_RETRY,
  retention: STEP_RETENTION,
});

export const shipOrderBody = implement(
  shipOrder,
  async (attempt, input): Promise<TaskResult<ShipmentRecord, CarrierRejected>> => {
    const outcome = await shippingClient.ship({
      orderId: input.orderId,
      reservationId: input.reservationId,
      shippingAddress: input.shippingAddress,
      idempotencyKey: attempt.operationKey,
    });
    switch (outcome.kind) {
      case "SHIPPED":
        return ok({
          orderId: input.orderId,
          trackingNumber: outcome.trackingNumber,
          carrier: outcome.carrier,
        });
      case "CARRIER_REJECTED":
        return err(CarrierRejected({ reason: outcome.reason }));
      default:
        return outcome satisfies never;
    }
  },
);

export const refundPayment = defineTask({
  name: "refund_payment",
  input: refundPaymentInputSchema,
  output: refundRecordSchema,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: STEP_TIMEOUT,
  queue: ORDERS,
  retry: PROCESS_LOSS_RETRY,
  retention: STEP_RETENTION,
});

export const refundPaymentBody = implement(
  refundPayment,
  async (attempt, input): Promise<TaskResult<RefundRecord>> => {
    const refunded = await paymentClient.refund({
      paymentId: input.paymentId,
      amountCents: input.amountCents,
      reason: input.reason,
      idempotencyKey: attempt.operationKey,
    });
    return ok({ refundId: refunded.refundId });
  },
);
