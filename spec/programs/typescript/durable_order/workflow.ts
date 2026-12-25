// Durable function process_order: reserve stock, await payment with reply, cool-off sleep, ship or compensate.

import {
  defineDurableFunction,
  Duration,
  err,
  implement,
  ok,
  Retention,
  type Err,
  type WorkflowContext,
  type WorkflowResult,
} from "horsies";
import type { StepEndReason } from "horsies/sets";

import type { OrderInput, ShipmentRecord } from "./domain";
import {
  ORDER_ERRORS,
  orderInputSchema,
  OrderOutOfStock,
  OrderStepFailed,
  paymentConfirmed,
  PaymentExpired,
  shipmentRecordSchema,
  ShippingFailed,
  WORKFLOWS,
  type OrderError,
} from "./shared";
import { refundPayment, releaseStock, reserveStock, shipOrder } from "./tasks";

const PAYMENT_WAIT = Duration.days(3);
const COOL_OFF = Duration.hours(1);

export const processOrder = defineDurableFunction({
  name: "process_order",
  version: 1,
  input: orderInputSchema,
  output: shipmentRecordSchema,
  errors: ORDER_ERRORS,
  execution: "SHARED_ASYNC",
  deadline: Duration.days(7),
  queue: WORKFLOWS,
  retention: Retention.days(30),
  signals: [paymentConfirmed],
  otherTargets: [reserveStock, releaseStock, shipOrder, refundPayment],
});

/** What the body returns: the shipment, an order error, or the failure of a step. */
type OrderResult = WorkflowResult<ShipmentRecord, OrderError>;

/** The order ends with an error that names the step whose task ended with no output. */
function stepFailed(step: string, reason: StepEndReason): Err<OrderError> {
  return err(OrderStepFailed({ step, detail: reason.code }));
}

export const processOrderBody = implement(processOrder, async (ctx, input): Promise<OrderResult> => {
  // Step 1: reserve stock.
  const reserved = await ctx.runStep(reserveStock, { orderId: input.orderId, items: input.items });
  if (reserved.kind === "OUT_OF_STOCK") return err(OrderOutOfStock({ sku: reserved.sku }));
  if (reserved.kind === "NOT_COMPLETED") return stepFailed("reserve_stock", reserved.reason);
  const reservationId = reserved.value.reservationId;

  // Step 2: wait for the payment confirmation signal (at most 3 days) and reply with the order id and the time.
  const paymentEvent = await ctx.waitFirst([paymentConfirmed.arrival()], { until: PAYMENT_WAIT });
  if (paymentEvent.kind === "TIME_REACHED") {
    const released = await ctx.runStep(releaseStock, { reservationId, reason: "payment expired" });
    if (released.kind === "NOT_COMPLETED") return stepFailed("release_stock", released.reason);
    return err(PaymentExpired({ orderId: input.orderId }));
  }
  const payment = paymentEvent.value;
  const paymentId = payment.payload.paymentId;
  await ctx.reply(payment, { orderId: input.orderId, recordedAt: await ctx.now() });

  // Step 3: durable 1-hour cool-off sleep.
  await ctx.sleep(COOL_OFF);

  // Step 4: ship the order, or compensate on carrier rejection.
  const shipped = await ctx.runStep(shipOrder, {
    orderId: input.orderId,
    reservationId,
    shippingAddress: input.shippingAddress,
  });
  switch (shipped.kind) {
    case "COMPLETED":
      return ok(shipped.value);
    case "CARRIER_REJECTED":
      return compensateShipment(ctx, input, { reservationId, paymentId }, shipped.reason);
    case "NOT_COMPLETED":
      return stepFailed("ship_order", shipped.reason);
    default:
      return shipped satisfies never;
  }
});

/** The carrier rejected the shipment: release the stock, refund the payment, end with a shipping error. */
async function compensateShipment(
  ctx: WorkflowContext,
  input: OrderInput,
  held: { readonly reservationId: string; readonly paymentId: string },
  rejection: string,
): Promise<Err<OrderError>> {
  const released = await ctx.runStep(releaseStock, { reservationId: held.reservationId, reason: rejection });
  if (released.kind === "NOT_COMPLETED") return stepFailed("release_stock", released.reason);

  const refunded = await ctx.runStep(refundPayment, {
    paymentId: held.paymentId,
    amountCents: input.totalCents,
    reason: rejection,
  });
  if (refunded.kind === "NOT_COMPLETED") return stepFailed("refund_payment", refunded.reason);
  return err(ShippingFailed({ reason: rejection }));
}
