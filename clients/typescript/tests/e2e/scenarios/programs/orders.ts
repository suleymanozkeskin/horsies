// Scenario DUR-01: order fulfilment.
//
// Durable function process_order reserves stock (a retry on the declared error InventoryBusy), waits for the signal
// PaymentConfirmed of its order or the payment window, replies to the signal with PaymentAck, sleeps a cool-off of 6 s,
// and ships. A carrier that rejects the shipment makes the order release the stock and refund the payment and return
// the declared error ShippingFailed; a lost ship attempt makes it do the same and return the lost outcome; a payment
// that never comes releases the stock and returns PaymentExpired.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  type WorkflowResult,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const PAYMENT_WINDOW_SECONDS = 20;

/** The until bound of the payment wait of an order that never gets a payment (order C): it expires after it. */
export const PAID_ORDER_WINDOW_SECONDS = 300;

/** The until bound of the payment wait of an order that is paid: far above the run time of the scenario. */
export const COOL_OFF = Duration.seconds(6);

/** The sleep between the payment and the shipment. */
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 2;

export function shipGate(orderId: string): string {
  return `ship_${orderId}`;
}

export const InventoryBusy = defineError("INVENTORY_BUSY", h.object({ orderId: h.string() }));
export const CarrierRejected = defineError("CARRIER_REJECTED", h.object({ orderId: h.string() }));
export const PaymentExpired = defineError("PAYMENT_EXPIRED", h.object({ orderId: h.string() }));
export const ShippingFailed = defineError("SHIPPING_FAILED", h.object({ orderId: h.string() }));

export type OrderError =
  | ReturnType<typeof PaymentExpired>
  | ReturnType<typeof ShippingFailed>;

export const PaymentConfirmed = defineSignal({
  name: "dur01_payment_confirmed",
  payload: h.object({ paymentId: h.string() }),
  reply: h.object({ recordedAt: h.instant() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface OrderInput {
  readonly orderId: string;
  readonly inventoryBusyOnce: boolean;
  readonly carrierRejects: boolean;
  readonly paymentWindowSeconds: number;
}

export interface Shipment {
  readonly orderId: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly processOrder: DurableFunctionDefinition<OrderInput, Shipment, OrderError>;
  readonly reserveStock: TaskDefinition<{ readonly orderId: string; readonly busyOnce: boolean }, { readonly orderId: string }, ReturnType<typeof InventoryBusy>>;
  readonly releaseStock: TaskDefinition<{ readonly orderId: string }, { readonly orderId: string }, never>;
  readonly refundPayment: TaskDefinition<{ readonly orderId: string }, { readonly orderId: string }, never>;
  readonly shipOrder: TaskDefinition<{ readonly orderId: string; readonly carrierRejects: boolean }, Shipment, ReturnType<typeof CarrierRejected>>;
  readonly openStep: TaskDefinition<{ readonly orderId: string }, { readonly orderId: string }, never>;
  readonly errAfterStart: DurableFunctionDefinition<{ readonly orderId: string }, Shipment, ReturnType<typeof ShippingFailed>>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const reserveRetry = Retry.fixed({
    maxAttempts: 2,
    delay: RETRY_DELAY,
    on: [InventoryBusy],
  });

  const reserveStock = defineTask({
    name: "dur01_reserve_stock",
    input: h.object({ orderId: h.string(), busyOnce: h.bool() }),
    output: h.object({ orderId: h.string() }),
    errors: [InventoryBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: reserveRetry,
    retention: RETENTION,
  });

  const releaseStock = defineTask({
    name: "dur01_release_stock",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const refundPayment = defineTask({
    name: "dur01_refund_payment",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const shipOrder = defineTask({
    name: "dur01_ship_order",
    input: h.object({ orderId: h.string(), carrierRejects: h.bool() }),
    output: h.object({ orderId: h.string() }),
    errors: [CarrierRejected],
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const processOrder = defineDurableFunction({
    name: "dur01_process_order",
    version: 1,
    input: h.object({
      orderId: h.string(),
      inventoryBusyOnce: h.bool(),
      carrierRejects: h.bool(),
      paymentWindowSeconds: h.int(),
    }),
    output: h.object({ orderId: h.string() }),
    errors: [PaymentExpired, ShippingFailed],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [PaymentConfirmed],
  });

  const reserveBody = implement(reserveStock, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("reserve", value.orderId, facts);

    if (value.busyOnce && attempt.number === 1) {
      return err(InventoryBusy({ orderId: value.orderId }));
    }

    await ledger.applyEffect("reserve", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const releaseBody = implement(releaseStock, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("release", value.orderId, facts);
    await ledger.applyEffect("release", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const refundBody = implement(refundPayment, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("refund", value.orderId, facts);
    await ledger.applyEffect("refund", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const shipBody = implement(shipOrder, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ship", value.orderId, facts);
    const closed = await ledger.waitGate(shipGate(value.orderId));

    if (closed !== undefined) {
      throw new Error(`ship ${value.orderId}: the gate ${closed.gate} was never opened`);
    }

    if (value.carrierRejects) {
      return err(CarrierRejected({ orderId: value.orderId }));
    }

    await ledger.applyEffect("ship", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const processBody = implement(processOrder, async (ctx, value) => {
    const order = { orderId: value.orderId };

    const reserved = await ctx.runStep(reserveStock, {
      orderId: value.orderId,
      busyOnce: value.inventoryBusyOnce,
    });

    if (reserved.kind === "NOT_COMPLETED") {
      return reserved;
    }

    if (reserved.kind !== "COMPLETED") {
      throw new Error(`reserve step ended ${reserved.kind}`);
    }

    const first = await ctx.wait(
      PaymentConfirmed.arrival({ matchKey: value.orderId }),
      { until: Duration.seconds(value.paymentWindowSeconds) },
    );

    if (first.kind === "SIGNAL_RECEIVED") {
      await ctx.reply(first, { recordedAt: await ctx.now() });
    } else if (first.kind === "TIME_REACHED") {
      const released = await ctx.runStep(releaseStock, order);

      if (released.kind === "COMPLETED") {
        return err(PaymentExpired({ orderId: value.orderId }));
      }

      if (released.kind === "NOT_COMPLETED") {
        return released;
      }

    }

    await ctx.sleep(COOL_OFF);

    const shipped = await ctx.runStep(shipOrder, {
      orderId: value.orderId,
      carrierRejects: value.carrierRejects,
    });

    let outcome: WorkflowResult<Shipment, OrderError>;

    if (shipped.kind === "COMPLETED") {
      return ok(shipped.value);
    }

    if (shipped.kind === "CARRIER_REJECTED") {
      outcome = err(ShippingFailed({ orderId: value.orderId }));
    } else if (shipped.kind === "NOT_COMPLETED") {
      outcome = shipped;
    } else {
      throw new Error(`ship step ended ${JSON.stringify(shipped)}`);
    }

    const released = await ctx.runStep(releaseStock, order);

    if (released.kind === "NOT_COMPLETED") {
      return released;
    }



    const refunded = await ctx.runStep(refundPayment, order);

    if (refunded.kind === "NOT_COMPLETED") {
      return refunded;
    }



    return outcome;
  });

  const openStep = defineTask({
    name: "dur01_open_step",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
  });

  const openStepBody = implement(openStep, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("open_step", value.orderId, facts);

    const closed = await ledger.waitGateOrStop(
      `open_step:${value.orderId}`,
      () => attempt.stopRequest().kind === "STOP_REQUESTED",
    );

    if (closed !== undefined && closed.kind === "GATE_STOPPED") {
      const req = attempt.stopRequest();
      const cause = req.kind === "STOP_REQUESTED" ? req.cause : "NONE";

      await ledger.applyEffect("open_step_stop", `${value.orderId}:${cause}`, facts);

      return ok({ orderId: value.orderId });
    }

    if (closed !== undefined) {
      throw new Error(`open_step ${value.orderId}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("open_step", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const errAfterStart = defineDurableFunction({
    name: "dur01_err_after_start",
    version: 1,
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    errors: [ShippingFailed],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    signals: [PaymentConfirmed],
    otherTargets: [openStep],
    retention: RETENTION,
  });

  const errAfterStartBody = implement(errAfterStart, async (ctx, value) => {
    await ctx.startStep(openStep, value);

    const first = await ctx.wait(
      PaymentConfirmed.arrival({ matchKey: value.orderId }),
      { until: Duration.seconds(PAID_ORDER_WINDOW_SECONDS) },
    );

    if (first.kind === "SIGNAL_RECEIVED") {
      return err(ShippingFailed({ orderId: value.orderId }));
    }

    throw new Error(`err_after_start ${value.orderId}: signal never arrived`);
  });

  const definitions = scenarioDefinitions({
    tasks: [reserveBody, releaseBody, refundBody, shipBody, openStepBody],
    workflows: [processBody, errAfterStartBody],
  });

  const result: Program = {
    mode,
    definitions,
    processOrder,
    reserveStock,
    releaseStock,
    refundPayment,
    shipOrder,
    openStep,
    errAfterStart,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `dur01-${mode}`;
}


