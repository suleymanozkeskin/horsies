// Scenario WRK-01: the CMP-01 batch program without its pack gate, served by every worker entry.
//
// The program has the same shapes and ledger effects as CMP-01: price the batch (one retry on PricingBusy), one durable
// order per order (reserve, pack child graph, approval wait, ship), and summarize. A damaged item makes its child graph
// end EndJoinNotMet and its order end with PackFailed. Every task body also records its process facts (pid, parent pid
// and the runtime flags of its child process) in the process-fact table.

import {
  AllOf,
  Retry,
  defineDurableFunction,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  outcomesOf,
  RunDeadline,
  valuesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as helpersN from "../helpers_n.ts";
import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import {
  APPROVAL_WINDOW,
  ApprovalExpired,
  Approved,
  ItemDamaged,
  PackFailed,
  PricingBusy,
  UNIT_PRICE_CENTS,
  WORKFLOW_DEADLINE,
  reportOf,
  type Batch,
  type BatchReport,
  type OrderError,
  type OrderIn,
  type PackIn,
  type PackItemIn,
  type Packed,
  type PackedItem,
  type PriceIn,
  type Prices,
  type Reservation,
  type ReserveIn,
  type SealIn,
  type ShipIn,
  type Shipment,
  type SummaryIn,
} from "./fulfilment.ts";

export const ISOLATED_PROCESSES = 4;
export const SEATS_PER_SHARED_PROCESS = 8;

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly fulfilBatch: GraphDefinition<Batch, BatchReport>;
  readonly fulfilOrder: DurableFunctionDefinition<OrderIn, Shipment, OrderError>;
  readonly packOrder: GraphDefinition<PackIn, Packed>;
  readonly priceBatch: TaskDefinition<PriceIn, Prices, ReturnType<typeof PricingBusy>>;
  readonly packItem: TaskDefinition<PackItemIn, PackedItem, ReturnType<typeof ItemDamaged>>;
  readonly reserveStock: TaskDefinition<ReserveIn, Reservation, never>;
  readonly sealBox: TaskDefinition<SealIn, Packed, never>;
  readonly shipOrder: TaskDefinition<ShipIn, Shipment, never>;
  readonly summarize: TaskDefinition<SummaryIn, BatchReport, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const priceRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [PricingBusy] });
  const packRetry = Retry.fixed({ maxAttempts: 3, delay: RETRY_DELAY, on: [...LOSS_CODES] });

  const priceBatch = defineTask({
    name: "wrk01_price_batch",
    input: h.object({ batchId: h.string() }),
    output: h.object({ batchId: h.string(), unitCents: h.int() }),
    errors: [PricingBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: priceRetry,
    retention: RETENTION,
  });

  const reserveStock = defineTask({
    name: "wrk01_reserve_stock",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const packItem = defineTask({
    name: "wrk01_pack_item",
    input: h.object({ orderId: h.string(), item: h.string(), damaged: h.bool() }),
    output: h.object({ orderId: h.string(), item: h.string() }),
    errors: [ItemDamaged],
    execution,
    timeout: BODY_TIMEOUT,
    retry: packRetry,
    retention: RETENTION,
  });

  const sealBox = defineTask({
    name: "wrk01_seal_box",
    input: h.object({
      orderId: h.string(),
      packed: h.array(h.object({ orderId: h.string(), item: h.string() })),
    }),
    output: h.object({ orderId: h.string(), items: h.array(h.string()) }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const shipOrder = defineTask({
    name: "wrk01_ship_order",
    input: h.object({ orderId: h.string(), approver: h.string() }),
    output: h.object({ orderId: h.string(), approver: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const priceBody = implement(priceBatch, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("price", value.batchId, facts);
    await helpersN.recordProcess("price", value.batchId);

    if (attempt.number === 1) {
      return err(PricingBusy({ batchId: value.batchId }));
    }

    await ledger.applyEffect("price", value.batchId, facts);

    return ok({ batchId: value.batchId, unitCents: UNIT_PRICE_CENTS });
  });

  const reserveBody = implement(reserveStock, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("reserve", value.orderId, facts);
    await helpersN.recordProcess("reserve", value.orderId);
    await ledger.applyEffect("reserve", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const packBody = implement(packItem, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = `${value.orderId}:${value.item}`;

    await ledger.recordStart("pack", key, facts);
    await helpersN.recordProcess("pack", key);

    if (value.damaged) {
      return err(ItemDamaged({ item: value.item }));
    }

    await ledger.applyEffect("pack", key, facts);

    return ok({ orderId: value.orderId, item: value.item });
  });

  const sealBody = implement(sealBox, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("seal", value.orderId, facts);
    await helpersN.recordProcess("seal", value.orderId);
    await ledger.applyEffect("seal", value.orderId, facts);

    return ok({ orderId: value.orderId, items: value.packed.map((item) => item.item) });
  });

  const shipBody = implement(shipOrder, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ship", value.orderId, facts);
    await helpersN.recordProcess("ship", value.orderId);
    await ledger.applyEffect("ship", value.orderId, facts);

    return ok({ orderId: value.orderId, approver: value.approver });
  });

  const packOrder = defineGraph({
    name: "wrk01_pack_order",
    version: 1,
    input: h.object({
      orderId: h.string(),
      items: h.array(h.string()),
      damagedItem: h.optional(h.string()),
    }),
    output: h.object({ orderId: h.string(), items: h.array(h.string()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const packOrderBody = implement(packOrder, {
    checkInputs: [
      { orderId: "check", items: ["a", "b"], damagedItem: undefined },
      { orderId: "check", items: ["a", "b"], damagedItem: "b" },
    ],
    build(g, value) {
      const sound = value.items
        .filter((item) => item !== value.damagedItem)
        .map((item) => g.task(`pack_${item}`, packItem, { orderId: value.orderId, item, damaged: false }));

      const damaged = value.items
        .filter((item) => item === value.damagedItem)
        .map((item) =>
          g.task(
            `pack_${item}`,
            packItem,
            { orderId: value.orderId, item, damaged: true },
            { waitsFor: AllOf(membersOf(sound)) },
          )
        );

      const packs = [...sound, ...damaged];

      const seal = g.task(
        "seal",
        sealBox,
        { orderId: value.orderId, packed: valuesOf(packs) },
        { waitsFor: AllOf(membersOf(packs)) },
      );

      return g.end({ output: seal, completesWhen: AllOf([seal]) });
    },
  });

  const fulfilOrder = defineDurableFunction({
    name: "wrk01_fulfil_order",
    version: 1,
    input: h.object({
      order: h.object({
        orderId: h.string(),
        items: h.array(h.string()),
        damagedItem: h.optional(h.string()),
      }),
      prices: h.object({ batchId: h.string(), unitCents: h.int() }),
    }),
    output: h.object({ orderId: h.string(), approver: h.string() }),
    errors: [PackFailed, ApprovalExpired],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Approved],
  });

  const fulfilOrderBody = implement(fulfilOrder, async (ctx, value) => {
    const orderId = value.order.orderId;
    const reserved = await ctx.runStep(reserveStock, { orderId });

    if (reserved.kind === "NOT_COMPLETED") {
      return reserved;
    }

    if (reserved.kind !== "COMPLETED") {
      throw new Error(`order ${orderId}: reserve ended ${JSON.stringify(reserved)}`);
    }

    const packIn: PackIn = {
      orderId,
      items: value.order.items,
      damagedItem: value.order.damagedItem,
    };

    const packed = await ctx.runChild(packOrder, packIn);

    if (packed.kind === "NOT_COMPLETED" && packed.reason.kind === "END_JOIN_NOT_MET") {
      return err(PackFailed({ orderId }));
    }

    if (packed.kind === "NOT_COMPLETED") {
      return packed;
    }

    if (packed.kind !== "COMPLETED") {
      throw new Error(`order ${orderId}: pack ended ${JSON.stringify(packed)}`);
    }

    const approval = await ctx.wait(Approved.arrival({ matchKey: orderId }), {
      until: APPROVAL_WINDOW,
    });

    if (approval.kind === "TIME_REACHED") {
      return err(ApprovalExpired({ orderId }));
    }

    if (approval.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`order ${orderId}: unexpected approval wait ${JSON.stringify(approval)}`);
    }

    const approver = approval.payload.approver;
    const shipped = await ctx.runStep(shipOrder, { orderId, approver });

    if (shipped.kind === "COMPLETED") {
      return ok(shipped.value);
    }

    if (shipped.kind === "NOT_COMPLETED") {
      return shipped;
    }

    throw new Error(`order ${orderId}: ship ended ${JSON.stringify(shipped)}`);
  });

  const summarize = defineTask({
    name: "wrk01_summarize",
    input: h.object({
      batchId: h.string(),
      orderIds: h.array(h.string()),
      outcomes: h.array(h.nodeOutcome(fulfilOrder)),
    }),
    output: h.object({
      batchId: h.string(),
      shipped: h.array(h.string()),
      failed: h.array(h.array(h.string())),
    }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const summarizeBody = implement(summarize, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("summary", value.batchId, facts);
    await helpersN.recordProcess("summary", value.batchId);
    await ledger.applyEffect("summary", value.batchId, facts);

    return ok(reportOf(value));
  });

  const fulfilBatch = defineGraph({
    name: "wrk01_fulfil_batch",
    version: 1,
    input: h.object({
      batchId: h.string(),
      orders: h.array(
        h.object({
          orderId: h.string(),
          items: h.array(h.string()),
          damagedItem: h.optional(h.string()),
        }),
      ),
    }),
    output: h.object({
      batchId: h.string(),
      shipped: h.array(h.string()),
      failed: h.array(h.array(h.string())),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const batchBody = implement(fulfilBatch, {
    checkInputs: [{ batchId: "check", orders: [{ orderId: "check", items: ["a"], damagedItem: undefined }] }],
    build(g, value) {
      const price = g.task("price", priceBatch, { batchId: value.batchId });

      const orders = value.orders.map((order) =>
        g.child(
          `order_${order.orderId}`,
          fulfilOrder,
          { order, prices: price.value() },
          { waitsFor: AllOf([price]) },
        )
      );

      const report = g.task(
        "report",
        summarize,
        {
          batchId: value.batchId,
          orderIds: value.orders.map((order) => order.orderId),
          outcomes: outcomesOf(orders),
        },
        { waitsFor: AllOf(membersOf(orders.map((node) => node.ended()))) },
      );

      return g.end({ output: report, completesWhen: AllOf([report]) });
    },
  });

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({
      tasks: [priceBody, reserveBody, packBody, sealBody, shipBody, summarizeBody],
      workflows: [batchBody, fulfilOrderBody, packOrderBody],
    }),
    fulfilBatch,
    fulfilOrder,
    packOrder,
    priceBatch,
    packItem,
    reserveStock,
    sealBox,
    shipOrder,
    summarize,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `wrk01-${mode}`;
}
