// Scenario CMP-01: batch fulfilment.

import {
  AllOf,
  Definitions,
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  outcomesOf,
  valuesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type NodeOutcome,
  type TaskDefinition,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";

export const PACK_GATE = "pack";
export const APPROVAL_WINDOW = Duration.minutes(5);

/** The until bound of the approval wait: far above the scenario's run time, so only a signal ends the wait. */
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const UNIT_PRICE_CENTS = 500;
export const SEATS_PER_SHARED_PROCESS = 8;

/** Seats of each shared child: room for every pack body of the batch (8) at once. */
export const ISOLATED_PROCESSES = 4;

export interface Order {
  readonly orderId: string;
  readonly items: readonly string[];
  readonly damagedItem: string | undefined;
}

export interface Batch {
  readonly batchId: string;
  readonly orders: readonly Order[];
}

export interface PriceIn {
  readonly batchId: string;
}

export interface Prices {
  readonly batchId: string;
  readonly unitCents: number;
}

export interface OrderIn {
  readonly order: Order;
  readonly prices: Prices;
}

export interface ReserveIn {
  readonly orderId: string;
}

export interface Reservation {
  readonly orderId: string;
}

export interface PackIn {
  readonly orderId: string;
  readonly items: readonly string[];
  readonly damagedItem: string | undefined;
}

export interface PackItemIn {
  readonly orderId: string;
  readonly item: string;
  readonly damaged: boolean;
}

export interface PackedItem {
  readonly orderId: string;
  readonly item: string;
}

export interface SealIn {
  readonly orderId: string;
  readonly packed: readonly PackedItem[];
}

export interface Packed {
  readonly orderId: string;
  readonly items: readonly string[];
}

export interface ShipIn {
  readonly orderId: string;
  readonly approver: string;
}

export interface Shipment {
  readonly orderId: string;
  readonly approver: string;
}

export const PricingBusy = defineError("PRICING_BUSY", h.object({ batchId: h.string() }));
export const ItemDamaged = defineError("ITEM_DAMAGED", h.object({ item: h.string() }));
export const PACK_FAILED = "PACK_FAILED";
export const APPROVAL_EXPIRED = "APPROVAL_EXPIRED";
export const PackFailed = defineError(PACK_FAILED, h.object({ orderId: h.string() }));
export const ApprovalExpired = defineError(APPROVAL_EXPIRED, h.object({ orderId: h.string() }));

export type OrderError = ReturnType<typeof PackFailed> | ReturnType<typeof ApprovalExpired>;

export interface SummaryIn {
  readonly batchId: string;
  readonly orderIds: readonly string[];
  readonly outcomes: readonly NodeOutcome<Shipment, OrderError>[];
}

export interface BatchReport {
  readonly batchId: string;
  readonly shipped: readonly string[];
  readonly failed: readonly (readonly string[])[];
}

export const Approved = defineSignal({
  name: "approved",
  payload: h.object({ approver: h.string() }),
  bufferLimit: 4,
});

export function reportOf(summary: SummaryIn): BatchReport {
  if (summary.orderIds.length !== summary.outcomes.length) {
    throw new Error(
      `summary has ${String(summary.orderIds.length)} order ids and ${String(summary.outcomes.length)} outcomes`,
    );
  }

  const shipped: string[] = [];
  const failed: [string, string][] = [];

  for (const [index, orderId] of summary.orderIds.entries()) {
    const outcome = summary.outcomes[index];

    if (outcome === undefined) {
      throw new Error(`summary has no outcome at position ${String(index)}`);
    }

    switch (outcome.kind) {
      case "COMPLETED":
        shipped.push(orderId);
        break;
      case "PACK_FAILED":
        failed.push([orderId, PACK_FAILED]);
        break;
      case "APPROVAL_EXPIRED":
        failed.push([orderId, APPROVAL_EXPIRED]);
        break;
      case "NOT_COMPLETED":
        failed.push([orderId, outcome.reason.code]);
        break;
      case "NODE_NOT_ENDED":
        failed.push([orderId, "NOT_ENDED"]);
        break;
      default:
        throw new Error(`summary outcome of ${orderId} is not known: ${JSON.stringify(outcome)}`);
    }
  }

  return { batchId: summary.batchId, shipped, failed };
}

export interface Plan {
  readonly label: string;
  readonly graph: Mode;
  readonly durable: Mode;
  readonly childGraph: Mode;
  readonly steps: Mode;
  readonly packs: Mode;
}

export function uniform(mode: Mode): Plan {
  return {
    label: mode,
    graph: mode,
    durable: mode,
    childGraph: mode,
    steps: mode,
    packs: mode,
  };
}

export interface Program {
  readonly plan: Plan;
  readonly definitions: DefinitionsType;
  readonly fulfilBatch: GraphDefinition<Batch, BatchReport>;
  readonly fulfilOrder: DurableFunctionDefinition<OrderIn, Shipment, OrderError>;
  readonly packOrder: GraphDefinition<PackIn, Packed>;
  readonly priceBatch: TaskDefinition<PriceIn, Prices, ReturnType<typeof PricingBusy>>;
  readonly packItem: TaskDefinition<PackItemIn, PackedItem, ReturnType<typeof ItemDamaged>>;
  readonly sealBox: TaskDefinition<{ readonly orderId: string; readonly packed: readonly PackedItem[] }, Packed, never>;
  readonly reserveStock: TaskDefinition<ReserveIn, Reservation, never>;
  readonly shipOrder: TaskDefinition<ShipIn, Shipment, never>;
  readonly summarize: TaskDefinition<SummaryIn, BatchReport, never>;
}

function planKey(plan: Plan): string {
  return JSON.stringify([plan.graph, plan.durable, plan.childGraph, plan.steps, plan.packs]);
}

const programs = new Map<string, Program>();

export function program(plan: Plan): Program {
  const cacheKey = planKey(plan);
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  const stepExecution = executionOf(plan.steps);
  const packExecution = executionOf(plan.packs);
  const graphExecution = executionOf(plan.graph);
  const durableExecution = executionOf(plan.durable);
  const childGraphExecution = executionOf(plan.childGraph);

  const priceBatch = defineTask({
    name: "cmp01_price_batch",
    input: h.object({ batchId: h.string() }),
    output: h.object({ batchId: h.string(), unitCents: h.int() }),
    errors: [PricingBusy],
    execution: stepExecution,
    timeout: BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [PricingBusy] }),
    retention: RETENTION,
  });

  const reserveStock = defineTask({
    name: "cmp01_reserve_stock",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    execution: stepExecution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const packItem = defineTask({
    name: "cmp01_pack_item",
    input: h.object({ orderId: h.string(), item: h.string(), damaged: h.bool() }),
    output: h.object({ orderId: h.string(), item: h.string() }),
    errors: [ItemDamaged],
    execution: packExecution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 3, delay: RETRY_DELAY, on: [...LOSS_CODES] }),
    retention: RETENTION,
  });

  const sealBox = defineTask({
    name: "cmp01_seal_box",
    input: h.object({
      orderId: h.string(),
      packed: h.array(h.object({ orderId: h.string(), item: h.string() })),
    }),
    output: h.object({ orderId: h.string(), items: h.array(h.string()) }),
    execution: stepExecution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const shipOrder = defineTask({
    name: "cmp01_ship_order",
    input: h.object({ orderId: h.string(), approver: h.string() }),
    output: h.object({ orderId: h.string(), approver: h.string() }),
    execution: stepExecution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const priceBody = implement(priceBatch, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("price", value.batchId, facts);

    if (attempt.number === 1) {
      return err(PricingBusy({ batchId: value.batchId }));
    }

    await ledger.applyEffect("price", value.batchId, facts);

    return ok({ batchId: value.batchId, unitCents: UNIT_PRICE_CENTS });
  });

  const reserveBody = implement(reserveStock, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("reserve", value.orderId, facts);
    await ledger.applyEffect("reserve", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const packBody = implement(packItem, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = `${value.orderId}:${value.item}`;

    await ledger.recordStart("pack", key, facts);
    const closed = await ledger.waitGate(PACK_GATE);

    if (closed !== undefined) {
      throw new Error(`pack ${key}: the gate ${closed.gate} was never opened`);
    }

    if (value.damaged) {
      return err(ItemDamaged({ item: value.item }));
    }

    await ledger.applyEffect("pack", key, facts);

    return ok({ orderId: value.orderId, item: value.item });
  });

  const sealBody = implement(sealBox, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("seal", value.orderId, facts);
    await ledger.applyEffect("seal", value.orderId, facts);

    return ok({ orderId: value.orderId, items: value.packed.map((item) => item.item) });
  });

  const shipBody = implement(shipOrder, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ship", value.orderId, facts);
    await ledger.applyEffect("ship", value.orderId, facts);

    return ok({ orderId: value.orderId, approver: value.approver });
  });

  const packOrder = defineGraph({
    name: "cmp01_pack_order",
    version: 1,
    input: h.object({
      orderId: h.string(),
      items: h.array(h.string()),
      damagedItem: h.optional(h.string()),
    }),
    output: h.object({ orderId: h.string(), items: h.array(h.string()) }),
    execution: childGraphExecution,
    deadline: WORKFLOW_DEADLINE,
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
    name: "cmp01_fulfil_order",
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
    execution: durableExecution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    signals: [Approved],
  });

  const orderBody = implement(fulfilOrder, async (ctx, value) => {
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

    if (packed.kind === "NOT_COMPLETED") {
      const reason = packed.reason as { readonly kind: string; readonly code?: string };

      if (
        reason.kind === "END_JOIN_NOT_MET"
        || (reason.kind === "SYSTEM_FAILURE" && reason.code === "END_JOIN_NOT_MET")
      ) {
        return err(PackFailed({ orderId }));
      }
    }

    if (packed.kind === "NOT_COMPLETED") {
      return packed;
    }

    if (packed.kind !== "COMPLETED") {
      throw new Error(`order ${orderId}: pack ended ${JSON.stringify(packed)}`);
    }

    const approval = await ctx.waitFirst([Approved.arrival({ matchKey: orderId })], {
      until: APPROVAL_WINDOW,
    });

    if (approval.kind === "TIME_REACHED") {
      return err(ApprovalExpired({ orderId }));
    }

    if (approval.kind !== "FIRST") {
      throw new Error(`order ${orderId}: unexpected approval wait ${JSON.stringify(approval)}`);
    }

    const approver = approval.value.payload.approver;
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
    name: "cmp01_summarize",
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
    execution: stepExecution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const summarizeBody = implement(summarize, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("summary", value.batchId, facts);
    await ledger.applyEffect("summary", value.batchId, facts);

    return ok(reportOf(value));
  });

  const fulfilBatch = defineGraph({
    name: "cmp01_fulfil_batch",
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
    execution: graphExecution,
    deadline: WORKFLOW_DEADLINE,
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
    plan,
    definitions: Definitions({
      tasks: [priceBody, reserveBody, packBody, sealBody, shipBody, summarizeBody],
      workflows: [batchBody, orderBody, packOrderBody],
    }),
    fulfilBatch,
    fulfilOrder,
    packOrder,
    priceBatch,
    packItem,
    sealBox,
    reserveStock,
    shipOrder,
    summarize,
  };

  programs.set(cacheKey, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}
