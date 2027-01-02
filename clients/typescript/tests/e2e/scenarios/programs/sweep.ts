// Scenario FLT-07: the flagship program on the test runtime.
//
// The program of CMP-01 (a graph of durable orders; each order reserves stock, packs through a child graph, waits for a
// signal and ships) with one addition: each order writes a row in a database step right after its reservation. Every
// task retries a process loss (`LOSS_CODES`), so a crash of the engine ends in the same report whatever the crash point
// is. The bodies take no gate: the test runtime runs them in the test process and the test drives the time.

import {
  AllOf,
  Duration,
  Retry,
  defineDatabaseStepTask,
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
  type DatabaseStepTaskDefinition,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  factsOf,
  membersOf,
  scenarioDefinitions,
} from "./common.ts";
import {
  ApprovalExpired,
  Approved,
  ItemDamaged,
  PackFailed,
  PricingBusy,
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

export const DB_ROWS_TABLE = "public.e2e_db_rows";

/** The table of the database step. It is in the public schema: the test runtime puts the engine in a schema of its own. */
export const DB_ROWS_SCHEMA =
  "CREATE TABLE IF NOT EXISTS public.e2e_db_rows (id bigserial PRIMARY KEY, key text NOT NULL)";

export const DB_STEP_FACTS: ledger.AttemptFacts = { operationKey: "dbstep", attempt: 0, fencingToken: 0 };
/** A database step has no attempt facts in its body; the ledger row of its start carries these fixed ones. */

export const APPROVAL_WINDOW = Duration.hours(1);

/** The until bound of the approval wait. The test advances the clock in steps of a minute to recover from a crash, so
 * the window must be far above the sum of the steps. */
export const WORKFLOW_DEADLINE = Duration.hours(3);
export const LOSS_ATTEMPTS = 2;

/** Attempts of every task: the first attempt and one retry of a loss. The catalog entry allows one extra attempt per
 * crash. */
export const PRICE_ATTEMPTS = 3;
/** Attempts of the price task: a declared error on attempt 1, a loss, and the attempt that prices. */

export interface RowIn {
  readonly orderId: string;
}

export interface RowOut {
  readonly orderId: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly fulfilBatch: GraphDefinition<Batch, BatchReport>;
  readonly fulfilOrder: DurableFunctionDefinition<OrderIn, Shipment, OrderError>;
  readonly packOrder: GraphDefinition<PackIn, Packed>;
  readonly priceBatch: TaskDefinition<PriceIn, Prices, ReturnType<typeof PricingBusy>>;
  readonly packItem: TaskDefinition<PackItemIn, PackedItem, ReturnType<typeof ItemDamaged>>;
  readonly sealBox: TaskDefinition<SealIn, Packed, never>;
  readonly reserveStock: TaskDefinition<ReserveIn, Reservation, never>;
  readonly shipOrder: TaskDefinition<ShipIn, Shipment, never>;
  readonly summarize: TaskDefinition<SummaryIn, BatchReport, never>;
  readonly recordOrderRow: DatabaseStepTaskDefinition<RowIn, RowOut, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "SHARED_ASYNC" as const;

  const priceRetry = Retry.fixed({
    maxAttempts: PRICE_ATTEMPTS,
    delay: RETRY_DELAY,
    on: [PricingBusy, ...LOSS_CODES],
  });

  const lossRetry = Retry.fixed({ maxAttempts: LOSS_ATTEMPTS, delay: RETRY_DELAY, on: [...LOSS_CODES] });

  const priceBatch = defineTask({
    name: "flt07_price_batch",
    input: h.object({ batchId: h.string() }),
    output: h.object({ batchId: h.string(), unitCents: h.int() }),
    errors: [PricingBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: priceRetry,
    retention: RETENTION,
  });

  const reserveStock = defineTask({
    name: "flt07_reserve_stock",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const packItem = defineTask({
    name: "flt07_pack_item",
    input: h.object({ orderId: h.string(), item: h.string(), damaged: h.bool() }),
    output: h.object({ orderId: h.string(), item: h.string() }),
    errors: [ItemDamaged],
    execution,
    timeout: BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const sealBox = defineTask({
    name: "flt07_seal_box",
    input: h.object({
      orderId: h.string(),
      packed: h.array(h.object({ orderId: h.string(), item: h.string() })),
    }),
    output: h.object({ orderId: h.string(), items: h.array(h.string()) }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const shipOrder = defineTask({
    name: "flt07_ship_order",
    input: h.object({ orderId: h.string(), approver: h.string() }),
    output: h.object({ orderId: h.string(), approver: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const recordOrderRow = defineDatabaseStepTask({
    name: "flt07_record_order_row",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string() }),
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
  });

  const priceBody = implement(priceBatch, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("price", value.batchId, facts);

    if (attempt.number === 1) {
      return err(PricingBusy({ batchId: value.batchId }));
    }

    await ledger.applyEffect("price", value.batchId, facts);

    return ok({ batchId: value.batchId, unitCents: 500 });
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

  const recordOrderRowBody = implement(recordOrderRow, async (_tx, value) => {
    await ledger.recordStart("dbstep", value.orderId, DB_STEP_FACTS);
    await _tx.connection.query(`INSERT INTO ${DB_ROWS_TABLE} (key) VALUES ($1)`, [value.orderId]);

    return ok({ orderId: value.orderId });
  });

  const packOrder = defineGraph({
    name: "flt07_pack_order",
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
    name: "flt07_fulfil_order",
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

  const orderBody = implement(fulfilOrder, async (ctx, value) => {
    const orderId = value.order.orderId;
    const reserved = await ctx.runStep(reserveStock, { orderId });

    if (reserved.kind === "NOT_COMPLETED") {
      return reserved;
    }

    if (reserved.kind !== "COMPLETED") {
      throw new Error(`order ${orderId}: reserve ended ${JSON.stringify(reserved)}`);
    }

    const row = await ctx.runDatabaseStep(recordOrderRow, { orderId });

    if (row.kind === "NOT_COMPLETED") {
      return row;
    }

    if (row.kind !== "COMPLETED") {
      throw new Error(`order ${orderId}: database step ended ${JSON.stringify(row)}`);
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
    name: "flt07_summarize",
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
    retry: lossRetry,
    retention: RETENTION,
  });

  const summarizeBody = implement(summarize, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("summary", value.batchId, facts);
    await ledger.applyEffect("summary", value.batchId, facts);

    return ok(reportOf(value));
  });

  const fulfilBatch = defineGraph({
    name: "flt07_fulfil_batch",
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

  cached = {
    definitions: scenarioDefinitions({
      tasks: [priceBody, reserveBody, packBody, sealBody, shipBody, summarizeBody, recordOrderRowBody],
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
    recordOrderRow,
  };

  return cached;
}
