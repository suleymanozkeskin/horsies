// Scenario MIX-03: a dispatch across two seat kinds (no thread wake-up: the TypeScript client refuses SHARED_THREAD
// workflow wake-ups, so this port uses a shared async wake-up where Python uses a thread seat).
//
// The graph `dispatch` (wake-ups on isolated seats) has one child node, the durable function `fulfil` (a shared async
// wake-up here; Python uses a thread seat), and a `report` task. `fulfil` runs the inline step `quote`, then runs the
// child graph `pack_order` (wake-ups on shared async seats; one isolated `pack_item` task per item, each at a gate;
// an async `seal_box` step), waits for an `approved` signal of its order, and ships through an async step. `blocker`
// is a shared async task whose first attempt blocks the shared event loop (the blocked-loop event).

import {
  AllOf,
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
  RunDeadline,
  valuesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type RetryableBuiltInCode,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";
import type { NodeOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const QUOTE_GATE = "quote";
export const PACK_GATE = "pack";
export const SEAL_GATE = "seal";
export const APPROVER = "ops";
export const APPROVAL_WINDOW = Duration.minutes(5);
export const QUOTE_CENTS = 1_250;
export const INLINE_HOLD_TIMEOUT = Duration.seconds(50);
export const ISOLATED_PROCESSES = 4;
export const SEATS_PER_SHARED_PROCESS = 8;

const BLOCK_RETRY_ON: readonly RetryableBuiltInCode[] = Object.freeze([
  "TASK_BLOCKED_EVENT_LOOP",
  ...LOSS_CODES,
]);

export const ApprovalExpired = defineError("APPROVAL_EXPIRED", h.object({ orderId: h.string() }));

export type ApprovalExpiredType = ReturnType<typeof ApprovalExpired>;

export const Approved = defineSignal({
  name: "mix03_approved",
  payload: h.object({ approver: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface Dispatch {
  readonly dispatchId: string;
  readonly items: readonly string[];
  readonly holdSeal: boolean;
}

export interface OrderIn {
  readonly orderId: string;
  readonly items: readonly string[];
  readonly holdSeal: boolean;
}

export interface QuoteIn {
  readonly orderId: string;
}

export interface Quoted {
  readonly orderId: string;
  readonly cents: number;
}

export interface PackIn {
  readonly orderId: string;
  readonly items: readonly string[];
  readonly holdSeal: boolean;
}

export interface PackItemIn {
  readonly orderId: string;
  readonly item: string;
}

export interface PackedItem {
  readonly orderId: string;
  readonly item: string;
}

export interface SealIn {
  readonly orderId: string;
  readonly packed: readonly PackedItem[];
  readonly hold: boolean;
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

export interface BlockIn {
  readonly orderId: string;
  readonly seconds: number;
}

export interface Blocked {
  readonly orderId: string;
}

export interface SummaryIn {
  readonly dispatchId: string;
  readonly outcome: NodeOutcome<Shipment, ApprovalExpiredType>;
}

export interface Report {
  readonly dispatchId: string;
  readonly shipped: boolean;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly dispatch: GraphDefinition<Dispatch, Report>;
  readonly fulfil: DurableFunctionDefinition<OrderIn, Shipment, ApprovalExpiredType>;
  readonly packOrder: GraphDefinition<PackIn, Packed>;
  readonly holdQuote: TaskDefinition<QuoteIn, Quoted, never>;
  readonly packItem: TaskDefinition<PackItemIn, PackedItem, never>;
  readonly sealBox: TaskDefinition<SealIn, Packed, never>;
  readonly shipOrder: TaskDefinition<ShipIn, Shipment, never>;
  readonly summarize: TaskDefinition<SummaryIn, Report, never>;
  readonly blocker: TaskDefinition<BlockIn, Blocked, never>;
}

const PackedItemSchema = h.object({ orderId: h.string(), item: h.string() });

function blockEventLoop(seconds: number): void {
  const signal = new Int32Array(new SharedArrayBuffer(4));

  Atomics.wait(signal, 0, 0, seconds * 1000);
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const packRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES });
  const sealRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES });
  const blockRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: BLOCK_RETRY_ON });

  const holdQuote = defineTask({
    name: "mix03_hold_quote",
    input: h.object({ orderId: h.string() }),
    output: h.object({ orderId: h.string(), cents: h.int() }),
    execution: "SHARED_ASYNC",
    timeout: INLINE_HOLD_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const packItem = defineTask({
    name: "mix03_pack_item",
    input: h.object({ orderId: h.string(), item: h.string() }),
    output: PackedItemSchema,
    execution: "ISOLATED",
    timeout: GATED_BODY_TIMEOUT,
    retry: packRetry,
    retention: RETENTION,
  });

  const sealBox = defineTask({
    name: "mix03_seal_box",
    input: h.object({
      orderId: h.string(),
      packed: h.array(PackedItemSchema),
      hold: h.bool(),
    }),
    output: h.object({ orderId: h.string(), items: h.array(h.string()) }),
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retry: sealRetry,
    retention: RETENTION,
  });

  const shipOrder = defineTask({
    name: "mix03_ship_order",
    input: h.object({ orderId: h.string(), approver: h.string() }),
    output: h.object({ orderId: h.string(), approver: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const blocker = defineTask({
    name: "mix03_blocker",
    input: h.object({ orderId: h.string(), seconds: h.float() }),
    output: h.object({ orderId: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retry: blockRetry,
    retention: RETENTION,
  });

  const quoteBody = implement(holdQuote, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("quote", value.orderId, facts);
    const closed = await ledger.waitGate(QUOTE_GATE);

    if (closed !== undefined) {
      throw new Error(`quote ${value.orderId}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("quote", value.orderId, facts);

    return ok({ orderId: value.orderId, cents: QUOTE_CENTS });
  });

  const packBody = implement(packItem, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = `${value.orderId}:${value.item}`;

    await ledger.recordStart("pack", key, facts);
    const closed = await ledger.waitGate(PACK_GATE);

    if (closed !== undefined) {
      throw new Error(`pack ${key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("pack", key, facts);

    return ok({ orderId: value.orderId, item: value.item });
  });

  const sealBody = implement(sealBox, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("seal", value.orderId, facts);

    if (value.hold) {
      const closed = await ledger.waitGate(SEAL_GATE);

      if (closed !== undefined) {
        throw new Error(`seal ${value.orderId}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("seal", value.orderId, facts);

    return ok({ orderId: value.orderId, items: value.packed.map((item) => item.item) });
  });

  const shipBody = implement(shipOrder, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ship", value.orderId, facts);
    await ledger.applyEffect("ship", value.orderId, facts);

    return ok({ orderId: value.orderId, approver: value.approver });
  });

  const blockerBody = implement(blocker, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("block", value.orderId, facts);

    if (attempt.number === 1) {
      blockEventLoop(value.seconds);
    }

    await ledger.applyEffect("block", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const packOrder = defineGraph({
    name: "mix03_pack_order",
    version: 1,
    input: h.object({
      orderId: h.string(),
      items: h.array(h.string()),
      holdSeal: h.bool(),
    }),
    output: h.object({ orderId: h.string(), items: h.array(h.string()) }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const packOrderBody = implement(packOrder, {
    checkInputs: [{ orderId: "check", items: ["a", "b"], holdSeal: false }],
    build(g, value) {
      const packs = value.items.map((item) =>
        g.task(`pack_${item}`, packItem, { orderId: value.orderId, item })
      );

      const seal = g.task(
        "seal",
        sealBox,
        { orderId: value.orderId, packed: valuesOf(packs), hold: value.holdSeal },
        { waitsFor: AllOf(membersOf(packs)) },
      );

      return g.end({ output: seal, completesWhen: AllOf([seal]) });
    },
  });

  const fulfil = defineDurableFunction({
    name: "mix03_fulfil",
    version: 1,
    input: h.object({
      orderId: h.string(),
      items: h.array(h.string()),
      holdSeal: h.bool(),
    }),
    output: h.object({ orderId: h.string(), approver: h.string() }),
    errors: [ApprovalExpired],
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Approved],
  });

  const fulfilBody = implement(fulfil, async (ctx, value) => {
    const quoted = await ctx.runInlineStep(holdQuote, { orderId: value.orderId });

    if (quoted.kind === "NOT_COMPLETED") {
      return quoted;
    }

    if (quoted.kind !== "COMPLETED") {
      throw new Error(`fulfil ${value.orderId}: quote ended ${JSON.stringify(quoted)}`);
    }

    const packed = await ctx.runChild(packOrder, {
      orderId: value.orderId,
      items: value.items,
      holdSeal: value.holdSeal,
    });

    if (packed.kind === "NOT_COMPLETED") {
      return packed;
    }

    if (packed.kind !== "COMPLETED") {
      throw new Error(`fulfil ${value.orderId}: pack ended ${JSON.stringify(packed)}`);
    }

    const approval = await ctx.wait(Approved.arrival({ matchKey: value.orderId }), {
      until: APPROVAL_WINDOW,
    });

    if (approval.kind === "TIME_REACHED") {
      return err(ApprovalExpired({ orderId: value.orderId }));
    }

    if (approval.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`fulfil ${value.orderId}: unexpected approval wait ${JSON.stringify(approval)}`);
    }

    const approver = approval.payload.approver;
    const shipped = await ctx.runStep(shipOrder, { orderId: value.orderId, approver });

    if (shipped.kind === "COMPLETED") {
      return ok(shipped.value);
    }

    if (shipped.kind === "NOT_COMPLETED") {
      return shipped;
    }

    throw new Error(`fulfil ${value.orderId}: ship ended ${JSON.stringify(shipped)}`);
  });

  const summarize = defineTask({
    name: "mix03_summarize",
    input: h.object({ dispatchId: h.string(), outcome: h.nodeOutcome(fulfil) }),
    output: h.object({ dispatchId: h.string(), shipped: h.bool() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const summaryBody = implement(summarize, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("summary", value.dispatchId, facts);
    await ledger.applyEffect("summary", value.dispatchId, facts);

    return ok({ dispatchId: value.dispatchId, shipped: value.outcome.kind === "COMPLETED" });
  });

  const dispatch = defineGraph({
    name: "mix03_dispatch",
    version: 1,
    input: h.object({
      dispatchId: h.string(),
      items: h.array(h.string()),
      holdSeal: h.bool(),
    }),
    output: h.object({ dispatchId: h.string(), shipped: h.bool() }),
    execution: "ISOLATED",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const dispatchBody = implement(dispatch, {
    checkInputs: [{ dispatchId: "check", items: ["a"], holdSeal: false }],
    build(g, value) {
      const order = g.child("order", fulfil, {
        orderId: value.dispatchId,
        items: value.items,
        holdSeal: value.holdSeal,
      });

      const report = g.task(
        "report",
        summarize,
        { dispatchId: value.dispatchId, outcome: order.outcome() },
        { waitsFor: AllOf([order.ended()]) },
      );

      return g.end({ output: report, completesWhen: AllOf([report]) });
    },
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [quoteBody, packBody, sealBody, shipBody, summaryBody, blockerBody],
      workflows: [dispatchBody, fulfilBody, packOrderBody],
    }),
    dispatch,
    fulfil,
    packOrder,
    holdQuote,
    packItem,
    sealBox,
    shipOrder,
    summarize,
    blocker,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(_mode: Mode): string {
  return "mix03";
}
