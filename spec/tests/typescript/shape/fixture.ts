// The definitions that the shape tests share. This file alone type-checks with no error (the control:
// `tsc -p tsconfig.fixture.json`), so an error in a negative test comes from the test file. It also holds the positive
// probes of the v10 rules that a negative test cannot show: the outcome mark that the lint rule reads, and one
// `switch (x.kind)` over a body result that mixes `Ok` / `Err` and outcomes.

import {
  AllOf,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineTask,
  Duration,
  err,
  h,
  implement,
  ok,
  type Err,
  type Perennial,
  type LostReplyReadsTheState,
  type MaybeApplied,
  type MaybeScheduleCreated,
  type MaybeFired,
  type NotCompleted,
  type OutcomeKind,
  type Reason,
  RunDeadline,
  type SignalSent,
  type TaskRunRef,
  type WorkflowResult,
} from "perennial-engine";
import type { KeyedSendOutcome, SendOutcome, StepOutcome } from "perennial-engine/sets";

export const OutOfStock = defineError("OUT_OF_STOCK", h.object({ sku: h.string() }));
export const OrderOutOfStock = defineError("ORDER_OUT_OF_STOCK", h.object({ sku: h.string() }));

/** A progress value of the order runs. */
export const STAGE = definePublishedValue({ name: "order_stage", value: h.string() });

export const Order = h.object({ orderId: h.string(), sku: h.string() });
export type Order = h.infer<typeof Order>;

export const Stock = h.object({ stockId: h.string() });
export type Stock = h.infer<typeof Stock>;

export const Orders = h.object({ orderIds: h.array(h.string()) });
export type Orders = h.infer<typeof Orders>;

/** A task with one declared error. */
export const reserveStock = defineTask({
  name: "reserve_stock",
  input: Order,
  output: Stock,
  errors: [OutOfStock],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

/** A task with no declared error. */
export const releaseStock = defineTask({
  name: "release_stock",
  input: Stock,
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

export const processOrder = defineDurableFunction({
  name: "process_order",
  version: 1,
  input: Order,
  output: Stock,
  errors: [OrderOutOfStock],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
});

type ProcessOrderResult = WorkflowResult<Stock, h.infer<typeof OrderOutOfStock>>;

/** The control of N4: the short form on a step whose task has no declared error type-checks. */
export const processOrderBody = implement(processOrder, async (ctx, order): Promise<ProcessOrderResult> => {
  const reserved = await ctx.runStep(reserveStock, order);
  if (reserved.kind === "OUT_OF_STOCK") return err(OrderOutOfStock({ sku: reserved.sku }));
  if (reserved.kind !== "COMPLETED") return reserved;
  const released = await ctx.runStep(releaseStock, reserved.value);
  if (released.kind !== "COMPLETED") return released;
  return ok(reserved.value);
});

export const restockAll = defineGraph({
  name: "restock_all",
  version: 1,
  input: Orders,
  output: Stock,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
});

export const restockAllBody = implement(restockAll, {
  checkInputs: [{ orderIds: ["o-1"] }],
  build(g, input) {
    const first = g.task("reserve", reserveStock, { orderId: input.orderIds[0] ?? "none", sku: "sku-1" });
    return g.end({ output: first, completesWhen: AllOf([first]) });
  },
});

export declare const app: Perennial;

export interface Reply {
  readonly status: number;
  readonly body: Readonly<Record<string, string>>;
}

/** The service answer to a reason (as `replyFor` of the program). */
export declare function replyFor(reason: Reason): Reply;

// ── probes: the outcome mark ─────────────────────────────────────────────────────────────────────────────────────────

/** True when some member of `T` has a property of type `"perennial.Result"`: the mark that `perennial/no-dropped-result`
 * reads (an optional property whose key is a `unique symbol`). */
type CarriesMark<T> = true extends (T extends unknown ? ("perennial.Result" extends T[keyof T] ? true : false) : never)
  ? true
  : false;
type ReserveRun = TaskRunRef<Order, Stock, h.infer<typeof OutOfStock>>;
export const sendIsMarked: CarriesMark<SendOutcome<ReserveRun>> = true;
export const keyedSendIsMarked: CarriesMark<KeyedSendOutcome<ReserveRun>> = true;
export const stepIsMarked: CarriesMark<StepOutcome<Stock, h.infer<typeof OutOfStock>>> = true;
export const okIsMarked: CarriesMark<ReturnType<typeof ok<number>>> = true;
/** A plain fact of an outcome is not an outcome: it has no mark. */
export const signalSentIsNotMarked: CarriesMark<SignalSent> = false;
/** A representative set of outcome kinds. */
export const someOutcomeKinds: readonly OutcomeKind[] = ["OK", "ERR", "SENT", "NOT_SENT", "MAYBE_SENT", "COMPLETED"];

// ── probes: one discriminant over a body result ──────────────────────────────────────────────────────────────────────

/** A helper result that mixes an `Err` and a failed outcome: one `switch (r.kind)` reads both. */
export function describe(r: Err<h.infer<typeof OrderOutOfStock>> | NotCompleted): string {
  switch (r.kind) {
    case "ERR":
      return r.error.kind;
    case "NOT_COMPLETED":
      return r.reason.code;
    default:
      return r satisfies never;
  }
}

/** The repair kind of the repeat-by-calling-again Maybe outcomes names the lost reply. */
export type MaybeReasonReadsTheState<M> = M extends { readonly reason: infer R }
  ? R extends LostReplyReadsTheState
    ? true
    : never
  : never;
export const callingAgainReasons: readonly [
  MaybeReasonReadsTheState<MaybeApplied>,
  MaybeReasonReadsTheState<MaybeScheduleCreated>,
  MaybeReasonReadsTheState<MaybeFired>,
] = [true, true, true];
