// N4: the short form `if (step.kind !== "COMPLETED") return step;` reports a declared error that the task gets later.
//
// Before: `releaseStock` (fixture) has no declared error, and the short form type-checks (the control,
// `processOrderBody` in fixture.ts). After: the same task gets `STOCK_LOCKED`. The short form now returns a bare
// declared error, which is not a `WorkflowResult`: the body must map it to an error of its own.
//
// Expected errors (each line carries its `expect:` marker):
// - TS2345 "Argument of type '(ctx, order) => Promise<... | DeclaredError<"STOCK_LOCKED", ...>>' is not assignable to
//   parameter of type '(ctx, input) => Promise<WorkflowResult<...>>'": in the body given to `implement`. tsc
//   reports it at the body (the `implement` line), not at the return line of the short form, because the arrow
//   function has no return type of its own.
// - TS2322 in a helper with an explicit return type (as `refundUnpostedCharge` of the program), at the return line.

import {
  defineError,
  defineTask,
  Duration,
  err,
  h,
  implement,
  ok,
  type Err,
  type NotCompleted,
  type WorkflowContext,
} from "perennial-engine";

import { OrderOutOfStock, processOrder, reserveStock, Stock } from "./fixture";

const StockLocked = defineError("STOCK_LOCKED", h.object({ until: h.string() }));

/** `releaseStock` after the change: it has a declared error now. */
const releaseStockAfterChange = defineTask({
  name: "release_stock",
  input: Stock,
  output: h.none(),
  errors: [StockLocked],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});

export const processOrderBodyAfterChange = implement(processOrder, async (ctx, order) => { // expect: TS2345
  const reserved = await ctx.runStep(reserveStock, order);
  if (reserved.kind === "OUT_OF_STOCK") return err(OrderOutOfStock({ sku: reserved.sku }));
  if (reserved.kind !== "COMPLETED") return reserved;
  const released = await ctx.runStep(releaseStockAfterChange, reserved.value);
  if (released.kind !== "COMPLETED") return released; // the cause; tsc reports it on the implement line above
  return ok(reserved.value);
});

export async function releaseAfterChange(
  ctx: WorkflowContext,
  stock: Stock,
): Promise<Err<{ readonly kind: "ORDER_OUT_OF_STOCK"; readonly sku: string }> | NotCompleted> {
  const released = await ctx.runStep(releaseStockAfterChange, stock);
  if (released.kind !== "COMPLETED") return released; // expect: TS2322
  return err(OrderOutOfStock({ sku: stock.stockId }));
}
