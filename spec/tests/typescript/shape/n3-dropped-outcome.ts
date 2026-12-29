// N3: an outcome that the code drops (a bare call) should fail.
//
// Expected errors (each line carries its `expect:` marker; ANY: any error on that line):
// - a bare `await ctx.runStep(...)`: the refund outcome is dropped, and the run can end completed after a failed
//   refund (the held-out dispute program, `spec/programs/typescript/heldout/q24-marketplace-disputes/disputes.ts:376`).
// - a bare `ctx.runStep(...)` with no `await`: a dropped promise of an outcome.
// - a bare `await app.send(...)` in an HTTP handler: no run-time check of Perennial covers code that Perennial does
//   not run.
// - `void (await ctx.runStep(...))`: `void` hides the outcome from the type checker, never from the run-time rule.
//
// TypeScript has no check for an unused value of an expression statement: `tsc` is expected to accept this file.
// v10: every outcome type carries the mark that the lint rule `perennial/no-dropped-result` reads, so the rule refuses
// the four lines (`../lint/no-dropped-outcome.ts` applies its test). At run time a failed outcome that a body never
// looked at also ends the run as failed. A progress write gives no outcome, `void` of a value that is not an outcome
// drops nothing, and `ignore(...)` is the one discard: the rule reports none of them (the lines with no marker).

import { Duration, ignore, implement, ok } from "perennial-engine";

import { app, processOrder, releaseStock, reserveStock, STAGE, type Order, type Reply } from "./fixture";

export const droppingBody = implement(processOrder, async (ctx, order) => {
  const reserved = await ctx.runStep(reserveStock, order);
  if (reserved.kind !== "COMPLETED") {
    await ctx.runStep(releaseStock, { stockId: "none" }); // expect: ANY
    void Duration.seconds(1);
    return ok({ stockId: "none" });
  }
  ctx.runStep(releaseStock, reserved.value); // expect: ANY
  await ctx.publish(STAGE, "reserved");
  void (await ctx.runStep(releaseStock, reserved.value)); // expect: ANY
  ignore(await ctx.runStep(releaseStock, reserved.value));
  return ok(reserved.value);
});

export async function handler(order: Order): Promise<Reply> {
  await app.send(reserveStock, order); // expect: ANY
  return { status: 202, body: {} };
}
