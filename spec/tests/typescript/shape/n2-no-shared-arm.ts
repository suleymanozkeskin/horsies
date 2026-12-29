// N2: one arm cannot catch an answer and a failure together. No Perennial type is a base over KEY_CONFLICT (an answer:
// the key names another run) and NOT_SENT (a failure).
//
// Expected errors (each line carries its `expect:` marker):
// - TS2305 "Module 'perennial-engine' has no exported member 'Refusal'": the v9 base over answers and failures is gone.
// - TS2339 "Property 'reason' does not exist on type 'KeyConflict<...>'": an arm that joins KEY_CONFLICT and
//   NOT_SENT cannot read the reason of a failure.
// - TS2322 "Type 'KeyConflict<...>' is not assignable to type 'Reason'": the shared reason type holds no outcome.
// - TS2379 (TS2345 under `exactOptionalPropertyTypes`: the outcome mark is an optional property) "Argument of type
//   '... | KeyConflict<...> | ...' is not assignable to parameter of type 'NotSent<...> | MaybeKeyedSent<...>'": the failure
//   outcomes of a send hold no answer.

import { Duration, Once, type MaybeKeyedSent, type NotSent, type Reason } from "perennial-engine";
import type { Refusal } from "perennial-engine"; // expect: TS2305

import { app, replyFor, reserveStock, type Order, type Reply } from "./fixture";

/** The v9 form of a general arm: one helper for every refusal. */
export type LegacyGeneralArm = (refusal: Refusal) => Reply;

declare function replyForFailure(failure: NotSent | MaybeKeyedSent): Reply;

export async function oneArmForConflictAndFailure(order: Order): Promise<Reply> {
  const key = Once(`reserve-${order.orderId}`, { keep: Duration.days(1) });
  const sent = await app.sendKeyed(reserveStock, order, { key });
  switch (sent.kind) {
    case "SENT":
    case "ALREADY_SENT":
      return { status: 202, body: { run_id: sent.run.id.toText() } };
    case "KEY_CONFLICT":
    case "NOT_SENT":
    case "MAYBE_KEYED_SENT":
      return replyFor(sent.reason); // expect: TS2339
    default:
      return sent satisfies never;
  }
}

export async function conflictAsReason(order: Order): Promise<Reply> {
  const key = Once(`reserve-${order.orderId}`, { keep: Duration.days(1) });
  const sent = await app.sendKeyed(reserveStock, order, { key });
  if (sent.kind === "KEY_CONFLICT") {
    const reason: Reason = sent; // expect: TS2322
    return replyFor(reason);
  }
  return { status: 202, body: {} };
}

export async function conflictAsFailure(order: Order): Promise<Reply> {
  const key = Once(`reserve-${order.orderId}`, { keep: Duration.days(1) });
  const sent = await app.sendKeyed(reserveStock, order, { key });
  if (sent.kind === "SENT" || sent.kind === "ALREADY_SENT") {
    return { status: 202, body: { run_id: sent.run.id.toText() } };
  }
  return replyForFailure(sent); // expect: TS2379
}
