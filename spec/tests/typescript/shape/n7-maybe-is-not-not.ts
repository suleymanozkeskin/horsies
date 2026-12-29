// N7: a `MAYBE_…` outcome cannot be passed where a `NOT_…` is required. "It may have happened" is never a kind of
// "it did not happen", at the outcome and at the reason.
//
// Expected errors (each line carries its `expect:` marker):
// - TS2379 (TS2345 under `exactOptionalPropertyTypes`) "Argument of type 'MaybeSent<...>' is not assignable to
//   parameter of type 'NotSent<...>'": its `reason`, a `LostReply`, is no reason of `NOT_SENT`.
// - TS2322 "Type 'LostReply<"ONLY_AS_REPEAT">' is not assignable to type 'SendReason'": a lost reply is not a
//   reason of NOT_SENT.
// - TS2379 "Argument of type 'MaybeStarted<...>' is not assignable to parameter of type 'NotStarted<...>'".

import type { NotSent, NotStarted } from "perennial-engine";
import type { SendReason } from "perennial-engine/sets";

import { app, processOrder, reserveStock, type Order, type Reply } from "./fixture";

/** Answers "try again later": right only when nothing was written. */
declare function nothingWritten(failure: NotSent): Reply;
declare function nothingStarted(failure: NotStarted): Reply;

export async function send(order: Order): Promise<Reply> {
  const sent = await app.send(reserveStock, order);
  switch (sent.kind) {
    case "SENT":
      return { status: 202, body: { run_id: sent.run.id.toText() } };
    case "NOT_SENT":
      return nothingWritten(sent);
    case "MAYBE_SENT": {
      const reason: SendReason = sent.reason; // expect: TS2322
      void reason;
      return nothingWritten(sent); // expect: TS2379
    }
    default:
      return sent satisfies never;
  }
}

export async function start(order: Order): Promise<Reply> {
  const started = await app.start(processOrder, order);
  if (started.kind === "STARTED") {
    return { status: 202, body: { run_id: started.run.id.toText() } };
  }
  return nothingStarted(started); // expect: TS2379
}
