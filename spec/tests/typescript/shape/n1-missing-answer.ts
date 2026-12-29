// N1: a switch that leaves out a required answer fails. After `sendKeyed`, KEY_CONFLICT is one of the five kinds.
//
// Expected errors (each line carries its `expect:` marker):
// - TS1360 "Type 'KeyConflict<...>' does not satisfy the expected type 'never'": the never check of a switch with
//   a default arm. The same line also gives TS2739 ("Type 'KeyConflict<...>' is missing the following properties
//   from type 'Reply'"), because the never check is returned.
// - TS2366 "Function lacks ending return statement and return type does not include 'undefined'": the same switch
//   with no default arm, in a function that returns a value.

import { Duration, Once } from "perennial-engine";

import { app, replyFor, reserveStock, type Order, type Reply } from "./fixture";

export async function reserveWithNeverCheck(order: Order): Promise<Reply> {
  const key = Once(`reserve-${order.orderId}`, { keep: Duration.days(1) });
  const sent = await app.sendKeyed(reserveStock, order, { key });
  switch (sent.kind) {
    case "SENT":
    case "ALREADY_SENT":
      return { status: 202, body: { run_id: sent.run.id.toText() } };
    case "NOT_SENT":
    case "MAYBE_KEYED_SENT":
      return replyFor(sent.reason);
    default:
      return sent satisfies never; // expect: TS1360 TS2739
  }
}

export async function reserveWithNoDefault(order: Order): Promise<Reply> { // expect: TS2366
  const key = Once(`reserve-${order.orderId}`, { keep: Duration.days(1) });
  const sent = await app.sendKeyed(reserveStock, order, { key });
  switch (sent.kind) {
    case "SENT":
    case "ALREADY_SENT":
      return { status: 202, body: { run_id: sent.run.id.toText() } };
    case "NOT_SENT":
    case "MAYBE_KEYED_SENT":
      return replyFor(sent.reason);
  }
}
