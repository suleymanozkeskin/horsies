// N6: a keyed item in `sendBatch` fails. A key makes a call keyed, and a keyed call is its own method.
//
// Expected errors (each line carries its `expect:` marker):
// - TS2345 "Argument of type '{ input: ...; key: Once; }[]' is not assignable to parameter of type 'readonly {
//   ...; readonly key?: never; }[]'", elaborated as "Type 'Once' is not assignable to type 'never'": a `key` on an
//   item of `sendBatch`.
// - TS2322 "Type 'Once' is not assignable to type 'undefined'": a `key` in the options of `send` (use `sendKeyed`).

import { Duration, Once } from "perennial-engine";

import { app, reserveStock, type Order } from "./fixture";

export async function reserveAll(orders: readonly Order[]): Promise<string> {
  const items = orders.map((order) => ({
    input: order,
    key: Once(`reserve-${order.orderId}`, { keep: Duration.days(1) }),
  }));
  const sent = await app.sendBatch(reserveStock, items); // expect: TS2345
  return sent.kind;
}

export async function reserveOne(order: Order): Promise<string> {
  const key = Once(`reserve-${order.orderId}`, { keep: Duration.days(1) });
  const sent = await app.send(reserveStock, order, { key }); // expect: TS2322
  return sent.kind;
}
