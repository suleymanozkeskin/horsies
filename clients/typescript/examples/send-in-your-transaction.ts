// A send in the caller's transaction: an order row and the send of its receipt task commit together, or neither is
// written. The app declares the app database `core` (the horsies tables are in the database of the order rows), and
// the order code reads the answer of the send after its commit.
//
// The module exports the app and the order function; a process of the app imports them. It does no I/O at import.

import {
  AppDatabase,
  AppDatabases,
  type CommandResult,
  defineTask,
  h,
  Horsies,
  OutageTolerance,
  type TaskSendApplied,
  type TaskSendInError,
  type TaskSendRefused,
} from "horsies";
import { type PgClient, pgTransaction } from "horsies/caller/pg";

/** The receipt task of an order. */
export const sendReceipt = defineTask({ name: "send_receipt", input: { orderId: h.int() }, output: h.null() });

/** A `pg` client of the order code: the adapter's part, and a plain text query for `BEGIN`, the order row and `COMMIT`. */
export type OrderClient = PgClient & { query(text: string, values?: unknown[]): Promise<unknown> };

/** The app of `databaseUrl`, whose database holds the order rows too. */
export function orderApp(databaseUrl: string): Horsies {
  const appDatabases = AppDatabases.parse({ core: AppDatabase.sameAsHorsiesDatabase() });

  if (!appDatabases.ok) {
    throw new Error(`the app databases are refused: ${appDatabases.error.kind}`);
  }

  const created = Horsies.create({
    database: { databaseUrl: { kind: "value", value: databaseUrl } },
    databaseOutageTolerance: OutageTolerance.none(),
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 3 }),
    appDatabases: appDatabases.value,
    tasks: [sendReceipt],
  });

  if (!created.ok) {
    throw new Error(created.error.refusals.map((refusal) => refusal.message).join("; "));
  }

  return created.value;
}

/** How an order ended. */
export type OrderOutcome =
  | { readonly kind: "placed"; readonly answer: CommandResult<TaskSendApplied<null, string>, TaskSendRefused> }
  | { readonly kind: "notPlaced"; readonly error: TaskSendInError };

/**
 * Write the order row of `orderId` and send its receipt in one transaction of `client`; then read the answer of the
 * send. A send error rolls the transaction back: the order is not placed. A keyed send of the same order again
 * answers `taskKeyReplayed`.
 */
export async function placeOrder(app: Horsies, client: OrderClient, orderId: number): Promise<OrderOutcome> {
  await client.query("BEGIN");

  try {
    await client.query("INSERT INTO orders (id) VALUES ($1)", [orderId]);

    const sent = await app.sendIn(
      { transaction: pgTransaction(client), database: "core" },
      sendReceipt,
      { orderId },
      { idempotencyKey: `receipt-${String(orderId)}` },
    );

    if (!sent.ok) {
      await client.query("ROLLBACK");

      return { kind: "notPlaced", error: sent.error };
    }

    await client.query("COMMIT");

    const answer = await app.commandResult(sent.value.commandId);

    if (!answer.ok) {
      throw new Error(`the answer of command ${sent.value.commandId.text} was not read: ${answer.error.message}`);
    }

    return { kind: "placed", answer: answer.value };
  } catch (cause) {
    await client.query("ROLLBACK");
    throw cause;
  }
}
