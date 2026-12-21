// Scenario TXN-02 (caller transaction, outbox): the storefront on its own database, relayed by poll and by LISTEN.
//
// The outbox of a separate app database: a poll relay delivers durable starts, a LISTEN relay delivers task sends
// and signals, and a worker killed after an apply and before its delete loses no effect and causes no second run.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  APP_DATABASE_URL_VARIABLE,
  GoSignal,
  POLL_EVERY,
  SALES_DATABASE,
  WAKE_VARIABLE,
  program,
  type CartRef,
  type Done,
  type Program,
} from "./programs/storefront.ts";

const STEP_BOUND = harness.STEP_BOUND;

const HOLD_OUTBOX_DELETE = `
CREATE OR REPLACE FUNCTION e2e_hold_outbox_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(30);
    RETURN OLD;
END $$;
CREATE TRIGGER e2e_hold_outbox_delete BEFORE DELETE ON public.horsies_app_outbox
FOR EACH ROW EXECUTE FUNCTION e2e_hold_outbox_delete();
`;

type CheckoutRunRef = H.DurableRunRef<CartRef, Done, never>;

type EmailRunRef = H.TaskRunRef<CartRef, Done, never>;

type SessionRunRef = H.DurableRunRef<CartRef, string, never>;

interface CartCalls {
  readonly cartId: string;
  readonly started: H.StartHeld<CheckoutRunRef, H.DeferredStart<CheckoutRunRef>>;
  readonly sent: H.SendHeld<EmailRunRef, H.DeferredSend<EmailRunRef>>;
  readonly session: H.SignalOrStartHeld<SessionRunRef, H.SignalSent>;
}

async function countRows(url: string, sql: string): Promise<number> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const rows = await client.query(sql);
    const row = rows.rows[0] as { readonly n: number | string } | undefined;

    // guarantee: O17p
    assert.ok(row !== undefined, `no row for ${sql}`);

    return Number(row.n);
  } finally {
    await client.end();
  }
}

const outboxRows = (appUrl: string): Promise<number> =>
  countRows(appUrl, "SELECT count(*)::int AS n FROM public.horsies_app_outbox");

const cartRows = (appUrl: string): Promise<number> =>
  countRows(appUrl, "SELECT count(*)::int AS n FROM e2e_carts");

async function holdOutboxDeletes(appUrl: string): Promise<void> {
  const client = new Client({ connectionString: appUrl });

  await client.connect();

  try {
    await client.query(HOLD_OUTBOX_DELETE);
  } finally {
    await client.end();
  }
}

async function releaseOutboxDeletes(appUrl: string): Promise<void> {
  const client = new Client({ connectionString: appUrl });

  await client.connect();

  try {
    await client.query(
      "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
      + "WHERE datname = current_database() AND pid <> pg_backend_pid()",
    );
    await client.query("DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.horsies_app_outbox");
    await client.query("DROP FUNCTION IF EXISTS e2e_hold_outbox_delete()");
  } finally {
    await client.end();
  }
}

/** One application transaction on the app database: the cart row, a held start of checkout, a held email send and a
 * held signal_or_start of cart_session; then the commit of the application. */
async function commitCart(app: H.Horsies, prog: Program, appUrl: string, cartId: string): Promise<CartCalls> {
  const connection = new Client({ connectionString: appUrl });

  await connection.connect();

  try {
    const outcome = await app.inTransaction(connection, { database: SALES_DATABASE }, async (tx) => {
      await tx.connection.query("INSERT INTO e2e_carts (cart_id) VALUES ($1)", [cartId]);
      const reference: CartRef = { cartId };
      const started = await tx.start(prog.checkout, reference);
      const sent = await tx.send(prog.email, reference);

      const session = await tx.signalOrStart(
        prog.cartSession,
        reference,
        GoSignal,
        { note: `note-${cartId}` },
        {
          key: H.Once(`cart-session-${cartId}`, { keep: H.Duration.hours(1) }),
          matchKey: cartId,
        },
      );

      return { started, sent, session };
    });

    // guarantee: O18p
    assert.equal(outcome.kind, "COMMITTED", JSON.stringify(outcome));

    if (outcome.kind !== "COMMITTED") {
      throw new Error(`${cartId}: the cart transaction did not commit: ${JSON.stringify(outcome)}`);
    }

    const { started, sent, session } = outcome.value;

    // guarantee: O19p
    assert.equal(started.kind, "START_HELD", JSON.stringify(started));
    // guarantee: O21p
    assert.equal(sent.kind, "SEND_HELD", JSON.stringify(sent));
    // guarantee: O16p
    assert.equal(session.kind, "SIGNAL_OR_START_HELD", JSON.stringify(session));

    if (started.kind !== "START_HELD" || sent.kind !== "SEND_HELD" || session.kind !== "SIGNAL_OR_START_HELD") {
      throw new Error(`${cartId}: unexpected held call outcomes`);
    }

    return { cartId, started, sent, session };
  } finally {
    await connection.end();
  }
}

/** The answer of a held checkout start once it is STARTED (before that: not committed yet or not applied yet). */
async function startedAnswerOf(
  app: H.Horsies,
  call: H.DeferredStart<CheckoutRunRef>,
  what: string,
): Promise<H.Started<CheckoutRunRef>> {
  return await harness.waitUntil(
    async () => {
      const answer = await app.callAnswer(call);

      return answer.kind === "STARTED" ? answer : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

/** The answer of a held email send once it is SENT (before that: not committed yet or not applied yet). */
async function sentAnswerOf(
  app: H.Horsies,
  call: H.DeferredSend<EmailRunRef>,
  what: string,
): Promise<H.Sent<EmailRunRef>> {
  return await harness.waitUntil(
    async () => {
      const answer = await app.callAnswer(call);

      return answer.kind === "SENT" ? answer : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

/** The answer of a held signal_or_start once it is STARTED_WITH_SIGNAL. */
async function sessionAnswerOf(
  app: H.Horsies,
  call: H.DeferredSignalOrStart<SessionRunRef, H.SignalSent>,
  what: string,
): Promise<H.StartedWithSignal<SessionRunRef, H.SignalSent>> {
  return await harness.waitUntil(
    async () => {
      const answer = await app.callAnswer(call);

      return answer.kind === "STARTED_WITH_SIGNAL" ? answer : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

describe("TXN-02 the storefront on its own database", () => {
  test("txn_02_storefront_on_its_own_database", async () => {
    await harness.withScenario("txn02_storefront", async ({ url, workers }) => {
      await withTempDatabase("txn02_app", async (appUrl) => {
        const prog = program();
        const setupConnection = new Client({ connectionString: appUrl });

        await setupConnection.connect();
        await setupConnection.query("CREATE TABLE e2e_carts (cart_id text PRIMARY KEY)");
        await setupConnection.end();

        const created = H.Horsies.create(prog.definitions, {
          database: { url },
          appDatabases: [
            { name: SALES_DATABASE, url: appUrl, relayWake: { kind: "POLL", every: POLL_EVERY } },
          ],
        });

        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          return;
        }

        const app = created.value;
        let poll: harness.WorkerProcess | undefined;
        let listen: harness.WorkerProcess | undefined;

        try {
          // A short worker with no app database installs the horsies schema (and opens today's id range), so the
          // application can install the outbox table before its worker starts.
          const setup = workers.start("storefront:shared_async", {
            name: "setup",
            env: { [APP_DATABASE_URL_VARIABLE]: "" },
          });

          await harness.liveWorkerId(app, setup.pid);
          await setup.terminate();

          const installed = await app.ops.installOutbox(SALES_DATABASE);

          assert.equal(installed.kind, "OUTBOX_INSTALLED", JSON.stringify(installed));

          // Phase 1: the poll relay applies a durable checkout start, then blocks before its row delete.
          await holdOutboxDeletes(appUrl);
          poll = workers.start("storefront:shared_async", {
            name: "poll",
            env: { [APP_DATABASE_URL_VARIABLE]: appUrl, [WAKE_VARIABLE]: "poll" },
          });
          await harness.liveWorkerId(app, poll.pid);

          const first: CartCalls[] = [];

          for (let n = 0; n < 10; n += 1) {
            first.push(await commitCart(app, prog, appUrl, `c${String(n).padStart(2, "0")}`));
          }

          // The poll relay applied c00 and its checkout ran; the delete of the applied outbox row is held, so the
          // outbox row stays until the kill.
          const c00 = first[0];

          assert.ok(c00 !== undefined, "the first batch has a first cart");
          await harness.waitUntil(
            async () => {
              const state = await app.state(c00.started.run);

              return state.kind === "FOUND" ? true : undefined;
            },
            { bound: STEP_BOUND, what: "c00: the poll relay created its checkout run" },
          );

          const firstEnd = await helpers.waitForEnd(app, c00.started.run, { bound: STEP_BOUND });

          assert.deepEqual(
            firstEnd,
            { kind: "COMPLETED", value: { effect: "checkout", cartId: "c00" } },
            JSON.stringify(firstEnd),
          );
          assert.equal(await outboxRows(appUrl), 30, "the applied rows were not deleted: the trigger holds the delete");

          for (const held of first.slice(1)) {
            const pending = await app.callAnswer(held.started.call);

            assert.equal(pending.kind, "CALL_NOT_YET_APPLIED", JSON.stringify(pending));
          }

          // The kill lands after the apply commit and before the delete: the outbox rows stay.
          await poll.killTree();
          assert.equal(poll.alive(), false, "the poll worker is dead");
          assert.equal(await outboxRows(appUrl), 30, "the killed worker deleted no outbox row");
          await releaseOutboxDeletes(appUrl);

          // Phase 2: the fresh LISTEN relay cleans the applied row without a second run and delivers the rest.
          listen = workers.start("storefront:shared_async", {
            name: "listen",
            env: { [APP_DATABASE_URL_VARIABLE]: appUrl, [WAKE_VARIABLE]: "listen" },
          });
          await harness.liveWorkerId(app, listen.pid);
          await harness.waitUntil(async () => ((await outboxRows(appUrl)) === 0 ? true : undefined), {
            bound: STEP_BOUND,
            what: "the first batch outbox empty",
          });

          for (const held of first.slice(1)) {
            const answer = await startedAnswerOf(
              app,
              held.started.call,
              `${held.cartId}: the fresh relay applied it`,
            );

            assert.equal(answer.alreadyStarted, false, JSON.stringify(answer));
            assert.ok(
              invariants.isSameId(answer.run.id, held.started.run.id),
              `${held.cartId}: ${JSON.stringify(answer)}`,
            );
          }

          const second: CartCalls[] = [];

          for (let n = 10; n < 20; n += 1) {
            second.push(await commitCart(app, prog, appUrl, `c${String(n).padStart(2, "0")}`));
          }

          await harness.waitUntil(async () => ((await outboxRows(appUrl)) === 0 ? true : undefined), {
            bound: STEP_BOUND,
            what: "the second batch outbox empty",
          });

          const carts = [...first, ...second];

          for (const cart of carts) {
            const started = await startedAnswerOf(app, cart.started.call, `${cart.cartId}: checkout start applied`);

            assert.equal(started.alreadyStarted, false, JSON.stringify(started));
            assert.ok(
              invariants.isSameId(started.run.id, cart.started.run.id),
              `${cart.cartId}: ${JSON.stringify(started)}`,
            );

            const sent = await sentAnswerOf(app, cart.sent.call, `${cart.cartId}: email send applied`);

            assert.equal(sent.alreadySent, false, JSON.stringify(sent));
            assert.ok(
              invariants.isSameId(sent.run.id, cart.sent.run.id),
              `${cart.cartId}: ${JSON.stringify(sent)}`,
            );

            const session = await sessionAnswerOf(
              app,
              cart.session.call,
              `${cart.cartId}: cart session signal_or_start applied`,
            );

            assert.ok(
              invariants.isSameId(session.run.id, cart.session.run.id),
              `${cart.cartId}: ${JSON.stringify(session)}`,
            );

            const checkoutEnd = await helpers.waitForEnd(app, started.run, { bound: STEP_BOUND });

            assert.deepEqual(
              checkoutEnd,
              { kind: "COMPLETED", value: { effect: "checkout", cartId: cart.cartId } },
              `${cart.cartId} checkout`,
            );
            await invariants.checkWorkflowEnd(app, started.run, "COMPLETED", checkoutEnd);

            const sessionEnd = await helpers.waitForEnd(app, session.run, { bound: STEP_BOUND });

            assert.deepEqual(sessionEnd, { kind: "COMPLETED", value: `note-${cart.cartId}` }, `${cart.cartId} cart_session`);
            await invariants.checkWorkflowEnd(app, session.run, "COMPLETED", sessionEnd);
            await invariants.checkSignalsOnce(app, session.run, [
              [session.sent.delivery, invariants.SignalResolution.CONSUMED],
            ]);

            const emailEnd = await helpers.waitForEnd(app, sent.run, { bound: STEP_BOUND });

            assert.deepEqual(
              emailEnd,
              { kind: "COMPLETED", value: { effect: "email", cartId: cart.cartId } },
              `${cart.cartId} email`,
            );
          }

          assert.equal(await cartRows(appUrl), 20, "cart rows");

          const ids = new Set<string>();

          for (let n = 0; n < 20; n += 1) {
            ids.add(`c${String(n).padStart(2, "0")}`);
          }

          await invariants.checkEffectsOnce(url, { checkout: ids, email: ids });
          await invariants.checkBodyStarts(url, [
            ...[...ids].map((cartId) => ({ body: "checkout_step", key: cartId, count: 1 })),
            ...[...ids].map((cartId) => ({ body: "email", key: cartId, count: 1 })),
          ]);
          assert.deepEqual(await ledger.repeats(url), []);
          await invariants.checkNoStuckRun(app);
        } finally {
          for (const worker of [poll, listen]) {
            if (worker !== undefined && worker.alive()) {
              await worker.terminate();
            }
          }

          await releaseOutboxDeletes(appUrl);
          await app.close();
        }
      });
    });
  }, 300_000);
});
