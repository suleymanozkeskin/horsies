// Scenario TXN-02 (caller transaction, outbox): the storefront on its own database, relayed by poll and by LISTEN.
//
// The outbox of a separate app database: a poll relay delivers durable starts, a LISTEN relay delivers task sends
// and signals, and a worker killed after an apply and before its delete loses no effect and causes no second run.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import { exitCodeOfStart, ofKind, rowsOf } from "./helpers_o.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  APP_DATABASE_URL_VARIABLE,
  GoSignal,
  POLL_EVERY,
  SALES_DATABASE,
  SESSION_URL_VARIABLE,
  WAKE_VARIABLE,
  program,
  type CartRef,
  type Done,
  type Program,
} from "./programs/storefront.ts";

const STEP_BOUND = harness.STEP_BOUND;

/** Holds each delete of an outbox row for longer than all waits of phase 1; `releaseOutboxDeletes` ends the hold. */
const HOLD_OUTBOX_DELETE = `
CREATE OR REPLACE FUNCTION e2e_hold_outbox_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(600);
    RETURN OLD;
END $$;
CREATE TRIGGER e2e_hold_outbox_delete BEFORE DELETE ON public.perennial_app_outbox
FOR EACH ROW EXECUTE FUNCTION e2e_hold_outbox_delete();
`;

type CheckoutRunRef = H.DurableRunRef<CartRef, Done, never>;

type EmailRunRef = H.TaskRunRef<CartRef, Done, never>;

type SessionRunRef = H.DurableRunRef<CartRef, string, never>;

interface CartCalls {
  readonly cartId: string;
  readonly started: H.StartHeld<CheckoutRunRef, H.HeldStart<CheckoutRunRef>>;
  readonly sent: H.SendHeld<EmailRunRef, H.HeldSend<EmailRunRef>>;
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
  countRows(appUrl, "SELECT count(*)::int AS n FROM public.perennial_app_outbox");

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
    await client.query("DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.perennial_app_outbox");
    await client.query("DROP FUNCTION IF EXISTS e2e_hold_outbox_delete()");
  } finally {
    await client.end();
  }
}

/** One application transaction on the app database: the cart row, a held start of checkout, a held email send and a
 * held signal_or_start of cart_session; then the commit of the application. */
async function commitCart(app: H.Perennial, prog: Program, appUrl: string, cartId: string): Promise<CartCalls> {
  const connection = new Client({ connectionString: appUrl });

  await connection.connect();

  try {
    const outcome = await app.inTransaction(connection, { database: SALES_DATABASE }, async (tx) => {
      await tx.connection.query("INSERT INTO e2e_carts (cart_id) VALUES ($1)", [cartId]);
      const reference: CartRef = { cartId };
      const started = await tx.afterCommit.start(prog.checkout, reference);
      const sent = await tx.afterCommit.send(prog.email, reference);

      const session = await tx.afterCommit.signalOrStart(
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
  app: H.Perennial,
  call: H.HeldStart<CheckoutRunRef>,
  what: string,
): Promise<H.Started<CheckoutRunRef>> {
  return await harness.waitUntil(
    async () => {
      const answer = await app.heldAnswer(call);

      return answer.kind === "STARTED" ? answer : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

/** The answer of a held email send once it is SENT (before that: not committed yet or not applied yet). */
async function sentAnswerOf(
  app: H.Perennial,
  call: H.HeldSend<EmailRunRef>,
  what: string,
): Promise<H.Sent<EmailRunRef>> {
  return await harness.waitUntil(
    async () => {
      const answer = await app.heldAnswer(call);

      return answer.kind === "SENT" ? answer : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

/** The answer of a held signal_or_start once it is STARTED_WITH_SIGNAL. */
async function sessionAnswerOf(
  app: H.Perennial,
  call: H.HeldSignalOrStart<SessionRunRef, H.SignalSent>,
  what: string,
): Promise<H.StartedWithSignal<SessionRunRef, H.SignalSent>> {
  return await harness.waitUntil(
    async () => {
      const answer = await app.heldAnswer(call);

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

        const created = H.Perennial.create(prog.definitions, {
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
          // A short worker with no app database installs the Perennial schema (and opens today's id range), so the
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

          // The relay gives the held delete up at its work deadline and applies the email row next. The kill takes an
          // email that runs, and an email has no retry. So its end comes first.
          await harness.waitUntil(
            async () => {
              const state = await app.state(c00.sent.run);

              return state.kind === "FOUND" ? true : undefined;
            },
            { bound: STEP_BOUND, what: "c00: the poll relay applied the email send" },
          );

          const firstEmail = await helpers.waitForEnd(app, c00.sent.run, { bound: STEP_BOUND });

          assert.deepEqual(
            firstEmail,
            { kind: "COMPLETED", value: { effect: "email", cartId: "c00" } },
            JSON.stringify(firstEmail),
          );
          assert.equal(await outboxRows(appUrl), 30, "the applied rows were not deleted: the trigger holds the delete");

          for (const held of first.slice(1)) {
            const pending = await app.heldAnswer(held.started.call);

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

            assert.ok(
              invariants.isSameId(started.run.id, cart.started.run.id),
              `${cart.cartId}: ${JSON.stringify(started)}`,
            );

            const sent = await sentAnswerOf(app, cart.sent.call, `${cart.cartId}: email send applied`);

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

// --- The relay wake of a worker

const ANSWER_READ_PAUSE_MS = 20;
/** Engine tuning: the time between two reads of the answer of a held call. A longer pause makes the measured times longer
 * by as much; every time that the test compares holds for any pause. */

const SAFETY_PASS_EVERY_MS = 5_000;
/** The wait of a listening relay after a pass when no notice comes (`RELAY_LISTEN_SAFETY_PASS_EVERY` of
 * core/worker/src/worker/relay/wake.rs). */

const PASS_MARGIN_MS = 1_000;
/** What one pass over one row and the reads around it may take on a loaded machine (the relay tests of the core use the
 * same margin). The longest time from the commit of a call until it was applied, measured with the Python client, three
 * test processes at once on 16 cores at a load of 40: 38 ms with a notice, 313 ms with a poll every 200 ms, 5,023 ms with
 * the safety pass alone. It stays well below `SAFETY_PASS_EVERY_MS`: a call that is committed right after a pass and
 * applied within it did not wait for the safety pass. */

const POLL_EVERY_MS = harness.durationMs(POLL_EVERY);

const ROUNDS = 3;
/** Engine tuning: the calls that the test measures for each relay wake. Each one alone decides. */

const WORKER_SESSIONS = "e2e_relay_worker";
/** The application name of the sessions that the worker under test opens on the app database. Its relay holds one session
 * for its passes, and one more when it listens (core/worker/src/worker/connection_fit/app_database_relays.rs). */

const LISTENING: H.RelayWake = { kind: "LISTEN_ON_DATABASE_URL" };
const POLLING: H.RelayWake = { kind: "POLL", every: POLL_EVERY };

/** An application of the storefront that declares the app database at `appUrl` with `relayWake`. */
async function withStorefront<T>(
  url: string,
  appUrl: string,
  relayWake: H.RelayWake,
  body: (app: H.Perennial) => Promise<T>,
): Promise<T> {
  const created = H.Perennial.create(program().definitions, {
    database: { url },
    appDatabases: [{ name: SALES_DATABASE, url: appUrl, relayWake }],
  });

  const app = ofKind(created, "OK", "the storefront application").value;

  try {
    return await body(app);
  } finally {
    await app.close();
  }
}

/** A fresh app database with the table of the application and the outbox table. A short worker with no app database
 * installs the Perennial schema first: the install of the outbox compares the two installations. */
async function withAppDatabase<T>(scenario: harness.Scenario, body: (appUrl: string) => Promise<T>): Promise<T> {
  return await withTempDatabase("txn02_relay_app", async (appUrl) => {
    await rowsOf(appUrl, "CREATE TABLE e2e_carts (cart_id text PRIMARY KEY)");

    try {
      await withStorefront(scenario.url, appUrl, POLLING, async (app) => {
        const setup = scenario.workers.start("storefront:shared_async", {
          name: "setup",
          env: { [APP_DATABASE_URL_VARIABLE]: "" },
        });

        await harness.liveWorkerId(app, setup.pid);
        await setup.terminate();
        H.ignore(ofKind(await app.ops.installOutbox(SALES_DATABASE), "OUTBOX_INSTALLED", "the outbox install"));
      });

      return await body(appUrl);
    } finally {
      // The workers that relay this database stop first: a dropped database ends their relay with an error.
      for (const worker of scenario.workers.started) {
        await worker.terminate();
      }
    }
  });
}

/** The app database URL for the worker under test: its sessions have the application name `WORKER_SESSIONS`. */
function urlOfTheWorker(appUrl: string): string {
  const url = new URL(appUrl);

  url.searchParams.set("application_name", WORKER_SESSIONS);

  return url.toString();
}

/** The open sessions of the worker under test on the app database. */
async function sessionsOfTheWorker(appUrl: string): Promise<number> {
  const rows = await rowsOf<{ readonly n: number }>(
    appUrl,
    "SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND application_name = $1",
    [WORKER_SESSIONS],
  );

  return Number(rows[0]?.n);
}

/** When a relay applied the held start of a cart, on the monotonic clock of the test (milliseconds). */
interface ApplyTimes {
  readonly committedAt: number;
  /** The begin of the last read that did not find it applied, or the time before the commit when there is none. The pass
   * that applied it ended later, so a relay that hears nothing passes again `SAFETY_PASS_EVERY_MS` later at the earliest. */
  readonly notAppliedAt: number;
  /** The end of the first read that found it applied. */
  readonly appliedBy: number;
}

/** Commit one cart through `app` and read the answer of its held start until a relay applied it. */
async function applyTimes(app: H.Perennial, prog: Program, appUrl: string, cartId: string): Promise<ApplyTimes> {
  let notAppliedAt = harness.monotonicMs();
  const cart = await commitCart(app, prog, appUrl, cartId);
  const committedAt = harness.monotonicMs();

  for (;;) {
    const askedAt = harness.monotonicMs();
    const answer = await app.heldAnswer(cart.started.call);
    const readAt = harness.monotonicMs();

    if (answer.kind === "STARTED") {
      return { committedAt, notAppliedAt, appliedBy: readAt };
    }

    assert.equal(answer.kind, "CALL_NOT_YET_APPLIED", `${cartId}: ${JSON.stringify(answer)}`);
    assert.ok(readAt - committedAt < harness.durationMs(STEP_BOUND), `${cartId}: not applied within the bound of a step`);
    notAppliedAt = askedAt;
    await harness.sleepMs(ANSWER_READ_PAUSE_MS);
  }
}

/** Every call of every cart had its effect once. */
async function checkCartsDone(app: H.Perennial, url: string, cartIds: ReadonlySet<string>): Promise<void> {
  await helpers.waitEffectKeys(url, "checkout", cartIds);
  await helpers.waitEffectKeys(url, "email", cartIds);
  // A body writes its effect before its run ends. A run that never ends fails here at the bound.
  await harness.waitUntil(
    async () => {
      for (const openRuns of [H.RunFilter.openWorkflowRuns({ states: ["ACTIVE"] }), H.RunFilter.openTaskRuns({ states: ["CLAIMED", "RUNNING", "CANCELLING"] })]) {
        const listed = await app.ops.listRuns(openRuns, { pageSize: 1 });

        assert.ok(listed.kind === "FOUND", JSON.stringify(listed));

        if (listed.value.items.length > 0) {
          return undefined;
        }
      }

      return true;
    },
    { bound: harness.STEP_BOUND, what: `the ends of the runs of ${[...cartIds].sort().join(", ")}` },
  );
  await invariants.checkEffectsOnce(url, { checkout: cartIds, email: cartIds });
  await invariants.checkNoStuckRun(app);
}

/** The carts `<prefix>-0` to `<prefix>-<ROUNDS - 1>`. */
const roundIds = (prefix: string): string[] => Array.from({ length: ROUNDS }, (_, number) => `${prefix}-${String(number)}`);

interface ListenRefusal {
  /** A session URL on which the LISTEN of a relay can never work: the Perennial database gets no notice of the app
   * database. */
  readonly sessionUrl: (perennialUrl: string) => string;
  /** The exit code of `perennial worker` for the refusal: 3 a deployment problem. */
  readonly exitCode: number;
  readonly line: string;
}

const LISTEN_REFUSALS: Readonly<Record<string, ListenRefusal>> = {
  listen_on_another_database: {
    sessionUrl: (perennialUrl) => perennialUrl,
    exitCode: 3,
    line: "perennial worker refused [APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED]",
  },
};

const NOTHING_ANSWERS_URL = "postgresql://postgres@127.0.0.1:1/no_server";

describe("TXN-02 the relay wake that a worker declares", () => {
  // The worker declares a relay that listens. A call whose commit sends the notice is applied at the notice; a call of an
  // application that declares a polling relay sends no notice, and waits for the safety pass of the worker: the worker
  // does not poll between the two.
  test("txn_02_a_listening_relay_applies_a_call_at_its_notice_and_one_without_a_notice_at_the_safety_pass", async () => {
    await harness.withScenario("txn02_listen", async (scenario) => {
      const { url, workers } = scenario;
      const prog = program();

      await withAppDatabase(scenario, async (appUrl) => {
        const worker = workers.start("storefront:shared_async", {
          name: "listen",
          env: { [APP_DATABASE_URL_VARIABLE]: urlOfTheWorker(appUrl), [WAKE_VARIABLE]: "listen" },
        });

        await withStorefront(url, appUrl, LISTENING, async (app) => {
          await harness.liveWorkerId(app, worker.pid);

          let last = await applyTimes(app, prog, appUrl, "first");

          // guarantee: O19p
          assert.equal(await sessionsOfTheWorker(appUrl), 2, "the relay of the worker holds no session for its LISTEN");

          // Each later call is committed right after a pass: the next safety pass is not due yet.
          for (const cartId of roundIds("notice")) {
            const heard = await applyTimes(app, prog, appUrl, cartId);
            const waited = heard.appliedBy - heard.committedAt;
            const sincePass = heard.appliedBy - last.notAppliedAt;

            // guarantee: O21p
            assert.ok(
              waited < PASS_MARGIN_MS && sincePass < SAFETY_PASS_EVERY_MS,
              `${cartId}: applied ${String(waited)} ms after its commit, ${String(sincePass)} ms after the last pass: `
                + "not at its notice",
            );
            last = heard;
          }

          const silent = await withStorefront(url, appUrl, POLLING, async (quiet) => await applyTimes(quiet, prog, appUrl, "silent"));
          const sincePass = silent.appliedBy - last.notAppliedAt;
          const waited = silent.appliedBy - silent.committedAt;

          // guarantee: O19p
          assert.ok(
            sincePass >= SAFETY_PASS_EVERY_MS,
            `applied ${String(sincePass)} ms after the last pass with no notice: the relay reads the outbox more often than its `
              + "safety pass",
          );
          // guarantee: O21p
          assert.ok(
            waited < SAFETY_PASS_EVERY_MS + PASS_MARGIN_MS,
            `applied ${String(waited)} ms after its commit, later than the safety pass`,
          );
          await checkCartsDone(app, url, new Set(["first", ...roundIds("notice"), "silent"]));
        });
      });
    });
  }, 240_000);

  test("txn_02_a_polling_relay_applies_a_call_within_its_interval_and_holds_no_listen", async () => {
    await harness.withScenario("txn02_poll", async (scenario) => {
      const { url, workers } = scenario;
      const prog = program();

      await withAppDatabase(scenario, async (appUrl) => {
        const worker = workers.start("storefront:shared_async", {
          name: "poll",
          env: { [APP_DATABASE_URL_VARIABLE]: urlOfTheWorker(appUrl), [WAKE_VARIABLE]: "poll" },
        });

        await withStorefront(url, appUrl, POLLING, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          await applyTimes(app, prog, appUrl, "first");
          // guarantee: O19p
          assert.equal(await sessionsOfTheWorker(appUrl), 1, "a relay that polls holds a session for a LISTEN");

          for (const cartId of roundIds("poll")) {
            const polled = await applyTimes(app, prog, appUrl, cartId);
            const waited = polled.appliedBy - polled.committedAt;

            // guarantee: O21p
            assert.ok(
              waited < POLL_EVERY_MS + PASS_MARGIN_MS,
              `${cartId}: applied ${String(waited)} ms after its commit, with a poll every ${String(POLL_EVERY_MS)} ms`,
            );
          }

          await checkCartsDone(app, url, new Set(["first", ...roundIds("poll")]));
        });
      });
    });
  }, 240_000);

  // Nothing answers on the URL of the LISTEN. The worker starts and serves, the relay applies each held call by its poll,
  // and the health report names the app database.
  test("txn_02_a_worker_whose_app_database_does_not_answer_its_listen_serves_and_relays_by_polling", async () => {
    await harness.withScenario("txn02_polls_for_now", async (scenario) => {
      const { url, workers } = scenario;
      const prog = program();

      await withAppDatabase(scenario, async (appUrl) => {
        const worker = workers.start("storefront:shared_async", {
          name: "polls_for_now",
          env: {
            [APP_DATABASE_URL_VARIABLE]: appUrl,
            [WAKE_VARIABLE]: "listen_on_session_url",
            [SESSION_URL_VARIABLE]: NOTHING_ANSWERS_URL,
          },
        });

        await withStorefront(url, appUrl, POLLING, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          await commitCart(app, prog, appUrl, "c1");
          await checkCartsDone(app, url, new Set(["c1"]));

          const check = await harness.waitUntil(
            async () => {
              const health = await app.ops.health();

              if (health.kind !== "FOUND") return undefined;

              const named = harness
                .liveWorkerFacts(health.value)
                .some((facts) => facts.pid === worker.pid && facts.appDatabasesWithoutListen.length === 1);

              return named ? health.value.checks.find((found) => found.name === "APP_DATABASE_RELAYS") : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the snapshot of the worker names the app database" },
          );

          // guarantee: O19p
          assert.equal(check.status, "FAILING", JSON.stringify(check));
        });
      });
    });
  }, 240_000);

  // A LISTEN that can never work is a wrong configuration: the worker exits at its start, names the cause, and the
  // committed calls stay in the outbox. The same worker app with a session URL of the app database relays them.
  for (const [label, refusal] of Object.entries(LISTEN_REFUSALS)) {
    test(`txn_02_a_worker_whose_relay_cannot_listen_refuses_its_start_and_relays_nothing [${label}]`, async () => {
      await harness.withScenario("txn02_deaf", async (scenario) => {
        const { url, workers } = scenario;
        const prog = program();

        await withAppDatabase(scenario, async (appUrl) => {
          const listenOn = (sessionUrl: string): Record<string, string> => ({
            [APP_DATABASE_URL_VARIABLE]: appUrl,
            [WAKE_VARIABLE]: "listen_on_session_url",
            [SESSION_URL_VARIABLE]: sessionUrl,
          });

          await withStorefront(url, appUrl, POLLING, async (app) => {
            const cart = await commitCart(app, prog, appUrl, "c1");
            const deaf = workers.start("storefront:shared_async", { name: "deaf", env: listenOn(refusal.sessionUrl(url)) });
            const started = await exitCodeOfStart(deaf);

            // guarantee: O19p
            assert.equal(
              started,
              refusal.exitCode,
              `the worker that cannot listen: ${String(started)}; ${deaf.logTail()}`,
            );
            // guarantee: O19p
            assert.ok(deaf.logTail().split(/\r?\n/u).some((line) => line.startsWith(refusal.line)), deaf.logTail());
            assert.deepEqual(await deaf.leakedChildren(), []);

            for (const answer of [
              await app.heldAnswer(cart.started.call), await app.heldAnswer(cart.sent.call), await app.heldAnswer(cart.session.call),
            ]) {
              assert.equal(answer.kind, "CALL_NOT_YET_APPLIED", JSON.stringify(answer));
            }

            assert.equal(await outboxRows(appUrl), 3);

            const hearing = workers.start("storefront:shared_async", { name: "hearing", env: listenOn(appUrl) });

            await harness.liveWorkerId(app, hearing.pid);
            await checkCartsDone(app, url, new Set(["c1"]));
          });
        });
      });
    }, 240_000);
  }
});
