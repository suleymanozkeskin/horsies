// Scenario TXN-03 (caller transaction, outbox): a keyed task rerun through the relay of an app database.
//
// A held keyed send makes the source run, the relay applies it, and the source refuses. A held keyed rerun of that source
// makes one new run with the lineage `RERUN_OF(source)`; the same rerun key committed again in a second application
// transaction names the first rerun and makes no run. The relay resolves the names of the rerun row (the source task and
// the key) when it moves the row, so each of these facts is read from the run table, the ledger and the lists, not from
// the held answer alone.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { originText } from "./programs/digest.ts";
import { APP_DATABASE_URL_VARIABLE, PAYOUTS_DATABASE, POLL_EVERY, program } from "./programs/rerun_desk.ts";

const STEP_BOUND = harness.STEP_BOUND;
const REF = "p1";
const SEND_KEY = H.Once("payout-p1", { keep: H.Duration.hours(1) });
const RERUN_KEY = H.Once("payout-p1-rerun", { keep: H.Duration.hours(1) });

interface Held {
  readonly kind: string;
  readonly run: invariants.AnyTaskRunRef;
  readonly call: H.DeferredCall;
}

interface Answer {
  readonly kind: string;
  readonly run?: invariants.AnyTaskRunRef;
  readonly alreadySent?: boolean;
  readonly alreadyRerun?: boolean;
}

async function countRows(url: string, sql: string): Promise<number> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const rows = await client.query(sql);

    return Number((rows.rows[0] as { readonly n: number | string }).n);
  } finally {
    await client.end();
  }
}

const outboxRows = (appUrl: string): Promise<number> =>
  countRows(appUrl, "SELECT count(*)::int AS n FROM public.horsies_app_outbox");

/** One application transaction on the app database: `body` makes the held calls; the transaction then commits. */
async function inAppTransaction(
  app: H.Horsies,
  appUrl: string,
  body: (tx: H.OutboxTransaction<Client>) => Promise<Held>,
): Promise<Held> {
  const connection = new Client({ connectionString: appUrl });

  await connection.connect();

  try {
    const held: Held[] = [];

    const outcome = await app.inTransaction(connection, { database: PAYOUTS_DATABASE }, async (tx) => {
      held.push(await body(tx));

      return "done";
    });

    // guarantee: O16p
    assert.equal(outcome.kind, "COMMITTED", JSON.stringify(outcome));
    // guarantee: O17p
    assert.equal(held.length, 1);

    return held[0] as Held;
  } finally {
    await connection.end();
  }
}

/** The answer of a held call once it is not pending: before that it reads not committed yet or not applied yet. */
async function answerOf(app: H.Horsies, call: H.DeferredCall, wanted: string, what: string): Promise<Answer> {
  const read = app.callAnswer as unknown as (call: H.DeferredCall) => Promise<Answer>;

  return await harness.waitUntil(
    async () => {
      const answer = await read.call(app, call);

      return answer.kind === wanted ? answer : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

describe("TXN-03 the payout desk", () => {
  test("txn_03_a_keyed_task_rerun_goes_through_the_outbox_relay", async () => {
    await harness.withScenario("txn03_payouts", async ({ url, workers }) => {
      await withTempDatabase("txn03_app", async (appUrl) => {
        const prog = program();
        const setupConnection = new Client({ connectionString: appUrl });

        await setupConnection.connect();
        await setupConnection.query("CREATE TABLE e2e_payouts (ref text NOT NULL)");
        await setupConnection.end();

        const created = H.Horsies.create(prog.definitions, {
          database: { url },
          appDatabases: [{ name: PAYOUTS_DATABASE, url: appUrl, relayWake: { kind: "POLL", every: POLL_EVERY } }],
        });

        // guarantee: O18p
        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          return;
        }

        const app = created.value;

        try {
          // A short worker with no app database installs the horsies schema, so the application can install the
          // outbox table before the relaying worker starts.
          const setup = workers.start("rerun_desk:shared_async", {
            name: "setup",
            env: { [APP_DATABASE_URL_VARIABLE]: "" },
          });

          await harness.liveWorkerId(app, setup.pid);
          await setup.terminate();

          const installed = await app.ops.installOutbox(PAYOUTS_DATABASE);

          // guarantee: S4
          assert.equal(installed.kind, "OUTBOX_INSTALLED", JSON.stringify(installed));

          const relay = workers.start("rerun_desk:shared_async", {
            name: "relay",
            env: { [APP_DATABASE_URL_VARIABLE]: appUrl },
          });

          await harness.liveWorkerId(app, relay.pid);

          // The held keyed send: the relay makes the run with the id that the held call named; the run refuses.
          const heldSend = await inAppTransaction(app, appUrl, async (tx) => {
            await tx.connection.query("INSERT INTO e2e_payouts (ref) VALUES ($1)", [REF]);

            return (await tx.afterCommit.sendKeyed(prog.payOut, { ref: REF }, { key: SEND_KEY })) as unknown as Held;
          });

          assert.equal(heldSend.kind, "SEND_HELD", JSON.stringify(heldSend));
          const sent = await answerOf(app, heldSend.call, "SENT", "the relay applied the keyed send");

          assert.equal(sent.alreadySent, false, JSON.stringify(sent));
          assert.ok(sent.run !== undefined && invariants.isSameId(sent.run.id, heldSend.run.id), JSON.stringify(sent));
          const source = sent.run as invariants.AnyTaskRunRef;
          const sourceEnd = await helpers.waitForEnd(app, source, { bound: STEP_BOUND });

          assert.deepEqual(sourceEnd, { kind: "PAYOUT_REFUSED", ref: REF });
          await invariants.checkOrigin(app, source, { kind: "SENT_BY_CALLER" });

          // The held keyed rerun: the relay resolves the source task and the key, and makes one new run.
          const rerunCall = (tx: H.OutboxTransaction<Client>): Promise<Held> =>
            tx.afterCommit.rerunKeyed(source, { reason: "the payout was refused", key: RERUN_KEY }) as unknown as Promise<Held>;

          const heldRerun = await inAppTransaction(app, appUrl, rerunCall);

          assert.equal(heldRerun.kind, "RERUN_HELD", JSON.stringify(heldRerun));
          assert.equal(heldRerun.call.kind, "RERUN_KEYED", JSON.stringify(heldRerun.call));
          const rerun = await answerOf(app, heldRerun.call, "RERUN", "the relay applied the keyed rerun");

          assert.equal(rerun.alreadyRerun, false, JSON.stringify(rerun));
          assert.ok(rerun.run !== undefined && invariants.isSameId(rerun.run.id, heldRerun.run.id), JSON.stringify(rerun));
          const rerunRun = rerun.run as invariants.AnyTaskRunRef;

          assert.deepEqual(await helpers.waitForEnd(app, rerunRun, { bound: STEP_BOUND }), {
            kind: "COMPLETED",
            value: { ref: REF },
          });
          await invariants.checkOrigin(app, rerunRun, { kind: "RERUN_OF", source: source.id });
          const rerunInput = await app.input(rerunRun);
          const sourceInput = await app.input(source);

          assert.equal(rerunInput.kind, "FOUND", JSON.stringify(rerunInput));
          assert.equal(sourceInput.kind, "FOUND", JSON.stringify(sourceInput));

          if (rerunInput.kind === "FOUND" && sourceInput.kind === "FOUND") {
            assert.deepEqual(rerunInput.value, { ref: REF });
            assert.deepEqual(sourceInput.value, { ref: REF });
          }

          // The same rerun key in a second application transaction names the first rerun and makes no run.
          const heldAgain = await inAppTransaction(app, appUrl, rerunCall);

          assert.ok(!invariants.isSameId(heldAgain.run.id, heldRerun.run.id), "a second held call names a run id of its own");
          const again = await answerOf(app, heldAgain.call, "RERUN", "the relay applied the repeated rerun");

          assert.equal(again.alreadyRerun, true, JSON.stringify(again));
          assert.ok(again.run !== undefined && invariants.isSameId(again.run.id, rerunRun.id), JSON.stringify(again));

          await harness.waitUntil(async () => ((await outboxRows(appUrl)) === 0 ? true : undefined), {
            bound: STEP_BOUND,
            what: "the relay emptied the outbox",
          });

          const listed = await app.ops.listRuns(H.RunFilter.rerunsOf(source), { pageSize: invariants.PAGE_SIZE });

          assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

          if (listed.kind === "FOUND") {
            invariants.assertSameIds(
              listed.value.items.map((item) => item.runId),
              [rerunRun.id],
              "the reruns of the source",
            );
          }

          assert.equal(
            await countRows(appUrl, "SELECT count(*)::int AS n FROM e2e_payouts"),
            1,
            "the application transaction of the send committed its payout row",
          );

          const origins = (await ledger.effects(url))
            .filter((effect) => effect.effect === "origin")
            .map((effect) => effect.key)
            .sort();

          assert.deepEqual(
            origins,
            [
              `${REF}:0:${originText({ kind: "SENT_BY_CALLER" })}`,
              `${REF}:1:${originText({ kind: "RERUN_OF", source: source.id })}`,
            ].sort(),
          );
          await invariants.checkEffectsOnce(url, { payout: new Set([REF]), origin: new Set(origins) });
          await invariants.checkBodyStarts(url, [{ body: "pay_out", key: REF, count: 2 }]);
          assert.deepEqual(await ledger.repeats(url), []);
          await helpers.checkFreshAppReads(prog.definitions, url, [
            [source, sourceEnd],
            [rerunRun, { kind: "COMPLETED", value: { ref: REF } }],
          ]);
          await invariants.checkNoStuckRun(app);
        } finally {
          await app.close();
        }
      });
    });
  }, 180_000);
});
