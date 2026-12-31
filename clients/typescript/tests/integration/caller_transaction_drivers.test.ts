// Every call of a caller transaction through each driver that the package names: node-postgres and postgres.js. The
// drivers give their results and take their parameters in different forms; the outcomes of the calls are the same.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";
import postgres from "postgres";

import {
  FirstAttempt,
  Definitions,
  Duration,
  Once,
  Queue,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type CallerConnection,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("tx_drivers_q", { priority: 50 });
const Refused = defineError("TX_DRIVERS_REFUSED");

const work = defineTask({
  name: "tx_drivers_work",
  input: h.object({ label: h.string(), data: h.bytes() }),
  output: h.object({ label: h.string(), size: h.int() }),
  errors: [Refused],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const nudge = defineSignal({ name: "tx_drivers_nudge", payload: h.object({ note: h.string() }), bufferLimit: 8 });

const flow = defineDurableFunction({
  name: "tx_drivers_flow",
  version: 1,
  input: h.object({ tag: h.string() }),
  output: h.object({ note: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  signals: [nudge],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(work, async (_attempt, input) =>
      input.label === "refused" ? err(Refused()) : ok({ label: input.label, size: input.data.byteLength })),
  ],
  workflows: [
    implement(flow, async (ctx, input) => {
      if (input.tag === "ends at once") {
        return ok({ note: "none" });
      }

      const first = await ctx.wait(nudge.arrival(), { until: Duration.minutes(5) });

      return ok({ note: first.kind === "SIGNAL_RECEIVED" ? first.payload.note : "no signal" });
    }),
  ],
});

interface Driver {
  readonly connection: CallerConnection;
  close(): Promise<void>;
}

/** The drivers of the test, each as its users open a connection of their own. */
const DRIVERS: Readonly<Record<string, (url: string) => Promise<Driver>>> = {
  "node-postgres": async (url) => {
    const client = new Client({ connectionString: url });

    await client.connect();

    return { connection: client, close: () => client.end() };
  },
  "postgres.js": async (url) => {
    const sql = postgres(url, { max: 1, onnotice: () => undefined });
    const reserved = await sql.reserve();

    return {
      // SAFETY: postgres.js types the parameters of `unsafe` by its own list; the values are those of the statement.
      connection: { query: (text, params) => reserved.unsafe(text, [...(params ?? [])] as postgres.ParameterOrJSON<never>[]) },
      close: async () => {
        reserved.release();
        await sql.end();
      },
    };
  },
};

const DATA = new Uint8Array([0, 1, 92, 34, 44, 123, 125, 255]);
const input = (label: string): { readonly label: string; readonly data: Uint8Array } => ({ label, data: DATA });
const soon = { maxWait: Duration.seconds(5) };

describe("every call of a caller transaction", () => {
  for (const [name, open] of Object.entries(DRIVERS)) {
    test(`with ${name}: the runs of an unkeyed call are there after the commit, and a held call gives its answer`, async () => {
      await withTempDatabase("tx_drivers", async (url) => {
        const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
        const driver = await open(url);

        try {
          const waiting = assertKind(await rt.app.start(flow, { tag: "waits" }), "STARTED").run;
          const failed = assertKind(await rt.app.send(work, input("refused")), "SENT").run;

          assertOk(await rt.runUntilIdle({ maxItems: 200 }));

          const ended = await rt.app.inTransaction(driver.connection, async (tx) => ({
            sent: await tx.now.send(work, input("sent"), { startBy: FirstAttempt(Duration.minutes(10)) }),
            delayed: await tx.now.send(work, input("delayed"), { delay: Duration.seconds(1) }),
            sentKeyed: await tx.afterCommit.sendKeyed(work, input("keyed"), { key: Once.forever("send") }),
            batch: await tx.now.sendBatch(work, [{ input: input("b1") }, { input: input("b2") }]),
            batchKeyed: await tx.afterCommit.sendBatchKeyed(work, [{ input: input("kb"), key: Once.forever("batch") }]),
            started: await tx.now.start(flow, { tag: "ends at once" }),
            startedKeyed: await tx.afterCommit.startKeyed(flow, { tag: "ends at once" }, { key: Once.forever("start") }),
            startBatch: await tx.now.startBatch(flow, [{ input: { tag: "ends at once" } }]),
            startBatchKeyed: await tx.afterCommit.startBatchKeyed(flow, [
              { input: { tag: "ends at once" }, key: Once.forever("start batch") },
            ]),
            signaled: await tx.afterCommit.signal(waiting, nudge, { note: "from the transaction" }),
            signaledOrStarted: await tx.afterCommit.signalOrStart(flow, { tag: "waits" }, nudge, { note: "with the start" }, {
              key: Once.forever("signal or start"),
            }),
            rerun: await tx.now.rerun(failed, { reason: "again" }),
            rerunKeyed: await tx.afterCommit.rerunKeyed(failed, { reason: "again", key: Once.forever("rerun") }),
          }));

          assert.equal(ended.kind, "COMMITTED", JSON.stringify(ended));

          const calls = assertKind(ended, "COMMITTED").value;

          assertOk(await rt.runUntilIdle({ maxItems: 500 }));

          const sent = assertKind(calls.sent, "SENT_ON_COMMIT");
          const batch = assertKind(calls.batch, "BATCH_SENT_ON_COMMIT");

          assert.deepEqual(assertKind(await rt.app.wait(sent.run, soon), "COMPLETED").value, { label: "sent", size: DATA.byteLength });
          assert.equal(batch.runs.length, 2);

          const startedRuns = [
            assertKind(calls.started, "STARTED_ON_COMMIT").run,
            ...assertKind(calls.startBatch, "BATCH_STARTED_ON_COMMIT").runs,
          ];

          assert.equal(startedRuns.length, 2);

          for (const run of startedRuns) {
            assert.equal((await rt.app.wait(run, soon)).kind, "COMPLETED");
          }

          assert.equal((await rt.app.wait(assertKind(calls.rerun, "RERUN_ON_COMMIT").run, soon)).kind, "TX_DRIVERS_REFUSED");

          const answers = {
            sentKeyed: await rt.app.heldAnswer(assertKind(calls.sentKeyed, "SEND_HELD").call),
            batchKeyed: await rt.app.heldAnswer(assertKind(calls.batchKeyed, "SEND_BATCH_HELD").call),
            startedKeyed: await rt.app.heldAnswer(assertKind(calls.startedKeyed, "START_HELD").call),
            startBatchKeyed: await rt.app.heldAnswer(assertKind(calls.startBatchKeyed, "START_BATCH_HELD").call),
            signaled: await rt.app.heldAnswer(assertKind(calls.signaled, "SIGNAL_HELD").call),
            signaledOrStarted: await rt.app.heldAnswer(assertKind(calls.signaledOrStarted, "SIGNAL_OR_START_HELD").call),
            rerunKeyed: await rt.app.heldAnswer(assertKind(calls.rerunKeyed, "RERUN_HELD").call),
          };

          assert.deepEqual(
            Object.fromEntries(Object.entries(answers).map(([call, answer]) => [call, answer.kind])),
            {
              sentKeyed: "SENT",
              batchKeyed: "KEYED_BATCH_SENT",
              startedKeyed: "STARTED",
              startBatchKeyed: "KEYED_BATCH_STARTED",
              signaled: "SIGNALED",
              signaledOrStarted: "STARTED_WITH_SIGNAL",
              rerunKeyed: "RERUN",
            },
          );
          assert.deepEqual(assertKind(await rt.app.wait(waiting, soon), "COMPLETED").value, { note: "from the transaction" });
        } finally {
          await driver.close();
          await rt.close();
        }
      });
    });
  }
});
