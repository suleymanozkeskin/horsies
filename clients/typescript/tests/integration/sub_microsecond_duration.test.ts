// A length of time with a part below one microsecond is refused as the `InvalidCall` outcome of the call, in every
// call family that stores one: the caller transaction, a durable body (`ctx`), the schedules and the feed. The bound of a
// wait is not stored, so it is rounded up.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  Definitions,
  Duration,
  Once,
  Queue,
  RunDeadline,
  SchedulePattern,
  TestRuntime,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  ignore,
} from "perennial-engine";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("fraction_q", { priority: 50 });
const FRACTION = Duration.microseconds(0.5);

const work = defineTask({
  name: "fraction_work",
  input: h.object({ tag: h.string() }),
  output: h.object({ tag: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const sender = defineDurableFunction({
  name: "fraction_sender",
  version: 1,
  input: h.object({ tag: h.string() }),
  output: h.object({ sendKind: h.string(), sendCode: h.string(), sendField: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
});

const DEFINITIONS = Definitions({
  tasks: [implement(work, async (_attempt, input) => ok({ tag: input.tag }))],
  workflows: [
    implement(sender, async (ctx, input) => {
      const sent = await ctx.send(work, { tag: input.tag }, { delay: FRACTION });

      return ok({
        sendKind: sent.kind,
        sendCode: sent.kind === "NOT_SENT" && sent.reason.kind === "INVALID_CALL" ? sent.reason.code : "",
        sendField: sent.kind === "NOT_SENT" && sent.reason.kind === "INVALID_CALL" ? (sent.reason.field ?? "names no field") : "",
      });
    }),
  ],
});

async function withRuntime(label: string, body: (rt: TestRuntime, dbUrl: string) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (dbUrl) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url: dbUrl }));

    try {
      await body(rt, dbUrl);
    } finally {
      await rt.close();
    }
  });
}

describe("a length with a part below one microsecond, in the other call families", () => {
  test("a caller transaction call answers NOT_SENT with InvalidCall", async () => {
    await withRuntime("fraction_tx", async (rt, dbUrl) => {
      const pg = new Client({ connectionString: dbUrl });
      await pg.connect();

      try {
        let sendField = "no InvalidCall";

        const committed = await rt.app.inTransaction(pg, async (tx) => {
          const sent = await tx.now.send(work, { tag: "a" }, { delay: FRACTION });

          if (sent.kind === "NOT_SENT" && sent.reason.kind === "INVALID_CALL") {
            sendField = sent.reason.field ?? "names no field";
          }

          return sent;
        });

        assert.equal(committed.kind, "ROLLED_BACK");
        assert.equal(sendField, "delay");
      } finally {
        await pg.end();
      }
    });
  });

  test("the keep of a key names its option, by the app and in a caller transaction", async () => {
    await withRuntime("fraction_keep", async (rt, dbUrl) => {
      const key = Once("a-key", { keep: FRACTION });
      const refusals: unknown[] = [];

      const note = (sent: { readonly kind: string; readonly reason?: { readonly code: string; readonly field?: string | undefined } }): void => {
        refusals.push([sent.kind, sent.reason?.code, sent.reason?.field]);
      };

      note(await rt.app.sendKeyed(work, { tag: "a" }, { key }));

      const pg = new Client({ connectionString: dbUrl });

      await pg.connect();

      try {
        ignore(await rt.app.inTransaction(pg, async (tx) => {
          note(await tx.afterCommit.sendKeyed(work, { tag: "a" }, { key }));
        }));
      } finally {
        await pg.end();
      }

      const refused = ["NOT_SENT", "DURATION_NOT_WHOLE_MICROSECONDS", "key.keep"];

      assert.deepEqual(refusals, [refused, refused]);
    });
  });

  test("a durable body call answers NOT_SENT with InvalidCall", async () => {
    await withRuntime("fraction_ctx", async (rt) => {
      const started = assertOk(await rt.app.start(sender, { tag: "x" }));

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      const out = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

      assert.deepEqual(out, { sendKind: "NOT_SENT", sendCode: "DURATION_NOT_WHOLE_MICROSECONDS", sendField: "delay" });
    });
  });

  test("schedules.create and feed.register answer InvalidCall, and the wait of feed.acknowledgeAndRead is rounded up", async () => {
    await withRuntime("fraction_subs", async (rt) => {
      const created = await rt.app.schedules.create({
        name: "frac",
        target: work,
        input: { tag: "a" },
        pattern: SchedulePattern.hourly({ minute: 0 }),
        timezone: "UTC",
        catchUp: 1,
        reason: "fraction",
        startWithin: FRACTION,
      });

      assert.equal(created.kind, "SCHEDULE_NOT_CREATED");

      if (created.kind === "SCHEDULE_NOT_CREATED") {
        assert.equal(created.reason.kind, "INVALID_CALL");
        assert.equal(created.reason.field, "startWithin");
      }

      const position = await rt.app.feed.currentPosition();

      assert.equal(position.kind, "FOUND");

      if (position.kind !== "FOUND") {
        return;
      }

      const registered = await rt.app.feed.register("r", { start: position.value, maxLag: FRACTION });

      assert.equal(registered.kind, "READER_NOT_REGISTERED");

      if (registered.kind === "READER_NOT_REGISTERED") {
        assert.equal(registered.reason.kind, "INVALID_CALL");
        assert.equal(registered.reason.field, "maxLag");
      }

      const read = await rt.app.feed.acknowledgeAndRead("r", { acknowledgeTo: position.value, maxWait: FRACTION });

      assert.equal(read.kind, "NOT_READ");

      if (read.kind === "NOT_READ") {
        // The call passed the check of its arguments: the reader was not registered above.
        assert.equal(read.reason.kind, "FEED_READER_NOT_REGISTERED");
      }
    });
  });
});
