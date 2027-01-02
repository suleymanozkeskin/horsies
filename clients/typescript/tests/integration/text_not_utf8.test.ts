// A key or a name text that UTF-8 cannot encode (a lone surrogate) is refused as the `InvalidCall(TEXT_NOT_UTF8)`
// outcome of the call, in every call family that takes one: the app writes, the caller transaction, a durable body
// (`ctx`), the schedules, queues, limits and feed, and `runForKey`. Nothing is written.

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
  WorkflowRunId,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
} from "perennial-engine";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("utf8_q", { priority: 50 });
const WINDOW = Duration.hours(1);
const LONE = "a\ud800b";

const work = defineTask({
  name: "utf8_work",
  input: h.object({ tag: h.string() }),
  output: h.object({ tag: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const ping = defineSignal({ name: "utf8_ping", payload: h.object({ note: h.string() }), bufferLimit: 8 });

const keyedPing = defineSignal({
  name: "utf8_keyed_ping",
  payload: h.object({ note: h.string() }),
  bufferLimit: 8,
  matchKey: "REQUIRED",
});

const target = defineDurableFunction({
  name: "utf8_target",
  version: 1,
  input: h.object({ tag: h.string() }),
  output: h.object({ tag: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  signals: [ping, keyedPing],
});

const sender = defineDurableFunction({
  name: "utf8_sender",
  version: 1,
  input: h.object({ tag: h.string() }),
  output: h.object({ answers: h.array(h.string()) }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
});

function parsedRun(text: string): WorkflowRunId {
  const parsed = WorkflowRunId.parse(text);

  assert.equal(parsed.kind, "OK");

  // SAFETY: the kind is "OK", so the value is there.
  return (parsed as { readonly value: WorkflowRunId }).value;
}

interface RefusalFacts {
  readonly kind?: string;
  readonly code?: string;
  readonly field?: string;
  readonly item?: number;
  readonly cause?: RefusalFacts;
}

/** The kind of a refused call, and the kind, the code and the field of its reason. A refused item of a batch gives the
 * index of the item and the reason of its check. */
function refusalOf(outcome: { readonly kind: string; readonly reason?: unknown }): string {
  const reason = outcome.reason as RefusalFacts | undefined;
  const [place, check] = reason?.kind === "BATCH_ITEM_REFUSED" ? [`item ${reason.item}/`, reason.cause] : ["", reason];

  return `${outcome.kind}/${place}${check?.kind}/${check?.code}/${check?.field}`;
}

const DEFINITIONS = Definitions({
  tasks: [implement(work, async (_attempt, input) => ok({ tag: input.tag }))],
  workflows: [
    implement(target, async (_ctx, input) => ok({ tag: input.tag })),
    implement(sender, async (ctx, input) => {
      const key = Once(LONE, { keep: WINDOW });
      const sent = await ctx.sendKeyed(work, { tag: input.tag }, { key });
      const started = await ctx.startKeyed(target, { tag: input.tag }, { key });
      const signaled = await ctx.signal(target.ref(parsedRun(input.tag)), keyedPing, { note: "n" }, { matchKey: LONE });
      const signalOrStart = await ctx.signalOrStart(target, { tag: input.tag }, ping, { note: "n" }, { key, dedupKey: "ok" });

      return ok({ answers: [sent, started, signaled, signalOrStart].map(refusalOf) });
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

describe("a key or a name text that UTF-8 cannot encode", () => {
  test("the app writes answer NOT_... with InvalidCall(TEXT_NOT_UTF8) and write nothing", async () => {
    await withRuntime("utf8_app", async (rt, dbUrl) => {
      const key = Once(LONE, { keep: WINDOW });
      const sent = await rt.app.sendKeyed(work, { tag: "a" }, { key });
      const started = await rt.app.startKeyed(target, { tag: "a" }, { key });
      const sentBatch = await rt.app.sendBatchKeyed(work, [{ input: { tag: "a" }, key }]);
      const startedBatch = await rt.app.startBatchKeyed(target, [{ input: { tag: "a" }, key }]);
      const signaled = await rt.app.signal(target.ref(assertStartedRun(await rt.app.start(target, { tag: "s" }))), ping, { note: "n" }, { dedupKey: LONE });
      const signalOrStart = await rt.app.signalOrStart(target, { tag: "a" }, ping, { note: "n" }, { key, dedupKey: "ok" });

      assert.equal(refusalOf(sent), "NOT_SENT/INVALID_CALL/TEXT_NOT_UTF8/key");
      assert.equal(refusalOf(started), "NOT_STARTED/INVALID_CALL/TEXT_NOT_UTF8/key");
      assert.equal(refusalOf(sentBatch), "NOT_SENT/item 0/INVALID_CALL/TEXT_NOT_UTF8/key");
      assert.equal(refusalOf(startedBatch), "NOT_STARTED/item 0/INVALID_CALL/TEXT_NOT_UTF8/key");
      assert.equal(refusalOf(signaled), "NOT_SIGNALED/INVALID_CALL/TEXT_NOT_UTF8/dedupKey");
      assert.equal(refusalOf(signalOrStart), "NOT_SIGNALED_OR_STARTED/INVALID_CALL/TEXT_NOT_UTF8/key");

      const pg = new Client({ connectionString: dbUrl });

      await pg.connect();

      try {
        const tasks = await pg.query("SELECT count(*)::int AS n FROM perennial.perennial_task_runs");

        assert.equal(Number(tasks.rows[0]?.n), 0);
      } finally {
        await pg.end();
      }
    });
  });

  test("rerun and runForKey refuse a reason or a key text", async () => {
    await withRuntime("utf8_rerun", async (rt) => {
      const sent = assertOk(await rt.app.send(work, { tag: "r" }));

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      const rerun = await rt.app.rerun(sent.run, { reason: LONE });
      const rerunKeyed = await rt.app.rerunKeyed(sent.run, { reason: "ok", key: Once(LONE, { keep: WINDOW }) });
      const forKey = await rt.app.runForKey(work, LONE);

      assert.equal(refusalOf(rerun), "NOT_RERUN/INVALID_CALL/TEXT_NOT_UTF8/reason");
      assert.equal(refusalOf(rerunKeyed), "NOT_RERUN/INVALID_CALL/TEXT_NOT_UTF8/key");
      assert.equal(refusalOf(forKey), "NOT_READ/INVALID_CALL/TEXT_NOT_UTF8/key");
    });
  });

  test("a caller transaction call answers NOT_... with InvalidCall(TEXT_NOT_UTF8)", async () => {
    await withRuntime("utf8_tx", async (rt, dbUrl) => {
      const pg = new Client({ connectionString: dbUrl });

      await pg.connect();

      try {
        const seen: string[] = [];
        const key = Once(LONE, { keep: WINDOW });

        const committed = await rt.app.inTransaction(pg, async (tx) => {
          seen.push(refusalOf(await tx.afterCommit.sendKeyed(work, { tag: "a" }, { key })));
          seen.push(refusalOf(await tx.afterCommit.startKeyed(target, { tag: "a" }, { key })));
          seen.push(refusalOf(await tx.afterCommit.sendBatchKeyed(work, [{ input: { tag: "a" }, key }])));
          seen.push(refusalOf(await tx.afterCommit.startBatchKeyed(target, [{ input: { tag: "a" }, key }])));

          return seen;
        });

        assert.equal(committed.kind, "ROLLED_BACK");
        assert.deepEqual(seen, [
          "NOT_SENT/INVALID_CALL/TEXT_NOT_UTF8/key",
          "NOT_STARTED/INVALID_CALL/TEXT_NOT_UTF8/key",
          "NOT_SENT/item 0/INVALID_CALL/TEXT_NOT_UTF8/key",
          "NOT_STARTED/item 0/INVALID_CALL/TEXT_NOT_UTF8/key",
        ]);
      } finally {
        await pg.end();
      }
    });
  });

  test("a durable body call answers NOT_... with InvalidCall(TEXT_NOT_UTF8)", async () => {
    await withRuntime("utf8_ctx", async (rt) => {
      const signalTarget = assertOk(await rt.app.start(target, { tag: "t" }));
      const started = assertOk(await rt.app.start(sender, { tag: signalTarget.run.id.toText() }));

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      const out = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

      assert.deepEqual(out.answers, [
        "NOT_SENT/INVALID_CALL/TEXT_NOT_UTF8/key",
        "NOT_STARTED/INVALID_CALL/TEXT_NOT_UTF8/key",
        "NOT_SIGNALED/INVALID_CALL/TEXT_NOT_UTF8/matchKey",
        "NOT_SIGNALED_OR_STARTED/INVALID_CALL/TEXT_NOT_UTF8/key",
      ]);
    });
  });

  test("schedules, queues, limits and feed refuse a name or a reason text", async () => {
    await withRuntime("utf8_subs", async (rt) => {
      const created = await rt.app.schedules.create({
        name: LONE,
        target: work,
        input: { tag: "a" },
        pattern: SchedulePattern.hourly({ minute: 0 }),
        timezone: "UTC",
        catchUp: 1,
        reason: "utf8",
      });

      const paused = await rt.app.schedules.pause("name", { reason: LONE });
      const state = await rt.app.schedules.state(LONE);
      const queue = await rt.app.queues.state(LONE);
      const limit = await rt.app.limits.state(LONE);
      const position = assertOk(await rt.app.feed.currentPosition());
      const registered = await rt.app.feed.register(LONE, { start: position, maxLag: Duration.seconds(5) });

      assert.equal(refusalOf(created), "SCHEDULE_NOT_CREATED/INVALID_CALL/TEXT_NOT_UTF8/name");
      assert.equal(refusalOf(paused), "NOT_APPLIED/INVALID_CALL/TEXT_NOT_UTF8/reason");
      assert.equal(refusalOf(state), "NOT_READ/INVALID_CALL/TEXT_NOT_UTF8/name");
      assert.equal(refusalOf(queue), "NOT_READ/INVALID_CALL/TEXT_NOT_UTF8/name");
      assert.equal(refusalOf(limit), "NOT_READ/INVALID_CALL/TEXT_NOT_UTF8/name");
      assert.equal(refusalOf(registered), "READER_NOT_REGISTERED/INVALID_CALL/TEXT_NOT_UTF8/name");
    });
  });

  test("a key that UTF-8 can encode is not refused", async () => {
    await withRuntime("utf8_ok", async (rt) => {
      const sent = await rt.app.sendKeyed(work, { tag: "a" }, { key: Once("caf\u00e9 \ud83d\ude00", { keep: WINDOW }) });

      assert.equal(sent.kind, "SENT");
    });
  });
});

function assertStartedRun(started: { readonly kind: string; readonly run?: never } | { readonly kind: string; readonly run: unknown }): never {
  assert.equal(started.kind, "STARTED");

  // SAFETY: the kind is "STARTED", so the run is there.
  return (started as { readonly run: never }).run;
}
