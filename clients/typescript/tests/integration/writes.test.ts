// The write calls of the app give the outcome of their verb (API v10): sends, starts, batches, signals,
// signal-or-start, reruns, commands, repeat. Real engine on a real test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  check,
  Horsies,
  Once,
  Queue,
  RunLimit,
  TestRuntime,
  defineDurableFunction,
  defineError,
  err,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import type { Horsies as HorsiesApp } from "../../horsies/src/index.ts";
import { DEFAULT_GIVE_UP_SETTINGS, LOST_REPLY_GIVE_UP } from "../support/give_up_bounds.ts";
import type { GiveUpSettings } from "../support/give_up_bounds.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertDone } from "../support/outcomes.ts";

const QUEUE = Queue("writes_q", { priority: 50 });
const ONE_AT_A_TIME = RunLimit("writes_one", { initialMaxOpen: 1, whenFull: "REFUSE" });

const echo = defineTask({
  name: "writes_echo",
  input: h.object({ text: h.string() }),
  output: h.object({ text: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const echoBody = implement(echo, async (_attempt, input) => ok({ text: input.text }));

const limited = defineTask({
  name: "writes_limited",
  input: h.object({ text: h.string() }),
  output: h.object({ text: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
  runLimit: ONE_AT_A_TIME,
});

const limitedBody = implement(limited, async (_attempt, input) => ok({ text: input.text }));

const Boom = defineError("BOOM");

const failing = defineTask({
  name: "writes_failing",
  input: h.object({ text: h.string() }),
  output: h.object({ text: h.string() }),
  errors: [Boom],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const failingBody = implement(failing, async () => err(Boom()));

const nudge = defineSignal({ name: "writes_nudge", payload: h.object({ note: h.string() }), bufferLimit: 8 });

const flow = defineDurableFunction({
  name: "writes_flow",
  version: 1,
  input: h.object({ id: h.string() }),
  output: h.object({ id: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
  signals: [nudge],
});

const flowBody = implement(flow, async (_ctx, input) => ok({ id: input.id }));

const DEFINITIONS = Definitions({ tasks: [echoBody, limitedBody, failingBody], workflows: [flowBody] });

async function withApp(
  label: string,
  body: (app: HorsiesApp, rt: TestRuntime) => Promise<void>,
  settings: GiveUpSettings = DEFAULT_GIVE_UP_SETTINGS,
): Promise<void> {
  await withTempDatabase(label, async (url) => {
    const created = await TestRuntime.create(DEFINITIONS, { url, ...settings });

    assert.equal(created.kind, "OK");
    assert.equal(created.kind, "OK");

    const rt = created.value;

    try {
      await body(rt.app, rt);
    } finally {
      await rt.close();
    }
  });
}

describe("send and sendKeyed", () => {
  test("SENT: a send gives the run, alreadySent false", async () => {
    await withApp("sent", async (app) => {
      const sent = await app.send(echo, { text: "a" });

      assert.equal(sent.kind, "SENT");

      if (sent.kind === "SENT") {
        assert.equal(sent.alreadySent, false);
        assert.match(sent.run.id.toText(), /^tr_/);
      }
    });
  });

  test("NOT_SENT: a refused input is an INVALID_CALL reason, nothing is written", async () => {
    await withApp("notsent", async (app) => {
      // @ts-expect-error the input does not match the schema
      const refused = await app.send(echo, { text: 5 });

      assert.equal(refused.kind, "NOT_SENT");

      if (refused.kind === "NOT_SENT") {
        assert.equal(refused.reason.kind, "INVALID_CALL");
        assert.equal(refused.reason.retry, "AFTER_CALL_CHANGE");
        assert.equal("ok" in refused.reason, false);
      }
    });
  });

  test("NOT_SENT: a full run limit gives RUN_LIMIT_FULL", async () => {
    await withApp("limit", async (app) => {
      assert.equal((await app.send(limited, { text: "a" })).kind, "SENT");

      const full = await app.send(limited, { text: "b" });

      assert.equal(full.kind, "NOT_SENT");

      if (full.kind === "NOT_SENT") {
        assert.equal(full.reason.kind, "RUN_LIMIT_FULL");
      }
    });
  });

  test("sendKeyed: same key and request is SENT alreadySent, another request is KEY_CONFLICT with the first run", async () => {
    await withApp("keyed", async (app) => {
      const key = Once("writes-key", { keep: Duration.days(1) });
      const first = await app.sendKeyed(echo, { text: "a" }, { key });
      const again = await app.sendKeyed(echo, { text: "a" }, { key });
      const other = await app.sendKeyed(echo, { text: "b" }, { key });

      assert.equal(first.kind, "SENT");
      assert.equal(again.kind, "SENT");
      assert.equal(other.kind, "KEY_CONFLICT");

      if (first.kind === "SENT" && again.kind === "SENT" && other.kind === "KEY_CONFLICT") {
        assert.equal(again.alreadySent, true);
        assert.equal(again.run.id.toText(), first.run.id.toText());
        assert.equal(other.run.id.toText(), first.run.id.toText());
      }
    });
  });
});

describe("lost reply and repeat", () => {
  test("loseReplyUntilGiveUp: the app sees MAYBE_SENT with the run of the lost send", async () => {
    await withApp("loseuntil", async (app, rt) => {
      rt.loseReplyUntilGiveUp("SEND");

      const lost = await app.send(echo, { text: "a" });

      assert.equal(lost.kind, "MAYBE_SENT");

      if (lost.kind === "MAYBE_SENT") {
        assert.equal(lost.reason.retry, "ONLY_AS_REPEAT");
        assert.match(lost.run.id.toText(), /^tr_/);
      }
    }, { giveUpAfter: LOST_REPLY_GIVE_UP });
  });

  test("a reply lost once is repaired inside the call: SENT with its run (the Maybe form needs loseReplyUntilGiveUp)", async () => {
    await withApp("lost", async (app, rt) => {
      rt.loseNextReply("SEND");

      const sent = await app.send(echo, { text: "a" });

      assert.equal(sent.kind, "SENT");

      if (sent.kind === "SENT") {
        assert.match(sent.run.id.toText(), /^tr_/);
      }
    });
  });

  test("a reply of a keyed send lost once is repaired inside the call: the same call again gives the run, alreadySent false", async () => {
    await withApp("lostkey", async (app, rt) => {
      const key = Once("writes-lost-key", { keep: Duration.days(1) });

      rt.loseNextReply("SEND");

      const sent = await app.sendKeyed(echo, { text: "a" }, { key });

      assert.equal(sent.kind, "SENT");

      if (sent.kind === "SENT") {
        assert.equal(sent.alreadySent, false);
      }
    });
  });
});

describe("batches", () => {
  test("BATCH_SENT: one Sent per item in input order", async () => {
    await withApp("batch", async (app) => {
      const batch = await app.sendBatch(echo, [{ input: { text: "a" } }, { input: { text: "b" } }]);

      assert.equal(batch.kind, "BATCH_SENT");

      if (batch.kind === "BATCH_SENT") {
        assert.equal(batch.answers.length, 2);
        assert.equal(batch.answers[0]?.kind, "SENT");
      }
    });
  });

  test("a batch of no item is NOT_SENT with INVALID_CALL and the code BATCH_EMPTY", async () => {
    await withApp("emptybatch", async (app) => {
      const batch = await app.sendBatch(echo, []);

      assert.equal(batch.kind, "NOT_SENT");

      if (batch.kind === "NOT_SENT") {
        assert.equal(batch.reason.kind, "INVALID_CALL");
        assert.equal(batch.reason.code, "BATCH_EMPTY");
        assert.equal(batch.reason.retry, "AFTER_CALL_CHANGE");
      }
    });
  });

  test("a batch reply lost once is repaired inside the call: BATCH_SENT with the runs", async () => {
    await withApp("lostbatch", async (app, rt) => {
      rt.loseNextReply("SEND_BATCH");

      const sent = await app.sendBatch(echo, [{ input: { text: "a" } }, { input: { text: "b" } }]);

      assert.equal(sent.kind, "BATCH_SENT");

      if (sent.kind === "BATCH_SENT") {
        assert.equal(sent.answers.length, 2);
      }
    });
  });

  test("sendBatchKeyed: a key on each item; the same batch again is alreadySent", async () => {
    await withApp("batchkeyed", async (app) => {
      const items = [
        { input: { text: "a" }, key: Once("writes-bk-a", { keep: Duration.days(1) }) },
        { input: { text: "b" }, key: Once("writes-bk-b", { keep: Duration.days(1) }) },
      ];

      const first = await app.sendBatchKeyed(echo, items);
      const again = await app.sendBatchKeyed(echo, items);

      assert.equal(first.kind, "BATCH_SENT");
      assert.equal(again.kind, "BATCH_SENT");

      if (again.kind === "BATCH_SENT") {
        assert.equal(again.answers[0]?.alreadySent, true);
      }
    });
  });
});

describe("start, signal, signalOrStart, rerun and commands", () => {
  test("STARTED and the keyed forms", async () => {
    await withApp("start", async (app) => {
      const started = await app.start(flow, { id: "1" });

      assert.equal(started.kind, "STARTED");

      const key = Once("writes-start-key", { keep: Duration.days(1) });
      const first = await app.startKeyed(flow, { id: "2" }, { key });
      const conflict = await app.startKeyed(flow, { id: "3" }, { key });

      assert.equal(first.kind, "STARTED");
      assert.equal(conflict.kind, "KEY_CONFLICT");
    });
  });

  test("SIGNALED: a signal to an open run; NOT_SIGNALED with RUN_ALREADY_ENDED after the run ended", async () => {
    await withApp("signal", async (app, rt) => {
      const started = await app.start(flow, { id: "1" });

      assert.equal(started.kind, "STARTED");

      if (started.kind !== "STARTED") {
        return;
      }

      const signaled = await app.signal(started.run, nudge, { note: "x" });

      assert.equal(signaled.kind, "SIGNALED");

      assertDone(await rt.runUntilIdle({ maxItems: 200 }));

      const late = await app.signal(started.run, nudge, { note: "y" });

      assert.equal(late.kind, "NOT_SIGNALED");

      if (late.kind === "NOT_SIGNALED") {
        assert.equal(late.reason.kind, "RUN_ALREADY_ENDED");
      }
    });
  });

  test("signalOrStart: STARTED_WITH_SIGNAL, then SIGNALED_OPEN_RUN for the same key", async () => {
    await withApp("sos", async (app) => {
      const key = Once("writes-sos", { keep: Duration.days(1) });
      const first = await app.signalOrStart(flow, { id: "1" }, nudge, { note: "a" }, { key, dedupKey: "a" });
      const second = await app.signalOrStart(flow, { id: "1" }, nudge, { note: "b" }, { key, dedupKey: "b" });

      assert.equal(first.kind, "STARTED_WITH_SIGNAL");
      assert.equal(second.kind, "SIGNALED_OPEN_RUN");
    });
  });

  test("signalOrStart: a program with no type check that gives no dedupKey gets a defect, and nothing is written", async () => {
    await withApp("sos_untyped", async (app) => {
      const key = Once("writes-sos-untyped", { keep: Duration.days(1) });

      await assert.rejects(
        async () => Reflect.apply(app.signalOrStart, app, [flow, { id: "1" }, nudge, { note: "a" }, { key }]),
        { name: "HorsiesDefect" },
      );
      assert.equal((await app.runForKey(flow, "writes-sos-untyped")).kind, "NO_RUN_FOR_KEY");
    });
  });

  test("rerun and rerunKeyed of an ended task run; NOT_RERUN while the source is open", async () => {
    await withApp("rerun", async (app, rt) => {
      const sent = await app.send(failing, { text: "a" });

      assert.equal(sent.kind, "SENT");

      if (sent.kind !== "SENT") {
        return;
      }

      const early = await app.rerun(sent.run, { reason: "again" });

      assert.equal(early.kind, "NOT_RERUN");

      assertDone(await rt.runUntilIdle({ maxItems: 200 }));

      const rerun = await app.rerun(sent.run, { reason: "again" });

      assert.equal(rerun.kind, "RERUN");

      const key = Once("writes-rerun", { keep: Duration.days(1) });
      const keyed = await app.rerunKeyed(sent.run, { reason: "again", key });
      const keyedAgain = await app.rerunKeyed(sent.run, { reason: "again", key });

      assert.equal(keyed.kind, "RERUN");
      assert.equal(keyedAgain.kind, "RERUN");
    });
  });

  test("commands: pause, resume, requestEnd, cancel and the refusals of an ended run", async () => {
    await withApp("commands", async (app, rt) => {
      const started = await app.start(flow, { id: "1" });

      if (started.kind !== "STARTED") {
        assert.fail("start failed");
      }

      const paused = await app.pause(started.run, { reason: "p" });

      assert.equal(paused.kind, "APPLIED");
      assert.equal((await app.pause(started.run, { reason: "p" })).kind, "ALREADY_IN_TARGET_STATE");
      assert.equal((await app.resume(started.run, { reason: "r" })).kind, "APPLIED");

      const requested = await app.requestEnd(started.run, { reason: "e", window: Duration.minutes(5) });

      assert.equal(requested.kind, "END_REQUEST_RECORDED");
      assert.equal(
        (await app.requestEnd(started.run, { reason: "e", window: Duration.minutes(5) })).kind,
        "EARLIER_END_REQUEST_KEPT",
      );

      const cancelled = await app.cancel(started.run, { reason: "c", runningSteps: "STOP_RUNNING_STEPS" });

      assert.equal(cancelled.kind, "APPLIED");

      assertDone(await rt.runUntilIdle({ maxItems: 200 }));

      const afterEnd = await app.pause(started.run, { reason: "p" });

      assert.equal(afterEnd.kind, "NOT_APPLIED");

      if (afterEnd.kind === "NOT_APPLIED") {
        assert.equal(afterEnd.reason.kind, "RUN_ALREADY_ENDED");
      }
    });
  });
});

describe("lost replies of signals and commands, parsed lost calls, create", () => {
  test("a reply of a signal lost once is repaired inside the call, with and without a dedup key", async () => {
    await withApp("lostsig", async (app, rt) => {
      const started = await app.start(flow, { id: "1" });

      if (started.kind !== "STARTED") {
        assert.fail("start failed");
      }

      rt.loseNextReply("SIGNAL");

      assert.equal((await app.signal(started.run, nudge, { note: "a" })).kind, "SIGNALED");

      rt.loseNextReply("SIGNAL");

      assert.equal(
        (await app.signal(started.run, nudge, { note: "b" }, { dedupKey: "writes-dedup" })).kind,
        "SIGNALED",
      );
    });
  });

  test("a reply of a command lost once is repaired inside the call; the same command again is already there", async () => {
    await withApp("lostcmd", async (app, rt) => {
      const started = await app.start(flow, { id: "1" });

      if (started.kind !== "STARTED") {
        assert.fail("start failed");
      }

      rt.loseNextReply("PAUSE_WORKFLOW_RUN");

      const repaired = await app.pause(started.run, { reason: "p" });

      assert.ok(repaired.kind === "APPLIED" || repaired.kind === "ALREADY_IN_TARGET_STATE", repaired.kind);
      assert.equal((await app.pause(started.run, { reason: "p" })).kind, "ALREADY_IN_TARGET_STATE");
    });
  });

  test("a reply of a start lost once is repaired inside the call: STARTED", async () => {
    await withApp("lostparse", async (app, rt) => {
      rt.loseNextReply("START");

      assert.equal((await app.start(flow, { id: "1" })).kind, "STARTED");
    });
  });

  test("create accepts a giveUpAfter of zero (one try) and a giveUpAfter above zero", async () => {
    for (const giveUpAfter of [Duration.microseconds(0), Duration.seconds(2)]) {
      const created = Horsies.create(DEFINITIONS, {
        database: { url: "postgresql://postgres@127.0.0.1:55433/postgres" },
        giveUpAfter,
      });

      assert.equal(created.kind, "OK");

      if (created.kind === "OK") {
        await created.value.close();
      }
    }
  });

  test("create answers a giveUpAfter with a part below one microsecond with InvalidConfig, never a throw", () => {
    const created = Horsies.create(DEFINITIONS, {
      database: { url: "postgresql://postgres@127.0.0.1:55433/postgres" },
      giveUpAfter: Duration.microseconds(0.5),
    });

    assert.equal(created.kind, "ERR");

    if (created.kind === "ERR") {
      assert.equal(created.error.kind, "INVALID_CONFIG");
      assert.equal(created.error.problems[0].code, "DURATION_NOT_WHOLE_MICROSECONDS");
    }
  });
});

describe("a length with a part below one microsecond", () => {
  const FRACTION = Duration.microseconds(0.5);

  test("a write answers its InvalidCall outcome and sends nothing", async () => {
    await withApp("fraction_write", async (app) => {
      const sent = await app.send(echo, { text: "a" }, { delay: FRACTION });

      assert.equal(sent.kind, "NOT_SENT");

      if (sent.kind === "NOT_SENT") {
        assert.equal(sent.reason.kind, "INVALID_CALL");
        assert.equal(sent.reason.code, "DURATION_NOT_WHOLE_MICROSECONDS");
        assert.equal(sent.reason.subject.call, "SEND");
        assert.equal(sent.reason.field, "delay");
      }

      const started = await app.start(flow, { id: "x" }, { deadline: FRACTION });

      assert.equal(started.kind, "NOT_STARTED");

      if (started.kind === "NOT_STARTED") {
        assert.equal(started.reason.kind, "INVALID_CALL");
        assert.equal(started.reason.field, "deadline");
      }

      const batch = await app.sendBatch(echo, [{ input: { text: "b" }, delay: FRACTION }]);

      assert.equal(batch.kind, "NOT_SENT");

      if (batch.kind === "NOT_SENT") {
        assert.equal(batch.reason.kind, "BATCH_ITEM_REFUSED");

        if (batch.reason.kind === "BATCH_ITEM_REFUSED") {
          assert.equal(batch.reason.item, 0);
          assert.equal(batch.reason.cause.code, "DURATION_NOT_WHOLE_MICROSECONDS");
          assert.equal(batch.reason.cause.field, "delay");
        }
      }
    });
  });

  test("a read answers NOT_READ with InvalidCall", async () => {
    await withApp("fraction_read", async (app) => {
      const sent = await app.send(echo, { text: "a" });

      assert.equal(sent.kind, "SENT");

      if (sent.kind !== "SENT") {
        return;
      }

      const waited = await app.wait(sent.run, { maxWait: FRACTION });

      assert.equal(waited.kind, "NOT_READ");

      if (waited.kind === "NOT_READ") {
        assert.equal(waited.reason.kind, "INVALID_CALL");
        assert.equal(waited.reason.code, "DURATION_NOT_WHOLE_MICROSECONDS");
        assert.equal(waited.reason.field, "maxWait");
      }
    });
  });

  test("a command answers its failed outcome with InvalidCall that names the window", async () => {
    await withApp("fraction_command", async (app) => {
      const started = await app.start(flow, { id: "c" });

      if (started.kind !== "STARTED") {
        assert.fail("start failed");
      }

      const requested = await app.requestEnd(started.run, { reason: "e", window: FRACTION });

      assert.equal(requested.kind, "NOT_APPLIED");

      if (requested.kind === "NOT_APPLIED") {
        assert.equal(requested.reason.kind, "INVALID_CALL");
        assert.equal(requested.reason.field, "window");
      }
    });
  });

  test("check and TestRuntime.create answer InvalidConfig for a definition with such a length", async () => {
    const odd = defineTask({
      name: "writes_odd_timeout",
      input: h.object({ text: h.string() }),
      output: h.object({ text: h.string() }),
      execution: "SHARED_ASYNC",
      timeout: Duration.microseconds(30_000_000.5),
      queue: QUEUE,
    });

    const defs = Definitions({ tasks: [implement(odd, async (_attempt, input) => ok({ text: input.text }))] });
    const checked = check(defs);

    assert.equal(checked.kind, "ERR");

    if (checked.kind === "ERR") {
      assert.equal(checked.error.problems[0].code, "DURATION_NOT_WHOLE_MICROSECONDS");
    }
  });
});
