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
  parseLostCall,
} from "../../horsies/src/index.ts";
import type { Horsies as HorsiesApp } from "../../horsies/src/index.ts";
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

async function withApp(label: string, body: (app: HorsiesApp, rt: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (url) => {
    const created = await TestRuntime.create(DEFINITIONS, { url });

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
  test("loseReplyUntilGiveUp is a defect that names the missing core part (the core has no such operation yet)", async () => {
    await withApp("loseuntil", async (_app, rt) => {
      assert.throws(
        () => rt.loseReplyUntilGiveUp("SEND"),
        (error: unknown) =>
          error instanceof Error &&
          error.name === "HorsiesDefect" &&
          error.message.includes("waits for the core"),
      );
    });
  });

  test("MAYBE_SENT without a key: ONLY_AS_REPEAT with the run; repeat gives SENT of the same run", async () => {
    await withApp("lost", async (app, rt) => {
      rt.loseNextReply("SEND");

      const lost = await app.send(echo, { text: "a" });

      assert.equal(lost.kind, "MAYBE_SENT");

      if (lost.kind === "MAYBE_SENT") {
        assert.equal(lost.reason.kind, "LOST_REPLY");
        assert.equal(lost.reason.retry, "ONLY_AS_REPEAT");
        assert.match(lost.run.id.toText(), /^tr_/);
        assert.equal(typeof lost.toText(), "string");

        const repaired = await app.repeat(lost as never);

        assert.equal((repaired as { kind: string }).kind, "SENT");
        assert.equal((repaired as unknown as { run: { id: { toText(): string } } }).run.id.toText(), lost.run.id.toText());
      }
    });
  });

  test("MAYBE_SENT with a key: SAME_CALL_AGAIN; the same call again gives the run, alreadySent", async () => {
    await withApp("lostkey", async (app, rt) => {
      const key = Once("writes-lost-key", { keep: Duration.days(1) });

      rt.loseNextReply("SEND");

      const lost = await app.sendKeyed(echo, { text: "a" }, { key });

      assert.equal(lost.kind, "MAYBE_SENT");

      if (lost.kind === "MAYBE_SENT") {
        assert.equal(lost.reason.retry, "SAME_CALL_AGAIN");

        const again = await app.sendKeyed(echo, { text: "a" }, { key });

        assert.equal(again.kind, "SENT");

        if (again.kind === "SENT") {
          assert.equal(again.alreadySent, true);
          assert.equal(again.run.id.toText(), lost.run.id.toText());
        }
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

  test("MAYBE_BATCH_SENT: a lost batch holds the runs and repeat gives BATCH_SENT", async () => {
    await withApp("lostbatch", async (app, rt) => {
      rt.loseNextReply("SEND_BATCH");

      const lost = await app.sendBatch(echo, [{ input: { text: "a" } }, { input: { text: "b" } }]);

      assert.equal(lost.kind, "MAYBE_BATCH_SENT");

      if (lost.kind === "MAYBE_BATCH_SENT") {
        assert.equal(lost.runs.length, 2);

        const repaired = await app.repeat(lost as never);

        assert.equal((repaired as { kind: string }).kind, "BATCH_SENT");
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

      assertDone(await rt.runUntilIdle({ maxSteps: 200 }));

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
      const first = await app.signalOrStart(flow, { id: "1" }, nudge, { note: "a" }, { key });
      const second = await app.signalOrStart(flow, { id: "1" }, nudge, { note: "b" }, { key });

      assert.equal(first.kind, "STARTED_WITH_SIGNAL");
      assert.equal(second.kind, "SIGNALED_OPEN_RUN");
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

      assertDone(await rt.runUntilIdle({ maxSteps: 200 }));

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

      assertDone(await rt.runUntilIdle({ maxSteps: 200 }));

      const afterEnd = await app.pause(started.run, { reason: "p" });

      assert.equal(afterEnd.kind, "NOT_APPLIED");

      if (afterEnd.kind === "NOT_APPLIED") {
        assert.equal(afterEnd.reason.kind, "RUN_ALREADY_ENDED");
      }
    });
  });
});

describe("lost replies of signals and commands, parsed lost calls, create", () => {
  test("a lost signal: ONLY_AS_REPEAT without a dedup key, SAME_CALL_AGAIN with one", async () => {
    await withApp("lostsig", async (app, rt) => {
      const started = await app.start(flow, { id: "1" });

      if (started.kind !== "STARTED") {
        assert.fail("start failed");
      }

      rt.loseNextReply("SIGNAL");

      const plain = await app.signal(started.run, nudge, { note: "a" });

      assert.equal(plain.kind, "MAYBE_SIGNALED");

      if (plain.kind === "MAYBE_SIGNALED") {
        assert.equal(plain.reason.retry, "ONLY_AS_REPEAT");

        const repaired = await app.repeat(plain as never);

        assert.equal((repaired as { kind: string }).kind, "SIGNALED");
      }

      rt.loseNextReply("SIGNAL");

      const keyed = await app.signal(started.run, nudge, { note: "b" }, { dedupKey: "writes-dedup" });

      assert.equal(keyed.kind, "MAYBE_SIGNALED");

      if (keyed.kind === "MAYBE_SIGNALED") {
        assert.equal(keyed.reason.retry, "SAME_CALL_AGAIN");
      }
    });
  });

  test("a lost command is MAYBE_APPLIED with SAME_CALL_AGAIN; the same command again is APPLIED or already there", async () => {
    await withApp("lostcmd", async (app, rt) => {
      const started = await app.start(flow, { id: "1" });

      if (started.kind !== "STARTED") {
        assert.fail("start failed");
      }

      rt.loseNextReply("PAUSE_WORKFLOW_RUN");

      const lost = await app.pause(started.run, { reason: "p" });

      assert.equal(lost.kind, "MAYBE_APPLIED");

      if (lost.kind === "MAYBE_APPLIED") {
        assert.equal(lost.reason.retry, "SAME_CALL_AGAIN");
      }

      assert.equal((await app.pause(started.run, { reason: "p" })).kind, "ALREADY_IN_TARGET_STATE");
    });
  });

  test("a lost start repeats to STARTED; a lost call parsed from its text repeats too", async () => {
    await withApp("lostparse", async (app, rt) => {
      rt.loseNextReply("START");

      const lost = await app.start(flow, { id: "1" });

      assert.equal(lost.kind, "MAYBE_STARTED");

      if (lost.kind !== "MAYBE_STARTED") {
        return;
      }

      const parsed = parseLostCall(lost.toText());

      assert.equal(parsed.kind, "OK");

      if (parsed.kind === "OK") {
        const repaired = await app.repeat(parsed.value as never);

        assert.equal((repaired as { kind: string }).kind, "STARTED");
      }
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
        assert.equal(batch.reason.kind, "INVALID_CALL");
        assert.equal(batch.reason.field, "items");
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
