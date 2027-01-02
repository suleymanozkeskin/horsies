// `app.repeat` of a lost call that came back from its text (of another process, or of a log): the repeat gives the runs
// of the parsed call with their definition, so a wait on them gives typed values. The texts come from real lost replies
// of the test runtime.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  Definitions,
  Duration,
  Instant,
  Once,
  Queue,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  ignore,
  implement,
  ok,
  parseLostCall,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { LOST_REPLY_GIVE_UP } from "../support/give_up_bounds.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("repeat_parsed_q", { priority: 50 });
const Refused = defineError("REPEAT_PARSED_REFUSED", h.object({ at: h.instant() }));
const NOON = Instant.fromDate(new Date("2026-12-22T12:00:00Z"));

const echo = defineTask({
  name: "repeat_parsed_echo",
  input: h.object({ at: h.instant(), refuse: h.bool() }),
  output: h.object({ at: h.instant() }),
  errors: [Refused],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const flow = defineDurableFunction({
  name: "repeat_parsed_flow",
  version: 3,
  input: h.object({ at: h.instant(), refuse: h.bool() }),
  output: h.object({ at: h.instant() }),
  errors: [Refused],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  queue: QUEUE,
});

const pipeline = defineGraph({
  name: "repeat_parsed_pipeline",
  version: 2,
  input: h.object({ at: h.instant(), refuse: h.bool() }),
  output: h.object({ at: h.instant() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  queue: QUEUE,
});

const Nudge = defineSignal({ name: "repeat_parsed_nudge", payload: h.object({ value: h.int() }), bufferLimit: 10 });

const waiter = defineDurableFunction({
  name: "repeat_parsed_waiter",
  version: 1,
  input: h.object({ at: h.instant(), refuse: h.bool() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  queue: QUEUE,
  signals: [Nudge],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(echo, async (_attempt, input) => (input.refuse ? err(Refused({ at: input.at })) : ok({ at: input.at }))),
  ],
  workflows: [
    implement(flow, async (_ctx, input) => (input.refuse ? err(Refused({ at: input.at })) : ok({ at: input.at }))),
    implement(waiter, async (ctx) => {
      const got = await ctx.wait(Nudge.arrival(), { until: Duration.minutes(1) });

      return ok(got.kind === "SIGNAL_RECEIVED" ? got.payload.value : 0);
    }),
    implement(pipeline, {
      checkInputs: [{ at: NOON, refuse: false }],
      build(graph, input) {
        const only = graph.task("only", echo, input);

        return graph.end({ output: only, completesWhen: AllOf([only]) });
      },
    }),
  ],
});

async function withRuntime(body: (rt: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase("repeat_parsed", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url, giveUpAfter: LOST_REPLY_GIVE_UP }));

    try {
      await body(rt);
    } finally {
      await rt.close();
    }
  });
}

const accepted = { at: NOON, refuse: false };
const refused = { at: NOON, refuse: true };
const soon = { maxWait: Duration.seconds(5) };

describe("the repeat of a lost call that its definition read from the text", () => {
  test("a send: the run has the name of the task, and its wait gives the typed value or the declared error", async () => {
    await withRuntime(async (rt) => {
      rt.loseReplyUntilGiveUp("SEND");

      const lostValue = assertKind(await rt.app.send(echo, accepted), "MAYBE_SENT");

      rt.loseReplyUntilGiveUp("SEND");

      const lostError = assertKind(await rt.app.send(echo, refused), "MAYBE_SENT");
      const value = assertKind(await rt.app.repeat(assertOk(echo.parseLostSend(lostValue.toText()))), "SENT");
      const error = assertKind(await rt.app.repeat(assertOk(echo.parseLostSend(lostError.toText()))), "SENT");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.equal(value.run.id.toText(), lostValue.run.id.toText());
      assert.equal(value.run.taskName, "repeat_parsed_echo");
      assert.equal(assertKind(await rt.app.wait(value.run, soon), "COMPLETED").value.at.epochMicroseconds, NOON.epochMicroseconds);
      assert.equal(assertKind(await rt.app.wait(error.run, soon), "REPEAT_PARSED_REFUSED").at.epochMicroseconds, NOON.epochMicroseconds);
    });
  });

  test("a start of a durable function: the run has its name, version and form, and its wait gives the typed value", async () => {
    await withRuntime(async (rt) => {
      rt.loseReplyUntilGiveUp("START");

      const lost = assertKind(await rt.app.start(flow, accepted), "MAYBE_STARTED");
      const started = assertKind(await rt.app.repeat(assertOk(flow.parseLostStart(lost.toText()))), "STARTED");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.deepEqual(
        [started.run.workflowName, started.run.workflowVersion, started.run.form],
        ["repeat_parsed_flow", 3, "DURABLE_FUNCTION"],
      );
      assert.equal(assertKind(await rt.app.wait(started.run, soon), "COMPLETED").value.at.epochMicroseconds, NOON.epochMicroseconds);
    });
  });

  test("a start of a graph: the run has its name, version and form, and its wait gives the typed value", async () => {
    await withRuntime(async (rt) => {
      rt.loseReplyUntilGiveUp("START");

      const lost = assertKind(await rt.app.start(pipeline, accepted), "MAYBE_STARTED");
      const started = assertKind(await rt.app.repeat(assertOk(pipeline.parseLostStart(lost.toText()))), "STARTED");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.deepEqual(
        [started.run.workflowName, started.run.workflowVersion, started.run.form],
        ["repeat_parsed_pipeline", 2, "GRAPH"],
      );
      assert.equal(assertKind(await rt.app.wait(started.run, soon), "COMPLETED").value.at.epochMicroseconds, NOON.epochMicroseconds);
    });
  });
});

describe("a lost call with a key", () => {
  const day = { keep: Duration.days(1) };
  const key = Once("repeat-parsed-key", day);

  test("each typed parse call reads the text of its own kind and refuses the other: with a key, or with none", async () => {
    await withRuntime(async (rt) => {
      rt.loseReplyUntilGiveUp("SEND");
      const send = assertKind(await rt.app.send(echo, accepted), "MAYBE_SENT").toText();

      rt.loseReplyUntilGiveUp("SEND");
      const keyedSend = assertKind(await rt.app.sendKeyed(echo, accepted, { key }), "MAYBE_KEYED_SENT").toText();

      rt.loseReplyUntilGiveUp("START");
      const start = assertKind(await rt.app.start(flow, accepted), "MAYBE_STARTED").toText();

      rt.loseReplyUntilGiveUp("START");
      const keyedStart = assertKind(await rt.app.startKeyed(flow, accepted, { key }), "MAYBE_KEYED_STARTED").toText();

      for (const refusedText of [
        echo.parseLostSend(keyedSend),
        echo.parseLostKeyedSend(send),
        flow.parseLostStart(keyedStart),
        flow.parseLostKeyedStart(start),
      ]) {
        assert.equal(assertKind(refusedText, "ERR").error.code, "TEXT_OF_ANOTHER_KIND");
      }

      assert.equal(assertOk(echo.parseLostKeyedSend(keyedSend)).reason.retry, "SAME_CALL_AGAIN");
      assert.equal(assertOk(flow.parseLostKeyedStart(keyedStart)).reason.retry, "SAME_CALL_AGAIN");
      assert.deepEqual(
        [send, keyedSend, start, keyedStart].map((text) => assertOk(parseLostCall(text)).kind),
        ["MAYBE_SENT", "MAYBE_KEYED_SENT", "MAYBE_STARTED", "MAYBE_KEYED_STARTED"],
      );
    });
  });

  test("the repeat of a parsed keyed call whose key another run has gives that run", async () => {
    await withRuntime(async (rt) => {
      const firstSent = assertKind(await rt.app.sendKeyed(echo, accepted, { key }), "SENT").run;
      const firstStarted = assertKind(await rt.app.startKeyed(flow, accepted, { key }), "STARTED").run;

      rt.loseReplyUntilGiveUp("SEND");
      const lostSend = assertKind(await rt.app.sendKeyed(echo, accepted, { key }), "MAYBE_KEYED_SENT");

      rt.loseReplyUntilGiveUp("START");
      const lostStart = assertKind(await rt.app.startKeyed(flow, accepted, { key }), "MAYBE_KEYED_STARTED");

      const sent = assertKind(await rt.app.repeat(assertOk(echo.parseLostKeyedSend(lostSend.toText()))), "ALREADY_SENT");
      const started = assertKind(await rt.app.repeat(assertOk(flow.parseLostKeyedStart(lostStart.toText()))), "ALREADY_STARTED");

      assert.deepEqual([sent.run.id.toText(), started.run.id.toText()], [firstSent.id.toText(), firstStarted.id.toText()]);
      assertOk(await rt.runUntilIdle({ maxItems: 200 }));
      assert.equal(assertKind(await rt.app.wait(sent.run, soon), "COMPLETED").value.at.epochMicroseconds, NOON.epochMicroseconds);
    });
  });

  test("the repeat of a parsed keyed call whose key a run with another input has is a key conflict with that run", async () => {
    let lostSendText = "";
    let lostStartText = "";

    await withRuntime(async (other) => {
      other.loseReplyUntilGiveUp("SEND");
      const lostSend = assertKind(await other.app.sendKeyed(echo, refused, { key }), "MAYBE_KEYED_SENT");

      other.loseReplyUntilGiveUp("START");
      const lostStart = assertKind(await other.app.startKeyed(flow, refused, { key }), "MAYBE_KEYED_STARTED");

      lostSendText = lostSend.toText();
      lostStartText = lostStart.toText();
    });

    await withRuntime(async (rt) => {
      const firstSent = assertKind(await rt.app.sendKeyed(echo, accepted, { key }), "SENT").run;
      const firstStarted = assertKind(await rt.app.startKeyed(flow, accepted, { key }), "STARTED").run;

      // Inside the 5-minute clock-skew window, a conflicting repeat stays MAYBE_KEYED_SENT with KEY_CONFLICT.
      const early = assertKind(await rt.app.repeat(assertOk(echo.parseLostKeyedSend(lostSendText))), "MAYBE_KEYED_SENT");

      assert.equal(early.reason.kind, "LOST_REPLY");
      assert.equal(early.reason.why.kind, "REPEAT_REFUSED_FIRST_MAY_ARRIVE");
      assert.equal(early.reason.why.refusal, "KEY_CONFLICT");

      // Past the 5-minute clock-skew window, the first copy can no longer arrive: KEY_CONFLICT is final.
      assertOk(await rt.clock.advance(Duration.minutes(6)));

      for (const [repeated, first] of [
        [await rt.app.repeat(assertOk(echo.parseLostKeyedSend(lostSendText))), firstSent],
        [await rt.app.repeat(assertOk(flow.parseLostKeyedStart(lostStartText))), firstStarted],
      ] as const) {
        assert.equal(assertKind(repeated, "KEY_CONFLICT").run.id.toText(), first.id.toText());
      }
    });
  });

  test("the repeat of a parsed keyed batch tells for each item whether its call made the run, and names the item of a conflict", async () => {
    const conflict = [{ input: refused, key }];
    let refusedBatchText = "";

    await withRuntime(async (other) => {
      other.loseReplyUntilGiveUp("SEND_BATCH");
      const refusedSends = assertKind(await other.app.sendBatchKeyed(echo, conflict), "MAYBE_KEYED_BATCH_SENT");

      refusedBatchText = refusedSends.toText();
    });

    await withRuntime(async (rt) => {
      const other = Once("repeat-parsed-other-key", day);
      const firstSent = assertKind(await rt.app.sendKeyed(echo, accepted, { key }), "SENT").run;
      const firstStarted = assertKind(await rt.app.startKeyed(flow, accepted, { key }), "STARTED").run;
      const items = [{ input: accepted, key }, { input: accepted, key: other }];

      rt.loseReplyUntilGiveUp("SEND_BATCH");
      const sends = assertKind(await rt.app.sendBatchKeyed(echo, items), "MAYBE_KEYED_BATCH_SENT");

      rt.loseReplyUntilGiveUp("START_BATCH");
      const starts = assertKind(await rt.app.startBatchKeyed(flow, items), "MAYBE_KEYED_BATCH_STARTED");

      const sent = await rt.app.repeat(assertKind(assertOk(parseLostCall(sends.toText())), "MAYBE_KEYED_BATCH_SENT"));
      const started = await rt.app.repeat(assertKind(assertOk(parseLostCall(starts.toText())), "MAYBE_KEYED_BATCH_STARTED"));

      assert.deepEqual(
        assertKind(sent, "KEYED_BATCH_SENT").answers.map(({ kind, run }) => [kind, run.id.toText()]),
        [["ALREADY_SENT", firstSent.id.toText()], ["SENT", sends.runs[1]?.id.toText()]],
      );
      assert.deepEqual(
        assertKind(started, "KEYED_BATCH_STARTED").answers.map(({ kind, run }) => [kind, run.id.toText()]),
        [["ALREADY_STARTED", firstStarted.id.toText()], ["STARTED", starts.runs[1]?.id.toText()]],
      );

      const parsedRefused = assertKind(assertOk(parseLostCall(refusedBatchText)), "MAYBE_KEYED_BATCH_SENT");
      const earlyBatch = assertKind(await rt.app.repeat(parsedRefused), "MAYBE_KEYED_BATCH_SENT");

      assert.equal(earlyBatch.reason.kind, "LOST_REPLY");
      assert.equal(earlyBatch.reason.why.kind, "REPEAT_REFUSED_FIRST_MAY_ARRIVE");
      assert.equal(earlyBatch.reason.why.refusal, "BATCH_ITEM_KEY_CONFLICT");

      assertOk(await rt.clock.advance(Duration.minutes(6)));
      assert.equal(assertKind(await rt.app.repeat(parsedRefused), "NOT_SENT").reason.kind, "BATCH_ITEM_KEY_CONFLICT");
    });
  });

  test("the repeat of a parsed keyed rerun and of a signal with a dedup key", async () => {
    await withRuntime(async (rt) => {
      const source = assertKind(await rt.app.send(echo, accepted), "SENT").run;

      ignore(assertKind(await rt.app.cancel(source, { scope: "STOP_IF_RUNNING", reason: "a source to rerun" }), "APPLIED"));
      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      const options = { reason: "again", key };
      const first = assertKind(await rt.app.rerunKeyed(source, options), "RERUN").run;

      rt.loseReplyUntilGiveUp("RERUN");
      const rerun = assertKind(await rt.app.rerunKeyed(source, options), "MAYBE_KEYED_RERUN");
      const repeated = await rt.app.repeat(assertKind(assertOk(parseLostCall(rerun.toText())), "MAYBE_KEYED_RERUN"));

      assert.equal(assertKind(repeated, "ALREADY_RERUN").run.id.toText(), first.id.toText());

      const target = assertKind(await rt.app.start(waiter, accepted), "STARTED").run;

      rt.loseReplyUntilGiveUp("SIGNAL");
      const signal = assertKind(await rt.app.signal(target, Nudge, { value: 1 }, { dedupKey: "nudge-1" }), "MAYBE_KEYED_SIGNALED");
      const signaled = await rt.app.repeat(assertKind(assertOk(parseLostCall(signal.toText())), "MAYBE_KEYED_SIGNALED"));

      ignore(assertKind(signaled, "SIGNALED"));
    });
  });
});

describe("the repeat of a lost call that parseLostCall read from the text", () => {
  test("gives each run the name, version and form that the text holds, for a batch, a start and a rerun", async () => {
    await withRuntime(async (rt) => {
      rt.loseReplyUntilGiveUp("SEND_BATCH");

      const batch = assertKind(await rt.app.sendBatch(echo, [{ input: accepted }, { input: accepted }]), "MAYBE_BATCH_SENT");

      rt.loseReplyUntilGiveUp("START_BATCH");

      const starts = assertKind(await rt.app.startBatch(pipeline, [{ input: accepted }]), "MAYBE_BATCH_STARTED");
      const source = assertKind(await rt.app.start(pipeline, refused), "STARTED").run;

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));
      rt.loseReplyUntilGiveUp("RERUN");

      const rerun = assertKind(await rt.app.rerun(source, { reason: "again" }), "MAYBE_RERUN");
      const repeatedBatch = await rt.app.repeat(assertKind(assertOk(parseLostCall(batch.toText())), "MAYBE_BATCH_SENT"));
      const repeatedStarts = await rt.app.repeat(assertKind(assertOk(parseLostCall(starts.toText())), "MAYBE_BATCH_STARTED"));
      const repeatedRerun = await rt.app.repeat(assertKind(assertOk(parseLostCall(rerun.toText())), "MAYBE_RERUN"));

      assert.deepEqual(
        assertKind(repeatedBatch, "BATCH_SENT").answers.map(({ run }) => [run.id.toText(), run.taskName]),
        batch.runs.map((run) => [run.id.toText(), "repeat_parsed_echo"]),
      );
      assert.deepEqual(
        assertKind(repeatedStarts, "BATCH_STARTED").answers.map(({ run }) => [run.id.toText(), run.workflowName, run.workflowVersion, run.form]),
        starts.runs.map((run) => [run.id.toText(), "repeat_parsed_pipeline", 2, "GRAPH"]),
      );

      const { run } = assertKind(repeatedRerun, "RERUN");

      assert.equal(run.id.toText(), rerun.run.id.toText());
      assert.deepEqual(
        "form" in run ? [run.workflowName, run.workflowVersion, run.form] : [run.taskName],
        ["repeat_parsed_pipeline", 2, "GRAPH"],
      );
    });
  });
});
