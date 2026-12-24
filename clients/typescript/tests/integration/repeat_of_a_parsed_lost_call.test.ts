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
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  parseLostCall,
} from "../../horsies/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("repeat_parsed_q", { priority: 50 });
const Refused = defineError("REPEAT_PARSED_REFUSED", h.object({ at: h.instant() }));
const NOON = Instant.fromDate(new Date("2026-12-22T12:00:00Z"));

/** The core reads this bound only after a try failed, so a slow call that gets its answer does not meet it. A call that
 * loses every reply commits at its first try, and ends when the bound passes. */
const SHORT_GIVE_UP = Duration.milliseconds(300);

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
  deadline: null,
  queue: QUEUE,
});

const pipeline = defineGraph({
  name: "repeat_parsed_pipeline",
  version: 2,
  input: h.object({ at: h.instant(), refuse: h.bool() }),
  output: h.object({ at: h.instant() }),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(echo, async (_attempt, input) => (input.refuse ? err(Refused({ at: input.at })) : ok({ at: input.at }))),
  ],
  workflows: [
    implement(flow, async (_ctx, input) => (input.refuse ? err(Refused({ at: input.at })) : ok({ at: input.at }))),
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
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url, giveUpAfter: SHORT_GIVE_UP }));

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

describe("the repeat of a parsed keyed call whose key another run has", () => {
  const key = Once("repeat-parsed-key", { keep: Duration.days(1) });

  test("a send: gives the run that has the key, and its wait gives the typed value", async () => {
    let text = "";

    await withRuntime(async (rt) => {
      rt.loseReplyUntilGiveUp("SEND");
      text = assertKind(await rt.app.sendKeyed(echo, accepted, { key }), "MAYBE_SENT").toText();
    });

    // The second database never saw the lost call, as when the call did not commit.
    await withRuntime(async (rt) => {
      const holder = assertKind(await rt.app.sendKeyed(echo, accepted, { key }), "SENT").run;
      const repeated = assertKind(await rt.app.repeat(assertOk(echo.parseLostSend(text))), "SENT").run;

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.deepEqual([repeated.id.toText(), repeated.taskName], [holder.id.toText(), "repeat_parsed_echo"]);
      assert.equal(assertKind(await rt.app.wait(repeated, soon), "COMPLETED").value.at.epochMicroseconds, NOON.epochMicroseconds);
    });
  });

  test("a start: gives the run that has the key, and its wait gives the typed value", async () => {
    let text = "";

    await withRuntime(async (rt) => {
      rt.loseReplyUntilGiveUp("START");
      text = assertKind(await rt.app.startKeyed(flow, accepted, { key }), "MAYBE_STARTED").toText();
    });

    await withRuntime(async (rt) => {
      const holder = assertKind(await rt.app.startKeyed(flow, accepted, { key }), "STARTED").run;
      const repeated = assertKind(await rt.app.repeat(assertOk(flow.parseLostStart(text))), "STARTED").run;

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.deepEqual(
        [repeated.id.toText(), repeated.workflowName, repeated.workflowVersion, repeated.form],
        [holder.id.toText(), "repeat_parsed_flow", 3, "DURABLE_FUNCTION"],
      );
      assert.equal(assertKind(await rt.app.wait(repeated, soon), "COMPLETED").value.at.epochMicroseconds, NOON.epochMicroseconds);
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
