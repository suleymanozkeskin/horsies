// On the test runtime: the body of an inline step makes calls on its app. It sends a task and reads the state of the new
// run, and the run that it sent ends. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database
// (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Retention,
  Retry,
  RunDeadline,
  TaskRunId,
  TestRuntime,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
} from "perennial-engine";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const Echo = defineTask({
  name: "inline_app_echo",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

/** What the body of the step saw of the run that it sent. */
const SentByStep = h.object({ run: h.string(), state: h.string(), originIsTheStep: h.bool() });

const SendAndRead = defineTask({
  name: "inline_app_send_and_read",
  input: h.string(),
  output: SentByStep,
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const Flow = defineDurableFunction({
  name: "inline_app_flow",
  version: 1,
  input: h.string(),
  output: SentByStep,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  otherTargets: [SendAndRead],
});

describe("the calls of an inline step on its app", () => {
  test("the body of an inline step sends a task and reads its state", async () => {
    const echo = implement(Echo, async (_attempt, input) => ok(input));

    const sendAndRead = implement(SendAndRead, async (attempt, input) => {
      const sent = assertOk(await attempt.app.send(Echo, input));
      const { origin, state } = assertOk(await attempt.app.state(sent.run));

      return ok({
        run: sent.run.id.toText(),
        state: state.kind,
        originIsTheStep: origin.kind === "SENT_BY_RUN" && origin.runId.toText() === attempt.runId.toText(),
      });
    });

    const flow = implement(Flow, async (ctx, input) => {
      const outcome = await ctx.runInlineStep(SendAndRead, input);

      switch (outcome.kind) {
        case "COMPLETED":
          return ok(outcome.value);
        case "NOT_COMPLETED":
          throw new Error(`the step did not complete: ${JSON.stringify(outcome.reason)}`);
      }
    });

    await withTempDatabase("inline_step_app", async (url) => {
      const definitions = Definitions({ tasks: [echo, sendAndRead], workflows: [flow] });
      const rt = assertOk(await TestRuntime.create(definitions, { url }));

      try {
        const started = assertOk(await rt.app.start(Flow, "x"));

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const sent = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

        assert.equal(sent.state, "OPEN", JSON.stringify(sent));
        assert.ok(sent.originIsTheStep, JSON.stringify(sent));

        const echoed = Echo.ref(assertOk(TaskRunId.parse(sent.run)));

        assert.equal(assertOk(await rt.app.wait(echoed, { maxWait: Duration.seconds(5) })), "x");
      } finally {
        await rt.close();
      }
    });
  });
});
