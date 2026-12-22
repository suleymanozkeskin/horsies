// On the test runtime: an inline step whose body returns the failed outcome of one of its calls ends with that reason,
// the stand-in of a task runs in its inline step too, and the fencing token of a stand-in attempt grows across a rerun.
// Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the test database (HORSIES_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Retention,
  Retry,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  ignore,
} from "horsies";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const Declined = defineError("CARD_DECLINED", h.object({ reason: h.string() }));

const Noop = defineTask({
  name: "inline_end_noop",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const ReturnsRefusedSend = defineTask({
  name: "inline_end_returns_refused_send",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const Charge = defineTask({
  name: "stand_in_token_charge",
  input: h.string(),
  output: h.string(),
  errors: [Declined],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const Flow = defineDurableFunction({
  name: "inline_end_flow",
  version: 1,
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
  waitsOn: [ReturnsRefusedSend],
});

describe("the end of an inline step and the facts of a stand-in", () => {
  test("an inline step ends with the reason that its body returned, and runs the stand-in of its task", async () => {
    const noop = implement(Noop, async (_attempt, input) => ok(input));

    const returnsRefusedSend = implement(ReturnsRefusedSend, async (attempt, input) => {
      const refused = await attempt.app.send(Noop, input, { priority: 0 });

      if (refused.kind === "NOT_SENT") {
        return refused;
      }

      throw new Error(`the send was not refused: ${refused.kind}`);
    });

    const flow = implement(Flow, async (ctx, input) => {
      const outcome = await ctx.runInlineStep(ReturnsRefusedSend, input);

      switch (outcome.kind) {
        case "COMPLETED":
          return ok(outcome.value);
        case "NOT_COMPLETED":
          return ok(JSON.stringify(outcome.reason));
      }
    });

    await withTempDatabase("inline_step_end", async (url) => {
      const definitions = Definitions({ tasks: [noop, returnsRefusedSend], workflows: [flow] });
      const rt = assertOk(await TestRuntime.create(definitions, { url }));

      try {
        const started = assertOk(await rt.app.start(Flow, "x"));

        assertOk(await rt.runUntilIdle({ maxSteps: 200 }));

        const reason = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

        assert.match(reason, /^\{"kind":"FAILED_OUTCOME_RETURNED"/, reason);

        rt.withBody(ReturnsRefusedSend, async (attempt, input) =>
          ok(`the stand-in of attempt ${String(attempt.number)} got ${input}`),
        );

        const again = assertOk(await rt.app.start(Flow, "y"));

        assertOk(await rt.runUntilIdle({ maxSteps: 200 }));
        assert.equal(
          assertOk(await rt.app.wait(again.run, { maxWait: Duration.seconds(5) })),
          "the stand-in of attempt 1 got y",
        );
      } finally {
        await rt.close();
      }
    });
  });

  test("the fencing token of a stand-in grows across a rerun", async () => {
    const charge = implement(Charge, async (_attempt, input) => ok(input));
    const tokens: number[] = [];

    await withTempDatabase("stand_in_token", async (url) => {
      const rt = assertOk(await TestRuntime.create(Definitions({ tasks: [charge] }), { url }));

      try {
        rt.withBody(Charge, async (attempt, input) => {
          tokens.push(attempt.fencingToken);

          return err(Declined({ reason: input }));
        });

        const sent = assertOk(await rt.app.send(Charge, "x"));

        assertOk(await rt.runUntilIdle({ maxSteps: 200 }));
        ignore(assertOk(await rt.app.rerun(sent.run, { reason: "the card works again" })));
        assertOk(await rt.runUntilIdle({ maxSteps: 200 }));
      } finally {
        await rt.close();
      }
    });

    assert.equal(tokens.length, 2, JSON.stringify(tokens));
    assert.ok(Number(tokens[1]) > Number(tokens[0]), JSON.stringify(tokens));
  });
});
