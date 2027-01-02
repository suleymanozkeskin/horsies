// On the test runtime: an inline step whose body returns the failed outcome of one of its calls ends with that reason,
// the stand-in of a task runs in its inline step too and sees the stop of that step, and the fencing token of a stand-in
// attempt grows across a rerun.
// Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

import {
  type Attempt,
  Definitions,
  Duration,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  ignore,
} from "perennial-engine";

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
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  otherTargets: [ReturnsRefusedSend],
});

const Hold = defineTask({
  name: "stand_in_hold",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(1),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const HoldFlow = defineDurableFunction({
  name: "stand_in_hold_flow",
  version: 1,
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  otherTargets: [Hold],
});

/** How long the stand-in of `Hold` waits for a stop: longer than the timeout of its step. */
const LONGEST_HOLD_MS = 10_000;

/** The cause of the stop that reached `attempt`, or that none came within `LONGEST_HOLD_MS`. */
async function heldUntilAStop(attempt: Attempt): Promise<string> {
  const giveUpAt = Date.now() + LONGEST_HOLD_MS;

  while (Date.now() < giveUpAt) {
    const request = attempt.stopRequest();

    if (request.kind === "STOP_REQUESTED") {
      return request.cause;
    }

    await new Promise((resolve) => setTimeout(resolve, 20));
  }

  return "no stop came";
}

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

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const reason = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

        assert.match(reason, /^\{"kind":"FAILED_OUTCOME_RETURNED"/, reason);

        rt.withBody(ReturnsRefusedSend, async (attempt, input) =>
          ok(`the stand-in of attempt ${String(attempt.number)} got ${input}`),
        );

        const again = assertOk(await rt.app.start(Flow, "y"));

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));
        assert.equal(
          assertOk(await rt.app.wait(again.run, { maxWait: Duration.seconds(5) })),
          "the stand-in of attempt 1 got y",
        );
      } finally {
        await rt.close();
      }
    });
  });

  test("the stand-in of a task in an inline step sees the timeout of its step", async () => {
    const hold = implement(Hold, async (_attempt, input) => ok(input));
    const flow = implement(HoldFlow, async (ctx, input) => ok(JSON.stringify(await ctx.runInlineStep(Hold, input))));
    const seen = Promise.withResolvers<string>();

    await withTempDatabase("stand_in_stop", async (url) => {
      const rt = assertOk(await TestRuntime.create(Definitions({ tasks: [hold], workflows: [flow] }), { url }));

      try {
        rt.withBody(Hold, async (attempt, input) => {
          seen.resolve(await heldUntilAStop(attempt));

          return ok(input);
        });

        const started = assertOk(await rt.app.start(HoldFlow, "x"));

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const end = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

        assert.match(end, /TASK_TIMEOUT/, end);
        // The step ends at its timeout. The stand-in goes on until it sees the stop.
        assert.equal(await seen.promise, "TIMEOUT_PASSED");
      } finally {
        await rt.close();
      }
    });
  });

  test("the stop signal of a stand-in in an inline step aborts at the timeout of its step", async () => {
    const hold = implement(Hold, async (_attempt, input) => ok(input));
    const flow = implement(HoldFlow, async (ctx, input) => ok(JSON.stringify(await ctx.runInlineStep(Hold, input))));
    const seen = Promise.withResolvers<string>();

    await withTempDatabase("stand_in_stop_signal", async (url) => {
      const rt = assertOk(await TestRuntime.create(Definitions({ tasks: [hold], workflows: [flow] }), { url }));

      try {
        rt.withBody(Hold, async (attempt, input) => {
          const waited = await delay(LONGEST_HOLD_MS, "no stop came", { signal: attempt.stopSignal }).catch((error: Error) => error.name);
          const request = attempt.stopRequest();

          seen.resolve(`${waited} ${request.kind === "STOP_REQUESTED" ? request.cause : request.kind}`);

          return ok(input);
        });
        ignore(assertOk(await rt.app.start(HoldFlow, "x")));
        assertOk(await rt.runUntilIdle({ maxItems: 200 }));
        assert.equal(await seen.promise, "AbortError TIMEOUT_PASSED");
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

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));
        ignore(assertOk(await rt.app.rerun(sent.run, { reason: "the card works again" })));
        assertOk(await rt.runUntilIdle({ maxItems: 200 }));
      } finally {
        await rt.close();
      }
    });

    assert.equal(tokens.length, 2, JSON.stringify(tokens));
    assert.ok(Number(tokens[1]) > Number(tokens[0]), JSON.stringify(tokens));
  });
});
