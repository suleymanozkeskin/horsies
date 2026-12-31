// `app.waitReply` for a signal that a workflow sent: the app finds the receiver of the signal, whose retention differs from the
// retention of the sender and is not kept forever.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Duration, Once, Retention, RunDeadline, TestRuntime, defineDurableFunction, defineSignal, h, ignore, implement, ok } from "../../perennial/src/index.ts";
import type { SignalAwaitingReply } from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const question = defineSignal({ name: "rsw_question", payload: h.object({ value: h.int() }), reply: h.string(), bufferLimit: 1 });

const receiver = defineDurableFunction({
  name: "rsw_receiver",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  signals: [question],
  retention: Retention.days(30),
});

const sender = defineDurableFunction({
  name: "rsw_sender",
  version: 1,
  input: h.object({ how: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
});

describe("the reply to a signal that a workflow sent", () => {
  for (const how of ["signal", "signalOrStart"]) {
    test(`the app reads it after ctx.${how}`, async () => {
      const sentByTheWorkflow: SignalAwaitingReply<string>[] = [];

      const definitions = Definitions({
        workflows: [
          implement(receiver, async (ctx, input) => {
            const arrived = assertKind(await ctx.wait(question.arrival(), { until: Duration.minutes(1) }), "SIGNAL_RECEIVED");

            await ctx.reply(arrived, `answer ${String(arrived.payload.value + input.n)}`);

            return ok(input.n);
          }),
          implement(sender, async (ctx, input) => {
            if (input.how === "signal") {
              const { run } = assertKind(await ctx.start(receiver, { n: 1 }), "STARTED");

              sentByTheWorkflow.push(assertKind(await ctx.signal(run, question, { value: 41 }), "SIGNALED").sent);
            } else {
              const both = await ctx.signalOrStart(receiver, { n: 1 }, question, { value: 41 }, { key: Once.forever("rsw") });

              sentByTheWorkflow.push(assertKind(both, "STARTED_WITH_SIGNAL").sent);
            }

            return ok(input.how);
          }),
        ],
      });

      await withTempDatabase("rsw", async (url) => {
        const rt = assertOk(await TestRuntime.create(definitions, { url }));

        try {
          ignore(assertKind(await rt.app.start(sender, { how }), "STARTED"));
          assertOk(await rt.runUntilIdle({ maxItems: 50 }));

          const sent = sentByTheWorkflow.at(-1);

          assert.ok(sent !== undefined);

          const reply = assertKind(await rt.app.waitReply(sent, { maxWait: Duration.seconds(10) }), "REPLIED");

          assert.equal(reply.value, "answer 42");
        } finally {
          await rt.close();
        }
      });
    });
  }
});
