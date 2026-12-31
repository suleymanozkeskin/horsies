import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "perennial-engine";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const WORK_QUEUE = Queue("srp_work", { priority: 50 });
const WF_QUEUE = Queue("srp_wf", { priority: 20 });

const Busy = defineError("BUSY", h.object({ attemptSeen: h.int() }));

describe("the retry policy of an inline step and of a database step", () => {
  test("an inline task and a database step that fail with a listed error are tried again by the policy of their task", async () => {
    await withTempDatabase("step_retry_policy", async (dbUrl) => {
      let inlineCalls = 0;
      let databaseCalls = 0;

      const inlineTask = defineTask({
        name: "srp_inline",
        input: h.object({ key: h.string() }),
        output: h.object({ attempts: h.int() }),
        errors: [Busy],
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(2), on: [Busy] }),
        retention: Retention.days(7),
      });

      const databaseStep = defineDatabaseStepTask({
        name: "srp_database",
        input: h.object({ key: h.string() }),
        output: h.object({ attempts: h.int() }),
        errors: [Busy],
        timeout: Duration.seconds(30),
        retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(2), on: [Busy] }),
      });

      const flow = defineDurableFunction({
        name: "srp_flow",
        version: 1,
        input: h.object({ key: h.string() }),
        output: h.object({ inline: h.string(), database: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        otherTargets: [inlineTask, databaseStep],
      });

      const inlineBody = implement(inlineTask, async (attempt, _input) => {
        inlineCalls += 1;

        return inlineCalls < 3 ? err(Busy({ attemptSeen: attempt.number })) : ok({ attempts: inlineCalls });
      });

      const databaseBody = implement(databaseStep, async (_tx, _input) => {
        databaseCalls += 1;

        return databaseCalls < 2 ? err(Busy({ attemptSeen: databaseCalls })) : ok({ attempts: databaseCalls });
      });

      const flowBody = implement(flow, async (ctx, input) => {
        const inline = await ctx.runInlineStep(inlineTask, { key: input.key });
        const database = await ctx.runDatabaseStep(databaseStep, { key: input.key });

        return ok({
          inline: inline.kind === "COMPLETED" ? `COMPLETED ${String(inline.value.attempts)}` : inline.kind,
          database: database.kind === "COMPLETED" ? `COMPLETED ${String(database.value.attempts)}` : database.kind,
        });
      });

      const rt = assertOk(
        await TestRuntime.create(Definitions({ tasks: [inlineBody, databaseBody], workflows: [flowBody] }), {
          url: dbUrl,
        }),
      );

      try {
        const started = assertOk(await rt.app.start(flow, { key: "k" }));

        for (let round = 0; round < 4; round += 1) {
          assertOk(await rt.runUntilIdle({ maxItems: 500 }));
          assertOk(await rt.clock.advance(Duration.seconds(3)));
        }

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));

        const outcome = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

        assert.deepEqual(outcome, { inline: "COMPLETED 3", database: "COMPLETED 2" });
        assert.equal(inlineCalls, 3);
        assert.equal(databaseCalls, 2);
      } finally {
        await rt.close();
      }
    });
  });
});
