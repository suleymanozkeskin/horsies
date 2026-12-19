// Smallest reproduction of the TypeScript product finding that DUR-06 hits: a task body that drops a failed outcome
// or returns one is answered with kind UNHANDLED carrying the verdict text, and bridge/src/app_code.rs
// decode_raw_task_answer maps every UNHANDLED to UNHANDLED_EXCEPTION. The step ends UNHANDLED_EXCEPTION instead of
// UNHANDLED_FAILED_OUTCOME (an outcome nobody looked at) or FAILED_OUTCOME_RETURNED (an outcome the body returned).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Retention,
  Retry,
  TestRuntime,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
} from "../../../horsies/src/index.ts";

import { withTempDatabase } from "../../support/pg.ts";

function definitionsOf(name: string, bodyKind: "drops" | "returns") {
  const noop = defineTask({
    name: `${name}_noop`,
    input: h.none(),
    output: h.none(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(1),
  });
  const step = defineTask({
    name: `${name}_step`,
    input: h.none(),
    output: h.none(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(1),
  });
  const flow = defineDurableFunction({
    name: `${name}_flow`,
    version: 1,
    input: h.none(),
    output: h.object({ code: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: Duration.minutes(5),
    retention: Retention.days(1),
  });

  const noopBody = implement(noop, async () => ok(null));
  const stepBody = implement(step, async (attempt) => {
    if (bodyKind === "drops") {
      void (await attempt.app.send(noop, null, { priority: 0 }));

      return ok(null);
    }

    const refused = await attempt.app.send(noop, null, { priority: 0 });

    if (refused.kind === "SENT") {
      return ok(null);
    }

    if (refused.kind === "NOT_SENT") {
      return refused;
    }

    throw new Error(`unexpected send outcome ${JSON.stringify(refused)}`);
  });
  const flowBody = implement(flow, async (ctx) => {
    const outcome = await ctx.runStep(step, null);

    if (outcome.kind === "COMPLETED") {
      return ok({ code: "COMPLETED" });
    }

    if (outcome.kind === "NOT_COMPLETED") {
      const reason = outcome.reason as unknown as { readonly kind: string; readonly code?: string };

      return ok({
        code: reason.kind === "SYSTEM_FAILURE" ? String(reason.code) : reason.kind,
      });
    }

    return ok({ code: (outcome as { readonly kind: string }).kind });
  });

  return {
    definitions: Definitions({
      tasks: [noopBody, stepBody],
      workflows: [flowBody],
    }),
    flow,
  };
}

async function stepEndCode(name: string, bodyKind: "drops" | "returns"): Promise<string> {
  const { definitions, flow } = definitionsOf(name, bodyKind);

  return await withTempDatabase(name, async (url) => {
    const created = await TestRuntime.create(definitions, { url });

    assert.equal(created.kind, "OK", JSON.stringify(created));

    if (created.kind !== "OK") {
      throw new Error(JSON.stringify(created));
    }

    const rt = created.value;

    try {
      const started = await rt.app.start(flow, null);

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        throw new Error(JSON.stringify(started));
      }

      for (let round = 0; round < 3; round += 1) {
        const idle = await rt.runUntilIdle({ maxSteps: 200 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
      }

      const outcome = await rt.app.wait(started.run, { maxWait: Duration.seconds(5) });

      assert.equal(outcome.kind, "COMPLETED", JSON.stringify(outcome));

      if (outcome.kind !== "COMPLETED") {
        throw new Error(JSON.stringify(outcome));
      }

      return outcome.value.code;
    } finally {
      await rt.close();
    }
  });
}

describe("TypeScript finding: task bodies that drop or return a failed outcome", () => {
  test.failing("smallest reproduction: a dropped failed outcome ends the step UNHANDLED_FAILED_OUTCOME", async () => {
    assert.equal(await stepEndCode("ts_bug_dropped_outcome", "drops"), "UNHANDLED_FAILED_OUTCOME");
  }, 60_000);

  test.failing("smallest reproduction: a returned failed outcome ends the step FAILED_OUTCOME_RETURNED", async () => {
    assert.equal(await stepEndCode("ts_bug_returned_outcome", "returns"), "FAILED_OUTCOME_RETURNED");
  }, 60_000);
});
