// Smallest reproduction of the TypeScript product finding that CMP-03 (child d_failed) and DUR-01 (order D) hit:
// a durable body that returns the NOT_COMPLETED outcome of one of its calls is encoded as RAISED
// (`HorsiesFailedOutcome: FAILED_OUTCOME_RETURNED: the body returned NOT_COMPLETED of STEP`,
// `horsies/src/v9/app.ts` encodeDurableResultToNativeAnswer), so the engine quarantines the run with
// WORKFLOW_CODE_RAISED instead of ending it FAILED with FAILED_OUTCOME_RETURNED.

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

const FAILED_STEP_TASK = defineTask({
  name: "ts_bug_returned_failed_step",
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const FAILED_STEP_FLOW = defineDurableFunction({
  name: "ts_bug_returned_failed_flow",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(FAILED_STEP_TASK, async () => {
      throw new Error("boom on purpose");
    }),
  ],
  workflows: [
    implement(FAILED_STEP_FLOW, async (ctx) => {
      const outcome = await ctx.runStep(FAILED_STEP_TASK, null);

      if (outcome.kind === "COMPLETED") {
        return ok(outcome.value);
      }

      return outcome;
    }),
  ],
});

describe("TypeScript product finding: a returned failed outcome of a durable body", () => {
  test.failing("smallest reproduction: the durable run ends FAILED with FAILED_OUTCOME_RETURNED", async () => {
    await withTempDatabase("returned_failed_outcome", async (url) => {
      const created = await TestRuntime.create(DEFINITIONS, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const rt = created.value;

      try {
        const started = await rt.app.start(FAILED_STEP_FLOW, null);

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const idle = await rt.runUntilIdle({ maxSteps: 200 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const outcome = await rt.app.wait(started.run, { maxWait: Duration.seconds(5) });

        assert.equal(outcome.kind, "NOT_COMPLETED", JSON.stringify(outcome));

        if (outcome.kind === "NOT_COMPLETED") {
          const reason = outcome.reason as unknown as { readonly kind: string; readonly code?: string };

          assert.equal(reason.kind, "SYSTEM_FAILURE", JSON.stringify(outcome));
          assert.equal(reason.code, "FAILED_OUTCOME_RETURNED", JSON.stringify(outcome));
        }
      } finally {
        await rt.close();
      }
    });
  }, 30_000);
});
