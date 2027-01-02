// Regression test of the TypeScript defect that CMP-03 (child d_failed) and DUR-01 (order D) found: a durable body that
// returns the NOT_COMPLETED outcome of one of its calls ends the run FAILED with FAILED_OUTCOME_RETURNED (the bridge
// answer `FAILED_OUTCOME_RETURNED`, as the Python bridge has), never a quarantine with WORKFLOW_CODE_RAISED.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
} from "../../../perennial/src/index.ts";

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
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  otherTargets: [FAILED_STEP_TASK],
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
  test("smallest reproduction: the durable run ends FAILED with FAILED_OUTCOME_RETURNED", async () => {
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

        const idle = await rt.runUntilIdle({ maxItems: 200 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const outcome = await rt.app.wait(started.run, { maxWait: Duration.seconds(5) });

        assert.equal(outcome.kind, "NOT_COMPLETED", JSON.stringify(outcome));

        if (outcome.kind === "NOT_COMPLETED") {
          const reason = outcome.reason;

          assert.equal(reason.kind, "FAILED_OUTCOME_RETURNED", JSON.stringify(outcome));

          if (reason.kind === "FAILED_OUTCOME_RETURNED") {
            assert.equal(reason.code, "FAILED_OUTCOME_RETURNED", JSON.stringify(outcome));
            assert.equal(reason.cause.kind, "FAILED_OUTCOME", JSON.stringify(outcome));

            if (reason.cause.kind === "FAILED_OUTCOME") {
              assert.equal(reason.cause.code, "UNHANDLED_EXCEPTION", JSON.stringify(outcome));
            }
          }
        }
      } finally {
        await rt.close();
      }
    });
  }, 30_000);
});
