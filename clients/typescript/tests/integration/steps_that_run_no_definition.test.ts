// `app.step` of a step that runs no task and no workflow: its value is never given as the output of the definition that
// the call names.
// Needs Postgres (PERENNIAL_TEST_DATABASE_URL) and the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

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
} from "perennial-engine";

import { assertDone, assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const Charge = defineTask({
  name: "no_definition_charge",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const Order = defineDurableFunction({
  name: "no_definition_order",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  otherTargets: [Charge],
});

describe("a step that runs no task and no workflow", () => {
  test("a recorded value is not given as the output of a task", async () => {
    const charge = implement(Charge, async (_attempt, cents) => ok(cents));

    // Step 1 records the discount, and step 2 charges the rest.
    const order = implement(Order, async (ctx, cents) => {
      const discount = assertOk(await ctx.record(h.int(), () => 42));

      return ok(assertOk(await ctx.runStep(Charge, cents - discount)));
    });

    await withTempDatabase("no_definition_steps", async (url) => {
      const rt = assertOk(await TestRuntime.create(Definitions({ tasks: [charge], workflows: [order] }), { url }));

      try {
        const started = assertOk(await rt.app.start(Order, 500));

        assertDone(await rt.runUntilIdle({ maxItems: 100 }));

        const charged = assertOk(await rt.app.step(started.run, 2, Charge));

        assert.deepEqual(charged.outcome, { kind: "COMPLETED", value: 458 });

        const recorded = assertKind(await rt.app.step(started.run, 1, Charge), "NOT_READ").reason;

        assert.equal(recorded.kind, "INVALID_CALL", JSON.stringify(recorded));

        if (recorded.kind === "INVALID_CALL") {
          assert.equal(recorded.code, "STEP_OF_ANOTHER_DEFINITION");
          assert.equal(recorded.field, "step");
          assert.match(recorded.detail ?? "", /RECORDED_VALUE/u);
        }
      } finally {
        await rt.close();
      }
    });
  });
});
