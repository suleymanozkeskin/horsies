// The workflow detail of the web UI reports the segment fill warning at the declared segment limit of the durable
// function version.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Retention,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  h,
  implement,
  ok,
  WebAccess,
} from "../../perennial/src/index.ts";
import { workflowRunIdToUuid } from "../../perennial/src/engine/ids.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const SEGMENT_STEPS = 4;

const SEGMENT_FLOW = defineDurableFunction({
  name: "web_ui_segment_flow",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(15)),
  retention: Retention.days(7),
  maxStepsPerSegment: SEGMENT_STEPS,
});

const SEGMENT_BODY = implement(SEGMENT_FLOW, async (ctx, value) => {
  for (let index = 0; index < SEGMENT_STEPS; index += 1) {
    await ctx.now();
  }

  return ok({ label: value.label });
});

describe("the web UI segment fill warning", () => {
  test("the workflow detail carries the warning at the declared segment limit", async () => {
    await withTempDatabase("web_ui_segment", async (databaseUrl) => {
      const definitions = Definitions({ tasks: [], workflows: [SEGMENT_BODY] });
      const rt = assertOk(await TestRuntime.create(definitions, { url: databaseUrl }));

      try {
        const started = assertOk(await rt.app.start(SEGMENT_FLOW, { label: "segment" }));
        const steps = assertOk(await rt.runUntilIdle({ maxItems: 100 }));

        assert.ok(steps >= 1, `the test runtime ran no step: ${String(steps)}`);
        const web = rt.app.ops.webUi({ access: WebAccess.checkedBy(async () => ok("VIEW_AND_COMMAND")), allowCommands: false });
        const path = `/api/workflows/${workflowRunIdToUuid(started.run.id)}`;

        const response = await web.handle({
          method: "GET",
          path,
          headers: new Map<string, string>(),
          body: new Uint8Array(),
        });

        assert.equal(response.status, 200, `${path}: ${new TextDecoder().decode(response.body)}`);
        const body: unknown = JSON.parse(new TextDecoder().decode(response.body));

        assert.ok(typeof body === "object" && body !== null && !Array.isArray(body), JSON.stringify(body));
        const run = (body as Record<string, unknown>)["run"];

        assert.ok(typeof run === "object" && run !== null && !Array.isArray(run), JSON.stringify(body));
        assert.deepEqual(
          (run as Record<string, unknown>)["segment_fill_warning"],
          { segment: 1, steps_used: SEGMENT_STEPS, step_limit: SEGMENT_STEPS },
          JSON.stringify(run),
        );
      } finally {
        await rt.close();
      }
    });
  });
});
