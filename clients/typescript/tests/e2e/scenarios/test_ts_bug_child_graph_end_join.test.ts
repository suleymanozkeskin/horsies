// Regression test of the TypeScript defect that OBS-01 found: ctx.runChild of a child graph that ends EndJoinNotMet gives
// NOT_COMPLETED with the EndJoinNotMet reason that GraphChildOutcome declares (as the Python client does), read from the
// detail that the core stores with the child's end; never BuiltInFailure with code END_JOIN_NOT_MET.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  AllOf,
  Definitions,
  Duration,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "../../../perennial/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

const BAD = defineError("TS_BUG_EJN_BAD", h.object({}));

const badTask = defineTask({
  name: "ts_bug_ejn_bad",
  input: h.object({}),
  output: h.object({}),
  errors: [BAD],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const sealTask = defineTask({
  name: "ts_bug_ejn_seal",
  input: h.object({}),
  output: h.object({}),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const childGraph = defineGraph({
  name: "ts_bug_ejn_child",
  version: 1,
  input: h.object({}),
  output: h.object({}),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

const parent = defineDurableFunction({
  name: "ts_bug_ejn_parent",
  version: 1,
  input: h.object({}),
  output: h.object({ reasonKind: h.string(), code: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  otherTargets: [childGraph],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(badTask, async () => err(BAD({}))),
    implement(sealTask, async () => ok({})),
  ],
  workflows: [
    implement(childGraph, {
      checkInputs: [{}],
      build(g) {
        const bad = g.task("bad", badTask, {});
        const seal = g.task("seal", sealTask, {}, { waitsFor: AllOf([bad]) });

        return g.end({ output: seal, completesWhen: AllOf([seal]) });
      },
    }),
    implement(parent, async (ctx) => {
      const outcome = await ctx.runChild(childGraph, {});

      if (outcome.kind === "NOT_COMPLETED") {
        const reason = outcome.reason as { readonly kind: string; readonly code?: string };

        return ok({ reasonKind: reason.kind, code: reason.code ?? "" });
      }

      return ok({ reasonKind: outcome.kind, code: outcome.kind });
    }),
  ],
});

describe("TypeScript finding: ctx.runChild of a graph with EndJoinNotMet", () => {
  test("ctx.runChild gives the EndJoinNotMet reason", async () => {
    await withTempDatabase("ts_bug_ejn", async (url) => {
      const created = await TestRuntime.create(DEFINITIONS, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const runtime = created.value;

      try {
        const started = await runtime.app.start(parent, {});

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const idle = await runtime.runUntilIdle({ maxItems: 100 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const outcome = await runtime.app.wait(started.run, { maxWait: Duration.seconds(1) });

        assert.deepEqual(
          outcome,
          { kind: "COMPLETED", value: { reasonKind: "END_JOIN_NOT_MET", code: "END_JOIN_NOT_MET" } },
          JSON.stringify(outcome),
        );
      } finally {
        await runtime.close();
      }
    });
  }, 60_000);
});
