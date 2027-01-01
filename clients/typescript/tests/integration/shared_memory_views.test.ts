// A Uint8Array whose memory is a SharedArrayBuffer is refused where the core reads JavaScript bytes: another thread can
// write that memory while the core reads it. The refusal names the field and the fix, and a copy of the same bytes
// (view.slice()) is taken. Here the bytes are a parameter of a statement of a database step. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  PerennialDefect,
  Queue,
  RunDeadline,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const QUEUE = Queue("shared_views_q", { priority: 50 });

/** What the step saw: the refusal of the shared view, and the row count of the statement with its copy. */
type Seen = { readonly refused: string; readonly subject: string; readonly copied: number | null };

const sharedView = defineDatabaseStepTask({
  name: "shared_views_step",
  input: h.none(),
  output: h.json(),
  timeout: Duration.seconds(5),
});

const flow = defineDurableFunction({
  name: "shared_views_flow",
  version: 1,
  input: h.none(),
  output: h.json(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  otherTargets: [sharedView],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(sharedView, async (tx) => {
      const shared = new Uint8Array(new SharedArrayBuffer(4));

      shared.set([1, 2, 3, 4]);

      let refused = "taken";
      let subject = "";

      try {
        await tx.connection.query("SELECT $1::bytea", [shared]);
      } catch (error) {
        assert.ok(error instanceof PerennialDefect, String(error));
        refused = error.cause;
        subject = error.subject;
      }

      const copy = await tx.connection.query("SELECT $1::bytea", [shared.slice()]);
      const seen: Seen = { refused, subject, copied: copy.rowCount };

      return ok(seen);
    }),
  ],
  workflows: [
    implement(flow, async (ctx) => {
      const step = await ctx.runDatabaseStep(sharedView, null);

      return ok(step.kind === "COMPLETED" ? step.value : step.reason.code);
    }),
  ],
});

describe("a view of a SharedArrayBuffer", () => {
  test("is refused as a statement parameter of a database step, and its copy is taken", async () => {
    await withTempDatabase("shared_views", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        const { run } = assertKind(await rt.app.start(flow, null), "STARTED");

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const ended = assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");
        const seen = ended.value as Seen;

        assert.equal(seen.subject, "CoreStepTx.executeStatement");
        assert.match(seen.refused, /SharedArrayBuffer is refused/);
        assert.match(seen.refused, /view\.slice\(\)/);
        assert.match(seen.refused, /NativeStepParam\.bytesValue/);
        assert.equal(seen.copied, 1);
      } finally {
        await rt.close();
      }
    });
  });
});
