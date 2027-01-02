// A build of the app reads a value that another build stored, and it declares another type or no such error. A durable
// function that recorded the value is held in quarantine as an unreadable record, also when its body catches the error of
// the call, and it goes on when a build that reads the value unblocks it. A read of the app answers `NOT_READ` with a deploy
// error, and so it does for an error whose data was too large to store. On the test runtime. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  ChangeOf,
  Definitions,
  Duration,
  Retention,
  TestRuntime,
  WorkflowRunId,
  defineDurableFunction,
  defineError,
  definePublishedValue,
  defineTask,
  err,
  h,
  implement,
  ok,
  RunDeadline,
} from "../../perennial/src/index.ts";
import type { DurableRunRef, Quarantine, WaitMember } from "../../perennial/src/index.ts";
import { assertCame, assertDone, assertKind, assertOk, requireQuarantine } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;
const BOUND = { until: Duration.hours(1) } as const;

/** Which build of the app runs. The one that reads declares what the runs recorded; the other declares something else. */
let build: "READS" | "CANNOT_READ" = "CANNOT_READ";

const STAGE = definePublishedValue({ name: "unreadable_stage", value: h.int() });
const STAGE_OF_THE_OTHER_BUILD = definePublishedValue({ name: "unreadable_stage", value: h.string() });
const DECLINED = defineError("UNREADABLE_DECLINED", h.object({ note: h.string() }));
const TOO_LONG = defineError("UNREADABLE_TOO_LONG", h.object({ note: h.optional(h.string()) }));

/** Above the default limit of a stored value (8 MiB). */
const LONG_NOTE_LENGTH = 9 * 1_024 * 1_024;

const FLOW = { version: 1, execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.hours(5)), retention: Retention.days(1) } as const;

const DECLINING_TASK = {
  name: "unreadable_task",
  input: h.none(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
} as const;

const DECLINING_FLOW = { ...FLOW, name: "unreadable_flow", input: h.none(), output: h.int() } as const;

const declines = defineTask({ ...DECLINING_TASK, errors: [DECLINED] });
const declinesWithLongNote = defineTask({ ...DECLINING_TASK, name: "unreadable_long_note", errors: [TOO_LONG] });
const declinesOfTheOtherBuild = defineTask(DECLINING_TASK);
const flowDeclines = defineDurableFunction({ ...DECLINING_FLOW, errors: [DECLINED] });
const flowDeclinesOfTheOtherBuild = defineDurableFunction(DECLINING_FLOW);

const publisher = defineDurableFunction({ ...FLOW, name: "unreadable_publisher", input: h.none(), output: h.none(), published: [STAGE] });

const stageReader = defineDurableFunction({
  ...FLOW,
  name: "unreadable_stage_reader",
  input: h.object({ run: h.string(), by: h.enumOf(["WAIT", "READ", "WAIT_WITH_FALLBACK"]) }),
  output: h.string(),
  otherTargets: [publisher],
});

const failureReader = defineDurableFunction({
  ...FLOW,
  name: "unreadable_failure_reader",
  input: h.enumOf(["STEP", "STARTED_STEP", "OTHER_RUN"]),
  output: h.string(),
  otherTargets: [declines, flowDeclines],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(declines, async () => err(DECLINED({ note: "no" }))),
    implement(declinesWithLongNote, async () => err(TOO_LONG({ note: "x".repeat(LONG_NOTE_LENGTH) }))),
  ],
  workflows: [
    implement(flowDeclines, async () => err(DECLINED({ note: "no" }))),
    implement(publisher, async (ctx) => {
      await ctx.publish(STAGE, 3);

      return ok(null);
    }),
    implement(stageReader, async (ctx, input) => {
      const run = publisher.ref(assertOk(WorkflowRunId.parse(input.run)));

      if (input.by === "READ") {
        const read = build === "READS" ? await ctx.published(run, STAGE) : await ctx.published(run, STAGE_OF_THE_OTHER_BUILD);

        return ok(read.kind === "PUBLISHED" ? `PUBLISHED ${String(read.value)}` : read.kind);
      }

      const member: WaitMember<{ readonly kind: string; readonly value?: unknown }, "ChangeOf"> =
        build === "READS" ? ChangeOf.published(run, STAGE) : ChangeOf.published(run, STAGE_OF_THE_OTHER_BUILD);

      const seenText = async (): Promise<string> => {
        const seen = assertCame(await ctx.wait(member, BOUND));

        return `${seen.kind} ${String(seen.value)}`;
      };

      return ok(await (input.by === "WAIT" ? seenText() : seenText().catch(() => "a fallback value")));
    }),
    implement(failureReader, async (ctx, how) => {
      const task = build === "READS" ? declines : declinesOfTheOtherBuild;

      switch (how) {
        case "STEP":
          return ok((await ctx.runStep(task, null, { among: [declines] })).kind);
        case "STARTED_STEP": {
          const [ended] = await ctx.waitAll([await ctx.startStep(task, null, { among: [declines] })]);

          return ok(ended.kind);
        }

        case "OTHER_RUN": {
          const { run } = assertKind(await ctx.start(flowDeclines, null), "STARTED");
          const flow = build === "READS" ? flowDeclines : flowDeclinesOfTheOtherBuild;
          const member: WaitMember<{ readonly kind: string }, "ChangeOf"> = ChangeOf.end(flow.ref(run.id));

          return ok(assertCame(await ctx.wait(member, BOUND)).kind);
        }
      }
    }),
  ],
});

async function onRuntime(run: (rt: TestRuntime) => Promise<void>): Promise<void> {
  build = "CANNOT_READ";

  await withTempDatabase("unreadable", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      await run(rt);
    } finally {
      await rt.close();
    }
  });
}

/** The kind of an outcome, and the code of its reason when it has one. */
function answerText(outcome: { readonly kind: string; readonly reason?: { readonly code: string } }): string {
  return outcome.reason === undefined ? outcome.kind : `${outcome.kind} ${outcome.reason.code}`;
}

/** The quarantine of `run` under the build that cannot read its record, and its output after the unblock on the build that
 * reads it. */
async function heldThenUnblocked<I>(rt: TestRuntime, run: DurableRunRef<I, string, never>): Promise<readonly [Quarantine, string]> {
  assertDone(await rt.runUntilIdle({ maxItems: 100 }));

  const quarantine = requireQuarantine(assertOk(await rt.app.state(run)));

  build = "READS";
  assertDone(await rt.app.unblock(run, { quarantine: quarantine.id, reason: "this build reads the record" }));
  assertDone(await rt.runUntilIdle({ maxItems: 100 }));

  return [quarantine, assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) }))];
}

describe("a durable function that cannot read what its run recorded", () => {
  for (const [by, output] of [
    ["WAIT", "SEEN 3"],
    ["READ", "PUBLISHED 3"],
    ["WAIT_WITH_FALLBACK", "SEEN 3"],
  ] as const) {
    test(`a published value that does not fit its declared type holds the run as an unreadable record (${by})`, { timeout: TEST_TIMEOUT_MS }, async () => {
      await onRuntime(async (rt) => {
        const published = assertOk(await rt.app.start(publisher, null)).run;

        assertDone(await rt.runUntilIdle({ maxItems: 50 }));

        const reading = assertOk(await rt.app.start(stageReader, { run: published.id.toText(), by })).run;
        const [quarantine, ended] = await heldThenUnblocked(rt, reading);

        assert.equal(quarantine.reason, "RECORD_UNREADABLE", quarantine.detail);
        assert.match(quarantine.detail, /the published value of a run does not decode into its declared type: \$: expected string/u);
        assert.equal(ended, output);
      });
    });
  }

  for (const how of ["STEP", "STARTED_STEP", "OTHER_RUN"] as const) {
    test(`a failure whose error is declared no more holds the run as an unreadable record (${how})`, { timeout: TEST_TIMEOUT_MS }, async () => {
      await onRuntime(async (rt) => {
        const [quarantine, ended] = await heldThenUnblocked(rt, assertOk(await rt.app.start(failureReader, how)).run);

        assert.equal(quarantine.reason, "RECORD_UNREADABLE", quarantine.detail);
        assert.match(quarantine.detail, /the stored error code 'UNREADABLE_DECLINED' is not declared by the definition of this reader/u);
        assert.equal(ended, "UNREADABLE_DECLINED");
      });
    });
  }
});

describe("a read of the app by a definition that does not declare the error of the run", () => {
  test("app.wait and app.step answer NOT_READ with RUN_ERROR_CODE_UNKNOWN", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (rt) => {
      build = "READS";

      const task = assertOk(await rt.app.send(declines, null)).run;
      const flow = assertOk(await rt.app.start(flowDeclines, null)).run;
      const withStep = assertOk(await rt.app.start(failureReader, "STEP")).run;
      const now = { maxWait: Duration.seconds(5) };

      assertDone(await rt.runUntilIdle({ maxItems: 100 }));

      assert.deepEqual(
        [
          answerText(await rt.app.wait(task, now)),
          answerText(await rt.app.wait(declinesOfTheOtherBuild.ref(task.id), now)),
          answerText(await rt.app.wait(flowDeclinesOfTheOtherBuild.ref(flow.id), now)),
          answerText(await rt.app.step(withStep, 1, declines)),
          answerText(await rt.app.step(withStep, 1, declinesOfTheOtherBuild)),
        ],
        ["UNREADABLE_DECLINED", "NOT_READ RUN_ERROR_CODE_UNKNOWN", "NOT_READ RUN_ERROR_CODE_UNKNOWN", "FOUND", "NOT_READ RUN_ERROR_CODE_UNKNOWN"],
      );
    });
  });
});

describe("a declared error whose data was over the stored value limit", () => {
  test("ends the run with RESULT_TOO_LARGE, which names the error and the limit", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (rt) => {
      const { run } = assertOk(await rt.app.send(declinesWithLongNote, null));

      assertDone(await rt.runUntilIdle({ maxItems: 50 }));

      const { reason } = assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "NOT_COMPLETED");

      assert.equal(reason.code, "RESULT_TOO_LARGE", JSON.stringify(reason));
      assert.match(reason.detail ?? "", /the data of the error UNREADABLE_TOO_LONG .* exceeded the stored value limit of/u);
    });
  });
});
