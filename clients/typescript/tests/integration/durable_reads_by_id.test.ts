// The reads of a durable function on another run that it knows by an id alone (`TaskRunRef.ofId`, `DurableRunRef.ofId`), on
// the test runtime. The core reads the definition of the run from its row, so the read gives the same answer as the read by
// a ref of the definition. A ref of another definition is told which definition the run has, and changes nothing.
// Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  ChangeOf,
  Definitions,
  DurableRunRef,
  Duration,
  Retention,
  RunDeadline,
  TaskRunId,
  TaskRunRef,
  TestRuntime,
  WorkflowRunId,
  defineDurableFunction,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { assertCame, assertDone, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;
const RETENTION = Retention.days(1);

const STAGE = definePublishedValue({ name: "by_id_stage", value: h.int() });

const target = defineTask({
  name: "by_id_task",
  input: h.none(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: RETENTION,
  published: [STAGE],
});

const targetFlow = defineDurableFunction({
  name: "by_id_flow",
  version: 1,
  input: h.none(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
  published: [STAGE],
});

const READS = ["TASK_STATE", "FLOW_STATE", "TASK_PUBLISHED", "FLOW_PUBLISHED", "TASK_PUBLISHED_CHANGE", "FLOW_PUBLISHED_CHANGE"] as const;

const reader = defineDurableFunction({
  name: "by_id_reader",
  version: 1,
  input: h.object({ read: h.enumOf(READS), id: h.string(), by: h.enumOf(["DEFINITION", "ID"]) }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
  otherTargets: [target, targetFlow],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(target, async (attempt) => {
      await attempt.publish(STAGE, 7);

      return ok(1);
    }),
  ],
  workflows: [
    implement(targetFlow, async (ctx) => {
      await ctx.publish(STAGE, 7);

      return ok(1);
    }),
    implement(reader, async (ctx, input) => {
      const task = () => {
        const id = assertOk(TaskRunId.parse(input.id));

        return input.by === "ID" ? TaskRunRef.ofId(id) : target.ref(id);
      };

      const flow = () => {
        const id = assertOk(WorkflowRunId.parse(input.id));

        return input.by === "ID" ? DurableRunRef.ofId(id) : targetFlow.ref(id);
      };

      const bound = { until: Duration.minutes(1) } as const;

      switch (input.read) {
        case "TASK_STATE":
          return ok((await ctx.state(task())).kind);
        case "FLOW_STATE":
          return ok((await ctx.state(flow())).kind);
        case "TASK_PUBLISHED":
          return ok((await ctx.published(task(), STAGE)).kind);
        case "FLOW_PUBLISHED":
          return ok((await ctx.published(flow(), STAGE)).kind);
        case "TASK_PUBLISHED_CHANGE":
          return ok(assertCame(await ctx.wait(ChangeOf.published(task(), STAGE), bound)).kind);
        case "FLOW_PUBLISHED_CHANGE":
          return ok(assertCame(await ctx.wait(ChangeOf.published(flow(), STAGE), bound)).kind);
      }
    }),
  ],
});

/** The answer of each read by a ref of the definition. */
const ANSWERS = {
  TASK_STATE: "FOUND",
  FLOW_STATE: "FOUND",
  TASK_PUBLISHED: "PUBLISHED",
  FLOW_PUBLISHED: "PUBLISHED",
  TASK_PUBLISHED_CHANGE: "SEEN",
  FLOW_PUBLISHED_CHANGE: "SEEN",
} as const;

describe("a durable function reads another run", () => {
  for (const read of READS) {
    test(`${read}: a ref made from the id alone gives the answer of a ref of the definition`, async () => {
      await withTempDatabase("reads_by_id", async (url) => {
        const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

        try {
          const sent = assertOk(await rt.app.send(target, null));
          const started = assertOk(await rt.app.start(targetFlow, null));

          assertDone(await rt.runUntilIdle({ maxItems: 50 }));

          const id = read.startsWith("TASK") ? sent.run.id.toText() : started.run.id.toText();
          const answers: string[] = [];

          for (const by of ["DEFINITION", "ID"] as const) {
            const { run } = assertOk(await rt.app.start(reader, { read, id, by }));

            assertDone(await rt.runUntilIdle({ maxItems: 50 }));
            answers.push(assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) })));
          }

          assert.deepEqual(answers, [ANSWERS[read], ANSWERS[read]]);
        } finally {
          await rt.close();
        }
      });
    }, TEST_TIMEOUT_MS);
  }
});

const otherFlow = defineDurableFunction({
  name: "by_id_other_flow",
  version: 1,
  input: h.none(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
});

const MISTAKES = ["STATE", "STATE_CHANGE", "END", "PAUSE", "REQUEST_END", "UNKNOWN_VALUE"] as const;
const UNKNOWN = definePublishedValue({ name: "by_id_unknown", value: h.int() });

const mistaken = defineDurableFunction({
  name: "by_id_mistaken",
  version: 1,
  input: h.object({ how: h.enumOf(MISTAKES), id: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
  otherTargets: [targetFlow, otherFlow],
});

const waitingFlow = defineDurableFunction({
  name: "by_id_flow",
  version: 1,
  input: h.none(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
  published: [STAGE],
});

/** The code of the reason that an answer gives, with the definition that the run has. */
function reasonText(answer: {
  readonly kind: string;
  readonly reason?: { readonly kind: string; readonly found?: { readonly name: string } };
}): string {
  // The read of the kind is the look that a body owes to a failed outcome.
  const { kind, reason } = answer;

  return reason === undefined ? kind : [reason.kind, reason.found?.name ?? ""].join(" ").trim();
}

const MISTAKEN_DEFINITIONS = Definitions({
  workflows: [
    implement(waitingFlow, async (ctx) => {
      await ctx.sleep(Duration.minutes(30));

      return ok(1);
    }),
    implement(otherFlow, () => Promise.resolve(ok(1))),
    implement(mistaken, async (ctx, input) => {
      const run = otherFlow.ref(assertOk(WorkflowRunId.parse(input.id)));
      const bound = { until: Duration.minutes(1) } as const;

      switch (input.how) {
        case "STATE":
          return ok(reasonText(await ctx.state(run)));
        case "STATE_CHANGE":
          return ok(reasonText(assertCame(await ctx.wait(ChangeOf.state(run), bound))));
        case "END":
          return ok(reasonText(assertCame(await ctx.wait(ChangeOf.end(run), bound))));
        case "PAUSE":
          return ok(reasonText(await ctx.pause(run, { reason: "the wrong run" })));
        case "REQUEST_END":
          return ok(reasonText(await ctx.requestEnd(run, { window: Duration.minutes(1), reason: "the wrong run" })));
        case "UNKNOWN_VALUE": {
          const byId = DurableRunRef.ofId(run.id);

          return ok(reasonText(assertCame(await ctx.wait(ChangeOf.published(byId, UNKNOWN), bound))));
        }
      }
    }),
  ],
});

describe("a durable function names a run by a ref of another definition", () => {
  for (const how of MISTAKES) {
    test(`${how}: the call is refused, and the run goes on`, async () => {
      await withTempDatabase("reads_by_id", async (url) => {
        const rt = assertOk(await TestRuntime.create(MISTAKEN_DEFINITIONS, { url }));

        try {
          const watched = assertOk(await rt.app.start(waitingFlow, null)).run;

          assertDone(await rt.runUntilIdle({ maxItems: 50 }));

          const { run } = assertOk(await rt.app.start(mistaken, { how, id: watched.id.toText() }));

          assertDone(await rt.runUntilIdle({ maxItems: 50 }));

          const answer = assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) }));

          assert.equal(answer, how === "UNKNOWN_VALUE" ? "INVALID_CALL" : "RUN_OF_ANOTHER_DEFINITION by_id_flow");
          assert.equal(assertOk(await rt.app.state(watched)).state.kind, "OPEN");
        } finally {
          await rt.close();
        }
      });
    }, TEST_TIMEOUT_MS);
  }
});
