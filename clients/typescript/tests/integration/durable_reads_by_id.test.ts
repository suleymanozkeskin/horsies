// The reads of a durable function on another run that it knows by an id alone (`TaskRunRef.ofId`, `DurableRunRef.ofId`), on
// the test runtime. A recorded read names the definition of its run, and a ref made from an id has no name: the call raises
// a defect with this cause, and the run is held in quarantine. The same read by a ref of the definition gives its answer.
// Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the test database (HORSIES_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  ChangeOf,
  Definitions,
  DurableRunRef,
  Duration,
  Retention,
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
} from "../../horsies/src/index.ts";
import { assertDone, assertKind, assertOk, requireQuarantine } from "../support/outcomes.ts";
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
  deadline: Duration.hours(1),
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
  deadline: Duration.hours(1),
  retention: RETENTION,
  waitsOn: [target, targetFlow],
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
          return ok(assertKind(await ctx.waitFirst([ChangeOf.published(task(), STAGE)], bound), "FIRST").value.kind);
        case "FLOW_PUBLISHED_CHANGE":
          return ok(assertKind(await ctx.waitFirst([ChangeOf.published(flow(), STAGE)], bound), "FIRST").value.kind);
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

/** The detail of the quarantine that a ref with no name gives. */
const NO_TASK_NAME = "the durable function body raised: HorsiesDefect: ctx: core fact missing: a task run reference has no task name";
const NO_WORKFLOW_NAME = "the durable function body raised: HorsiesDefect: ctx: core fact missing: a workflow run reference has no workflow name";

describe("a durable function reads another run", () => {
  for (const read of READS) {
    test(`${read}: a ref of the definition gives the answer, and a ref made from the id alone holds the run`, async () => {
      await withTempDatabase("reads_by_id", async (url) => {
        const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

        try {
          const sent = assertOk(await rt.app.send(target, null));
          const started = assertOk(await rt.app.start(targetFlow, null));

          assertDone(await rt.runUntilIdle({ maxSteps: 50 }));

          const [id, missing] = read.startsWith("TASK")
            ? [sent.run.id.toText(), NO_TASK_NAME]
            : [started.run.id.toText(), NO_WORKFLOW_NAME];

          const byDefinition = assertOk(await rt.app.start(reader, { read, id, by: "DEFINITION" })).run;
          const byId = assertOk(await rt.app.start(reader, { read, id, by: "ID" })).run;

          assertDone(await rt.runUntilIdle({ maxSteps: 50 }));

          const quarantine = requireQuarantine(assertOk(await rt.app.state(byId)));

          assert.equal(assertOk(await rt.app.wait(byDefinition, { maxWait: Duration.seconds(5) })), ANSWERS[read]);
          assert.deepEqual([quarantine.reason, quarantine.detail], ["WORKFLOW_CODE_RAISED", missing]);
        } finally {
          await rt.close();
        }
      });
    }, TEST_TIMEOUT_MS);
  }
});
