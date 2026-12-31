// The definitions of the live test of the state read of step task runs: one durable function that runs one inline step
// and one database step. The worker script and the test client both import them, so both sides list the same
// definitions.

import {
  defineDatabaseStepTask,
  defineDurableFunction,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  RunDeadline,
} from "../../perennial/src/index.ts";

const STEP_QUEUE = Queue("live_step_queue_work", { priority: 50 });

export const INLINE_TASK = defineTask({
  name: "live_step_queue_inline",
  input: h.object({ key: h.string() }),
  output: h.object({ key: h.string() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: STEP_QUEUE,
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

export const DATABASE_STEP = defineDatabaseStepTask({
  name: "live_step_queue_database",
  input: h.object({ key: h.string() }),
  output: h.object({ key: h.string() }),
  timeout: Duration.seconds(30),
});

export const STEPS_WORKFLOW = defineDurableFunction({
  name: "live_step_queue_flow",
  version: 1,
  input: h.object({ key: h.string() }),
  output: h.object({ inline: h.string(), database: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  otherTargets: [INLINE_TASK, DATABASE_STEP],
});

export const STEP_QUEUE_DEFINITIONS = Definitions({
  tasks: [
    implement(INLINE_TASK, async (_attempt, input) => ok({ key: input.key })),
    implement(DATABASE_STEP, async (_tx, input) => ok({ key: input.key })),
  ],
  workflows: [
    implement(STEPS_WORKFLOW, async (ctx, input) => {
      const inline = await ctx.runInlineStep(INLINE_TASK, { key: input.key });
      const database = await ctx.runDatabaseStep(DATABASE_STEP, { key: input.key });

      return ok({ inline: inline.kind, database: database.kind });
    }),
  ],
});
