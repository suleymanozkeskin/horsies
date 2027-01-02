import {
  Definitions,
  defineDurableFunction,
  defineTask,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  RunDeadline,
} from "perennial-engine";

const workQueue = Queue("showcase_work", { priority: 50 });
const workflowQueue = Queue("showcase_workflows", { priority: 10 });

export const echoTask = defineTask({
  name: "showcase_echo",
  input: h.object({ text: h.string() }),
  output: h.object({ echoed: h.string() }),
  execution: "SHARED_ASYNC",
  queue: workQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const echoTaskBody = implement(echoTask, async (_attempt, input) => {
  return ok({ echoed: input.text });
});

export const showcaseWorkflow = defineDurableFunction({
  name: "showcase_flow",
  version: 1,
  input: h.object({ text: h.string() }),
  output: h.object({ echoed: h.string() }),
  execution: "SHARED_ASYNC",
  queue: workflowQueue,
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
});

export const showcaseWorkflowBody = implement(showcaseWorkflow, async (ctx, input) => {
  const step = await ctx.runStep(echoTask, { text: input.text });

  if (step.kind !== "COMPLETED") {
    return step;
  }

  return ok({ echoed: step.value.echoed });
});

export const definitions = Definitions({
  tasks: [echoTaskBody],
  workflows: [showcaseWorkflowBody],
});
