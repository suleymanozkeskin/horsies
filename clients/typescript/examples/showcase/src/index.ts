import {
  Definitions,
  defineDurableFunction,
  defineTask,
  Duration,
  Execution,
  h,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  WorkflowExecution,
} from "horsies";

const workQueue = Queue("showcase_work", { priority: 50 });
const workflowQueue = Queue("showcase_workflows", { priority: 10 });

export const echoTask = defineTask({
  name: "showcase_echo",
  signature: {
    input: h.object({ text: h.string() }),
    output: h.object({ echoed: h.string() }),
  },
  execution: Execution.sharedAsync(workQueue, { cancelGrace: Duration.seconds(5) }),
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
  signature: {
    input: h.object({ text: h.string() }),
    output: h.object({ echoed: h.string() }),
  },
  execution: WorkflowExecution.sharedAsync(workflowQueue),
  deadline: Duration.minutes(5),
  retention: Retention.days(7),
});

export const showcaseWorkflowBody = implement(showcaseWorkflow, async (ctx, input) => {
  const step = await ctx.runStep(echoTask, { text: input.text });

  if (!step.ok) {
    return ok({ echoed: "" });
  }

  return ok({ echoed: step.value.echoed });
});

export const definitions = Definitions({
  tasks: [echoTaskBody],
  workflows: [showcaseWorkflowBody],
});
