// The app of the attempt-span live tests: tasks on isolated and shared async seats that complete, fail or outlive
// their deadline, a
// graph of three nodes across the modes, and a durable function that runs that graph as a child. The test process and
// the worker process (and its children) import this one module, so they hold the same definitions.

import {
  AllOf,
  Definitions,
  Duration,
  Perennial,
  Retention,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  RunDeadline,
} from "perennial-engine";

const NumberValue = h.object({ n: h.int() });

/** The input of a graph node that reads the output of the node before it. */
const ChainedValue = h.object({ upstream: NumberValue });

/** A declared failure of a task body. */
export const SpanRejected = defineError("SPAN_REJECTED", h.object({ why: h.string() }));

const TASK_TIMEOUT = Duration.seconds(2);
const STOP_POLL_MS = 50;
const COMPLETE_TIMEOUT = Duration.seconds(30);

export const spanIsolatedValue = defineTask({
  name: "span_isolated_value",
  input: NumberValue,
  output: NumberValue,
  execution: "ISOLATED",
  timeout: COMPLETE_TIMEOUT,
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const spanAsyncValue = defineTask({
  name: "span_async_value",
  input: NumberValue,
  output: NumberValue,
  execution: "SHARED_ASYNC",
  timeout: COMPLETE_TIMEOUT,
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const spanIsolatedChained = defineTask({
  name: "span_isolated_chained",
  input: ChainedValue,
  output: NumberValue,
  execution: "ISOLATED",
  timeout: COMPLETE_TIMEOUT,
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const spanAsyncChained = defineTask({
  name: "span_async_chained",
  input: ChainedValue,
  output: NumberValue,
  execution: "SHARED_ASYNC",
  timeout: COMPLETE_TIMEOUT,
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const spanIsolatedRejects = defineTask({
  name: "span_isolated_rejects",
  input: NumberValue,
  output: NumberValue,
  errors: [SpanRejected],
  execution: "ISOLATED",
  timeout: COMPLETE_TIMEOUT,
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const spanAsyncThrows = defineTask({
  name: "span_async_throws",
  input: NumberValue,
  output: NumberValue,
  execution: "SHARED_ASYNC",
  timeout: COMPLETE_TIMEOUT,
  retry: Retry.none(),
  retention: Retention.days(7),
});

/** Outlives its deadline in a shared child and returns at the stop request: the child ends the attempt as a timeout. */
export const spanAsyncHolds = defineTask({
  name: "span_async_holds",
  input: NumberValue,
  output: NumberValue,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: TASK_TIMEOUT,
  retry: Retry.none(),
  retention: Retention.days(7),
});

const chainGraph = defineGraph({
  name: "span_chain",
  version: 1,
  input: NumberValue,
  output: NumberValue,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
});

const graphUnderDurable = defineDurableFunction({
  name: "span_graph_under_durable",
  version: 1,
  input: NumberValue,
  output: NumberValue,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
  otherTargets: [chainGraph],
});

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** The tasks of the chain graph, in the order of its nodes. */
export const CHAIN_NODE_TASKS = ["span_async_value", "span_isolated_chained", "span_async_chained"] as const;

export const definitions = Definitions({
  tasks: [
    implement(spanIsolatedValue, async (_attempt, input) => ok({ n: input.n })),
    implement(spanIsolatedChained, async (_attempt, input) => ok({ n: input.upstream.n })),
    implement(spanAsyncChained, async (_attempt, input) => ok({ n: input.upstream.n })),
    implement(spanAsyncValue, async (_attempt, input) => ok({ n: input.n })),
    implement(spanIsolatedRejects, async () => err(SpanRejected({ why: "declined" }))),
    implement(spanAsyncThrows, async () => {
      throw new Error("the body threw");
    }),
    implement(spanAsyncHolds, async (attempt, input) => {
      while (attempt.stopRequest().kind === "NO_STOP_REQUEST") {
        await sleep(STOP_POLL_MS);
      }

      return ok({ n: input.n });
    }),
  ],
  workflows: [
    implement(chainGraph, {
      checkInputs: [{ n: 1 }],
      build(g, input) {
        const first = g.task("first", spanAsyncValue, { n: input.n });
        const second = g.task("second", spanIsolatedChained, { upstream: first.value() }, { waitsFor: AllOf([first]) });
        const third = g.task("third", spanAsyncChained, { upstream: second.value() }, { waitsFor: AllOf([second]) });

        return g.end({ output: third, completesWhen: AllOf([third]) });
      },
    }),
    implement(graphUnderDurable, async (ctx, input) => {
      const child = await ctx.runChild(chainGraph, { n: input.n });

      if (child.kind !== "COMPLETED") {
        throw new Error(`the child graph did not complete: ${child.kind}`);
      }

      return ok({ n: child.value.n });
    }),
  ],
});

export const graphs = { chainGraph, graphUnderDurable } as const;

/** The worker of the tests: one child of each mode of the client, spans exported to `otlpTraceEndpoint`. */
export function createSpanWorkerApp(databaseUrl: string, otlpTraceEndpoint: string): ReturnType<typeof Perennial.create> {
  return Perennial.create(definitions, {
    database: { url: databaseUrl },
    worker: {
      name: "span-worker",
      isolated: { count: 1 },
      sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) },
      workflows: { wakeUpCrashLimit: 3 },
      beatInterval: Duration.seconds(1),
      selfStopAfter: Duration.seconds(10),
    },
    telemetry: { otlpTraceEndpoint },
  });
}
