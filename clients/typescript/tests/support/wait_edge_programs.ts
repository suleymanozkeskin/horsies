// The programs of the wait edge tests, as definitions. Every client has the same three programs with the same names,
// so the edges that each client sends can be compared by name.
//
// - `UNLIMITED_DURABLE_PARENT`: a durable parent with no run limit runs a durable child with a run limit.
// - `UNLIMITED_GRAPH_PARENT`: a graph parent with no run limit starts the same child.
// - `LIMIT_CYCLE`: durable function A (limit A) runs B (limit B), and B runs A.
// - `LIMIT_CYCLE_THROUGH_UNLIMITED`: durable function A (limit A) runs U (no limit), and U runs A.

import {
  AllOf,
  Definitions,
  Duration,
  Queue,
  Retention,
  Retry,
  RunLimit,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  ignore,
  implement,
  ok,
} from "../../horsies/src/index.ts";

const QUEUE = Queue("we_q", { priority: 1 });
const LIMIT_A = RunLimit("we_limit_a", { initialMaxOpen: 1, whenFull: "REFUSE" });
const LIMIT_B = RunLimit("we_limit_b", { initialMaxOpen: 1, whenFull: "REFUSE" });
const NUMBER = h.object({ n: h.int() });

function durable(name: string, runLimit?: typeof LIMIT_A) {
  return defineDurableFunction({
    name,
    version: 1,
    input: NUMBER,
    output: NUMBER,
    execution: "SHARED_ASYNC",
    queue: QUEUE,
    deadline: Duration.hours(1),
    retention: Retention.days(7),
    ...(runLimit === undefined ? {} : { runLimit }),
  });
}

const task = defineTask({
  name: "we_task",
  input: NUMBER,
  output: NUMBER,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const taskBody = implement(task, async (_attempt, input) => ok({ n: input.n }));

const limitedChild = durable("we_limited_child", LIMIT_A);

const limitedChildBody = implement(limitedChild, async (ctx, input) => {
  ignore(await ctx.runStep(task, { n: input.n }));

  return ok({ n: input.n });
});

const durableParent = durable("we_parent");

const durableParentBody = implement(durableParent, async (ctx, input) => {
  ignore(await ctx.runChild(limitedChild, { n: input.n }));

  return ok({ n: input.n });
});

const graphParent = defineGraph({
  name: "we_graph_parent",
  version: 1,
  input: NUMBER,
  output: NUMBER,
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: Duration.hours(1),
  retention: Retention.days(7),
});

const graphParentBody = implement(graphParent, {
  checkInputs: [{ n: 1 }],
  build(g, input) {
    const child = g.child("child", limitedChild, { n: input.n });

    return g.end({ output: child, completesWhen: AllOf([child]) });
  },
});

const cycleA = durable("we_cycle_a", LIMIT_A);
const cycleB = durable("we_cycle_b", LIMIT_B);

const cycleABody = implement(cycleA, async (ctx, input) => {
  ignore(await ctx.runChild(cycleB, { n: input.n }));

  return ok({ n: input.n });
});

const cycleBBody = implement(cycleB, async (ctx, input) => {
  ignore(await ctx.runChild(cycleA, { n: input.n }));

  return ok({ n: input.n });
});

const throughA = durable("we_through_a", LIMIT_A);
const throughUnlimited = durable("we_through_unlimited");

const throughABody = implement(throughA, async (ctx, input) => {
  ignore(await ctx.runChild(throughUnlimited, { n: input.n }));

  return ok({ n: input.n });
});

const throughUnlimitedBody = implement(throughUnlimited, async (ctx, input) => {
  ignore(await ctx.runChild(throughA, { n: input.n }));

  return ok({ n: input.n });
});

export const UNLIMITED_DURABLE_PARENT = Definitions({ tasks: [taskBody], workflows: [durableParentBody, limitedChildBody] });
export const UNLIMITED_GRAPH_PARENT = Definitions({ tasks: [taskBody], workflows: [graphParentBody, limitedChildBody] });
export const LIMIT_CYCLE = Definitions({ tasks: [taskBody], workflows: [cycleABody, cycleBBody] });
export const LIMIT_CYCLE_THROUGH_UNLIMITED = Definitions({ tasks: [taskBody], workflows: [throughABody, throughUnlimitedBody] });
