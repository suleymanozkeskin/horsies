// The programs of the value kind tests: one object type that holds every kind of `h`, a task on each execution kind that
// changes every member, a durable function that runs the task on both kinds, and a graph that sends the object through
// its static input, a bound node value and a mixed input. The test runtime test and the live worker test import this
// module, so a sender and a worker hold the same definitions.

import {
  AllOf,
  Definitions,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineTask,
  Duration,
  err,
  h,
  implement,
  Instant,
  ok,
  Queue,
  Retention,
  Retry,
  RunDeadline,
} from "../../perennial/src/index.ts";
import type { JsonValue } from "../../perennial/src/index.ts";

export const ALL_KINDS = h.object({
  safe: h.int(),
  big: h.int64(),
  ratio: h.float(),
  at: h.instant(),
  day: h.plainDate(),
  clock: h.plainTime(),
  local: h.plainDateTime(),
  blob: h.bytes(),
  id: h.uuid(),
  price: h.decimal(),
  doc: h.json(),
  tally: h.map(h.int64()),
  level: h.intEnumOf([1, 3] as const),
  color: h.enumOf(["red", "green"] as const),
  maybe: h.optional(h.int64()),
  absent: h.optional(h.instant()),
  list: h.array(h.int64()),
});

export type AllKinds = h.infer<typeof ALL_KINDS>;

const WORK_QUEUE = Queue("value_kinds_work", { priority: 50 });
const WORKFLOW_QUEUE = Queue("value_kinds_workflow", { priority: 20 });

const TASK_OPTIONS = { timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1), queue: WORK_QUEUE } as const;
const WORKFLOW_OPTIONS = { queue: WORKFLOW_QUEUE, deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1) } as const;

export const ECHO_ASYNC = defineTask({
  name: "kinds_echo_async",
  input: ALL_KINDS,
  output: ALL_KINDS,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  ...TASK_OPTIONS,
});

export const ECHO_ISOLATED = defineTask({
  name: "kinds_echo_isolated",
  input: ALL_KINDS,
  output: ALL_KINDS,
  execution: "ISOLATED",
  cancelGrace: Duration.seconds(5),
  onStopRequest: "KILL_AFTER_GRACE",
  ...TASK_OPTIONS,
});

/** A declared error whose data holds kinds that no JavaScript number or object holds. */
export const KindsFailed = defineError(
  "KINDS_FAILED",
  h.object({ big: h.int64(), at: h.instant(), tally: h.map(h.int64()), blob: h.bytes() }),
);

export const FAIL_TASK = defineTask({
  name: "kinds_fail",
  input: ALL_KINDS,
  output: h.none(),
  errors: [KindsFailed],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  ...TASK_OPTIONS,
});

export const KINDS_DURABLE_ERROR = defineDurableFunction({
  name: "kinds_durable_error",
  version: 1,
  input: ALL_KINDS,
  output: h.object({ big: h.int64(), at: h.instant(), tally: h.map(h.int64()), blob: h.bytes() }),
  execution: "SHARED_ASYNC",
  ...WORKFLOW_OPTIONS,
  otherTargets: [FAIL_TASK],
});

/** The task that a graph runs on a bound member: a graph binds a member of an input, never a whole input. */
export const ECHO_WRAPPED = defineTask({
  name: "kinds_echo_wrapped",
  input: h.object({ value: ALL_KINDS }),
  output: ALL_KINDS,
  execution: "ISOLATED",
  cancelGrace: Duration.seconds(5),
  onStopRequest: "KILL_AFTER_GRACE",
  ...TASK_OPTIONS,
});

/** The task that a graph runs on a mix of a static member and bound members. */
export const COMBINE = defineTask({
  name: "kinds_combine",
  input: h.object({ left: ALL_KINDS, right: ALL_KINDS, at: h.instant(), big: h.int64(), note: h.map(h.string()) }),
  output: h.object({ big: h.int64(), at: h.instant(), leftBlob: h.bytes(), rightBlob: h.bytes(), note: h.map(h.string()) }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  ...TASK_OPTIONS,
});

export const KINDS_DURABLE = defineDurableFunction({
  name: "kinds_durable",
  version: 1,
  input: ALL_KINDS,
  output: ALL_KINDS,
  execution: "SHARED_ASYNC",
  ...WORKFLOW_OPTIONS,
  otherTargets: [ECHO_ASYNC, ECHO_ISOLATED],
});

export const KINDS_GRAPH = defineGraph({
  name: "kinds_graph",
  version: 1,
  input: h.object({ seed: ALL_KINDS }),
  output: h.object({ big: h.int64(), at: h.instant(), leftBlob: h.bytes(), rightBlob: h.bytes(), note: h.map(h.string()) }),
  execution: "SHARED_ASYNC",
  ...WORKFLOW_OPTIONS,
});

/** The value that the tasks and the tests start from: every kind, with values that no JavaScript number holds. */
export const SEED: AllKinds = Object.freeze({
  safe: 9_007_199_254_740_991,
  big: 9_007_199_254_740_993n,
  ratio: 0.1,
  at: Instant.fromEpochMicroseconds(1_786_525_812_654_321n),
  day: { year: 2026, month: 8, day: 12 },
  clock: { hour: 9, minute: 10, second: 12, microsecond: 654_321 },
  local: { date: { year: 2026, month: 8, day: 12 }, time: { hour: 9, minute: 10, second: 12, microsecond: 500_000 } },
  blob: Uint8Array.from([0, 1, 2, 253, 254, 255]),
  id: "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b",
  price: "1.10",
  doc: { z: { y: [1, { x: null }, 9_223_372_036_854_775_807n], w: {} }, a: [], f: 1.5 },
  tally: new Map<string, bigint>([["b", 1n], ["10", 2n], ["2", 3n], ["__proto__", 4n]]),
  level: 1,
  color: "red",
  maybe: undefined,
  absent: undefined,
  list: [-9_223_372_036_854_775_808n, 0n, 9_223_372_036_854_775_807n],
});

/** `value` without the members that hold `undefined`: a decoded object has no key for an absent optional member. */
export function present<T extends object>(value: T): T {
  return Object.fromEntries(Object.entries(value).filter(([, member]) => member !== undefined)) as T;
}

/** What `change` makes of `value`: every member changes in a way that a lost digit, byte or order shows. */
export function change(value: AllKinds): AllKinds {
  const doc: JsonValue = { seen: value.doc };
  const tally = new Map<string, bigint>([...value.tally].reverse());

  tally.set("added", value.big);

  return {
    safe: value.safe - 1,
    big: value.big + 1n,
    ratio: value.ratio * 2,
    at: Instant.fromEpochMicroseconds(value.at.epochMicroseconds + 1n),
    day: { ...value.day, day: value.day.day + 1 },
    clock: { ...value.clock, microsecond: value.clock.microsecond + 1 },
    local: { date: { ...value.local.date, day: value.local.date.day + 1 }, time: { ...value.local.time, microsecond: value.local.time.microsecond + 1 } },
    blob: Uint8Array.from([...value.blob].reverse()),
    id: value.id,
    price: `${value.price}0`,
    doc,
    tally,
    level: value.level === 1 ? 3 : 1,
    color: value.color === "red" ? "green" : "red",
    maybe: value.maybe === undefined ? 7n : undefined,
    absent: value.absent === undefined ? Instant.fromEpochMicroseconds(1n) : undefined,
    list: value.list.map((item) => item + 0n),
  };
}

/** The static `big` member of the `combined` node of the graph: above 2^53, below the 64-bit maximum with room for two sums. */
export const GRAPH_STATIC_BIG = 9_000_000_000_000_000_001n;

/** The latest instant: 9999-12-31T23:59:59.999999Z. */
export const LATEST_INSTANT = Instant.fromEpochMicroseconds(253_402_300_799_999_999n);

export const VALUE_KINDS_DEFINITIONS = Definitions({
  tasks: [
    implement(ECHO_ASYNC, async (_attempt, input) => ok(change(input))),
    implement(ECHO_ISOLATED, async (_attempt, input) => ok(change(input))),
    implement(FAIL_TASK, async (_attempt, input) => err(KindsFailed({ big: input.big, at: input.at, tally: input.tally, blob: input.blob }))),
    implement(ECHO_WRAPPED, async (_attempt, input) => ok(change(input.value))),
    implement(COMBINE, async (_attempt, input) =>
      ok({
        big: input.big + input.left.big + input.right.big,
        at: input.at,
        leftBlob: input.left.blob,
        rightBlob: input.right.blob,
        note: input.note,
      }),
    ),
  ],
  workflows: [
    implement(KINDS_DURABLE, async (ctx, input) => {
      const first = await ctx.runStep(ECHO_ASYNC, input);

      if (first.kind !== "COMPLETED") {
        return ok(input);
      }

      const second = await ctx.runStep(ECHO_ISOLATED, first.value);

      return ok(second.kind === "COMPLETED" ? second.value : first.value);
    }),
    implement(KINDS_DURABLE_ERROR, async (ctx, input) => {
      const step = await ctx.runStep(FAIL_TASK, input);

      if (step.kind !== "KINDS_FAILED") {
        throw new Error(`the step of kinds_fail ended ${step.kind}, not KINDS_FAILED`);
      }

      return ok({ big: step.big, at: step.at, tally: step.tally, blob: step.blob });
    }),
    implement(KINDS_GRAPH, {
      checkInputs: [{ seed: SEED }],
      build(g, input) {
        const first = g.task("first", ECHO_ASYNC, input.seed);
        const second = g.task("second", ECHO_WRAPPED, { value: first.value() }, { waitsFor: AllOf([first]) });

        const combined = g.task(
          "combined",
          COMBINE,
          {
            left: first.value(),
            right: second.value(),
            at: LATEST_INSTANT,
            big: GRAPH_STATIC_BIG,
            note: new Map([["10", "ten"], ["2", "two"], ["a", "alpha"]]),
          },
          { waitsFor: AllOf([first, second]) },
        );

        return g.end({ output: combined, completesWhen: AllOf([combined]) });
      },
    }),
  ],
});
