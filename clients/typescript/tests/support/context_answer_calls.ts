// Every call of a durable body over a core context that gives fixed replies. The names of the context calls and of the calls
// are the names of the Python table `clients/python/tests/context_answer_calls.py`, whose record this client reads too.

import {
  ChangeOf,
  Duration,
  EndRequest,
  Once,
  Patch,
  RunLimit,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineTask,
  h,
} from "../../horsies/src/index.ts";
import type { Pending, ValueCodec, WaitMember, WorkflowContext } from "../../horsies/src/index.ts";
import type { NativeWireReply } from "../../horsies/src/engine/bridge.ts";
import { HorsiesSuspendSignal, UnreadableRecordSignal } from "../../horsies/src/engine/context.ts";
import { makeQuarantineIdFromParts } from "../../horsies/src/engine/ids.ts";
import { HorsiesDefect } from "../../horsies/src/engine/results.ts";
import { contextOver } from "./fake_durable_core.ts";
import { neutral } from "./neutral_outcomes.ts";
import type { Json } from "./neutral_outcomes.ts";
import {
  FLOW_RUN,
  GRAPH_RUN,
  PRICE,
  SampleError,
  SampleFlow,
  SampleGraph,
  SampleQuestion,
  SampleSignal,
  SampleTask,
  TASK_RUN,
  sentQuestion,
} from "./wire_answer_calls.ts";

const WAIT = Duration.seconds(1);
const KEY = Once("sample key", { keep: Duration.minutes(1) });
const REASON = { reason: "a reason" } as const;
const STOP = { runningSteps: "STOP_RUNNING_STEPS", reason: "a reason" } as const;
const CHILD_ENDS = { whenParentEnds: "CANCEL" } as const;

const SampleDatabaseStep = defineDatabaseStepTask({
  name: "sample_database_step",
  input: h.int(),
  output: h.int(),
  errors: [SampleError],
  timeout: Duration.seconds(10),
});

const LIMIT = RunLimit("sample_limit", { initialMaxOpen: 1, whenFull: "REFUSE" });

const SampleLimitedTask = defineTask({
  name: "sample_limited_task",
  input: h.int(),
  output: h.int(),
  errors: [SampleError],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  runLimit: LIMIT,
});

const SampleLimitedFlow = defineDurableFunction({
  name: "sample_limited_flow",
  version: 1,
  input: h.int(),
  output: h.int(),
  errors: [SampleError],
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  signals: [SampleSignal],
  runLimit: LIMIT,
});

const ERASED = "erased";
const ENCODED = "encoded ";

/** The value codec of the Python table. */
const SAMPLE_CODEC: ValueCodec = {
  encode: (data) => Buffer.concat([Buffer.from(ENCODED), data]),
  decode: (data) => {
    const text = Buffer.from(data).toString("utf8");

    return text === ERASED ? undefined : Buffer.from(text.startsWith(ENCODED) ? text.slice(ENCODED.length) : text);
  },
};

/** A call of a durable body. `before` holds the answers of the wire calls that the body makes first, and `after` the
 * answers of the ones that it can make after the reply under test. */
export interface ContextCall {
  readonly body: (ctx: WorkflowContext) => Promise<unknown>;
  readonly before?: readonly NativeWireReply[];
  readonly after?: readonly NativeWireReply[];
}

function answerOf(answer: Json, values = ""): NativeWireReply {
  return { answered: true, meta: Buffer.from(JSON.stringify({ answer })), values: Buffer.from(values) };
}

const TASK_STEP = answerOf({
  step_seq: 3,
  kind: "QUEUED_TASK",
  task_run_id: "0192f6b0-0000-7000-8000-0000000000d1",
  child_workflow_run_id: null,
});

const CHILD_STEP = answerOf({
  step_seq: 3,
  kind: "CHILD_WORKFLOW",
  task_run_id: null,
  child_workflow_run_id: "0192f6b0-0000-7000-8000-0000000000d2",
});

const COMPUTE = answerOf({ kind: "compute_now", slot: 0 });
const COMPUTED = answerOf({ kind: "succeeded", output: { offset: 0, length: 1 } }, "1");

/** The answer of `new_id`: a signal records the id of its request before it is sent. */
const REQUEST_ID = answerOf("0192f6b0-0000-7000-8000-0000000000d3");

const QUESTION = answerOf(
  {
    kind: "signal_received",
    member: 0,
    signal: {
      signal_seq: "1",
      payload: { offset: 0, length: 7 },
      match_key: null,
      sent_at: 1_700_000_000_000_000,
      dedup_digest: "0192f6b0-0000-7000-8000-0000000000c1",
    },
  },
  '{"n":1}',
);

const SIGNAL_ARRIVAL = SampleSignal.arrival();

/** A member that both waits take. `before`: the answer of the call that makes it. */
interface SampleMember {
  readonly make: (ctx: WorkflowContext) => Promise<WaitMember<unknown, "Pending" | "ChangeOf">>;
  readonly before?: readonly NativeWireReply[];
}

const taskStep = (ctx: WorkflowContext): Promise<Pending<unknown>> => ctx.startStep(SampleTask, 1);
const durableChild = (ctx: WorkflowContext): Promise<Pending<unknown>> => ctx.startChild(SampleFlow, 1, CHILD_ENDS);
const graphChild = (ctx: WorkflowContext): Promise<Pending<unknown>> => ctx.startChild(SampleGraph, 1, CHILD_ENDS);

const MEMBERS: Readonly<Record<string, SampleMember>> = {
  "task step": { make: taskStep, before: [TASK_STEP] },
  "durable child": { make: durableChild, before: [CHILD_STEP] },
  "graph child": { make: graphChild, before: [CHILD_STEP] },
  "end of a task run": { make: async () => ChangeOf.end(TASK_RUN) },
  "end of a durable run": { make: async () => ChangeOf.end(FLOW_RUN) },
  "end of a graph run": { make: async () => ChangeOf.end(GRAPH_RUN) },
  "state of a durable run": { make: async () => ChangeOf.state(FLOW_RUN) },
  "state of a graph run": { make: async () => ChangeOf.state(GRAPH_RUN) },
  "published by a task run": { make: async () => ChangeOf.published(TASK_RUN, PRICE) },
  "published by a durable run": { make: async () => ChangeOf.published(FLOW_RUN, PRICE) },
  "published by a graph run": { make: async () => ChangeOf.published(GRAPH_RUN, PRICE) },
  reply: { make: async () => ChangeOf.reply(await sentQuestion()) },
};

/** The answer of a first wait in the form of the record: the record names the member by its position (`FIRST`,
 * `SECOND`) and holds its answer in `value`. */
function recordedPosition(kind: "FIRST" | "SECOND", value: unknown): unknown {
  return { kind, value };
}

/** A first wait for a list of one member, in the form of the record. */
async function firstOfOne(ctx: WorkflowContext, member: WaitMember<unknown>): Promise<unknown> {
  const first = await ctx.waitFirstList([member], { until: WAIT });

  return first.kind === "TIME_REACHED" ? first : recordedPosition("FIRST", first.answer);
}

/** A first wait for the signal and `member`, in the form of the record. */
async function firstOfSignalAnd(ctx: WorkflowContext, member: WaitMember<unknown>): Promise<unknown> {
  const first = await ctx.waitFirst({ signal: SIGNAL_ARRIVAL, other: member }, { until: WAIT });

  if (first.kind === "TIME_REACHED") {
    return first;
  }

  switch (first.member) {
    case "signal":
      return recordedPosition("FIRST", first.answer);
    case "other":
      return recordedPosition("SECOND", first.answer);
  }
}

/** The calls of a wait, one for each member: `ctx.wait_first (reply)`. */
function waitsFor(
  name: string,
  members: Readonly<Record<string, SampleMember>>,
  wait: (ctx: WorkflowContext, member: WaitMember<unknown, "Pending" | "ChangeOf">) => Promise<unknown>,
): Readonly<Record<string, ContextCall>> {
  return Object.fromEntries(
    Object.entries(members).map(([member, { make, before }]) => [
      `${name} (${member})`,
      { body: async (ctx: WorkflowContext) => wait(ctx, await make(ctx)), ...(before === undefined ? {} : { before }) },
    ]),
  );
}

export const CONTEXT_CALLS: Readonly<Record<string, Readonly<Record<string, ContextCall>>>> = {
  run_step: { "ctx.run_step": { body: (ctx) => ctx.runStep(SampleTask, 1) } },
  start_step: { "ctx.start_step": { body: taskStep } },
  start_steps: { "ctx.start_steps": { body: (ctx) => ctx.startSteps(SampleTask, [{ input: 1 }, { input: 2 }]) } },
  run_inline_step: { "ctx.run_inline_step": { body: (ctx) => ctx.runInlineStep(SampleTask, 1) } },
  run_database_step: { "ctx.run_database_step": { body: (ctx) => ctx.runDatabaseStep(SampleDatabaseStep, 1) } },
  run_child: {
    "ctx.run_child (durable)": { body: (ctx) => ctx.runChild(SampleFlow, 1) },
    "ctx.run_child (graph)": { body: (ctx) => ctx.runChild(SampleGraph, 1) },
  },
  start_child: {
    "ctx.start_child (durable)": { body: durableChild },
    "ctx.start_child (graph)": { body: graphChild },
  },
  sleep: { "ctx.sleep": { body: (ctx) => ctx.sleep(WAIT) } },
  stop_steps: { "ctx.stop_steps": { body: async (ctx) => ctx.stopSteps([await taskStep(ctx)]), before: [TASK_STEP] } },
  record_begin: { "ctx.record (again)": { body: (ctx) => ctx.record(h.int(), () => 1), after: [COMPUTED] } },
  record_finish: { "ctx.record": { body: (ctx) => ctx.record(h.int(), () => 1), before: [COMPUTE] } },
  patch_applies: { "ctx.patch_applies": { body: (ctx) => ctx.patchApplies(Patch("sample_patch")) } },
  now: { "ctx.now": { body: (ctx) => ctx.now() } },
  new_id: { "ctx.new_id": { body: (ctx) => ctx.newId() } },
  publish: { "ctx.publish": { body: (ctx) => ctx.publish(PRICE, 1) } },
  send: {
    "ctx.send": { body: (ctx) => ctx.send(SampleTask, 1) },
    "ctx.send_keyed": { body: (ctx) => ctx.sendKeyed(SampleTask, 1, { key: KEY }) },
    "ctx.send (limited)": { body: (ctx) => ctx.send(SampleLimitedTask, 1) },
    "ctx.send_keyed (limited)": { body: (ctx) => ctx.sendKeyed(SampleLimitedTask, 1, { key: KEY }) },
  },
  start: {
    "ctx.start (durable)": { body: (ctx) => ctx.start(SampleFlow, 1) },
    "ctx.start (graph)": { body: (ctx) => ctx.start(SampleGraph, 1) },
    "ctx.start_keyed (durable)": { body: (ctx) => ctx.startKeyed(SampleFlow, 1, { key: KEY }) },
    "ctx.start_keyed (graph)": { body: (ctx) => ctx.startKeyed(SampleGraph, 1, { key: KEY }) },
    "ctx.start (limited)": { body: (ctx) => ctx.start(SampleLimitedFlow, 1) },
    "ctx.start_keyed (limited)": { body: (ctx) => ctx.startKeyed(SampleLimitedFlow, 1, { key: KEY }) },
  },
  signal: {
    "ctx.signal": { body: (ctx) => ctx.signal(FLOW_RUN, SampleSignal, { n: 1 }), before: [REQUEST_ID] },
    "ctx.signal (question)": { body: (ctx) => ctx.signal(FLOW_RUN, SampleQuestion, { n: 1 }), before: [REQUEST_ID] },
  },
  signal_or_start: {
    "ctx.signal_or_start (durable)": { body: (ctx) => ctx.signalOrStart(SampleFlow, 1, SampleSignal, { n: 1 }, { key: KEY }) },
    "ctx.signal_or_start (graph)": { body: (ctx) => ctx.signalOrStart(SampleGraph, 1, SampleSignal, { n: 1 }, { key: KEY }) },
    "ctx.signal_or_start (question)": { body: (ctx) => ctx.signalOrStart(SampleFlow, 1, SampleQuestion, { n: 1 }, { key: KEY }) },
    "ctx.signal_or_start (limited)": {
      body: (ctx) => ctx.signalOrStart(SampleLimitedFlow, 1, SampleSignal, { n: 1 }, { key: KEY }),
    },
  },
  reply: {
    "ctx.reply": {
      body: async (ctx) => {
        const received = await ctx.wait(SampleQuestion.arrival(), { until: WAIT });

        if (received.kind !== "SIGNAL_RECEIVED") {
          throw new Error(`the wait gave no question: ${received.kind}`);
        }

        return ctx.reply(received, 1);
      },
      before: [QUESTION],
    },
  },
  request_end: { "ctx.request_end": { body: (ctx) => ctx.requestEnd(FLOW_RUN, { window: WAIT, reason: "a reason" }) } },
  command_workflow_run: {
    "ctx.cancel (workflow)": { body: (ctx) => ctx.cancel(FLOW_RUN, STOP) },
    "ctx.pause": { body: (ctx) => ctx.pause(FLOW_RUN, REASON) },
    "ctx.resume": { body: (ctx) => ctx.resume(FLOW_RUN, REASON) },
    "ctx.unblock": { body: (ctx) => ctx.unblock(FLOW_RUN, { quarantine: makeQuarantineIdFromParts(1), reason: "a reason" }) },
    "ctx.fail": { body: (ctx) => ctx.fail(FLOW_RUN, STOP) },
    "ctx.move_to_version": { body: (ctx) => ctx.moveToVersion(FLOW_RUN, { version: 1, reason: "a reason" }) },
  },
  cancel_task_run: {
    "ctx.cancel (task, stop if running)": { body: (ctx) => ctx.cancel(TASK_RUN, { scope: "STOP_IF_RUNNING", reason: "a reason" }) },
    "ctx.cancel (task, only if not running)": {
      body: (ctx) => ctx.cancel(TASK_RUN, { scope: "ONLY_IF_NOT_RUNNING", reason: "a reason" }),
    },
  },
  read_other_run: {
    "ctx.state (task)": { body: (ctx) => ctx.state(TASK_RUN) },
    "ctx.state (durable)": { body: (ctx) => ctx.state(FLOW_RUN) },
    "ctx.state (graph)": { body: (ctx) => ctx.state(GRAPH_RUN) },
    "ctx.published (task)": { body: (ctx) => ctx.published(TASK_RUN, PRICE) },
    "ctx.published (durable)": { body: (ctx) => ctx.published(FLOW_RUN, PRICE) },
    "ctx.published (graph)": { body: (ctx) => ctx.published(GRAPH_RUN, PRICE) },
  },
  wait_first: {
    "ctx.wait (signal)": { body: (ctx) => ctx.wait(SIGNAL_ARRIVAL, { until: WAIT }) },
    "ctx.wait (question)": { body: (ctx) => ctx.wait(SampleQuestion.arrival(), { until: WAIT }) },
    "ctx.wait (end request)": { body: (ctx) => ctx.wait(EndRequest.arrival(), { until: WAIT }) },
    "ctx.wait_first (signal)": { body: (ctx) => firstOfOne(ctx, SIGNAL_ARRIVAL) },
    "ctx.wait_first (question)": { body: (ctx) => firstOfOne(ctx, SampleQuestion.arrival()) },
    "ctx.wait_first (end request)": { body: (ctx) => firstOfOne(ctx, EndRequest.arrival()) },
    ...waitsFor("ctx.wait_first", MEMBERS, firstOfSignalAnd),
  },
  wait_all: {
    ...waitsFor("ctx.wait_all", MEMBERS, (ctx, member) =>
      ctx.waitAll([member], { until: WAIT, onSignal: [SIGNAL_ARRIVAL, EndRequest.arrival()] }),
    ),
    "ctx.wait_all_list (task step)": {
      body: async (ctx) => ctx.waitAllList([await taskStep(ctx)], { until: WAIT, onSignal: [SIGNAL_ARRIVAL] }),
      before: [TASK_STEP],
    },
  },
  segment_steps_left: { "ctx.segment_steps_left": { body: async (ctx) => ctx.segmentStepsLeft() } },
  new_segment: { "ctx.new_segment": { body: async (ctx) => ctx.newSegment(SampleFlow, 1) } },
};

/** The call `name` of any context call. */
export function contextCallOf(name: string): ContextCall {
  const call = Object.values(CONTEXT_CALLS)
    .map((calls) => calls[name])
    .find((found) => found !== undefined);

  if (call === undefined) {
    throw new Error(`the table of the calls of a body has no ${name}`);
  }

  return call;
}

/** The neutral outcome of `call` when the core gives `reply` to the wire call under test. */
export async function outcomeOfBody(call: ContextCall, reply: NativeWireReply): Promise<Json> {
  const ctx = contextOver({ workflowName: "sample_flow", valueCodec: SAMPLE_CODEC }, [
    ...(call.before ?? []),
    reply,
    ...(call.after ?? []),
  ]);

  try {
    return neutral(await call.body(ctx));
  } catch (error) {
    if (error instanceof HorsiesSuspendSignal) {
      return { kind: "SUSPENDED" };
    }

    if (error instanceof UnreadableRecordSignal) {
      return { kind: "UNREADABLE_RECORD", record: error.record };
    }

    if (error instanceof HorsiesDefect) {
      return { kind: "DEFECT" };
    }

    throw error;
  }
}
