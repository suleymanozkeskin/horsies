// The public calls that read each answer of the core, run against a core stand-in that gives one fixed reply. The names
// of the operations and of the calls are the names of the Python table `clients/python/tests/wire_answer_calls.py`.

import {
  AllOf,
  Definitions,
  Duration,
  DurableRunRef,
  GraphRunRef,
  Once,
  Queue,
  Retention,
  RunDeadline,
  RunFilter,
  SchedulePattern,
  TaskRunRef,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  ignore,
} from "../../perennial/src/index.ts";
import type {
  CallerConnection,
  HeldSend,
  Perennial as PerennialApp,
  Repeatable,
  SignalAwaitingReply,
} from "../../perennial/src/index.ts";
import { createPerennialApp } from "../../perennial/src/engine/app.ts";
import type { NativeCoreClient, NativeWireReply } from "../../perennial/src/engine/bridge.ts";
import {
  makeChangeToken,
  makeHeldCall,
  makeFeedPosition,
  makePageCursor,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
} from "../../perennial/src/engine/ids.ts";
import type { HeldVerb, HeldRunsOf } from "../../perennial/src/engine/ids.ts";

const QUEUE = Queue("sample_queue", { priority: 1 });
export const PRICE = definePublishedValue({ name: "sample_price", value: h.int() });
export const SampleError = defineError("SAMPLE_ERROR", h.object({ why: h.string() }));
export const SampleSignal = defineSignal({ name: "sample_signal", payload: h.object({ n: h.int() }), bufferLimit: 4 });

export const SampleQuestion = defineSignal({
  name: "sample_question",
  payload: h.object({ n: h.int() }),
  reply: h.int(),
  bufferLimit: 4,
});

export const SampleTask = defineTask({
  name: "sample_task",
  input: h.int(),
  output: h.int(),
  errors: [SampleError],
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(10),
  retention: Retention.days(7),
  published: [PRICE],
});

export const SampleFlow = defineDurableFunction({
  name: "sample_flow",
  version: 1,
  input: h.int(),
  output: h.int(),
  errors: [SampleError],
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
  signals: [SampleSignal, SampleQuestion],
  published: [PRICE],
});

export const SampleGraph = defineGraph({
  name: "sample_graph",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
  signals: [SampleSignal],
  published: [PRICE],
});

const DEFINITIONS = Definitions({
  tasks: [implement(SampleTask, async (_attempt, value) => ok(value))],
  workflows: [
    implement(SampleFlow, async (_ctx, value) => ok(value)),
    implement(SampleGraph, {
      checkInputs: [1],
      build(g, value) {
        const node = g.task("node", SampleTask, value);

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
  ],
});

const TASK_UUID = "0192f6b0-0000-7000-8000-0000000000a1";
const WORKFLOW_UUID = "0192f6b0-0000-7000-8000-0000000000b1";
const TASK_ID = makeTaskRunIdFromUuid(TASK_UUID);
const WORKFLOW_ID = makeWorkflowRunIdFromUuid(WORKFLOW_UUID);
export const TASK_RUN = SampleTask.ref(TASK_ID);
export const FLOW_RUN = SampleFlow.ref(WORKFLOW_ID);
export const GRAPH_RUN = SampleGraph.ref(WORKFLOW_ID);

const NOW = new Date(Date.UTC(2026, 11, 22));
const WAIT = Duration.seconds(1);
const KEY = Once("sample key", { keep: Duration.minutes(1) });
const TOKEN = makeChangeToken("sample token");
const CURSOR = makePageCursor("sample cursor");
const POSITION = makeFeedPosition("sample position");
const REASON = { reason: "r" } as const;
const STOP = { runningSteps: "STOP_RUNNING_STEPS", reason: "r" } as const;

/** One call of the API over the app. */
export type Call = (app: PerennialApp) => Promise<unknown>;

/** The core client that answers every wire call with `reply`. */
export function coreStandIn(reply: NativeWireReply): NativeCoreClient {
  const answer = (): Promise<unknown> => Promise.resolve({ kind: "value", value: reply });
  const standIn: Partial<Record<keyof NativeCoreClient, unknown>> = { runWire: answer, runCallerWire: answer };

  // SAFETY: the calls of the app use only the two run methods of the core client.
  return standIn as NativeCoreClient;
}

export function appOver(reply: NativeWireReply): PerennialApp {
  return createPerennialApp(coreStandIn(reply), DEFINITIONS, {});
}

/** The connection of a caller transaction: `BEGIN`, `COMMIT` and `ROLLBACK` work, and the stand-in runs nothing else. */
const CONNECTION: CallerConnection = { query: async (text: string) => ({ command: text, rows: [], rowCount: 0 }) };

/** The outcome of one call inside a caller transaction (`database` absent: on the Perennial database). */
function inTransaction(body: (tx: any) => Promise<unknown>, database?: string): Call {
  return async (app) => {
    const outcomes: unknown[] = [];

    const keep = async (tx: unknown): Promise<void> => {
      outcomes.push(await body(tx));
    };

    if (database === undefined) {
      ignore(await app.inTransaction(CONNECTION, keep));
    } else {
      ignore(await app.inTransaction(CONNECTION, { database }, keep));
    }

    return outcomes[0];
  };
}

/** The calls that a transaction on the Perennial database writes (`tx.now`); every other call is in `tx.afterCommit`. */
const WRITTEN_CALL = /^(?:send|send_batch|start|start_batch|rerun\.task|rerun\.workflow)(?: \(|$)/u;

/** Each call in a caller transaction on the Perennial database, and in one on an app database. `calls`: the object of the
 * transaction that has the call. The spec has one rerun for each kind of run in the first transaction, and one for both
 * kinds in the second one. */
function inBothTransactions(calls: Readonly<Record<string, (calls: any) => Promise<unknown>>>): Readonly<Record<string, Call>> {
  return Object.fromEntries(
    Object.entries(calls).flatMap(([name, body]) => [
      WRITTEN_CALL.test(name)
        ? [`calls_now.${name}`, inTransaction((tx) => body(tx.now))]
        : [`calls_after_commit.${name}`, inTransaction((tx) => body(tx.afterCommit))],
      [
        `outbox_calls_after_commit.${name.replace(/^rerun\.(task|workflow)/u, "rerun")}`,
        inTransaction((tx) => body(tx.afterCommit), "sample_app_database"),
      ],
    ]),
  );
}

/** `app.repeat` of the `MAYBE_...` that `lostCall` gives when its reply is lost. */
function repeatOf(lostCall: Call, call: string, runs: "task" | "workflow", keying: "UNKEYED" | "KEYED" = "UNKEYED"): Call {
  const run = { kind: runs, id: runs === "task" ? TASK_UUID : WORKFLOW_UUID };

  const record = {
    class: "OutcomeUnknown",
    code: "OUTCOME_UNKNOWN",
    retry: keying === "KEYED" ? "SAME_CALL_AGAIN" : "ONLY_AS_REPEAT",
    subject: { call, target: { kind: "run", run } },
    detail: "the detail",
    why: { kind: "REPLY_LOST" },
    lost_call: { call, new_runs: call === "SIGNAL" ? [] : [run], text: "sample lost call", keying },
  };

  const lostReply = { answered: false, meta: Buffer.from(JSON.stringify(record)), values: Buffer.alloc(0) };

  // SAFETY: a lost write gives the `MAYBE_...` of its verb, which `repeat` takes.
  return async (app) => app.repeat((await lostCall(appOver(lostReply))) as Repeatable<object>);
}

const RUNS_OF_TASK: HeldRunsOf = { kind: "TASK", taskName: "sample_task" };

const RUNS_OF_FLOW: HeldRunsOf = {
  kind: "WORKFLOW",
  workflowName: "sample_flow",
  workflowVersion: 1,
  form: "DURABLE_FUNCTION",
};

function held(kind: HeldVerb, runsOf: HeldRunsOf): Call {
  const target = runsOf.kind === "TASK" ? SampleTask : SampleFlow;
  const signal = kind === "SIGNAL" || kind === "SIGNAL_OR_START" ? SampleQuestion : undefined;
  const call = makeHeldCall("sample held text", kind, runsOf, target, signal);

  // SAFETY: a held call of any verb; each overload of `heldAnswer` takes one.
  return (app) => app.heldAnswer(call as HeldSend<unknown>);
}

/** The core answer of a signal with a reply type that a run took. */
const ACCEPTED_SIGNAL = {
  kind: "accepted",
  signal_seq: "1",
  delivery: { kind: "delivered" },
  buffered: 0,
  sent: {
    receiver: { workflow_run_id: WORKFLOW_UUID, retention_class_id: 1 },
    dedup_digest: "0192f6b0-0000-7000-8000-0000000000c1",
  },
};

/** A question that a signal of this client sent, and whose reply it awaits. */
export async function sentQuestion(): Promise<SignalAwaitingReply<number>> {
  const accepted = { answered: true, meta: Buffer.from(JSON.stringify({ answer: ACCEPTED_SIGNAL })), values: Buffer.alloc(0) };
  const signaled = await appOver(accepted).signal(FLOW_RUN, SampleQuestion, { n: 1 });

  if (signaled.kind !== "SIGNALED") {
    throw new Error(`the signal of the question was not sent: ${signaled.kind}`);
  }

  return signaled.sent;
}

/** Waits for the reply of a question. */
async function waitForReply(app: PerennialApp): Promise<unknown> {
  return app.waitReply(await sentQuestion(), { maxWait: WAIT });
}

const SCHEDULE = {
  name: "sample_schedule",
  target: SampleTask,
  input: 1,
  pattern: SchedulePattern.daily({ hour: 3, minute: 0 }),
  timezone: "UTC",
  catchUp: 1,
  reason: "r",
} as const;

export const CALLS: Readonly<Record<string, Readonly<Record<string, Call>>>> = {
  send_task: {
    "app.send": (app) => app.send(SampleTask, 1),
    "app.send_keyed": (app) => app.sendKeyed(SampleTask, 1, { key: KEY }),
  },
  send_task_batch: {
    "app.send_batch": (app) => app.sendBatch(SampleTask, [{ input: 1 }]),
    "app.send_batch_keyed": (app) => app.sendBatchKeyed(SampleTask, [{ input: 1, key: KEY }]),
  },
  rerun_task_run: {
    "app.rerun.task": (app) => app.rerun(TASK_RUN, REASON),
    "app.rerun_keyed.task": (app) => app.rerunKeyed(TASK_RUN, { reason: "r", key: KEY }),
  },
  start_workflow: {
    "app.start": (app) => app.start(SampleFlow, 1),
    "app.start_keyed": (app) => app.startKeyed(SampleGraph, 1, { key: KEY }),
  },
  start_workflow_batch: {
    "app.start_batch": (app) => app.startBatch(SampleFlow, [{ input: 1 }]),
    "app.start_batch_keyed": (app) => app.startBatchKeyed(SampleGraph, [{ input: 1, key: KEY }]),
  },
  rerun_workflow_run: {
    "app.rerun.workflow": (app) => app.rerun(FLOW_RUN, REASON),
    "app.rerun_keyed.workflow": (app) => app.rerunKeyed(GRAPH_RUN, { reason: "r", key: KEY }),
  },
  signal_workflow: {
    "app.signal": (app) => app.signal(FLOW_RUN, SampleQuestion, { n: 1 }),
    "app.signal (with dedup_key)": (app) => app.signal(FLOW_RUN, SampleQuestion, { n: 1 }, { dedupKey: "sample" }),
  },
  signal_or_start_workflow: {
    "app.signal_or_start": (app) => app.signalOrStart(SampleFlow, 1, SampleQuestion, { n: 1 }, { key: KEY, dedupKey: "sample" }),
  },
  task_run_for_key: { "app.run_for_key": (app) => app.runForKey(SampleTask, "k") },
  workflow_run_for_key: { "app.run_for_key": (app) => app.runForKey(SampleFlow, "k") },
  call_answer: {
    "app.held_answer send": held("SEND", RUNS_OF_TASK),
    "app.held_answer send_keyed": held("SEND_KEYED", RUNS_OF_TASK),
    "app.held_answer send_batch": held("SEND_BATCH", RUNS_OF_TASK),
    "app.held_answer send_batch_keyed": held("SEND_BATCH_KEYED", RUNS_OF_TASK),
    "app.held_answer rerun (task)": held("RERUN", RUNS_OF_TASK),
    "app.held_answer rerun_keyed (task)": held("RERUN_KEYED", RUNS_OF_TASK),
    "app.held_answer start": held("START", RUNS_OF_FLOW),
    "app.held_answer start_keyed": held("START_KEYED", RUNS_OF_FLOW),
    "app.held_answer start_batch": held("START_BATCH", RUNS_OF_FLOW),
    "app.held_answer start_batch_keyed": held("START_BATCH_KEYED", RUNS_OF_FLOW),
    "app.held_answer rerun (workflow)": held("RERUN", RUNS_OF_FLOW),
    "app.held_answer rerun_keyed (workflow)": held("RERUN_KEYED", RUNS_OF_FLOW),
    "app.held_answer signal": held("SIGNAL", RUNS_OF_FLOW),
    "app.held_answer signal_or_start": held("SIGNAL_OR_START", RUNS_OF_FLOW),
  },
  send_task_in_caller: inBothTransactions({
    send: (calls) => calls.send(SampleTask, 1),
    send_keyed: (calls) => calls.sendKeyed(SampleTask, 1, { key: KEY }),
  }),
  send_task_batch_in_caller: inBothTransactions({
    send_batch: (calls) => calls.sendBatch(SampleTask, [{ input: 1 }]),
    send_batch_keyed: (calls) => calls.sendBatchKeyed(SampleTask, [{ input: 1, key: KEY }]),
  }),
  rerun_task_run_in_caller: inBothTransactions({
    "rerun.task (task)": (calls) => calls.rerun(TASK_RUN, REASON),
    "rerun.task (task by id)": (calls) => calls.rerun(TaskRunRef.ofId(TASK_ID), REASON),
    "rerun_keyed (task)": (calls) => calls.rerunKeyed(TASK_RUN, { reason: "r", key: KEY }),
    "rerun_keyed (task by id)": (calls) => calls.rerunKeyed(TaskRunRef.ofId(TASK_ID), { reason: "r", key: KEY }),
  }),
  start_workflow_in_caller: inBothTransactions({
    start: (calls) => calls.start(SampleFlow, 1),
    "start (graph)": (calls) => calls.start(SampleGraph, 1),
    start_keyed: (calls) => calls.startKeyed(SampleFlow, 1, { key: KEY }),
    "start_keyed (graph)": (calls) => calls.startKeyed(SampleGraph, 1, { key: KEY }),
  }),
  start_workflow_batch_in_caller: inBothTransactions({
    start_batch: (calls) => calls.startBatch(SampleFlow, [{ input: 1 }]),
    "start_batch (graph)": (calls) => calls.startBatch(SampleGraph, [{ input: 1 }]),
    start_batch_keyed: (calls) => calls.startBatchKeyed(SampleFlow, [{ input: 1, key: KEY }]),
    "start_batch_keyed (graph)": (calls) => calls.startBatchKeyed(SampleGraph, [{ input: 1, key: KEY }]),
  }),
  rerun_workflow_run_in_caller: inBothTransactions({
    "rerun.workflow (durable)": (calls) => calls.rerun(FLOW_RUN, REASON),
    "rerun_keyed (durable)": (calls) => calls.rerunKeyed(FLOW_RUN, { reason: "r", key: KEY }),
    "rerun.workflow (graph)": (calls) => calls.rerun(GRAPH_RUN, REASON),
    "rerun_keyed (graph)": (calls) => calls.rerunKeyed(GRAPH_RUN, { reason: "r", key: KEY }),
    "rerun.workflow (durable by id)": (calls) => calls.rerun(DurableRunRef.ofId(WORKFLOW_ID), REASON),
    "rerun_keyed (durable by id)": (calls) => calls.rerunKeyed(DurableRunRef.ofId(WORKFLOW_ID), { reason: "r", key: KEY }),
    "rerun.workflow (graph by id)": (calls) => calls.rerun(GraphRunRef.ofId(WORKFLOW_ID), REASON),
    "rerun_keyed (graph by id)": (calls) => calls.rerunKeyed(GraphRunRef.ofId(WORKFLOW_ID), { reason: "r", key: KEY }),
  }),
  signal_workflow_in_caller: inBothTransactions({ signal: (calls) => calls.signal(FLOW_RUN, SampleQuestion, { n: 1 }) }),
  signal_or_start_workflow_in_caller: inBothTransactions({
    signal_or_start: (calls) => calls.signalOrStart(SampleFlow, 1, SampleQuestion, { n: 1 }, { key: KEY }),
    "signal_or_start (graph)": (calls) => calls.signalOrStart(SampleGraph, 1, SampleSignal, { n: 1 }, { key: KEY }),
  }),
  repeat: {
    "app.repeat.send": repeatOf((app) => app.send(SampleTask, 1), "SEND", "task"),
    "app.repeat.send_batch": repeatOf((app) => app.sendBatch(SampleTask, [{ input: 1 }]), "SEND_BATCH", "task"),
    "app.repeat.start": repeatOf((app) => app.start(SampleFlow, 1), "START", "workflow"),
    "app.repeat.start_batch": repeatOf((app) => app.startBatch(SampleFlow, [{ input: 1 }]), "START_BATCH", "workflow"),
    "app.repeat.signal": repeatOf((app) => app.signal(FLOW_RUN, SampleQuestion, { n: 1 }), "SIGNAL", "workflow"),
    "app.repeat.signal_or_start": repeatOf(
      (app) => app.signalOrStart(SampleFlow, 1, SampleQuestion, { n: 1 }, { key: KEY }),
      "SIGNAL_OR_START",
      "workflow",
    ),
    "app.repeat.rerun_task": repeatOf((app) => app.rerun(TASK_RUN, REASON), "RERUN", "task"),
    "app.repeat.rerun_workflow": repeatOf((app) => app.rerun(FLOW_RUN, REASON), "RERUN", "workflow"),
    "app.repeat.keyed_send": repeatOf((app) => app.sendKeyed(SampleTask, 1, { key: KEY }), "SEND", "task", "KEYED"),
    "app.repeat.keyed_send_batch": repeatOf((app) => app.sendBatchKeyed(SampleTask, [{ input: 1, key: KEY }]), "SEND_BATCH", "task", "KEYED"),
    "app.repeat.keyed_start": repeatOf((app) => app.startKeyed(SampleFlow, 1, { key: KEY }), "START", "workflow", "KEYED"),
    "app.repeat.keyed_start_batch": repeatOf((app) => app.startBatchKeyed(SampleFlow, [{ input: 1, key: KEY }]), "START_BATCH", "workflow", "KEYED"),
    "app.repeat.keyed_signal": repeatOf((app) => app.signal(FLOW_RUN, SampleQuestion, { n: 1 }, { dedupKey: "d" }), "SIGNAL", "workflow", "KEYED"),
    "app.repeat.keyed_rerun_task": repeatOf((app) => app.rerunKeyed(TASK_RUN, { ...REASON, key: KEY }), "RERUN", "task", "KEYED"),
    "app.repeat.keyed_rerun_workflow": repeatOf((app) => app.rerunKeyed(FLOW_RUN, { ...REASON, key: KEY }), "RERUN", "workflow", "KEYED"),
  },
  read_task_state: { "app.state.task": (app) => app.state(TASK_RUN) },
  read_workflow_state: {
    "app.state.workflow": (app) => app.state(FLOW_RUN),
    "app.state.workflow (graph)": (app) => app.state(GRAPH_RUN),
  },
  read_workflow_definition: { "app.workflow_run": (app) => app.workflowRun(WORKFLOW_ID) },
  read_task_input: { "app.input": (app) => app.input(TASK_RUN) },
  read_workflow_input: { "app.input": (app) => app.input(FLOW_RUN) },
  read_task_published: { "app.published": (app) => app.published(TASK_RUN, PRICE) },
  read_workflow_published: { "app.published": (app) => app.published(FLOW_RUN, PRICE) },
  read_attempts: { "app.attempts": (app) => app.attempts(TASK_RUN) },
  read_steps: {
    "app.steps.durable": (app) => app.steps(FLOW_RUN, { pageSize: 5, after: CURSOR }),
    "app.steps.graph": (app) => app.steps(GRAPH_RUN, { pageSize: 5 }),
  },
  read_step: {
    "app.step.durable": (app) => app.step(FLOW_RUN, 1, SampleTask),
    "app.step.graph": (app) => app.step(GRAPH_RUN, "node", SampleFlow),
    "app.step.graph (graph)": (app) => app.step(GRAPH_RUN, "node", SampleGraph),
  },
  read_run_end_hooks: { "app.end_hooks.run": (app) => app.endHooks(FLOW_RUN) },
  read_step_end_hooks: {
    "app.end_hooks.durable_step": (app) => app.endHooks(FLOW_RUN, { step: 1 }),
    "app.end_hooks.graph_node": (app) => app.endHooks(GRAPH_RUN, { node: "node" }),
  },
  read_history: { "app.history": (app) => app.history(FLOW_RUN, { pageSize: 5 }) },
  wait_task_run: { "app.wait.task": (app) => app.wait(TASK_RUN, { maxWait: WAIT }) },
  wait_workflow_run: {
    "app.wait.durable": (app) => app.wait(FLOW_RUN, { maxWait: WAIT }),
    "app.wait.graph": (app) => app.wait(GRAPH_RUN, { maxWait: WAIT }),
  },
  wait_change: {
    "app.wait_change": (app) => app.waitChange(FLOW_RUN, { maxWait: WAIT }),
    "app.wait_change (graph)": (app) => app.waitChange(GRAPH_RUN, { maxWait: WAIT }),
  },
  wait_change_after: {
    "app.wait_change.after_token": (app) => app.waitChange(FLOW_RUN, { after: TOKEN, maxWait: WAIT }),
    "app.wait_change.after_token (graph)": (app) => app.waitChange(GRAPH_RUN, { after: TOKEN, maxWait: WAIT }),
  },
  wait_task_published: { "app.wait_published": (app) => app.waitPublished(TASK_RUN, PRICE, { maxWait: WAIT }) },
  wait_task_published_after: {
    "app.wait_published.after_token": (app) => app.waitPublished(TASK_RUN, PRICE, { after: TOKEN, maxWait: WAIT }),
  },
  wait_workflow_published: { "app.wait_published": (app) => app.waitPublished(FLOW_RUN, PRICE, { maxWait: WAIT }) },
  wait_workflow_published_after: {
    "app.wait_published.after_token": (app) => app.waitPublished(FLOW_RUN, PRICE, { after: TOKEN, maxWait: WAIT }),
  },
  wait_reply: { "app.wait_reply": waitForReply },
  wait_output: { "app.wait_output": (app) => app.waitOutput(TASK_RUN, { maxWait: WAIT }) },
  cancel_task_run: {
    "app.cancel.task": (app) => app.cancel(TASK_RUN, { scope: "STOP_IF_RUNNING", reason: "r" }),
  },
  cancel_workflow_run: { "app.cancel.workflow": (app) => app.cancel(FLOW_RUN, STOP) },
  pause_workflow_run: { "app.pause": (app) => app.pause(FLOW_RUN, REASON) },
  resume_workflow_run: { "app.resume": (app) => app.resume(FLOW_RUN, REASON) },
  unblock_workflow_run: {
    "app.unblock": (app) => app.unblock(FLOW_RUN, { quarantine: makeQuarantineIdFromParts(1), reason: "r" }),
  },
  fail_workflow_run: { "app.fail": (app) => app.fail(FLOW_RUN, STOP) },
  request_workflow_end: { "app.request_end": (app) => app.requestEnd(FLOW_RUN, { window: WAIT, reason: "r" }) },
  move_workflow_to_version: {
    "app.move_to_version": (app) => app.moveToVersion(FLOW_RUN, { version: 2, reason: "r" }),
  },
  create_schedule: { "schedules.create": (app) => app.schedules.create(SCHEDULE) },
  change_schedule: { "schedules.change": (app) => app.schedules.change(SCHEDULE) },
  remove_schedule: { "schedules.remove": (app) => app.schedules.remove("sample_schedule", REASON) },
  pause_schedule: { "schedules.pause": (app) => app.schedules.pause("sample_schedule", REASON) },
  resume_schedule: { "schedules.resume": (app) => app.schedules.resume("sample_schedule", REASON) },
  fire_schedule: { "schedules.fire": (app) => app.schedules.fire("sample_schedule", { fireTime: NOW, reason: "r" }) },
  read_schedule_state: { "schedules.state": (app) => app.schedules.state("sample_schedule") },
  list_schedule_fires: { "schedules.fires": (app) => app.schedules.fires("sample_schedule", { pageSize: 5 }) },
  read_queue_state: { "queues.state": (app) => app.queues.state("sample_queue") },
  pause_queue: { "queues.pause": (app) => app.queues.pause("sample_queue", REASON) },
  resume_queue: { "queues.resume": (app) => app.queues.resume("sample_queue", REASON) },
  read_task_placement: { "tasks.state": (app) => app.tasks.state("sample_task") },
  run_task_alone: { "tasks.run_alone": (app) => app.tasks.runAlone("sample_task", REASON) },
  share_task_again: { "tasks.share_again": (app) => app.tasks.shareAgain("sample_task", REASON) },
  set_max_open: { "limits.set_max_open": (app) => app.limits.setMaxOpen("sample_limit", { maxOpen: 3, reason: "r" }) },
  read_limit_state: { "limits.state": (app) => app.limits.state("sample_limit") },
  list_limit_runs: { "limits.list_runs": (app) => app.limits.listRuns("sample_limit", { pageSize: 5 }) },
  register_feed_reader: {
    "feed.register": (app) => app.feed.register("sample_reader", { start: "NOW", maxLag: Duration.minutes(5) }),
  },
  unregister_feed_reader: { "feed.unregister": (app) => app.feed.unregister("sample_reader") },
  read_feed: { "feed.acknowledge_and_read": (app) => app.feed.acknowledgeAndRead("sample_reader", { acknowledgeTo: POSITION, maxWait: WAIT }) },
  read_feed_position: { "feed.current_position": (app) => app.feed.currentPosition() },
  list_runs: { "ops.list_runs": (app) => app.ops.listRuns(RunFilter.openTaskRuns(), { pageSize: 5 }) },
  read_health: { "ops.health": (app) => app.ops.health() },
  drain_worker: { "ops.drain_worker": (app) => app.ops.drainWorker(makeWorkerId(1), REASON) },
  read_registered_workflow: { "ops.registered_workflow": (app) => app.ops.registeredWorkflow("sample_flow") },
  read_database_time: { "ops.database_time": (app) => app.ops.databaseTime() },
  replay_test: { "ops.replay_test": (app) => app.ops.replayTest({ maxRuns: 5 }) },
  check_live: { "ops.check_live": (app) => app.ops.checkLive() },
  install_outbox: { "ops.install_outbox": (app) => app.ops.installOutbox("sample_app_database") },
};
