// Negative cases of the full surface ported from v9 (NEG 55 to 118): one per rule that a TypeScript type carries.
// Each `@ts-expect-error` line is followed by exactly one line that tsc refuses; a case that stops failing is itself
// an error (TS2578). `NEG n:` keeps its v9 number. Compiled, not run.

import {
  AllOf,
  ChangeOf,
  defineDatabaseStepTask,
  defineGraph,
  Definitions,
  Duration,
  EndHook,
  EndRequest,
  h,
  implement,
  ok,
  Once,
  Retention,
  RunDeadline,
  RunFilter,
  Schedule,
  SchedulePattern,
  TaskRunRef,
  TestRuntime,
  type CallerConnection,
  type ChangeToken,
  type CheckProblemCode,
  type DeployError,
  type Perennial,
  type InvalidCall,
  type NewSegment,
  type SharedThreadProcesses,
  type StateChangeCause,
  type Telemetry,
  type TaskRunEndedEvent,
  type Worker,
  type WorkflowContext,
  type WorkflowRunEndedEvent,
  type WorkflowRunQuarantinedEvent,
  type RunRefOf,
} from "perennial-engine";

import {
  Approval,
  auditOrderEnd,
  batch,
  batchInput,
  charge,
  notify,
  onOrderEnd,
  order,
  orderInput,
  Ping,
  receipt,
  refund,
  summarize,
  summary,
  type OrderInput,
} from "./fixtures";
import { DEFINITIONS } from "./definitions";

const ORDER: OrderInput = { orderId: "o-1", tenantId: "t-1", amountCents: 1 };
type ChargeRef = RunRefOf<typeof charge>;
type OrderRef = RunRefOf<typeof order>;

// ---------------------------------------------------------------------------------------------------------------------
// Definitions
// ---------------------------------------------------------------------------------------------------------------------

export const neg55 = defineGraph({
  name: "neg55",
  version: 1,
  input: batchInput,
  output: summary,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  // @ts-expect-error NEG 55: a graph's signals take no reply.
  signals: [Approval],
});

export const neg56 = implement(batch, {
  checkInputs: [{ tenantId: "t", orderIds: [] }],
  build(g) {
    // @ts-expect-error NEG 56: a graph signal wait takes only a signal with no reply.
    const approval = g.signalWait("approval", Approval, { until: Duration.hours(1) });
    // @ts-expect-error NEG 57: the end request is not a signal definition, so no graph signal wait takes it.
    const ended = g.signalWait("end", EndRequest, { until: Duration.hours(1) });
    void [approval, ended];
    const total = g.task("s", summarize, { outcomes: [] });
    return g.end({ output: total, completesWhen: AllOf([total]) });
  },
});

export const neg58 = defineGraph({
  name: "neg58",
  version: 1,
  input: batchInput,
  output: summary,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  // @ts-expect-error NEG 58: a workflow end hook takes the run end of its own workflow.
  endHooks: [EndHook.workflow(auditOrderEnd)],
});

// @ts-expect-error NEG 59: a database step task takes no standalone retention (it keeps the retention of its workflow run).
export const neg59 = defineDatabaseStepTask({ name: "neg59", input: orderInput, output: receipt, timeout: Duration.seconds(1), retention: Retention.days(1) });

// @ts-expect-error NEG 61: shared thread processes declare their seats per process.
export const neg61: SharedThreadProcesses = { count: 1, maxDrainTime: Duration.seconds(1) };

// @ts-expect-error NEG 62: the log format is a closed choice.
export const neg62: Telemetry = { logs: "XML" };

export function neg63(event: TaskRunEndedEvent): string {
  if (event.ended.end === "COMPLETED") {
    // @ts-expect-error NEG 63: a completed end has no cause (an end's cause belongs to its end kind).
    return event.ended.cause;
  }
  if (event.ended.end === "FAILED") {
    // @ts-expect-error NEG 97: a task run ended event never carries a workflow failure cause.
    if (event.ended.cause === "END_JOIN_NOT_MET") return "bad";
  }
  return "";
}

export function neg104(event: TaskRunEndedEvent): string {
  if (event.ended.end === "FAILED" && typeof event.ended.cause !== "string") {
    // @ts-expect-error NEG 104: a declared error in a feed or history event has its code only, never its `data`.
    return event.ended.cause.data;
  }
  return "";
}

export function neg105(event: WorkflowRunQuarantinedEvent): string {
  // @ts-expect-error NEG 105: a quarantined event has no `detail` (read the run's `Quarantine`).
  return event.detail;
}

// @ts-expect-error NEG 64: only `ctx.newSegment(...)` makes the new segment return value.
export const neg64: NewSegment = { kind: "NEW_SEGMENT" };

export const neg66 = implement(refund, async (ctx) => {
  // @ts-expect-error NEG 66: a step end hook takes the step end of that step's task, not a run end.
  await ctx.runStep(charge, ORDER, { endHooks: [EndHook.task(onOrderEnd, { startWithin: Duration.hours(1) })] });
  return ok({ chargeId: "c" });
});

// ---------------------------------------------------------------------------------------------------------------------
// Inside a durable function
// ---------------------------------------------------------------------------------------------------------------------

export async function insideWorkflow(ctx: WorkflowContext, workflow: OrderRef): Promise<void> {
  const sentPing = await ctx.signal(workflow, Ping, { at: 1 });
  if (sentPing.kind === "SIGNALED") {
    // @ts-expect-error NEG 67: a signal with no reply type has no reply to wait for.
    void ChangeOf.reply(sentPing.sent);
  }
  // @ts-expect-error NEG 68: `waitAll` takes only pending steps and children, not arrivals.
  void (await ctx.waitAll([Approval.arrival()]));
  const pending = await ctx.startStep(charge, ORDER);
  const nine = [pending, pending, pending, pending, pending, pending, pending, pending, pending] as const;
  // @ts-expect-error NEG 69: `waitAll` takes at most 8 members (the arity bound).
  void (await ctx.waitAll(nine));
  // @ts-expect-error NEG 70: `stopSteps` takes only pending steps and children.
  await ctx.stopSteps([EndRequest.arrival()]);
  // @ts-expect-error NEG 71: a recorded value has the type of its schema.
  void (await ctx.record(h.int(), () => "text"));
  // @ts-expect-error NEG 72: a database step runs a database step task, not a queued task.
  void (await ctx.runDatabaseStep(charge, ORDER));
  // @ts-expect-error NEG 73: a new segment takes this workflow's input.
  void ctx.newSegment(refund, { batchId: "b" });
  // @ts-expect-error NEG 91: `newSegment` accepts only a durable function, never a graph.
  void ctx.newSegment(batch, { tenantId: "t", orderIds: [] });
  const sos = await ctx.signalOrStart(order, ORDER, Ping, { at: 1 }, { key: Once("k", { keep: Duration.days(1) }) });
  if (sos.kind === "NOT_SIGNALED_OR_STARTED") {
    switch (sos.reason.kind) {
      // @ts-expect-error NEG 98: recorded `ctx.signalOrStart` never answers a passing fault (`TRANSIENT_ERROR`).
      case "TRANSIENT_ERROR":
        break;
      default:
        break;
    }
  }
}

// @ts-expect-error NEG 74: a database step task body takes the caller's transaction, not an attempt.
export const neg74 = implement(defineDatabaseStepTask({ name: "neg74", input: orderInput, output: receipt, timeout: Duration.seconds(1) }), async (attempt: { readonly operationKey: string }) => ok({ chargeId: attempt.operationKey }));

// @ts-expect-error NEG 92: a workflow end hook takes no hook deadline.
export const neg92 = EndHook.workflow(auditOrderEnd, { deadline: Duration.hours(1) });

export const neg93 = Schedule({
  name: "neg93",
  target: batch,
  input: { tenantId: "t", orderIds: [] },
  pattern: SchedulePattern.daily({ hour: 1, minute: 0 }),
  timezone: "UTC",
  catchUp: 1,
  retention: Retention.days(7),
  // @ts-expect-error NEG 93: a workflow schedule takes no task priority.
  priority: 5,
});

// @ts-expect-error NEG 94: `RunFilter.taskRuns` does not allow completed task run filters.
export const neg94 = RunFilter.openTaskRuns({ states: ["ENDED"] });

// ---------------------------------------------------------------------------------------------------------------------
// App calls and sub-surfaces
// ---------------------------------------------------------------------------------------------------------------------

export async function appCalls(app: Perennial, task: ChargeRef, workflow: OrderRef, conn: CallerConnection): Promise<void> {
  // @ts-expect-error NEG 75: every batch item has the task's input type.
  void (await app.sendBatch(notify, [{ input: { batchId: "b" } }]));
  // @ts-expect-error NEG 76: the children of a run are listed only for a workflow run.
  void RunFilter.childrenOf(task);
  // @ts-expect-error NEG 77: a fire by hand names its fire time.
  void (await app.schedules.fire("s", { reason: "r" }));
  // @ts-expect-error NEG 78: a change of a run limit gives its reason.
  void (await app.limits.setMaxOpen("l", { maxOpen: 2 }));
  // @ts-expect-error NEG 79: a feed reader starts at `"NOW"`, `"OLDEST"` or a feed position.
  void (await app.feed.register("r", { start: "YESTERDAY", maxLag: Duration.days(1) }));
  // @ts-expect-error NEG 80: the web UI states whether it allows commands.
  void app.ops.webUi({});
  // @ts-expect-error NEG 81: an unblock names the current quarantine.
  void (await app.unblock(workflow, { reason: "r" }));
  // @ts-expect-error NEG 82: a version is a number.
  void (await app.moveToVersion(workflow, { version: "2", reason: "r" }));
  // @ts-expect-error NEG 83: live output belongs to a task run.
  void (await app.waitOutput(workflow, { maxWait: Duration.seconds(1) }));
  // @ts-expect-error NEG 84: attempts belong to a task run.
  void (await app.attempts(workflow));
  // @ts-expect-error NEG 85: history belongs to a workflow run.
  void (await app.history(task, { pageSize: 10 }));
  // @ts-expect-error NEG 86: a signal-or-start needs a key.
  void (await app.signalOrStart(order, ORDER, Ping, { at: 1 }, { dedupKey: "d" }));
  const deduped = await app.signalOrStart(order, ORDER, Ping, { at: 1 }, { key: Once("k", { keep: Duration.days(1) }), dedupKey: "d" });
  // @ts-expect-error NEG 119: with a dedup key the same call again repairs a lost signal-or-start, never a repeat.
  if (deduped.kind === "MAYBE_SIGNALED_OR_STARTED") void (await app.repeat(deduped));
  const plain = await app.signalOrStart(order, ORDER, Ping, { at: 1 }, { key: Once("k", { keep: Duration.days(1) }) });
  if (plain.kind === "MAYBE_SIGNALED_OR_STARTED") void (await app.repeat(plain));
  void (await app.inTransaction(conn, async (tx) => {
    // @ts-expect-error NEG 87: a caller transaction signal has the signal's payload type.
    await tx.afterCommit.signal(workflow, Approval, { approved: "yes" });
  }));
  const ended = await app.wait(TaskRunRef.ofId(task.id), { maxWait: Duration.seconds(1) });
  switch (ended.kind) {
    // @ts-expect-error NEG 88: a run read by its id alone answers encoded errors, never a typed declared error.
    case "DECLINED":
      break;
    default:
      break;
  }
  const keyedRerun = await app.rerunKeyed(task, { reason: "r", key: Once("k", { keep: Duration.days(1) }) });
  if (keyedRerun.kind === "NOT_RERUN") {
    switch (keyedRerun.reason.kind) {
      // @ts-expect-error NEG 89: only a workflow run rerun answers RERUN_SOURCE_IS_CHILD.
      case "RERUN_SOURCE_IS_CHILD":
        break;
      default:
        break;
    }
  }
  const outbox = await app.inTransaction(conn, { database: "billing" }, async (tx) => {
    const outboxSend = await tx.afterCommit.send(notify, ORDER);
    switch (outboxSend.kind) {
      // @ts-expect-error NEG 95: every call on a separate `AppDatabase` outbox transaction is held, never written on commit.
      case "SENT_ON_COMMIT":
        return "written";
      default:
        return "held";
    }
  });
  void outbox;
  const unkeyed = await app.inTransaction(conn, async (tx) => {
    const unkeyedTxStart = await tx.now.start(order, ORDER);
    // @ts-expect-error NEG 96: a start in a caller transaction makes a run only if it commits: `STARTED_ON_COMMIT`, never `STARTED`.
    return unkeyedTxStart.kind === "STARTED";
  });
  void unkeyed;
  const taskStep = await app.step(workflow, 1, charge);
  if (taskStep.kind === "FOUND" && taskStep.value.outcome !== undefined && taskStep.value.outcome.kind === "NOT_COMPLETED") {
    switch (taskStep.value.outcome.reason.kind) {
      // @ts-expect-error NEG 99: a task step outcome never includes END_JOIN_NOT_MET.
      case "END_JOIN_NOT_MET":
        break;
      default:
        break;
    }
  }
  const taskWait = await app.wait(task, { maxWait: Duration.seconds(1) });
  if (taskWait.kind === "STILL_OPEN") {
    // @ts-expect-error NEG 100: a task wait that is still open carries TaskRunStateCode, never QUARANTINED.
    if (taskWait.state === "QUARANTINED") void taskWait;
  }
  // @ts-expect-error NEG 101: unkeyed `tx.now.sendBatch` rejects keyed items (use `tx.afterCommit.sendBatchKeyed`).
  void (await app.inTransaction(conn, (tx) => tx.now.sendBatch(notify, [{ input: ORDER, key: Once("k", { keep: Duration.days(1) }) }])));
  // @ts-expect-error NEG 102: a task run has no state wait; `ChangeOf.state` takes a workflow run.
  void ChangeOf.state(task);
  // @ts-expect-error NEG 103: a task run has no state wait; `app.waitChange` takes a workflow run.
  void (await app.waitChange(task, { maxWait: Duration.seconds(1) }));
}

export async function runtime(url: string): Promise<void> {
  const created = await TestRuntime.create(DEFINITIONS, { url });
  if (created.kind === "OK") {
    // @ts-expect-error NEG 90: a stand-in body returns the task's output type.
    created.value.withBody(charge, async () => ok({ refundId: "r" }));
  }
}

export function neg106(event: WorkflowRunEndedEvent): string {
  if (event.ended.end === "FAILED") {
    const cause = event.ended.cause;
    if (typeof cause === "string" && cause !== "FAILED_BY_OPERATOR" && cause !== "FAILED_BY_RUN" && cause !== "END_JOIN_NOT_MET") {
      // @ts-expect-error NEG 106: a workflow run failed with a built-in code is a `BuiltInCode`, never a `CancelCause`.
      const cancelled: "CANCELLED_BY_OPERATOR" = cause;
      return cancelled;
    }
  }
  return "";
}

export function neg107(refused: DeployError): boolean {
  // @ts-expect-error NEG 107: a run limit key refusal is an `InvalidCall` code, never a `DeployError` code.
  return refused.code === "RUN_LIMIT_HAS_NO_KEY_FIELD";
}

export async function neg108(app: Perennial): Promise<void> {
  // @ts-expect-error NEG 108: the key for the runs made outside any run is `{ kind: "CREATED_BY_NO_RUN" }`, never a text.
  await app.limits.listRuns("per_creator", { key: { kind: "NO_RUN" }, pageSize: 1 });
}

export function neg109(): StateChangeCause {
  // @ts-expect-error NEG 109: the lift names its source (`..._BY_OPERATOR_CANCEL`, `..._BY_RUN_CANCEL`); no cause without a source exists.
  return "QUARANTINE_LIFTED_BY_CANCEL";
}

export async function neg110(app: Perennial, connection: CallerConnection): Promise<string> {
  const outcome = await app.inTransaction(connection, async (tx): Promise<string> => {
    const result = await tx.now.send(notify, ORDER);
    if (result.kind === "SENT_ON_COMMIT") return "";
    switch (result.reason.kind) {
      case "CALLER_TRANSACTION_FAILED":
        return result.reason.cause === "TRANSACTION_ALREADY_ABORTED" ? "aborted before this call" : result.reason.cause;
      // @ts-expect-error NEG 110: a fault on the caller connection is a `CALLER_TRANSACTION_FAILED` cause, never a `TRANSIENT_ERROR` of the call.
      case "TRANSIENT_ERROR":
        return "";
      default:
        return result.reason.kind;
    }
  });
  return outcome.kind;
}

export function neg111(refused: InvalidCall): boolean {
  // @ts-expect-error NEG 111: an unreadable connection setting is a `DeployError` code, never an `InvalidCall` code.
  return refused.code === "DATABASE_CONNECTION_SETTINGS_UNREADABLE";
}

export function neg112(): CheckProblemCode {
  // @ts-expect-error NEG 112: the settings cause is a refusal code of a call; the live check has no such code.
  return "DATABASE_CONNECTION_SETTINGS_UNREADABLE";
}

export async function neg113(app: Perennial): Promise<string> {
  const result = await app.signalOrStart(order, ORDER, Ping, { at: 1 }, { key: Once("k", { keep: Duration.days(1) }), dedupKey: "d" });
  if (result.kind !== "NOT_SIGNALED_OR_STARTED") return result.kind;
  switch (result.reason.kind) {
    case "KEY_RUN_ENDING":
    case "KEY_RUN_ENDED_INSIDE_WINDOW":
    case "RUN_LIMIT_FULL":
    case "SIGNAL_BUFFER_FULL":
    case "SIGNAL_DEDUP_KEY_CONFLICT":
    case "INVALID_CALL":
    case "DEPLOY_ERROR":
    case "TRANSIENT_ERROR":
      return result.reason.kind;
    default:
      // @ts-expect-error NEG 113: `signalOrStart` can answer `KEY_RUN_ENDED_KEY_KEPT_FOREVER` (a switch that does not name it is not exhaustive).
      result.reason satisfies never;
      return "";
  }
}

export async function neg114(app: Perennial): Promise<Date | undefined> {
  const result = await app.signalOrStart(order, ORDER, Ping, { at: 1 }, { key: Once("k", { keep: Duration.days(1) }), dedupKey: "d" });
  if (result.kind === "NOT_SIGNALED_OR_STARTED" && result.reason.kind === "KEY_RUN_ENDED_KEY_KEPT_FOREVER") {
    // @ts-expect-error NEG 114: a key kept forever has no window end.
    return result.reason.windowEndsAt;
  }
  return undefined;
}

export async function neg115(app: Perennial, workflow: OrderRef): Promise<string> {
  const change = await app.waitChange(workflow, { maxWait: Duration.seconds(1) });
  if (change.kind !== "NOT_READ") return "";
  switch (change.reason.kind) {
    // @ts-expect-error NEG 115: a wait with no token never answers `TOKEN_OF_ANOTHER_RUN`.
    case "TOKEN_OF_ANOTHER_RUN":
      return "token";
    default:
      return "";
  }
}

export async function neg116(app: Perennial, workflow: OrderRef): Promise<string> {
  const hooks = await app.endHooks(workflow);
  if (hooks.kind !== "NOT_READ") return "";
  switch (hooks.reason.kind) {
    // @ts-expect-error NEG 116: a read of the end hooks of a run never answers `STEP_NOT_IN_GRAPH`.
    case "STEP_NOT_IN_GRAPH":
      return "step";
    default:
      return "";
  }
}

export async function neg117(app: Perennial, workflow: OrderRef, token: ChangeToken): Promise<string> {
  const change = await app.waitChange(workflow, { after: token, maxWait: Duration.seconds(1) });
  if (change.kind !== "NOT_READ") return change.kind;
  switch (change.reason.kind) {
    case "RUN_NOT_FOUND":
    case "RUN_DROPPED_BY_RETENTION":
    case "RUN_DROPPED_OUTSIDE_RETENTION":
    case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
    case "RUN_OF_ANOTHER_DEFINITION":
    case "INVALID_CALL":
    case "DEPLOY_ERROR":
    case "TRANSIENT_ERROR":
      return change.reason.kind;
    default:
      // @ts-expect-error NEG 117: a wait after a token can answer `TOKEN_OF_ANOTHER_RUN` (a switch that does not name it is not exhaustive).
      change.reason satisfies never;
      return "";
  }
}

export async function neg118(app: Perennial, workflow: OrderRef): Promise<string> {
  const hooks = await app.endHooks(workflow, { step: 2 });
  if (hooks.kind !== "NOT_READ") return hooks.kind;
  switch (hooks.reason.kind) {
    case "RUN_NOT_FOUND":
    case "RUN_DROPPED_BY_RETENTION":
    case "RUN_DROPPED_OUTSIDE_RETENTION":
    case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
    case "RUN_OF_ANOTHER_DEFINITION":
    case "INVALID_CALL":
    case "DEPLOY_ERROR":
    case "TRANSIENT_ERROR":
      return hooks.reason.kind;
    default:
      // @ts-expect-error NEG 118: a read of the end hooks of one step can answer `STEP_NOT_RECORDED_YET` (a switch that does not name it is not exhaustive).
      hooks.reason satisfies never;
      return "";
  }
}

export function neg119(schedule: Schedule): Definitions {
  // @ts-expect-error NEG 119: a list of schedules has no owner; a `ScheduleSet` names one.
  return Definitions({ schedules: [schedule] });
}

// @ts-expect-error NEG 120: the settings of the database are not an option of one worker.
export const neg120: Worker = { name: "neg120", cluster: {} };
