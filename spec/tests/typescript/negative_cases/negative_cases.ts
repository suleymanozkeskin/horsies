// Negative cases ported from v9 (NEG 1 to 54): one per rule that a TypeScript type of the surface carries. Each
// `@ts-expect-error` line is followed by exactly one line that tsc refuses; a case that stops failing is itself an
// error (TS2578, unused directive). `NEG n:` names the rule and keeps its v9 number. Compiled, not run.

import {
  AllOf,
  defineDurableFunction,
  defineGraph,
  defineTask,
  Duration,
  EndHook,
  EndRequest,
  err,
  h,
  Perennial,
  implement,
  ok,
  Once,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  RunLimit,
  Schedule,
  SchedulePattern,
  TestRuntime,
  type Attempt,
  type CallerConnection,
  type Cluster,
  type EndRunCancelled,
  type InvalidCall,
  type Reason,
  type Schema,
  type SharedAsyncProcesses,
  type TaskRunId,
  type WorkflowContext,
  type WorkflowPolicy,
  type Database,
  type RunRefOf,
} from "perennial-engine";

import {
  Approval,
  batch,
  batchInput,
  charge,
  Declined,
  notify,
  order,
  orderInput,
  PER_TENANT,
  Ping,
  PROGRESS,
  receipt,
  STAGE,
  summarize,
  summary,
  Unrelated,
  type OrderInput,
} from "./fixtures";
import { DEFINITIONS } from "./definitions";

const ORDER: OrderInput = { orderId: "o-1", tenantId: "t-1", amountCents: 1 };
declare function refused(refusal: Reason): string;
type ChargeRef = RunRefOf<typeof charge>;
type OrderRef = RunRefOf<typeof order>;

// ---------------------------------------------------------------------------------------------------------------------
// Definitions
// ---------------------------------------------------------------------------------------------------------------------

export const neg1 = defineTask({
  name: "neg1",
  input: orderInput,
  output: receipt,
  errors: [Declined],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(1),
  // @ts-expect-error NEG 1: a retry policy names only declared errors of the task.
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: [Unrelated] }),
});

// @ts-expect-error NEG 2: a body returns only declared errors.
export const neg2 = implement(charge, async () => err(Unrelated({ n: 1 })));

// @ts-expect-error NEG 3: a body returns the declared output type.
export const neg3 = implement(charge, async () => ok({ refundId: "r" }));

export const neg7 = defineTask({
  name: "neg7",
  input: orderInput,
  output: receipt,
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(1),
  // @ts-expect-error NEG 7: the key field of a run limit is a field of the definition's input.
  runLimit: PER_TENANT.perKey({ field: "batchId" }),
});

export const neg8 = defineDurableFunction({
  name: "neg8",
  version: 1,
  input: batchInput,
  output: receipt,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  // @ts-expect-error NEG 8: an end hook task takes the RunEndHookInput of its own workflow.
  endHooks: [EndHook.task(notify, { startWithin: Duration.hours(1) })],
});

export const neg9 = implement(batch, {
  // @ts-expect-error NEG 9: a graph's check inputs have the graph's input type.
  checkInputs: [{ orderId: "o-1" }],
  build: (g) => {
    const s = g.task("s", summarize, { outcomes: [] });

    return g.end({ output: s, completesWhen: AllOf([s]) });
  },
});

export const neg22 = defineTask({
  name: "neg22",
  input: orderInput,
  output: receipt,
  execution: "SHARED_ASYNC",
  // @ts-expect-error NEG 22: a length is a Duration, not a number.
  timeout: 30,
});

// @ts-expect-error NEG 23: `whenFull` is a closed choice.
export const neg23 = RunLimit("neg23", { initialMaxOpen: 1, whenFull: "QUEUE" });

// @ts-expect-error NEG 24: an idempotency key declares its window (or uses Once.forever).
export const neg24 = Once("k", {});

// @ts-expect-error NEG 24b: queue cap is a Cap, never a bare number.
export const neg24b = Queue("bad", { priority: 1, cap: 10 });

// @ts-expect-error NEG 24c: cluster cap is a Cap, never a bare number.
export const neg24c: Cluster = { clusterCap: 500 };

// @ts-expect-error NEG 26: a durable function declares its deadline (`RunDeadline.NO_DEADLINE`: none).
export const neg26 = defineDurableFunction({ name: "neg26", version: 1, input: orderInput, output: receipt, execution: "SHARED_ASYNC" });

export const neg31 = defineGraph({
  name: "neg31",
  version: 1,
  input: batchInput,
  output: summary,
  // @ts-expect-error NEG 31: a graph declares no errors.
  errors: [Declined],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
});

export const neg36 = Schedule({
  name: "neg36",
  target: batch,
  // @ts-expect-error NEG 36: a schedule's input has the target's input type.
  input: ORDER,
  pattern: SchedulePattern.daily({ hour: 1, minute: 0 }),
  timezone: "UTC",
  catchUp: 1,
  retention: Retention.days(7),
});

// @ts-expect-error NEG 39: a schema matches its record.
export const neg39: Schema<OrderInput & { readonly note: string }> = h.object({ orderId: h.string() });

// @ts-expect-error NEG 40: an error value holds its declared data.
export const neg40 = Declined({});

export const neg43 = defineTask({
  name: "neg43",
  input: orderInput,
  output: receipt,
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(1),
  // @ts-expect-error NEG 43: the queue of a definition is a declared queue, not a text.
  queue: "orders",
});

// @ts-expect-error NEG 51: an exponential retry declares its jitter.
export const neg51 = Retry.exponential({ maxAttempts: 2, base: Duration.seconds(1), maxDelay: Duration.seconds(5), on: [] });

export const negCodeThatNothingWrites = Retry.fixed({
  maxAttempts: 2,
  delay: Duration.seconds(1),
  // @ts-expect-error NEG removed code: a retry policy names only codes that Perennial writes.
  on: ["WORKER_CRASHED"],
});

// ---------------------------------------------------------------------------------------------------------------------
// Configuration: only the values that a user must decide are required
// ---------------------------------------------------------------------------------------------------------------------

// @ts-expect-error NEG 47: a workflow policy declares the wake-up crash limit (no built-in number).
export const neg47: WorkflowPolicy = { linger: Duration.seconds(2) };

// @ts-expect-error NEG 48: shared processes declare their maximum drain time.
export const neg48: SharedAsyncProcesses = { count: 1, seatsPerProcess: 1 };

// @ts-expect-error NEG 49: the database declares its url.
export const neg49: Database = { poolSize: 5 };

// ---------------------------------------------------------------------------------------------------------------------
// App calls and results
// ---------------------------------------------------------------------------------------------------------------------

export async function appCalls(
  app: Perennial,
  task: ChargeRef,
  run: OrderRef,
  taskId: TaskRunId,
  connection: CallerConnection,
): Promise<void> {
  // @ts-expect-error NEG 4: a send takes the task's input type.
  void (await app.send(charge, { orderId: "o-1" }));
  // @ts-expect-error NEG 10: the end request is not a signal definition.
  void (await app.signal(run, EndRequest, {}));
  const ping = await app.signal(run, Ping, { at: 1 });
  if (ping.kind === "SIGNALED") {
    // @ts-expect-error NEG 13: a signal with no reply type has no reply to wait for.
    void (await app.waitReply(ping.sent, { maxWait: Duration.seconds(1) }));
  }
  // @ts-expect-error NEG 28: an end request goes to a durable run, never to a task run.
  void (await app.requestEnd(task, { window: Duration.minutes(1), reason: "r" }));
  // @ts-expect-error NEG 29: a cancel of a workflow run names what happens to running steps, not a task scope.
  void (await app.cancel(run, { scope: "STOP_IF_RUNNING", reason: "r" }));
  // @ts-expect-error NEG 37: a command gives its reason.
  void (await app.cancel(task, { scope: "STOP_IF_RUNNING" }));
  // @ts-expect-error NEG 32: a task run id is not a workflow run id.
  void order.ref(taskId);
  const state = await app.state(task);
  if (state.kind === "FOUND") {
    // @ts-expect-error NEG 30: a task run state has no allowed workflow commands.
    void state.value.allowedCommands;
  }
  const sent = await app.send(notify, ORDER);
  if (sent.kind === "SENT") {
    // @ts-expect-error NEG 34: only a lost reply is repeated.
    void (await app.repeat(sent));
  }
  const inline = await app.inTransaction(connection, async (tx) => {
    const written = await tx.now.send(notify, ORDER);
    if (written.kind === "SENT_ON_COMMIT") {
      // @ts-expect-error NEG 35: only a held call has a call answer.
      void (await app.heldAnswer(written));
    }
  });
  void inline;
  const deferred = await app.inTransaction(connection, async (tx) => {
    const held = await tx.afterCommit.startKeyed(order, ORDER, { key: Once("k", { keep: Duration.days(1) }) });
    if (held.kind === "START_HELD") {
      // @ts-expect-error NEG 54: a held start does not know if its key named an earlier run; `heldAnswer` knows.
      void (held.kind === "ALREADY_STARTED");
    }
  });
  void deferred;
  const read = await app.published(task, PROGRESS);
  // @ts-expect-error NEG 50: a value is read only after the result is narrowed to PUBLISHED.
  void read.value;
}

export async function unkeyedSend(app: Perennial): Promise<void> {
  const r = await app.send(notify, ORDER);
  switch (r.kind) {
    // @ts-expect-error NEG 5: a send with no key never answers KEY_CONFLICT.
    case "KEY_CONFLICT":
      break;
    default:
      break;
  }
}

export async function keyedSend(app: Perennial): Promise<string> {
  const r = await app.sendKeyed(notify, ORDER, { key: Once("k", { keep: Duration.days(1) }) });
  switch (r.kind) {
    case "SENT":
    case "NOT_SENT":
    case "MAYBE_KEYED_SENT":
      return r.kind;
    default:
      // @ts-expect-error NEG 6: a send with a key must handle KEY_CONFLICT.
      r satisfies never;
      return "";
  }
}

export async function taskWait(app: Perennial, task: ChargeRef): Promise<void> {
  const r = await app.wait(task, { maxWait: Duration.seconds(1) });
  switch (r.kind) {
    case "NOT_COMPLETED":
      switch (r.reason.kind) {
        // @ts-expect-error NEG 27: a task run never ends END_JOIN_NOT_MET.
        case "END_JOIN_NOT_MET":
          break;
        default:
          break;
      }
      break;
    // @ts-expect-error NEG 42: a programmer defect is never a result kind.
    case "APP_CALL_INSIDE_WORKER_CHILD_PROCESS":
      break;
    default:
      break;
  }
}

export async function answersAreNotRefusals(app: Perennial, task: ChargeRef): Promise<string> {
  const read = await app.published(task, PROGRESS);
  const ended = await app.wait(task, { maxWait: Duration.seconds(1) });
  if (read.kind === "NOT_PUBLISHED_YET") {
    // @ts-expect-error NEG 18: "not published yet" is an answer, not a refusal.
    return refused(read);
  }
  if (ended.kind === "NOT_COMPLETED") {
    // @ts-expect-error NEG 19: a run end is not a refusal.
    return refused(ended);
  }
  if (ended.kind === "DECLINED") {
    // @ts-expect-error NEG 20: a declared error is not a refusal.
    return refused(ended);
  }
  return "";
}

export function staticRetry(invalid: InvalidCall): void {
  // @ts-expect-error NEG 21: the retry condition of a refusal kind is a static literal.
  const later: "LATER" = invalid.retry;
  void later;
}

// ---------------------------------------------------------------------------------------------------------------------
// Inside a worker
// ---------------------------------------------------------------------------------------------------------------------

export async function insideAttempt(attempt: Attempt): Promise<void> {
  // @ts-expect-error NEG 16: a published value has its declared type.
  await attempt.publish(PROGRESS, "half");
}

export async function insideWorkflow(ctx: WorkflowContext): Promise<EndRunCancelled | undefined> {
  // @ts-expect-error NEG 17: a published value is one of its closed choices.
  await ctx.publish(STAGE, "LATER");
  // @ts-expect-error NEG 14: a wait for the first of one member is `wait`.
  void (await ctx.waitFirst({ approval: Approval.arrival() }, { until: Duration.hours(1) }));
  // @ts-expect-error NEG 15: a wait has at least one member.
  void (await ctx.waitFirst({}, { until: Duration.hours(1) }));
  const approval = await ctx.wait(Approval.arrival(), { until: Duration.hours(1) });
  if (approval.kind === "SIGNAL_RECEIVED") {
    // @ts-expect-error NEG 11: a reply has the signal's reply type.
    await ctx.reply(approval, { recorded: "yes" });
  }
  const ping = await ctx.wait(Ping.arrival(), { until: Duration.hours(1) });
  if (ping.kind === "SIGNAL_RECEIVED") {
    // @ts-expect-error NEG 12: a signal with no reply type takes no reply.
    await ctx.reply(ping, null as never);
  }
  // @ts-expect-error NEG 41: only `endRunCancelled()` of a received end request makes the cancelled end.
  const forged: EndRunCancelled = { kind: "END_RUN_CANCELLED" };
  return forged;
}

export const neg44 = implement(batch, {
  checkInputs: [{ tenantId: "t", orderIds: [] }],
  build(g) {
    // @ts-expect-error NEG 44: a node's input has its task's input type.
    const wrong = g.task("n", charge, { tenantId: "t" });
    void wrong;
    const total = g.task("s", summarize, { outcomes: [] });
    return g.end({ output: total, completesWhen: AllOf([total]) });
  },
});

export const neg45 = implement(batch, {
  checkInputs: [{ tenantId: "t", orderIds: [] }],
  // @ts-expect-error NEG 45: the builder ends with a node whose value has the graph's output type.
  build: (g) => g.end({ output: g.task("c", charge, ORDER), completesWhen: AllOf([]) }),
});

export async function crashPoints(url: string): Promise<void> {
  const created = await TestRuntime.create(DEFINITIONS, { url });
  if (created.kind === "OK") {
    // @ts-expect-error NEG 38: a crash point is a closed choice.
    created.value.crashAt("SOMEWHERE");
  }
}

export function runOfAnAttemptIsAnId(attempt: Attempt): unknown {
  // @ts-expect-error NEG 121: a raw id is `runId`; a field `run` is a run ref.
  return attempt.run;
}

export async function startTakesALength(app: Perennial): Promise<void> {
  // @ts-expect-error NEG 122: a start takes a length, or no `deadline` for the one of the version.
  void (await app.start(batch, { tenantId: "t", orderIds: [] }, { deadline: null }));
  // @ts-expect-error NEG 123: only a definition says that its runs have no deadline.
  void (await app.start(batch, { tenantId: "t", orderIds: [] }, { deadline: RunDeadline.NO_DEADLINE }));
}

// @ts-expect-error NEG 124: no deadline has a name, `RunDeadline.NO_DEADLINE`.
export const neg124 = defineDurableFunction({ name: "neg124", version: 1, input: orderInput, output: receipt, execution: "SHARED_ASYNC", deadline: null });

// @ts-expect-error NEG 125: a definition names the kind of its deadline.
export const neg125 = defineDurableFunction({ name: "neg125", version: 1, input: orderInput, output: receipt, execution: "SHARED_ASYNC", deadline: Duration.hours(1) });
