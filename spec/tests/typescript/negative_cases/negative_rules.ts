// Negative cases of the v10 rules that no v9 case covers: one per rule that a TypeScript type carries. Each
// `@ts-expect-error` line is followed by exactly one line that tsc refuses; a case that stops failing is itself an
// error (TS2578). `NEG v10-n:` names the rule. Compiled, not run.

import {
  AllOf,
  type GraphBuilder,
  type GraphEnd,
  HeldCall,
  defineTask,
  Duration,
  err,
  h,
  Horsies,
  ignore,
  implement,
  Once,
  ok,
  passedUp,
  Retry,
  type Attempt,
  type AttemptFacts,
  type CallerConnection,
  type DurableRunRef,
  type GraphRunRef,
  type KeyedRun,
  type OnStopRequest,
  type Quarantine,
  type RunEndKind,
  type StepFacts,
  type OpenStepRun,
  type StepRun,
  type StopRequested,
  type TaskResult,
  type TaskRunId,
  type TaskRunFacts,
  type WorkflowContext,
  type WorkflowRunId,
  type WorkflowResult,
  type WorkflowRunState,
  type RunRefOf,
} from "horsies";

import {
  Approval,
  batch,
  charge,
  Declined,
  KeyedPing,
  notify,
  order,
  orderInput,
  Ping,
  receipt,
  recordOrder,
  Rejected,
  refund,
  STAGE,
  Timeout,
  type OrderInput,
} from "./fixtures";
import { DEFINITIONS } from "./definitions";

const ORDER: OrderInput = { orderId: "o-1", tenantId: "t-1", amountCents: 1 };
type OrderRef = RunRefOf<typeof order>;
type BatchRef = RunRefOf<typeof batch>;

export async function ignoreNeedsAnAwaitedOutcome(app: Horsies): Promise<void> {
  // @ts-expect-error NEG v10-1: `ignore` takes an outcome, so a promise that was not awaited is refused.
  ignore(app.send(notify, ORDER));
}

export async function repeatTakesOnlyAnUnkeyedLostWrite(app: Horsies): Promise<void> {
  const sent = await app.sendKeyed(notify, ORDER, { key: Once("k", { keep: Duration.days(1) }) });
  if (sent.kind === "MAYBE_SENT") {
    // @ts-expect-error NEG v10-2: only `ONLY_AS_REPEAT` is repeatable; a keyed lost reply is `SAME_CALL_AGAIN`.
    void (await app.repeat(sent));
  }
}

export async function aBodyRepeatsNoRerun(app: Horsies, run: RunRefOf<typeof notify>, attempt: Attempt): Promise<void> {
  const rerun = await app.rerun(run, { reason: "again" });
  if (rerun.kind === "MAYBE_RERUN") {
    // @ts-expect-error NEG v10-2b: a rerun is no call of `attempt.app`, so its `repeat` does not take a lost one.
    void (await attempt.app.repeat(rerun));
  }
}

// @ts-expect-error NEG v10-3: a thread seat cannot be cancelled, so it takes no cancel grace.
export const threadTaskWithGrace = defineTask({
  name: "v10_1",
  input: orderInput,
  output: receipt,
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(1),
  cancelGrace: Duration.seconds(1),
});

const LEAVE_TO_BODY: OnStopRequest = "LEAVE_TO_BODY";

// @ts-expect-error NEG v10-4: only an isolated task names what a stop request does.
export const asyncTaskWithStopRule = defineTask({
  name: "v10_2",
  input: orderInput,
  output: receipt,
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(1),
  onStopRequest: LEAVE_TO_BODY,
});

export async function replySignalToAGraphRun(app: Horsies, graphRun: BatchRef): Promise<void> {
  // @ts-expect-error NEG v10-5: a signal with a reply type goes to a durable function run, never to a graph run.
  void (await app.signal(graphRun, Approval, { approved: true }));
}

export async function moveGraphRunToAVersion(app: Horsies, graphRun: BatchRef): Promise<void> {
  // @ts-expect-error NEG v10-6: a graph run cannot move to another version.
  void (await app.moveToVersion(graphRun, { version: 2, reason: "r" }));
}

export async function durableStepsAreAlwaysBuilt(app: Horsies, run: OrderRef): Promise<string> {
  const steps = await app.steps(run, { pageSize: 10 });
  if (steps.kind !== "NOT_READ") return steps.kind;
  switch (steps.reason.kind) {
    // @ts-expect-error NEG v10-7: a durable function run has no graph to build, so its steps never answer GRAPH_NOT_BUILT_YET.
    case "GRAPH_NOT_BUILT_YET":
      return "not built";
    default:
      return "";
  }
}

export async function publishGivesNoOutcome(ctx: WorkflowContext, attempt: Attempt): Promise<string> {
  const published = await ctx.publish(STAGE, "NEW");
  // @ts-expect-error NEG v10-8: `ctx.publish` gives `void`: there is no outcome to read.
  void published.kind;
  return String(attempt.number);
}

export async function writtenStartIsNotHeld(app: Horsies, connection: CallerConnection): Promise<string> {
  const outcome = await app.inTransaction(connection, async (tx): Promise<string> => {
    const started = await tx.now.start(order, ORDER);
    switch (started.kind) {
      case "STARTED_ON_COMMIT":
        return "written";
      case "NOT_STARTED":
        return "not started";
      // @ts-expect-error NEG v10-9: an unkeyed start is written in the caller transaction, so it is never `START_HELD`.
      case "START_HELD":
        return "held";
      // @ts-expect-error NEG v10-10: `SENT_ON_COMMIT` is the outcome of a send, not of a start.
      case "SENT_ON_COMMIT":
        return "sent";
      default:
        return started satisfies never;
    }
  });
  return outcome.kind;
}

export async function unkeyedSendTakesNoKey(app: Horsies): Promise<void> {
  // @ts-expect-error NEG v10-11: `send` takes no key in its options; a keyed call is `sendKeyed`.
  void (await app.send(notify, ORDER, { key: Once("k", { keep: Duration.days(1) }) }));
}

export function createdValueNeedsNarrowing(): string {
  const created = Horsies.create(DEFINITIONS, { database: { url: "x" } });
  // @ts-expect-error NEG v10-12: an `Ok` or an `Err` is read by `.value` only after `created.kind` narrows it.
  void created.value;
  // @ts-expect-error NEG v10-13: the `error` of an `Err` is read only after `created.kind` narrows it.
  return created.error.detail;
}

export async function taskBodyHasNoWait(attempt: Attempt, taskRun: RunRefOf<typeof notify>): Promise<void> {
  // @ts-expect-error NEG v10-14: `attempt.app` has no wait: a task body must not hold its seat for another run.
  void (await attempt.app.wait(taskRun, { maxWait: Duration.seconds(1) }));
}

export async function keyedSendNeedsAKey(app: Horsies): Promise<void> {
  // @ts-expect-error NEG v10-15: `sendKeyed` requires `key` in its options.
  void (await app.sendKeyed(notify, ORDER, {}));
}

type RefundResult = WorkflowResult<{ readonly chargeId: string }>;

export const refundBodyThatReturnsTheNewSegmentCall = implement(
  refund,
  async (ctx, input): Promise<RefundResult> => {
    // @ts-expect-error NEG v10-16: a body returns the `NewSegment` value, not the `Ok` that `ctx.newSegment` gives.
    return ctx.newSegment(refund, input);
  },
);

export const attemptResultNeedsADeclaredError = implement(
  notify,
  async (): Promise<TaskResult<null>> =>
    // @ts-expect-error NEG v10-17: a task with no declared error returns no `Err` of a declared error.
    err(Rejected({ by: "finance" })),
);

declare const QUARANTINE: Quarantine;
declare const STOP: StopRequested;

export function openTaskRunHasNoEnd(state: TaskRunFacts): RunEndKind {
  if (state.state.kind === "OPEN") {
    // @ts-expect-error NEG v10-18: an open task run has no end; the end exists only in the `ENDED` state.
    return state.state.end;
  }
  return state.state.end;
}

// @ts-expect-error NEG v10-19: an ended state holds its end only; a quarantine belongs to a quarantined state.
export const endedWithQuarantine: WorkflowRunState = { kind: "ENDED", end: "FAILED", quarantine: QUARANTINE };

export async function heldSendHasNoKeyConflict(app: Horsies, connection: CallerConnection): Promise<void> {
  const done = await app.inTransaction(connection, { database: "orders" }, async (tx) => tx.afterCommit.send(notify, ORDER));
  if (done.kind !== "COMMITTED" || done.value.kind !== "SEND_HELD") return;
  const answer = await app.heldAnswer(done.value.call);
  switch (answer.kind) {
    // @ts-expect-error NEG v10-20: a held send with no key never answers `KEY_CONFLICT` (a held keyed send does).
    case "KEY_CONFLICT":
      return;
    default:
      ignore(answer);
  }
}

export async function parsedCallNeedsNarrowing(app: Horsies, text: string): Promise<void> {
  const parsed = HeldCall.parse(text);
  if (parsed.kind !== "OK") return;
  // @ts-expect-error NEG v10-21: `heldAnswer` takes one held verb; switch on the `kind` of the parsed call first.
  ignore(await app.heldAnswer(parsed.value));
}

export async function dedupKeyedSignalIsNotRepeatable(app: Horsies, run: OrderRef): Promise<void> {
  const sent = await app.signal(run, Ping, { at: 1 }, { dedupKey: "ping-1" });
  if (sent.kind === "MAYBE_SIGNALED") {
    // @ts-expect-error NEG v10-22: a lost signal with a dedup key is repaired by the same call again, not by `repeat`.
    void (await app.repeat(sent));
  }
}

// @ts-expect-error NEG v10-23: a database step has no attempt and gets no stop request, so it returns none.
export const databaseStepWithStopEnd = implement(recordOrder, async () => STOP);

export function openKeyedRunHasNoEnd(keyed: KeyedRun<string>): RunEndKind {
  if (keyed.kind === "OPEN") {
    // @ts-expect-error NEG v10-24: an open keyed run has no end; the end exists only in the `ENDED` state.
    return keyed.end;
  }
  return keyed.end;
}

export function openStepHasNoEnd(step: StepFacts): RunEndKind {
  if (step.state === "STARTED") {
    // @ts-expect-error NEG v10-25: an open step has no end; the end exists only in a step that ended.
    return step.end;
  }
  if (step.state === "ENDED") return step.end;
  return "FAILED";
}

export function openAttemptHasNoEnd(attempt: AttemptFacts): AttemptFacts["kind"] {
  if (attempt.kind === "OPEN") {
    // @ts-expect-error NEG v10-26: an open attempt has no end and no exit facts; they exist only in an attempt that ended.
    return attempt.end.kind;
  }
  if (attempt.kind === "RELEASED_AT_DRAIN") return attempt.kind;
  return attempt.end.kind === "ATTEMPT_COMPLETED" ? "ENDED" : attempt.kind;
}

export function releasedAttemptHasNoEnd(attempt: AttemptFacts): AttemptFacts["kind"] {
  if (attempt.kind === "RELEASED_AT_DRAIN") {
    // @ts-expect-error NEG v10-32: an attempt that its worker released at a drain is not ended, so it has no end; the end exists only in an attempt that ended.
    return attempt.end.kind;
  }
  return attempt.kind;
}

export function skippedStepHasNoEnd(step: StepFacts): RunEndKind {
  if (step.state === "SKIPPED") {
    // @ts-expect-error NEG v10-27: a skipped step ran no run, so it has no end; the end exists only in a step whose run ended.
    return step.end;
  }
  if (step.state === "ENDED") return step.end;
  return "FAILED";
}

export function stepWithNoRunHasNoRun(run: StepRun): TaskRunId | WorkflowRunId {
  if (run.kind === "NO_RUN") {
    // @ts-expect-error NEG v10-30: a run read on a step kind that has no run; the run exists only in `StepHasRun`.
    return run.run;
  }
  return run.runId;
}

export function runNotMadeYetHasNoRun(run: OpenStepRun): TaskRunId | WorkflowRunId | undefined {
  if (run.kind === "NOT_MADE_YET") {
    // @ts-expect-error NEG v10-31: a run read on a step whose run is not made yet; the run exists only in `StepHasRun`.
    return run.run;
  }
  return run.kind === "RUN" ? run.runId : undefined;
}

export const returnsUnkeyedMaybeBody = implement(notify, async (attempt, input): Promise<TaskResult<null>> => {
  const sent = await attempt.app.send(notify, input);
  if (sent.kind === "SENT") return ok(null);
  // @ts-expect-error NEG v10-28: a task body returns no `MAYBE_SENT` of an unkeyed call; the next attempt would send twice.
  return sent;
});

/** Positive control of v10-28: the `MAYBE_SENT` of a keyed call is safe to repeat, so a task body may return it. */
export const returnsKeyedMaybeBody = implement(notify, async (attempt, input): Promise<TaskResult<null>> => {
  const sent = await attempt.app.sendKeyed(notify, input, { key: Once("k", { keep: Duration.days(1) }) });
  if (sent.kind === "SENT" || sent.kind === "ALREADY_SENT" || sent.kind === "KEY_CONFLICT") return ok(null);
  return sent;
});

export const retryNamesUnhandledMaybe = Retry.fixed({
  maxAttempts: 3,
  delay: Duration.seconds(1),
  // @ts-expect-error NEG v10-29: a retry policy never names UNHANDLED_MAYBE_OUTCOME; the forgotten Maybe may be unkeyed, and a retry could write twice.
  on: ["UNHANDLED_MAYBE_OUTCOME"],
});

export const retryNamesRunLimitFull = Retry.fixed({
  maxAttempts: 3,
  delay: Duration.seconds(1),
  // @ts-expect-error NEG v10-48: a retry policy names no code that `check` refuses; no attempt of a task ends with RUN_LIMIT_FULL.
  on: ["RUN_LIMIT_FULL", "UNHANDLED_EXCEPTION"],
});

export async function signalWaitReadOnADurableRun(app: Horsies, run: DurableRunRef<unknown, unknown, never>): Promise<void> {
  // @ts-expect-error NEG v10-33: only a graph has signal wait nodes; a step read of a durable-function run takes no signal.
  void (await app.step(run, 1, Ping));
}

/** Positive control of v10-33: a signal wait node is read with the signal that it waits for. */
export async function signalWaitRead(app: Horsies, run: GraphRunRef<unknown, unknown>): Promise<number | undefined> {
  const read = await app.step(run, "ping", Ping);
  return read.kind === "FOUND" && read.value.outcome?.kind === "COMPLETED" ? read.value.outcome.value.at : undefined;
}

export function endOfANodeWithNoValue(g: GraphBuilder): void {
  const pause = g.sleep("pause", Duration.seconds(5));
  const gate = g.join("gate", AllOf([pause]));
  // @ts-expect-error NEG v10-34: a sleep has no value, so it is no output of a graph.
  g.end({ output: pause, completesWhen: AllOf([gate]) });
  // @ts-expect-error NEG v10-35: a join has no value, so it is no output of a graph.
  g.end({ output: gate, completesWhen: AllOf([gate]) });
}

/** Positive control of v10-34 and v10-35: a signal wait has a value. */
export function endOfASignalWait(g: GraphBuilder): GraphEnd<{ readonly at: number }> {
  const ping = g.signalWait("ping", Ping, { until: Duration.seconds(5) });
  return g.end({ output: ping, completesWhen: AllOf([ping]) });
}

export async function signalsOfTheWrongMatchKeyForm(app: Horsies, ctx: WorkflowContext, run: DurableRunRef<unknown, unknown, never>): Promise<void> {
  // @ts-expect-error NEG v10-36: a send of a signal that requires a match key gives one; with no key no wait takes the signal.
  ignore(await app.signal(run, KeyedPing, { at: 1 }));
  // @ts-expect-error NEG v10-37: a dedup key is no match key: the send of a signal that requires a match key gives both.
  ignore(await app.signal(run, KeyedPing, { at: 1 }, { dedupKey: "d" }));
  // @ts-expect-error NEG v10-38: a signal that takes no match key is sent with none.
  ignore(await app.signal(run, Ping, { at: 1 }, { matchKey: "o-1" }));
  // @ts-expect-error NEG v10-39: a wait for a signal that requires a match key gives one.
  ignore(await ctx.wait(KeyedPing.arrival(), { until: Duration.hours(1) }));
  // @ts-expect-error NEG v10-40: a wait for a signal that takes no match key gives none.
  ignore(await ctx.wait(Ping.arrival({ matchKey: "o-1" }), { until: Duration.hours(1) }));
  // @ts-expect-error NEG v10-41: a recorded send of a signal that requires a match key gives one.
  ignore(await ctx.signal(run, KeyedPing, { at: 1 }));
}

export function graphWaitOfTheWrongMatchKeyForm(g: GraphBuilder): void {
  // @ts-expect-error NEG v10-42: a graph wait for a signal that requires a match key gives one.
  g.signalWait("keyed", KeyedPing, { until: Duration.hours(1) });
  // @ts-expect-error NEG v10-43: a graph wait for a signal that takes no match key gives none.
  g.signalWait("plain", Ping, { until: Duration.hours(1), matchKey: "o-1" });
}

/** Positive control of v10-36 to v10-43: each form with the declared match key, and the lost reply still follows the
 * dedup key. */
export async function signalsOfTheDeclaredMatchKeyForm(
  app: Horsies,
  ctx: WorkflowContext,
  g: GraphBuilder,
  run: DurableRunRef<unknown, unknown, never>,
): Promise<void> {
  ignore(await app.signal(run, Ping, { at: 1 }));
  ignore(await app.signal(run, Ping, { at: 1 }, { dedupKey: "d" }));
  const sent = await app.signal(run, KeyedPing, { at: 1 }, { matchKey: "o-1" });
  if (sent.kind === "MAYBE_SIGNALED") ignore(await app.repeat(sent));
  const keyed = await app.signal(run, KeyedPing, { at: 1 }, { matchKey: "o-1", dedupKey: "d" });
  if (keyed.kind === "MAYBE_SIGNALED") {
    const again: "SAME_CALL_AGAIN" = keyed.reason.retry;
    void again;
  }
  ignore(await ctx.waitFirst({ ping: Ping.arrival(), keyed: KeyedPing.arrival({ matchKey: "o-1" }) }, { until: Duration.hours(1) }));
  ignore(await ctx.signal(run, KeyedPing, { at: 1 }, { matchKey: "o-1" }));
  g.signalWait("plain", Ping, { until: Duration.hours(1) });
  g.signalWait("keyed", KeyedPing, { until: Duration.hours(1), matchKey: "o-1" });
}

export async function transactionHasNoVerbOfItsOwn(app: Horsies, connection: CallerConnection): Promise<void> {
  const done = await app.inTransaction(connection, async (tx) => {
    // @ts-expect-error NEG v10-44: the transaction has no verb; `tx.now` writes a send and `tx.afterCommit` holds a keyed send.
    void tx.send;
    // @ts-expect-error NEG v10-45: a keyed start is held, so it is not in `tx.now`.
    void tx.now.startKeyed;
    // @ts-expect-error NEG v10-48: an unkeyed start is written on the horsies database, so it is not in `tx.afterCommit`.
    void tx.afterCommit.start;
    // @ts-expect-error NEG v10-46: an unkeyed send is written on the horsies database, so it is not in `tx.afterCommit`.
    void tx.afterCommit.send;
  });
  void done;
  const outbox = await app.inTransaction(connection, { database: "orders" }, async (tx) => {
    // @ts-expect-error NEG v10-47: a call of an app database is never a part of the commit: the transaction has no `now`.
    void tx.now;
  });
  void outbox;
}

export async function passedUpErrorIsAnErrorOfTheRun(
  ctx: WorkflowContext,
  input: OrderInput,
): Promise<WorkflowResult<string, h.infer<typeof Declined> | h.infer<typeof Timeout>>> {
  const charged = passedUp(await ctx.runStep(charge, input));
  if (charged.kind !== "COMPLETED") return charged;
  return ok(charged.value.chargeId);
}

export async function passedUpErrorIsNotAnErrorOfTheRun(ctx: WorkflowContext, input: OrderInput): Promise<WorkflowResult<string>> {
  const charged = passedUp(await ctx.runStep(charge, input));
  // @ts-expect-error NEG v10-50: the errors of the run do not include the declared errors of the step.
  if (charged.kind !== "COMPLETED") return charged;
  return ok(charged.value.chargeId);
}

export async function passedUpTakesOnlyTheOutcomeOfAStep(app: Horsies): Promise<void> {
  // @ts-expect-error NEG v10-51: the outcome of a send is no outcome of a step or a child.
  passedUp(await app.send(notify, ORDER));
}

export async function sendAndStartTakeNoListOfCandidates(app: Horsies): Promise<void> {
  // @ts-expect-error NEG v10-52: a send names one task, so it takes no `among`.
  void (await app.send(notify, ORDER, { among: [notify] }));
  // @ts-expect-error NEG v10-49: a start names one workflow, so it takes no `among`.
  void (await app.start(order, ORDER, { among: [order] }));
}
