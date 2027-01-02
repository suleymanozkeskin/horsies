// Scenario SURFACE-02: reasons, records and outcomes of the durable and operator surfaces.
//
// Tasks:
// - `sr_echo(Label)` answers `Done`.
// - `sr_decline(Label)` returns the declared error `SR_DECLINED`.
// - `sr_gated(Label)` records its start, waits at the gate `sr_gate:<label>` and answers `Done`.
// - `sr_raise_task(Label)` throws, so its step ends `BUILT_IN_FAILURE(UNHANDLED_EXCEPTION)`.
// - `sr_cooperate(Label)` records its start and returns the stop request that its body sees.
// - `sr_thread_stuck(Label)` blocks a shared thread seat under a 1 s timeout.
// - `sr_thread_neighbour(Label)` blocks for the same time beside a stuck task under a long timeout.
// - `sr_own_command(Label)` cancels the task run that runs it and answers `OwnReport`.
//
// Workflows:
// - `sr_send_missing` sends a task that the definitions do not list; `sr_end_hook_missing` declares such an end hook;
//   `sr_step_deploy` sends with an unregistered retention class; `sr_segmenter` version 1 names version 2, which is not
//   registered.
// - `sr_wait_go`, `sr_wait_rank`, `sr_wait_timeout` and `sr_wait_end` wait for signals, a time or an end request.
// - `sr_limited` versions 1 and 2 have their own run limits; `sr_move_signal` version 2 drops the signal `sr_extra`.
// - `sr_keyed` runs the gated task; `sr_parent` runs the child `sr_child`.
// - `sr_return_failed` returns the failed outcome of a step; `sr_return_nested` returns that of its child.
// - `sr_graph` builds one `sr_echo` node; `sr_always_raise` raises on every wake-up; `sr_pause_poison` runs an inline
//   step that waits at a gate.
//
// `worker` is the full worker (`scheduled` in serve_entry); `crashOneWorker` has one wake-up crash, `drainClockWorker`
// a long thread drain window; the outbox worker registers `sr_echo` only.

import {
  AllOf,
  Duration,
  EndHook,
  EndRequest,
  Retention,
  Retry,
  RunDeadline,
  RunLimit,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type AppDatabase,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type StepEndHookInput,
  type TaskDefinition,
  type Worker,
  type WorkflowContext,
  type WorkflowResult,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import { BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, factsOf, mixedWorker, scenarioDefinitions } from "./common.ts";

export const WORKER_NAME = "surface-reasons";
export const OUTBOX_NAME = "surface_outbox";
export const OUTBOX_URL_VARIABLE = "PERENNIAL_SURFACE_OUTBOX_URL";
export const SIGNAL_WINDOW = Duration.minutes(10);
export const SHORT_WAIT = Duration.seconds(1);
export const END_WINDOW = Duration.seconds(5);
export const ISO_PROCESSES = 2;
export const SHARED_SEATS = 4;

/** How long the blocked thread bodies block: far past the stuck detection of their 1 s timeout. */
export const THREAD_STUCK_SLEEP_SECONDS = 120;

/** The `maxDrainTime` of the shared thread child of the drain-clock worker: above one snapshot interval. */
export const DRAIN_DEADLINE_SECONDS = 45;

export function gateName(label: string): string {
  return `sr_gate:${label}`;
}

export const Go = defineSignal({
  name: "sr_go",
  payload: h.object({ note: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export const Extra = defineSignal({
  name: "sr_extra",
  payload: h.object({ note: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export const Declined = defineError("SR_DECLINED", h.object({ label: h.string() }));

export interface Label {
  readonly label: string;
}

export interface Done {
  readonly label: string;
}

export interface WaitSeen {
  readonly position: number;
  readonly outcome: string;
  readonly note: string;
  readonly match_key: string;
  readonly window_ok: boolean;
}

export interface Versioned {
  readonly label: string;
  readonly version: number;
}

export interface OwnReport {
  readonly outcome_kind: string;
  readonly reason_kind: string;
  readonly subject_call: string;
}

export const POSITION_NAMES = [
  "First",
  "Second",
  "Third",
  "Fourth",
  "Fifth",
  "Sixth",
  "Seventh",
  "Eighth",
] as const;

export interface Program {
  readonly definitions: DefinitionsType;
  /** `sr_echo` only: the definitions of the outbox worker. */
  readonly subsetDefinitions: DefinitionsType;
  readonly echo: TaskDefinition<Label, Done, never>;
  readonly decline: TaskDefinition<Label, Done, ReturnType<typeof Declined>>;
  readonly gated: TaskDefinition<Label, Done, never>;
  readonly raiseTask: TaskDefinition<Label, Done, never>;
  readonly cooperate: TaskDefinition<Label, Done, never>;
  readonly threadStuck: TaskDefinition<Label, Done, never>;
  readonly threadNeighbour: TaskDefinition<Label, Done, never>;
  readonly ownCommand: TaskDefinition<Label, OwnReport, never>;
  readonly sendMissing: DurableFunctionDefinition<Label, Done, never>;
  readonly endHookMissing: DurableFunctionDefinition<Label, Done, never>;
  readonly stepDeploy: DurableFunctionDefinition<Label, Done, never>;
  readonly segmenter: DurableFunctionDefinition<Label, Done, never>;
  readonly waitGo: DurableFunctionDefinition<Label, Done, never>;
  readonly waitRank: DurableFunctionDefinition<Label, WaitSeen, never>;
  readonly waitTimeout: DurableFunctionDefinition<Label, WaitSeen, never>;
  readonly waitEnd: DurableFunctionDefinition<Label, WaitSeen, never>;
  readonly limited: DurableFunctionDefinition<Label, Versioned, never>;
  readonly moveSignal: DurableFunctionDefinition<Label, Versioned, never>;
  readonly keyed: DurableFunctionDefinition<Label, Done, never>;
  readonly child: DurableFunctionDefinition<Label, Done, never>;
  readonly parent: DurableFunctionDefinition<Label, Done, never>;
  readonly returnFailed: DurableFunctionDefinition<Label, Done, never>;
  readonly returnNested: DurableFunctionDefinition<Label, Done, never>;
  readonly graph: GraphDefinition<Label, Done>;
  readonly alwaysRaise: DurableFunctionDefinition<Label, Done, never>;
  readonly pausePoison: DurableFunctionDefinition<Label, Done, never>;
}

// The three calls go through these functions, so that the check does not see a target that the definitions do not list.
async function sendThroughAlias(
  context: WorkflowContext,
  task: TaskDefinition<Label, Done, never>,
  value: Label,
): Promise<string> {
  const sent = await context.send(task, value, { retention: Retention.days(7) });

  return sent.kind;
}

async function runStepWithHookThroughAlias(
  context: WorkflowContext,
  task: TaskDefinition<Label, Done, never>,
  value: Label,
  hook: TaskDefinition<StepEndHookInput<Label, Done, never>, Label, never>,
) {
  return await context.runStep(task, value, { endHooks: [EndHook.task(hook)] });
}

function newSegmentThroughAlias(
  context: WorkflowContext,
  workflow: DurableFunctionDefinition<Label, Done, never>,
  value: Label,
) {
  return context.newSegment(workflow, value);
}

/** Blocks the thread of the seat, so that the seat cannot answer the timeout. */
function blockThread(seconds: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, seconds * 1000);
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "SHARED_ASYNC" as const;
  const label = h.object({ label: h.string() });

  const seen = h.object({
    position: h.int(),
    outcome: h.string(),
    note: h.string(),
    match_key: h.string(),
    window_ok: h.bool(),
  });

  const versioned = h.object({ label: h.string(), version: h.int() });
  const plain = { input: label, output: label, execution, timeout: BODY_TIMEOUT, retry: Retry.none() } as const;
  const durable = { input: label, execution, deadline: RunDeadline.after(WORKFLOW_DEADLINE) } as const;

  const echo = defineTask({ ...plain, name: "sr_echo" });
  const echoBody = implement(echo, async (_attempt: Attempt, value) => ok({ label: value.label }));

  const decline = defineTask({ ...plain, name: "sr_decline", errors: [Declined] });
  const declineBody = implement(decline, async (_attempt: Attempt, value) => err(Declined({ label: value.label })));

  const gated = defineTask({ ...plain, name: "sr_gated", timeout: GATED_BODY_TIMEOUT });

  const gatedBody = implement(gated, async (attempt: Attempt, value) => {
    await ledger.recordStart("sr_gated", value.label, factsOf(attempt));
    const closed = await ledger.waitGate(gateName(value.label));

    if (closed !== undefined) {
      throw new Error(`sr_gated ${value.label}: the gate ${closed.gate} was never opened`);
    }

    return ok({ label: value.label });
  });

  const raiseTask = defineTask({ ...plain, name: "sr_raise_task" });

  const raiseBody = implement(raiseTask, async (_attempt: Attempt, value) => {
    throw new Error(`sr_raise_task ${value.label}: deliberate fault`);
  });

  const cooperate = defineTask({ ...plain, name: "sr_cooperate", execution: "ISOLATED", timeout: GATED_BODY_TIMEOUT });

  const cooperateBody = implement(cooperate, async (attempt: Attempt, value) => {
    await ledger.recordStart("sr_cooperate", value.label, factsOf(attempt));
    // 10 s: the body window of the Python program; the drain must reach the body inside it.
    const deadline = Date.now() + 10_000;

    while (Date.now() < deadline) {
      const request = attempt.stopRequest();

      if (request.kind === "STOP_REQUESTED") {
        return request;
      }

      await new Promise((resolve) => setTimeout(resolve, 50));
    }

    return ok({ label: value.label });
  });

  const threadStuck = defineTask({
    ...plain,
    name: "sr_thread_stuck",
    execution: "SHARED_THREAD",
    timeout: Duration.seconds(1),
  });

  const threadStuckBody = implement(threadStuck, async (attempt: Attempt, value) => {
    await ledger.recordStart("sr_thread_stuck", value.label, factsOf(attempt));
    blockThread(THREAD_STUCK_SLEEP_SECONDS);

    return ok({ label: value.label });
  });

  const threadNeighbour = defineTask({
    ...plain,
    name: "sr_thread_neighbour",
    execution: "SHARED_THREAD",
    timeout: Duration.seconds(600),
  });

  const threadNeighbourBody = implement(threadNeighbour, async (attempt: Attempt, value) => {
    await ledger.recordStart("sr_thread_neighbour", value.label, factsOf(attempt));
    blockThread(THREAD_STUCK_SLEEP_SECONDS);

    return ok({ label: value.label });
  });

  const ownCommand = defineTask({
    ...plain,
    name: "sr_own_command",
    output: h.object({ outcome_kind: h.string(), reason_kind: h.string(), subject_call: h.string() }),
  });

  const ownCommandBody = implement(ownCommand, async (attempt: Attempt, _value) => {
    const outcome = await attempt.app.cancel(ownCommand.ref(attempt.runId), {
      scope: "STOP_IF_RUNNING",
      reason: "own run",
    });

    if (outcome.kind !== "NOT_APPLIED") {
      return ok({ outcome_kind: outcome.kind, reason_kind: "no_refusal", subject_call: "no_refusal" });
    }

    return ok({
      outcome_kind: outcome.kind,
      reason_kind: outcome.reason.kind,
      subject_call: outcome.reason.subject.call,
    });
  });

  const otherTask = defineTask({ ...plain, name: "sr_other_task" });
  const otherBody = implement(otherTask, async (_attempt: Attempt, value) => ok({ label: value.label }));

  const pauseKill = defineTask({ ...plain, name: "sr_pause_kill", timeout: Duration.seconds(30) });

  const pauseKillBody = implement(pauseKill, async (attempt: Attempt, value) => {
    await ledger.recordStart("sr_pause_kill", value.label, factsOf(attempt));
    const closed = await ledger.waitGate(gateName(`sr_pause_kill:${value.label}`));

    if (closed !== undefined) {
      throw new Error(`sr_pause_kill ${value.label}: the gate ${closed.gate} was never opened`);
    }

    return ok({ label: value.label });
  });

  const ghostTask = defineTask({ ...plain, name: "sr_ghost_task" });
  const ghostHook = defineTask({ ...plain, name: "sr_ghost_hook", input: h.stepEndHookInput(echo) });

  const sendMissing = defineDurableFunction({ ...durable, name: "sr_send_missing", version: 1, output: label });

  const sendMissingBody = implement(sendMissing, async (ctx, value) => {
    const kind = await sendThroughAlias(ctx, ghostTask, { label: `${value.label}:ghost` });

    if (kind !== "SENT") {
      throw new Error(`ctx.send of the unlisted task answered ${kind}`);
    }

    return ok({ label: value.label });
  });

  const endHookMissing = defineDurableFunction({
    ...durable,
    name: "sr_end_hook_missing",
    version: 1,
    output: label,
    otherTargets: [echo],
  });

  const endHookMissingBody = implement(endHookMissing, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const outcome = await runStepWithHookThroughAlias(ctx, echo, value, ghostHook);

    switch (outcome.kind) {
      case "COMPLETED":
        return ok(outcome.value);
      case "NOT_COMPLETED":
        return outcome;
      default:
        throw new Error(`ctx.runStep with the unlisted hook answered ${JSON.stringify(outcome)}`);
    }
  });

  const stepDeploy = defineDurableFunction({
    ...durable,
    name: "sr_step_deploy",
    version: 1,
    output: label,
    otherTargets: [echo],
  });

  const stepDeployBody = implement(stepDeploy, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const sent = await ctx.send(echo, { label: `${value.label}:deploy` }, { retention: Retention.days(9) });

    switch (sent.kind) {
      case "SENT":
        return ok({ label: value.label });
      case "NOT_SENT":
        return sent;
      default:
        throw new Error(`ctx.send with the unregistered retention answered ${JSON.stringify(sent)}`);
    }
  });

  const segmenterNext = defineDurableFunction({ ...durable, name: "sr_segmenter", version: 2, output: label });
  const segmenter = defineDurableFunction({ ...durable, name: "sr_segmenter", version: 1, output: label });

  const segmenterBody = implement(segmenter, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const decided = newSegmentThroughAlias(ctx, segmenterNext, { label: `${value.label}:seg` });

    if (decided.kind !== "OK") {
      throw new Error(`ctx.newSegment answered the refusal ${JSON.stringify(decided)}`);
    }

    return decided.value;
  });

  const waitGo = defineDurableFunction({ ...durable, name: "sr_wait_go", version: 1, output: label, signals: [Go] });

  const waitGoBody = implement(waitGo, async (ctx, value) => {
    const arrived = await ctx.wait(Go.arrival({ matchKey: value.label }), { until: SIGNAL_WINDOW });

    if (arrived.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Go within the window`);
    }

    return ok({ label: value.label });
  });

  const signalSeen = (
    position: number,
    answer: { readonly payload: { readonly note: string }; readonly matchKey?: string | undefined },
  ): WaitSeen => ({
    position,
    outcome: POSITION_NAMES[position - 1] ?? "",
    note: answer.payload.note,
    match_key: answer.matchKey ?? "",
    window_ok: false,
  });

  const nothing = (outcome: string): WaitSeen => ({
    position: 0,
    outcome,
    note: "",
    match_key: "",
    window_ok: false,
  });

  const waitRank = defineDurableFunction({ ...durable, name: "sr_wait_rank", version: 1, output: seen, signals: [Go] });

  const waitRankBody = implement(waitRank, async (ctx, value) => {
    const member = (index: number) => Go.arrival({ matchKey: `${value.label}:${String(index)}` });

    const answer = await ctx.waitFirst(
      {
        first: member(0),
        second: member(1),
        third: member(2),
        fourth: member(3),
        fifth: member(4),
        sixth: member(5),
        seventh: member(6),
        eighth: member(7),
      },
      { until: SIGNAL_WINDOW },
    );

    if (answer.kind === "TIME_REACHED") {
      return ok(nothing("TimeReached"));
    }

    switch (answer.member) {
      case "first":
        return ok(signalSeen(1, answer.answer));
      case "second":
        return ok(signalSeen(2, answer.answer));
      case "third":
        return ok(signalSeen(3, answer.answer));
      case "fourth":
        return ok(signalSeen(4, answer.answer));
      case "fifth":
        return ok(signalSeen(5, answer.answer));
      case "sixth":
        return ok(signalSeen(6, answer.answer));
      case "seventh":
        return ok(signalSeen(7, answer.answer));
      case "eighth":
        return ok(signalSeen(8, answer.answer));
    }
  });

  const waitTimeout = defineDurableFunction({
    ...durable,
    name: "sr_wait_timeout",
    version: 1,
    output: seen,
    signals: [Go],
  });

  const waitTimeoutBody = implement(waitTimeout, async (ctx, value) => {
    const answer = await ctx.wait(Go.arrival({ matchKey: value.label }), { until: SHORT_WAIT });

    return answer.kind === "TIME_REACHED" ? ok(nothing("TimeReached")) : ok(signalSeen(1, answer));
  });

  const waitEnd = defineDurableFunction({ ...durable, name: "sr_wait_end", version: 1, output: seen, signals: [Go] });

  const waitEndBody = implement(waitEnd, async (ctx, value) => {
    const answer = await ctx.waitFirst({ endRequest: EndRequest.arrival(), go: Go.arrival({ matchKey: value.label }) }, {
      until: SIGNAL_WINDOW,
    });

    if (answer.kind === "TIME_REACHED") {
      return ok(nothing("TimeReached"));
    }

    switch (answer.member) {
      case "endRequest": {
        const requested = answer.answer;
        const window = requested.windowEndsAt.toDate().getTime() - requested.requestedAt.toDate().getTime();

        return ok({
          position: 1,
          outcome: "EndRequested",
          note: requested.reason,
          match_key: "",
          window_ok: window === END_WINDOW.microseconds / 1000,
        });
      }

      case "go":
        return ok(signalSeen(2, answer.answer));
    }
  });

  const limitOne = RunLimit("sr_limit_one", { initialMaxOpen: 2, whenFull: "REFUSE" });
  const limitTwo = RunLimit("sr_limit_two", { initialMaxOpen: 3, whenFull: "REFUSE" });

  const versionedBody = (definition: DurableFunctionDefinition<Label, Versioned, never>, version: number) =>
    implement(definition, async (ctx, value) => {
      const arrived = await ctx.wait(Go.arrival({ matchKey: value.label }), { until: SIGNAL_WINDOW });

      if (arrived.kind === "TIME_REACHED") {
        throw new Error(`${value.label}: no Go within the window`);
      }

      return ok({ label: value.label, version });
    });

  const limitedParts = { ...durable, name: "sr_limited", output: versioned, signals: [Go] } as const;
  const limited = defineDurableFunction({ ...limitedParts, version: 1, runLimit: limitOne });
  const limitedNext = defineDurableFunction({ ...limitedParts, version: 2, runLimit: limitTwo });

  const moveParts = { ...durable, name: "sr_move_signal", output: versioned } as const;
  const moveSignal = defineDurableFunction({ ...moveParts, version: 1, signals: [Go, Extra] });
  const moveSignalNext = defineDurableFunction({ ...moveParts, version: 2, signals: [Go] });

  const keyed = defineDurableFunction({
    ...durable,
    name: "sr_keyed",
    version: 1,
    output: label,
    signals: [Go],
    otherTargets: [gated],
  });

  const keyedBody = implement(keyed, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const step = await ctx.runStep(gated, { label: `${value.label}:step` });

    switch (step.kind) {
      case "COMPLETED":
        return ok(step.value);
      case "NOT_COMPLETED":
        return step;
      default:
        throw new Error(`sr_keyed ${value.label}: the gated step ended ${JSON.stringify(step)}`);
    }
  });

  const child = defineDurableFunction({ ...durable, name: "sr_child", version: 1, output: label });
  const childBody = implement(child, async (_ctx, value) => ok({ label: value.label }));

  const parent = defineDurableFunction({
    ...durable,
    name: "sr_parent",
    version: 1,
    output: label,
    otherTargets: [child],
  });

  const parentBody = implement(parent, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const ran = await ctx.runChild(child, { label: `${value.label}:child` });

    switch (ran.kind) {
      case "COMPLETED":
        return ok(ran.value);
      case "NOT_COMPLETED":
        return ran;
      default:
        throw new Error(`sr_parent ${value.label}: the child ended ${JSON.stringify(ran)}`);
    }
  });

  const returnFailed = defineDurableFunction({
    ...durable,
    name: "sr_return_failed",
    version: 1,
    output: label,
    otherTargets: [raiseTask],
  });

  const returnFailedBody = implement(returnFailed, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const step = await ctx.runStep(raiseTask, value);

    switch (step.kind) {
      case "COMPLETED":
        return ok(step.value);
      case "NOT_COMPLETED":
        return step;
      default:
        throw new Error(`sr_return_failed ${value.label}: the step ended ${JSON.stringify(step)}`);
    }
  });

  const returnNested = defineDurableFunction({
    ...durable,
    name: "sr_return_nested",
    version: 1,
    output: label,
    otherTargets: [returnFailed],
  });

  const returnNestedBody = implement(returnNested, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const ran = await ctx.runChild(returnFailed, { label: `${value.label}:inner` });

    switch (ran.kind) {
      case "COMPLETED":
        return ok(ran.value);
      case "NOT_COMPLETED":
        return ran;
      default:
        throw new Error(`sr_return_nested ${value.label}: the child ended ${JSON.stringify(ran)}`);
    }
  });

  const graph = defineGraph({
    name: "sr_graph",
    version: 1,
    input: label,
    output: label,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
  });

  const graphBody = implement(graph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const node = g.task("echo", echo, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const alwaysRaise = defineDurableFunction({ ...durable, name: "sr_always_raise", version: 1, output: label });

  const alwaysRaiseBody = implement(alwaysRaise, async (_ctx, value) => {
    throw new Error(`sr_always_raise ${value.label}: deliberate fault`);
  });

  const pausePoison = defineDurableFunction({
    ...durable,
    name: "sr_pause_poison",
    version: 1,
    output: label,
    otherTargets: [pauseKill],
  });

  const pausePoisonBody = implement(pausePoison, async (ctx, value): Promise<WorkflowResult<Done>> => {
    const step = await ctx.runInlineStep(pauseKill, value);

    switch (step.kind) {
      case "COMPLETED":
        return ok(step.value);
      case "NOT_COMPLETED":
        return step;
      default:
        throw new Error(`sr_pause_poison ${value.label}: the inline step ended ${JSON.stringify(step)}`);
    }
  });

  const codeSchedule = Schedule({
    name: "sr_code_sched",
    target: echo,
    input: { label: "scheduled" },
    pattern: SchedulePattern.interval(Duration.hours(1)),
    timezone: "UTC",
    catchUp: 1,
  });

  const definitions = scenarioDefinitions({
    tasks: [
      echoBody,
      declineBody,
      gatedBody,
      raiseBody,
      cooperateBody,
      threadStuckBody,
      threadNeighbourBody,
      ownCommandBody,
      otherBody,
      pauseKillBody,
    ],
    workflows: [
      graphBody,
      sendMissingBody,
      endHookMissingBody,
      stepDeployBody,
      segmenterBody,
      waitGoBody,
      waitRankBody,
      waitTimeoutBody,
      waitEndBody,
      versionedBody(limited, 1),
      versionedBody(limitedNext, 2),
      versionedBody(moveSignal, 1),
      versionedBody(moveSignalNext, 2),
      keyedBody,
      childBody,
      parentBody,
      returnFailedBody,
      returnNestedBody,
      alwaysRaiseBody,
      pausePoisonBody,
    ],
    schedules: ScheduleSet({ name: "test", schedules: [codeSchedule] }),
  });

  cached = {
    definitions,
    subsetDefinitions: scenarioDefinitions({ tasks: [echoBody] }),
    echo,
    decline,
    gated,
    raiseTask,
    cooperate,
    threadStuck,
    threadNeighbour,
    ownCommand,
    sendMissing,
    endHookMissing,
    stepDeploy,
    segmenter,
    waitGo,
    waitRank,
    waitTimeout,
    waitEnd,
    limited,
    moveSignal,
    keyed,
    child,
    parent,
    returnFailed,
    returnNested,
    graph,
    alwaysRaise,
    pausePoison,
  };

  return cached;
}

export function worker(): Worker {
  return mixedWorker(WORKER_NAME, { isolated: ISO_PROCESSES, sharedSeats: SHARED_SEATS, sharedThread: SHARED_SEATS });
}

export function crashOneWorker(): Worker {
  return { ...worker(), name: `${WORKER_NAME}-crash-one`, workflows: { wakeUpCrashLimit: 1 } };
}

export function drainClockWorker(): Worker {
  return {
    ...worker(),
    name: `${WORKER_NAME}-drain-clock`,
    sharedThread: { count: 1, seatsPerProcess: SHARED_SEATS, maxDrainTime: Duration.seconds(DRAIN_DEADLINE_SECONDS) },
  };
}

export function outboxAppDatabases(): readonly AppDatabase[] {
  const url = process.env[OUTBOX_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    return [];
  }

  return [{ name: OUTBOX_NAME, url, relayWake: { kind: "POLL", every: Duration.milliseconds(100) } }];
}
