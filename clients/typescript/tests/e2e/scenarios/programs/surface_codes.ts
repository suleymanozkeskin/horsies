// Feature codes on live runs: context refusals, oversized values, pause timers, deploy refusals, definition options and
// quarantine reasons.
//
// The worker profiles of the module serve the same definitions:
//
// - `worker`: cluster stored value limit 64 KiB and the default workflow policy.
// - `inlineWorker`: wake-up time limit 3 s, slice 1 s and linger 1 s for the inline step limit probe.
// - `definitionsWithOtherClusterSettings`: cluster `batchesAtOnce` 7 and `lockEntriesForOtherApps` 1,000,000.
// - `isolatedOneWorker`: one isolated child process, so that a second isolated task runs on a reused child.
// - `outboxWorker`: the worker of the app with a separate app database, whose URL and schema come from the environment.

import {
  AllOf,
  ChangeOf,
  FirstAttempt,
  Duration,
  EndHook,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  RunLimit,
  definePublishedValue,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  ignore,
  implement,
  ok,
  type AppDatabase,
  type Attempt,
  type Cluster,
  type DatabaseStepTaskDefinition,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type PublishedValue,
  type RunEndHookInput,
  type StepEndHookInput,
  type TaskDefinition,
  type Worker,
  type WorkflowContext,
  StoredValueLimit,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETRY_DELAY,
  WAKE_UP_CRASH_LIMIT,
  WORKFLOW_DEADLINE,
  factsOf,
  mixedWorker,
  scenarioDefinitions,
} from "./common.ts";

export const STORED_VALUE_LIMIT_BYTES = 64 * 1024;
export const OVERSIZE_BYTES = STORED_VALUE_LIMIT_BYTES + 1024;
export const GATE = "surface_codes_gate";
export const REUSED_GATE = "surface_codes_reused_gate";
export const SERIALIZE_QUEUE = Queue("surface_codes_serialize", { priority: 40 });
export const PAUSED_QUEUE = Queue("surface_codes_paused", { priority: 41 });
export const PAUSED_DEADLINE_QUEUE = Queue("surface_codes_deadline_paused", { priority: 42 });
export const SHARED_QUEUE = Queue("surface_codes_shared", { priority: 43 });
export const ISOLATED_QUEUE = Queue("surface_codes_isolated", { priority: 44 });
export const REUSED_QUEUE = Queue("surface_codes_reused", { priority: 45 });
const LIMIT_WAIT = RunLimit("surface_codes_place", { initialMaxOpen: 1, whenFull: "WAIT" });
const LIMIT_A = RunLimit("surface_codes_limit_a", { initialMaxOpen: 3, whenFull: "REFUSE" });
const LIMIT_B = RunLimit("surface_codes_limit_b", { initialMaxOpen: 3, whenFull: "REFUSE" });
const GRAPH_LIMIT = RunLimit("surface_codes_graph_place", { initialMaxOpen: 1, whenFull: "REFUSE" });
export const SCHEDULE_EVERY = Duration.seconds(60);
export const SCHEDULE_RETENTION = Retention.days(2);
export const ABSENT_RETENTION = Retention.days(9);
export const SCHEDULE_PRIORITY = 7;
export const SCHEDULE_DEADLINE_AFTER_MS = 30_000;
export const HOOK_DEADLINE_MS = 7_000;
const RETRY_TIMEOUT = Duration.seconds(1);
const INLINE_WAKE_UP_LIMIT = Duration.seconds(3);
const INLINE_WAKE_UP_SLICE = Duration.seconds(1);
const INLINE_WAKE_UP_LINGER = Duration.seconds(1);
const INLINE_TIMEOUT = Duration.milliseconds(2_500);
const INLINE_WARM_SECONDS = 1;
const INLINE_WATCH_SECONDS = 10;
export const APP_DATABASE_NAME = "surface_ledger";
export const APP_DATABASE_URL_VARIABLE = "SURFACE_APP_DATABASE_URL";
export const APP_DATABASE_SCHEMA_VARIABLE = "SURFACE_APP_DATABASE_SCHEMA";
export const OUTBOX_SCHEMA = "surface_outbox";
export const OUTBOX_POLL_EVERY = Duration.milliseconds(100);
export const BULK: PublishedValue<string> = definePublishedValue({ name: "surface_codes_bulk", value: h.string() });

export const Go = defineSignal({
  name: "surface_codes_go",
  payload: h.object({ note: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface Label {
  readonly label: string;
}

export interface Done {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  /** The same tasks and workflows with other cluster settings. */
  readonly definitionsWithOtherClusterSettings: DefinitionsType;
  readonly echo: TaskDefinition<Label, Done, never>;
  readonly serialize: TaskDefinition<Label, Done, never>;
  readonly sharedTask: TaskDefinition<Label, Done, never>;
  readonly retryTask: TaskDefinition<Label, Done, never>;
  readonly scheduleTask: TaskDefinition<Label, Done, never>;
  readonly hookTask: TaskDefinition<RunEndHookInput<Label, Done, never>, Done, never>;
  readonly drainTask: TaskDefinition<Label, Done, never>;
  readonly inlineProbe: TaskDefinition<InlineIn, Done, never>;
  readonly databaseStep: DatabaseStepTaskDefinition<Label, Done, never>;
  readonly reusedWarm: TaskDefinition<Label, Done, never>;
  readonly reusedIsolated: TaskDefinition<Label, Done, never>;
  readonly refusedSend: DurableFunctionDefinition<Label, Done, never>;
  readonly recordBig: DurableFunctionDefinition<Label, Done, never>;
  readonly publishBig: DurableFunctionDefinition<Label, Done, never>;
  readonly pausedSleep: DurableFunctionDefinition<Label, Done, never>;
  readonly pausedDeadline: DurableFunctionDefinition<Label, Done, never>;
  readonly limitedHolder: DurableFunctionDefinition<Label, Done, never>;
  readonly limitedWaiter: DurableFunctionDefinition<Label, Done, never>;
  readonly limitedGraph: GraphDefinition<Label, Done>;
  readonly publishedGraph: GraphDefinition<Label, string>;
  readonly endHookFlow: DurableFunctionDefinition<Label, Done, never>;
  readonly inlineFlow: DurableFunctionDefinition<Label, Done, never>;
  readonly missingSendFlow: DurableFunctionDefinition<Label, Done, never>;
  readonly missingHookFlow: DurableFunctionDefinition<Label, Done, never>;
  readonly missingRetentionFlow: DurableFunctionDefinition<Label, Done, never>;
  readonly missingSegmentFlow: DurableFunctionDefinition<Label, Done, never>;
  readonly cancelTaskByRunFlow: DurableFunctionDefinition<Label, Done, never>;
}

export interface InlineIn {
  readonly label: string;
  readonly seconds: number;
  readonly watch: boolean;
}

/** The definitions of a build that differs from `program`: another run limit for the limited task and flow, and the
 * name of the database step task declared as a queued task. */
export interface AlternateProgram {
  readonly definitions: DefinitionsType;
  readonly limitedTask: TaskDefinition<Label, Done, never>;
  readonly limitedFlow: DurableFunctionDefinition<Label, Done, never>;
  readonly databaseStepAsTask: TaskDefinition<Label, Done, never>;
}

// The three calls go through these functions, so that the check does not see a target that the definitions do not list.
async function sendUnlisted(
  context: WorkflowContext,
  task: TaskDefinition<Label, Done, never>,
  value: Label,
): Promise<string> {
  const sent = await context.send(task, value);

  return sent.kind;
}

async function runStepWithUnlistedHook(
  context: WorkflowContext,
  task: TaskDefinition<Label, Done, never>,
  value: Label,
  hook: TaskDefinition<StepEndHookInput<Label, Done, never>, Done, never>,
) {
  return await context.runStep(task, value, { endHooks: [EndHook.task(hook)] });
}

function newUnlistedSegment(
  context: WorkflowContext,
  workflow: DurableFunctionDefinition<Label, Done, never>,
  value: Label,
) {
  return context.newSegment(workflow, value);
}

function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

const OTHER_CLUSTER_SETTINGS: Cluster = {
  storedValueLimit: StoredValueLimit.atMostBytes(STORED_VALUE_LIMIT_BYTES),
  batchesAtOnce: 7,
  lockEntriesForOtherApps: 1_000_000,
};

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "SHARED_ASYNC" as const;
  const label = h.object({ label: h.string() });
  const inlineIn = h.object({ label: h.string(), seconds: h.float(), watch: h.bool() });
  const plain = { input: label, output: label, execution, timeout: BODY_TIMEOUT } as const;

  const echo = defineTask({ name: "surface_codes_echo", ...plain });

  const echoBody = implement(echo, async (attempt: Attempt, value) => {
    await ledger.recordStart("echo", value.label, factsOf(attempt));
    await ledger.applyEffect("echo", value.label, factsOf(attempt));

    return ok({ label: value.label });
  });

  const serialize = defineTask({ name: "surface_codes_serialize", ...plain, queue: SERIALIZE_QUEUE });
  const serializeBody = implement(serialize, async (_attempt: Attempt, value) => ok({ label: value.label }));

  const sharedTask = defineTask({ name: "surface_codes_shared_task", ...plain, queue: SHARED_QUEUE });
  const sharedTaskBody = implement(sharedTask, async (_attempt: Attempt, value) => ok({ label: value.label }));

  const isolatedTask = defineTask({
    name: "surface_codes_isolated_task",
    ...plain,
    execution: "ISOLATED",
    queue: ISOLATED_QUEUE,
  });

  const isolatedTaskBody = implement(isolatedTask, async (_attempt: Attempt, value) => ok({ label: value.label }));

  const limitedTask = defineTask({ name: "surface_codes_limited_task", ...plain, runLimit: LIMIT_A });
  const limitedTaskBody = implement(limitedTask, async (_attempt: Attempt, value) => ok({ label: value.label }));

  const retryTask = defineTask({
    name: "surface_codes_retry_task",
    input: label,
    output: label,
    execution: "ISOLATED",
    timeout: RETRY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: ["TASK_TIMEOUT"] }),
  });

  const retryTaskBody = implement(retryTask, async (attempt: Attempt, value) => {
    if (attempt.number === 1) {
      await sleepMs(30_000);
    }

    return ok({ label: value.label });
  });

  const scheduleTask = defineTask({
    name: "surface_codes_schedule_task",
    ...plain,
    retention: SCHEDULE_RETENTION,
    published: [BULK],
  });

  const scheduleTaskBody = implement(scheduleTask, async (attempt: Attempt, value) => {
    await ledger.applyEffect("schedule_task", value.label, factsOf(attempt));

    return ok({ label: value.label });
  });

  const hookTask = defineTask({
    name: "surface_codes_hook_task",
    input: h.runEndHookInput({ input: label, output: label }),
    output: label,
    execution,
    timeout: BODY_TIMEOUT,
  });

  const hookTaskBody = implement(hookTask, async (_attempt: Attempt, value) => ok({ label: value.input.label }));

  const gateTask = defineTask({ name: "surface_codes_gate_task", ...plain, timeout: GATED_BODY_TIMEOUT });

  const gateTaskBody = implement(gateTask, async (attempt: Attempt, value) => {
    await ledger.recordStart("gate", value.label, factsOf(attempt));
    const closed = await ledger.waitGate(GATE);

    if (closed !== undefined) {
      throw new Error(`gate ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("gate", value.label, factsOf(attempt));

    return ok({ label: value.label });
  });

  const drainTask = defineTask({ name: "surface_codes_drain_task", ...plain, timeout: Duration.seconds(30) });

  const drainTaskBody = implement(drainTask, async (attempt: Attempt, value) => {
    await ledger.recordStart("drain", value.label, factsOf(attempt));
    const end = performance.now() + 25_000;

    while (performance.now() < end) {
      const request = attempt.stopRequest();

      if (request.kind === "STOP_REQUESTED") {
        await ledger.applyEffect("stop_cause", `${value.label}:${request.cause}`, factsOf(attempt));

        return request;
      }

      await sleepMs(50);
    }

    throw new Error(`drain ${value.label}: no stop request reached the body`);
  });

  const inlineProbe = defineTask({
    name: "surface_codes_inline_probe",
    input: inlineIn,
    output: label,
    execution,
    timeout: INLINE_TIMEOUT,
  });

  const inlineProbeBody = implement(inlineProbe, async (attempt: Attempt, value) => {
    if (!value.watch) {
      await sleepMs(value.seconds * 1_000);

      return ok({ label: value.label });
    }

    const end = performance.now() + value.seconds * 1_000;

    while (performance.now() < end) {
      const request = attempt.stopRequest();

      if (request.kind === "STOP_REQUESTED") {
        await ledger.applyEffect("stop_cause", `${value.label}:${request.cause}`, factsOf(attempt));

        return request;
      }

      await sleepMs(50);
    }

    throw new Error(`inline probe ${value.label}: no stop request reached the body`);
  });

  const databaseStep = defineDatabaseStepTask({
    name: "surface_codes_database_step",
    input: label,
    output: label,
    timeout: BODY_TIMEOUT,
  });

  const databaseStepBody = implement(databaseStep, async (_tx, value) => ok({ label: value.label }));

  const graphText = defineTask({ name: "surface_codes_graph_text", ...plain, output: h.string() });
  const graphTextBody = implement(graphText, async (_attempt: Attempt, value) => ok(`graph:${value.label}`));

  const reusedWarm = defineTask({
    name: "surface_codes_reused_warm",
    ...plain,
    execution: "ISOLATED",
    queue: REUSED_QUEUE,
  });

  const reusedWarmBody = implement(reusedWarm, async (attempt: Attempt, value) => {
    await ledger.recordStart("reused_warm", value.label, factsOf(attempt));

    return ok({ label: value.label });
  });

  const reusedIsolated = defineTask({
    name: "surface_codes_reused_isolated",
    ...plain,
    execution: "ISOLATED",
    timeout: GATED_BODY_TIMEOUT,
    queue: REUSED_QUEUE,
  });

  const reusedIsolatedBody = implement(reusedIsolated, async (attempt: Attempt, value) => {
    await ledger.recordStart("reused_isolated", value.label, factsOf(attempt));
    const closed = await ledger.waitGate(REUSED_GATE);

    if (closed !== undefined) {
      throw new Error(`reused gate ${value.label}: the gate ${closed.gate} was never opened`);
    }

    return ok({ label: value.label });
  });

  const durable = { version: 1, input: label, output: label, execution, deadline: RunDeadline.after(WORKFLOW_DEADLINE) } as const;

  const refusedSend = defineDurableFunction({ name: "surface_codes_refused_send", ...durable });

  const refusedSendBody = implement(refusedSend, async (ctx, value) => {
    const refused = await ctx.send(echo, value, {
      delay: Duration.seconds(5),
      startBy: FirstAttempt(Duration.seconds(0)),
    });

    if (refused.kind !== "NOT_SENT") {
      throw new Error(`refused_send ${value.label}: the send with a deadline before its due time succeeded`);
    }

    return ok({ label: value.label });
  });

  const recordBig = defineDurableFunction({ name: "surface_codes_record_big", ...durable });

  const recordBigBody = implement(recordBig, async (ctx, value) => {
    ignore(await ctx.record(h.string(), () => "x".repeat(OVERSIZE_BYTES)));

    return ok({ label: value.label });
  });

  const publishBig = defineDurableFunction({ name: "surface_codes_publish_big", ...durable, published: [BULK] });

  const publishBigBody = implement(publishBig, async (ctx, value) => {
    await ctx.publish(BULK, "x".repeat(OVERSIZE_BYTES));

    return ok({ label: value.label });
  });

  const pausedSleep = defineDurableFunction({ name: "surface_codes_paused_sleep", ...durable, queue: PAUSED_QUEUE });

  const pausedSleepBody = implement(pausedSleep, async (ctx, value) => {
    await ctx.sleep(Duration.seconds(30));

    return ok({ label: value.label });
  });

  const pausedDeadline = defineDurableFunction({
    name: "surface_codes_paused_deadline",
    ...durable,
    deadline: RunDeadline.after(Duration.seconds(2)),
    queue: PAUSED_DEADLINE_QUEUE,
  });

  const pausedDeadlineBody = implement(pausedDeadline, async (_ctx, value) => ok({ label: value.label }));

  const limitedFlow = defineDurableFunction({ name: "surface_codes_limited_flow", ...durable, runLimit: LIMIT_A });
  const limitedFlowBody = implement(limitedFlow, async (_ctx, value) => ok({ label: value.label }));

  const limitedHolder = defineDurableFunction({
    name: "surface_codes_limited_holder",
    ...durable,
    runLimit: LIMIT_WAIT,
  });

  const limitedHolderBody = implement(limitedHolder, async (ctx, value) => {
    await ctx.sleep(Duration.seconds(30));

    return ok({ label: value.label });
  });

  const limitedWaiter = defineDurableFunction({
    name: "surface_codes_limited_waiter",
    ...durable,
    runLimit: LIMIT_WAIT,
  });

  const limitedWaiterBody = implement(limitedWaiter, async (_ctx, value) => ok({ label: value.label }));

  const limitedGraph = defineGraph({
    name: "surface_codes_limited_graph",
    ...durable,
    runLimit: GRAPH_LIMIT,
  });

  const limitedGraphBody = implement(limitedGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const node = g.task("gate", gateTask, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const publishedGraph = defineGraph({
    name: "surface_codes_published_graph",
    ...durable,
    output: h.string(),
    published: [BULK],
  });

  const publishedGraphBody = implement(publishedGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const node = g.task("pub", graphText, value, { publishAs: BULK });

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const endHookFlow = defineDurableFunction({
    name: "surface_codes_end_hook_flow",
    ...durable,
    endHooks: [EndHook.task(hookTask, { startWithin: Duration.milliseconds(HOOK_DEADLINE_MS) })],
  });

  const endHookFlowBody = implement(endHookFlow, async (_ctx, value) => ok({ label: value.label }));

  const inlineFlow = defineDurableFunction({ name: "surface_codes_inline_flow", ...durable });

  const inlineFlowBody = implement(inlineFlow, async (ctx, value) => {
    const warm = await ctx.runInlineStep(inlineProbe, {
      label: `${value.label}:warm`,
      seconds: INLINE_WARM_SECONDS,
      watch: false,
    });

    if (warm.kind === "NOT_COMPLETED") {
      return warm;
    }

    const watched = await ctx.runInlineStep(inlineProbe, {
      label: `${value.label}:watch`,
      seconds: INLINE_WATCH_SECONDS,
      watch: true,
    });

    switch (watched.kind) {
      case "COMPLETED":
        return ok(watched.value);
      case "NOT_COMPLETED":
        return watched.reason.kind === "BUILT_IN_FAILURE" ? ok({ label: watched.reason.code }) : watched;
      default:
        throw new Error(`inline_flow ${value.label}: the watched step ended ${JSON.stringify(watched)}`);
    }
  });

  const missingTask = defineTask({ name: "surface_codes_missing_task", ...plain });

  const missingHookTask = defineTask({
    name: "surface_codes_missing_hook_task",
    input: h.stepEndHookInput({ input: label, output: label }),
    output: label,
    execution,
    timeout: BODY_TIMEOUT,
  });
  // Version 2 of the workflow of `missingSegmentFlow`: the definitions do not list it.

  const segmentTarget = defineDurableFunction({ name: "surface_codes_segment_flow", ...durable, version: 2 });

  const missingSendFlow = defineDurableFunction({
    name: "surface_codes_missing_send",
    ...durable,
    otherTargets: [echo],
  });

  const missingSendFlowBody = implement(missingSendFlow, async (ctx, value) => {
    const kind = await sendUnlisted(ctx, missingTask, value);

    return ok({ label: kind === "SENT" ? value.label : "refused" });
  });

  const missingHookFlow = defineDurableFunction({
    name: "surface_codes_missing_hook",
    ...durable,
    otherTargets: [echo],
  });

  const missingHookFlowBody = implement(missingHookFlow, async (ctx, value) => {
    const step = await runStepWithUnlistedHook(ctx, echo, value, missingHookTask);

    switch (step.kind) {
      case "COMPLETED":
        return ok(step.value);
      case "NOT_COMPLETED":
        return step;
      default:
        throw new Error(`missing_hook ${value.label}: the step ended ${JSON.stringify(step)}`);
    }
  });

  const missingRetentionFlow = defineDurableFunction({ name: "surface_codes_missing_retention", ...durable });

  const missingRetentionFlowBody = implement(missingRetentionFlow, async (ctx, value) => {
    const sent = await ctx.send(echo, value, { retention: ABSENT_RETENTION });

    return ok({ label: sent.kind === "SENT" ? value.label : "refused" });
  });

  const missingSegmentFlow = defineDurableFunction({
    name: "surface_codes_segment_flow",
    ...durable,
    otherTargets: [echo],
  });

  const missingSegmentFlowBody = implement(missingSegmentFlow, async (ctx, value) => {
    const segment = newUnlistedSegment(ctx, segmentTarget, value);

    if (segment.kind !== "OK") {
      throw new Error(`missing_segment ${value.label}: new_segment refused: ${JSON.stringify(segment)}`);
    }

    return segment.value;
  });

  const cancelTaskByRunFlow = defineDurableFunction({
    name: "surface_codes_cancel_task_by_run",
    ...durable,
    signals: [Go],
    otherTargets: [drainTask],
  });

  const cancelTaskByRunFlowBody = implement(cancelTaskByRunFlow, async (ctx, value) => {
    const sent = await ctx.send(drainTask, value);

    if (sent.kind !== "SENT") {
      throw new Error(`cancel_task_by_run ${value.label}: send refused: ${JSON.stringify(sent)}`);
    }

    const arrived = await ctx.wait(Go.arrival({ matchKey: value.label }), { until: Duration.seconds(30) });

    if (arrived.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`cancel_task_by_run ${value.label}: signal did not arrive`);
    }

    const cancelled = await ctx.cancel(sent.run, { scope: "STOP_IF_RUNNING", reason: "stop by run" });

    if (cancelled.kind !== "APPLIED") {
      throw new Error(`cancel_task_by_run ${value.label}: cancel answered ${JSON.stringify(cancelled)}`);
    }

    const ended = await ctx.waitAll([ChangeOf.end(sent.run)], { until: Duration.seconds(30) });

    if (!Array.isArray(ended)) {
      throw new Error(`cancel_task_by_run ${value.label}: task end did not arrive`);
    }

    const [end] = ended;

    if (end.kind !== "NOT_COMPLETED" || end.reason.kind !== "CANCELLED") {
      throw new Error(`cancel_task_by_run ${value.label}: unexpected task end ${JSON.stringify(end)}`);
    }

    return ok({ label: end.reason.code });
  });

  const listed = {
    tasks: [
      echoBody,
      serializeBody,
      sharedTaskBody,
      isolatedTaskBody,
      limitedTaskBody,
      retryTaskBody,
      scheduleTaskBody,
      hookTaskBody,
      gateTaskBody,
      drainTaskBody,
      inlineProbeBody,
      databaseStepBody,
      graphTextBody,
      reusedWarmBody,
      reusedIsolatedBody,
    ],
    workflows: [
      refusedSendBody,
      recordBigBody,
      publishBigBody,
      pausedSleepBody,
      pausedDeadlineBody,
      limitedFlowBody,
      limitedHolderBody,
      limitedWaiterBody,
      limitedGraphBody,
      publishedGraphBody,
      endHookFlowBody,
      inlineFlowBody,
      missingSendFlowBody,
      missingHookFlowBody,
      missingRetentionFlowBody,
      missingSegmentFlowBody,
      cancelTaskByRunFlowBody,
    ],
  };

  const definitions = scenarioDefinitions({ ...listed, cluster: { storedValueLimit: StoredValueLimit.atMostBytes(STORED_VALUE_LIMIT_BYTES) } });
  const definitionsWithOtherClusterSettings = scenarioDefinitions({ ...listed, cluster: OTHER_CLUSTER_SETTINGS });

  cached = {
    definitions,
    definitionsWithOtherClusterSettings,
    echo,
    serialize,
    sharedTask,
    retryTask,
    scheduleTask,
    hookTask,
    drainTask,
    inlineProbe,
    databaseStep,
    reusedWarm,
    reusedIsolated,
    refusedSend,
    recordBig,
    publishBig,
    pausedSleep,
    pausedDeadline,
    limitedHolder,
    limitedWaiter,
    limitedGraph,
    publishedGraph,
    endHookFlow,
    inlineFlow,
    missingSendFlow,
    missingHookFlow,
    missingRetentionFlow,
    missingSegmentFlow,
    cancelTaskByRunFlow,
  };

  return cached;
}

let cachedAlternate: AlternateProgram | undefined;

export function alternateProgram(): AlternateProgram {
  if (cachedAlternate !== undefined) {
    return cachedAlternate;
  }

  const execution = "SHARED_ASYNC" as const;
  const label = h.object({ label: h.string() });
  const plain = { input: label, output: label, execution, timeout: BODY_TIMEOUT } as const;

  const limitedTask = defineTask({ name: "surface_codes_limited_task", ...plain, runLimit: LIMIT_B });
  const limitedTaskBody = implement(limitedTask, async (_attempt: Attempt, value) => ok({ label: value.label }));

  const databaseStepAsTask = defineTask({ name: "surface_codes_database_step", ...plain });

  const databaseStepAsTaskBody = implement(databaseStepAsTask, async (_attempt: Attempt, value) =>
    ok({ label: value.label }),
  );

  const limitedFlow = defineDurableFunction({
    name: "surface_codes_limited_flow",
    version: 1,
    input: label,
    output: label,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    runLimit: LIMIT_B,
  });

  const limitedFlowBody = implement(limitedFlow, async (_ctx, value) => ok({ label: value.label }));

  cachedAlternate = {
    definitions: scenarioDefinitions({
      tasks: [limitedTaskBody, databaseStepAsTaskBody],
      workflows: [limitedFlowBody],
      cluster: { storedValueLimit: StoredValueLimit.atMostBytes(STORED_VALUE_LIMIT_BYTES) },
    }),
    limitedTask,
    limitedFlow,
    databaseStepAsTask,
  };

  return cachedAlternate;
}

/** The base profile: two isolated processes, six async and six thread seats. */
export function worker(name = "surface-codes", isolated = 2): Worker {
  return mixedWorker(name, {
    isolated,
    sharedSeats: 6,
    sharedThread: 6,
  });
}

export function inlineWorker(): Worker {
  return {
    ...worker("surface-codes-inline"),
    workflows: {
      wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT,
      wakeUpTimeLimit: INLINE_WAKE_UP_LIMIT,
      wakeUpTimeSlice: INLINE_WAKE_UP_SLICE,
      linger: INLINE_WAKE_UP_LINGER,
    },
  };
}

export function isolatedOneWorker(): Worker {
  return worker("surface-codes-iso-one", 1);
}

export function appDatabase(url: string, schema: string): AppDatabase {
  return { name: APP_DATABASE_NAME, url, relayWake: { kind: "POLL", every: OUTBOX_POLL_EVERY }, schema };
}

export function outboxWorker(name = "surface-codes-outbox"): Worker {
  return worker(name);
}

function requiredEnvironment(name: string): string {
  const value = process.env[name];

  if (value === undefined || value === "") {
    throw new Error(`${name} is not set in this process`);
  }

  return value;
}

/** The app database of the outbox worker, from its environment. */
export function environmentAppDatabase(): AppDatabase {
  return appDatabase(requiredEnvironment(APP_DATABASE_URL_VARIABLE), requiredEnvironment(APP_DATABASE_SCHEMA_VARIABLE));
}
