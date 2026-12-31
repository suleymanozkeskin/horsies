// Scenario MOD-02: noisy neighbours of a shared child process.
//
// The durable function `watch` starts the queued step `held_step` and then runs the inline step `held_inline`: the
// wake-up holds its seat in the shared child while the inline step stands at a gate, and the queued step holds another
// seat of the same child at the same gate. The task `culprit` then spoils the child: its first attempt blocks the event
// loop of the shared child for `BLOCK_SECONDS`.
//
// Every body records its start in the ledger and the first apply of its effect under the run's key. The worker of this
// program has `wakeUpCrashLimit` 1: one counted wake-up crash quarantines the run, so a wake-up that the worker kills
// as a neighbour must not be counted. The task `quick` records its start and completes: new work that arrives while a
// child drains.
//
// In the mode `shared_thread` the definitions hold the tasks only, because the TypeScript client runs no wake-up on a
// thread seat.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type Schema,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
  type Worker,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BEAT_INTERVAL,
  CLAIM_LEASE,
  GATED_BODY_TIMEOUT,
  LIVENESS_MARGIN,
  RETENTION,
  RETRY_DELAY,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const HOLD_GATE = "noisy-hold";
export const BLOCK_SECONDS = 30;

/** The timeout of the thread culprit: its body blocks its thread, so the timeout leaves it stuck. */
export const THREAD_CULPRIT_TIMEOUT = Duration.seconds(1);

/** How long the first attempt of the culprit blocks its child: far above the time the worker needs to find the block
 * (a few seconds, plus the drain of the neighbours on a shared seat), so the worker kills the child before the body
 * ends by itself. */
export const ASYNC_CULPRIT_TIMEOUT = Duration.seconds(60);

/** The timeout of the async culprit: above `BLOCK_SECONDS` (a blocked loop cannot run a timeout). */
export const MAX_DRAIN_TIME = Duration.seconds(3);

/** The drain bound of the shared children (the catalog's 3 s): the time that a stuck child gives its neighbours. */
export const WAKE_UP_CRASH_LIMIT = 1;

/** One counted crash quarantines a run: a neighbour kill must not count. */
export const INLINE_STEP_TIMEOUT = Duration.seconds(30);
export const SEATS_PER_SHARED_PROCESS = 6;
export const ISOLATED_PROCESSES = 2;

/** The drain bound of the shared children, and the two times of the program that must stay on their side of it. */
export interface DrainTimes {
  readonly name: string;
  readonly maxDrainTime: Duration;
  /** Above `maxDrainTime`: the worker kills the child while the culprit still blocks it. */
  readonly culpritBlocksForSeconds: number;
  /** Above `maxDrainTime`, so the inline step is a neighbour and not a second stuck body; below the wake-up time limit
   * of the worker (60 s). */
  readonly inlineStepTimeout: Duration;
}

export const CATALOG_DRAIN: DrainTimes = {
  name: "catalog",
  maxDrainTime: MAX_DRAIN_TIME,
  culpritBlocksForSeconds: BLOCK_SECONDS,
  inlineStepTimeout: INLINE_STEP_TIMEOUT,
};

/** A drain that lasts longer than the 30 s between two snapshots of a worker, so `ops.health` shows the draining child. */
export const SNAPSHOT_SEEN_DRAIN: DrainTimes = {
  name: "snapshot_seen",
  maxDrainTime: Duration.seconds(40),
  culpritBlocksForSeconds: 120,
  inlineStepTimeout: Duration.seconds(55),
};

export interface Hold {
  readonly key: string;
}

export interface Held {
  readonly key: string;
}

export interface Spoil {
  readonly key: string;
}

export interface Spoiled {
  readonly key: string;
}

/** The inline step ended with a built-in code (its wake-up was killed with its child): the code's text. */
export interface InlineLost {
  readonly code: string;
}

export type InlineResult = Held | InlineLost;

export interface Watched {
  readonly key: string;
  readonly step: Held;
  readonly inline: InlineResult;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly watch: DurableFunctionDefinition<Hold, Watched, never>;
  readonly heldStep: TaskDefinition<Hold, Held, never>;
  readonly heldInline: TaskDefinition<Hold, Held, never>;
  readonly culprit: TaskDefinition<Spoil, Spoiled, never>;
  readonly quick: TaskDefinition<Hold, Held, never>;
}

/** Block the event loop of this process for `seconds`, as a synchronous sleep does. */
function blockEventLoop(seconds: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, seconds * 1000);
}

/** The inline step has no retry policy: a kill of its wake-up ends it with the code of the kill, and the body goes on
 * with that fact (a durable body decides what a lost step means to it). */
export function inlineResult(outcome: StepOutcome<Held, never>): InlineResult {
  if (outcome.kind === "COMPLETED") {
    return { key: outcome.value.key };
  }

  if (outcome.kind === "NOT_COMPLETED" && outcome.reason.kind === "BUILT_IN_FAILURE") {
    return { code: String(outcome.reason.code) };
  }

  throw new Error(`the inline step ended with an unexpected outcome: ${JSON.stringify(outcome)}`);
}

const programs = new Map<string, Program>();

export function program(mode: Mode, drain: DrainTimes = CATALOG_DRAIN): Program {
  const key = `${mode}:${drain.name}`;
  const existing = programs.get(key);

  if (existing !== undefined) {
    return existing;
  }

  if (mode === "isolated") {
    throw new Error("MOD-02 runs on shared seats only: an isolated body has no neighbour");
  }

  const execution = executionOf(mode);

  const neighbourRetry = Retry.fixed({
    maxAttempts: 2,
    delay: RETRY_DELAY,
    on: ["NEIGHBOUR_BLOCKED_LOOP", "NEIGHBOUR_STUCK"],
  });

  const culpritRetry = Retry.fixed({
    maxAttempts: 2,
    delay: RETRY_DELAY,
    on: ["TASK_BLOCKED_EVENT_LOOP", "TASK_STUCK", "TASK_TIMEOUT"],
  });

  const heldStep = defineTask({
    name: "mod02_held_step",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: neighbourRetry,
    retention: RETENTION,
  });

  const heldStepBody = implement(heldStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("step", value.key, facts);
    const closed = await ledger.waitGate(HOLD_GATE);

    if (closed !== undefined) {
      throw new Error(`step ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("step", value.key, facts);

    return ok({ key: value.key });
  });

  const heldInline = defineTask({
    name: "mod02_held_inline",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: drain.inlineStepTimeout,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const heldInlineBody = implement(heldInline, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("inline", value.key, facts);
    const closed = await ledger.waitGate(HOLD_GATE);

    if (closed !== undefined) {
      throw new Error(`inline ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("inline", value.key, facts);

    return ok({ key: value.key });
  });

  const culprit = defineTask({
    name: "mod02_culprit",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: mode === "shared_thread" ? THREAD_CULPRIT_TIMEOUT : ASYNC_CULPRIT_TIMEOUT,
    retry: culpritRetry,
    retention: RETENTION,
  });

  const culpritBody = implement(culprit, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("culprit", value.key, facts);

    if (attempt.number === 1) {
      blockEventLoop(drain.culpritBlocksForSeconds); // blocks the event loop of the shared child on purpose
    }

    await ledger.applyEffect("culprit", value.key, facts);

    return ok({ key: value.key });
  });

  const quick = defineTask({
    name: "mod02_quick",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
  });

  const quickBody = implement(quick, async (attempt: Attempt, value) => {
    await ledger.recordStart("quick", value.key, factsOf(attempt));

    return ok({ key: value.key });
  });

  const inlineSchema = h.object({
    key: h.optional(h.string()),
    code: h.optional(h.string()),
  }) as unknown as Schema<InlineResult>;

  const watch = defineDurableFunction({
    name: "mod02_watch",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({
      key: h.string(),
      step: h.object({ key: h.string() }),
      inline: inlineSchema,
    }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const watchBody = implement(watch, async (ctx, value) => {
    const pending = await ctx.startStep(heldStep, value);
    const inline = inlineResult(await ctx.runInlineStep(heldInline, value));
    const [stepped] = await ctx.waitAll([pending]);

    if (stepped === undefined) {
      throw new Error("watch: waitAll gave no outcome");
    }

    if (stepped.kind === "COMPLETED") {
      return ok({ key: value.key, step: { key: stepped.value.key }, inline });
    }

    if (stepped.kind === "NOT_COMPLETED") {
      return stepped;
    }

    throw new Error(`watch: a step end that the step does not have: ${JSON.stringify(stepped)}`);
  });

  const taskBodies: TaskImplementation[] = [heldStepBody, heldInlineBody, culpritBody, quickBody];
  const workflowBodies: WorkflowImplementation[] = mode === "shared_async" ? [watchBody] : [];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    watch,
    heldStep,
    heldInline,
    culprit,
    quick,
  };

  programs.set(key, result);

  return result;
}

/** One shared child of the mode under test, and isolated children for the retry of the culprit; the crash limit is
 * `WAKE_UP_CRASH_LIMIT`. */
export function worker(mode: Mode, drain: DrainTimes = CATALOG_DRAIN): Worker {
  if (mode === "isolated") {
    throw new Error("MOD-02 runs on shared seats only: an isolated body has no neighbour");
  }

  const sharedThread = { count: 1, seatsPerProcess: SEATS_PER_SHARED_PROCESS, maxDrainTime: drain.maxDrainTime };

  return {
    name: `mod02-${mode}`,
    isolated: { count: ISOLATED_PROCESSES },
    sharedAsync: {
      count: 1,
      seatsPerProcess: SEATS_PER_SHARED_PROCESS,
      maxDrainTime: drain.maxDrainTime,
    },
    ...(mode === "shared_thread" ? { sharedThread } : {}),
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT },
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}
