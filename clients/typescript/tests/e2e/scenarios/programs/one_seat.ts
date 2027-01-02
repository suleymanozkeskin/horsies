// Scenario MOD-04: durable runs on a worker with one seat of their mode.
//
// The worker has exactly one seat of the mode under test (one isolated child, or one shared child with one seat). The
// durable function `chain3` runs three queued steps in a row; each step works 1 s and has a timeout of 2 s. A wake-up
// that waits for its step lingers on its seat for `LINGER` (30 s, far above a step): the step can start only because
// the lingering wake-up gives its seat to it (linger preemption). Two runs of `chain3` compete for the one seat.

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
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BEAT_INTERVAL,
  CLAIM_LEASE,
  LIVENESS_MARGIN,
  MAX_DRAIN_TIME,
  RETENTION,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const STEPS_PER_RUN = 3;
export const STEP_WORK = Duration.seconds(1);
export const STEP_TIMEOUT = Duration.seconds(2);
export const LINGER = Duration.seconds(30);

/** How long an idle wake-up keeps its seat waiting for a quick completion: far above the time of a step, so a step
 * that shares the only seat with its lingering wake-up starts within `LINGER` only by preemption. */
export const WAKE_UP_TIME_LIMIT = Duration.seconds(60);
export const WAKE_UP_TIME_SLICE = Duration.seconds(10);

/** Slice and linger sum to 40 s, below the limit (`WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`). */
export const WAKE_UP_CRASH_LIMIT = 3;

export interface ChainIn {
  readonly run: string;
}

export interface Chained {
  readonly run: string;
  readonly steps: number;
}

export interface StepIn {
  readonly run: string;
  readonly number: number;
}

export interface Stepped {
  readonly run: string;
  readonly number: number;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly chain3: DurableFunctionDefinition<ChainIn, Chained, never>;
  readonly work: TaskDefinition<StepIn, Stepped, never>;
}

export function stepKey(run: string, number: number): string {
  return `${run}:${String(number)}`;
}

function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const work = defineTask({
    name: "mod04_work",
    input: h.object({ run: h.string(), number: h.int() }),
    output: h.object({ run: h.string(), number: h.int() }),
    execution,
    timeout: STEP_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const workBody = implement(work, async (attempt: Attempt, value) => {
    const key = stepKey(value.run, value.number);
    const facts = factsOf(attempt);

    await ledger.recordStart("step", key, facts);
    await sleepMs(STEP_WORK.microseconds / 1000);
    await ledger.applyEffect("step", key, facts);

    return ok({ run: value.run, number: value.number });
  });

  const chain3 = defineDurableFunction({
    name: "mod04_chain3",
    version: 1,
    input: h.object({ run: h.string() }),
    output: h.object({ run: h.string(), steps: h.int() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const chain3Body = implement(chain3, async (ctx, value) => {
    for (let number = 1; number <= STEPS_PER_RUN; number += 1) {
      const outcome = await ctx.runStep(work, { run: value.run, number });

      if (outcome.kind === "COMPLETED") {
        continue;
      }

      if (outcome.kind === "NOT_COMPLETED") {
        return outcome;
      }

      throw new Error(`chain3: a step end that the step does not have: ${JSON.stringify(outcome)}`);
    }

    return ok({ run: value.run, steps: STEPS_PER_RUN });
  });

  const taskBodies: TaskImplementation[] = [workBody];
  const workflowBodies: WorkflowImplementation[] = [chain3Body];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    chain3,
    work,
  };

  programs.set(mode, result);

  return result;
}

/** A worker with exactly one seat, of the kind that `mode` names. */
export function worker(mode: Mode): Worker {
  const policy = {
    wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT,
    wakeUpTimeLimit: WAKE_UP_TIME_LIMIT,
    wakeUpTimeSlice: WAKE_UP_TIME_SLICE,
    linger: LINGER,
  };

  const liveness = {
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };

  switch (mode) {
    case "isolated":
      return {
        name: "mod04-isolated",
        isolated: { count: 1 },
        workflows: policy,
        ...liveness,
      };
    case "shared_async":
      return {
        name: "mod04-shared-async",
        sharedAsync: {
          count: 1,
          seatsPerProcess: 1,
          maxDrainTime: MAX_DRAIN_TIME,
        },
        workflows: policy,
        ...liveness,
      };
    case "shared_thread":
      return {
        name: "mod04-shared-thread",
        sharedThread: {
          count: 1,
          seatsPerProcess: 1,
          maxDrainTime: MAX_DRAIN_TIME,
        },
        workflows: policy,
        ...liveness,
      };
    default:
      return mode satisfies never;
  }
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 1 };
}
