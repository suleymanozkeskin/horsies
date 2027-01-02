// Scenario MOD-03: an inline step that the wake-up time limit stops.
//
// The worker's `wakeUpTimeLimit` is 3 s. The check refuses an inline step whose own timeout is not below that limit, so
// the step that the limit stops is one that starts late in the wake-up: `long_inline` runs the inline step `nap` twice
// in one wake-up. The first nap (1 s) ends. The second nap (5 s, own timeout 2.5 s) is still running when the wake-up
// reaches 3 s. The wake-up ends by its time limit; the next wake-up records the second nap as ended with
// `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT`, and the body goes on with that fact.
//
// The body of the nap wakes after the limit, reads its stop request and applies no effect. A body that does not read the
// request goes on and applies it: `tests/e2e/body_ends_live.test.ts` runs that body.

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
  sharedExecutionOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const WAKE_UP_TIME_LIMIT = Duration.seconds(3);

/** The limit of the scenario (the catalog's 3 s). */
export const WAKE_UP_TIME_SLICE = Duration.seconds(1);
export const WAKE_UP_LINGER = Duration.seconds(1);

/** Slice and linger: their sum is below the limit (`WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`). */
export const NAP_TIMEOUT = Duration.milliseconds(2_500);

/** The inline task's own timeout: below `WAKE_UP_TIME_LIMIT` (`INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). */
export const WARM_SECONDS = 1;
export const LONG_SECONDS = 5;
export const WAKE_UP_CRASH_LIMIT = 3;
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;

export interface LongIn {
  readonly key: string;
}

export interface NapIn {
  readonly key: string;
  readonly label: string;
  readonly seconds: number;
}

export interface Napped {
  readonly key: string;
  readonly label: string;
}

export interface LongReport {
  readonly key: string;
  readonly warm: Napped;
  /** The built-in code (its text) that the second nap ended with. */
  readonly longNapCode: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly longInline: DurableFunctionDefinition<LongIn, LongReport, never>;
  readonly nap: TaskDefinition<NapIn, Napped, never>;
}

export function napKey(key: string, label: string): string {
  return `${key}:${label}`;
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

  const nap = defineTask({
    name: "mod03_nap",
    input: h.object({ key: h.string(), label: h.string(), seconds: h.float() }),
    output: h.object({ key: h.string(), label: h.string() }),
    execution: sharedExecutionOf(mode),
    timeout: NAP_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const napBody = implement(nap, async (attempt: Attempt, value) => {
    const key = napKey(value.key, value.label);
    const facts = factsOf(attempt);

    await ledger.recordStart("nap", key, facts);
    await sleepMs(value.seconds * 1000);

    // JavaScript cannot stop this body at the limit: it reads the stop request before its effect.
    const stop = attempt.stopRequest();

    if (stop.kind === "STOP_REQUESTED") {
      return stop;
    }

    await ledger.applyEffect("nap", key, facts);

    return ok({ key: value.key, label: value.label });
  });

  const longInline = defineDurableFunction({
    name: "mod03_long_inline",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({
      key: h.string(),
      warm: h.object({ key: h.string(), label: h.string() }),
      longNapCode: h.string(),
    }),
    execution: executionOf(mode),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const longInlineBody = implement(longInline, async (ctx, value) => {
    let warm: Napped;

    const first = await ctx.runInlineStep(nap, {
      key: value.key,
      label: "warm",
      seconds: WARM_SECONDS,
    });

    if (first.kind === "COMPLETED") {
      warm = { key: first.value.key, label: first.value.label };
    } else if (first.kind === "NOT_COMPLETED") {
      return first;
    } else {
      throw new Error(`long_inline: a step end that the step does not have: ${JSON.stringify(first)}`);
    }

    const second = await ctx.runInlineStep(nap, {
      key: value.key,
      label: "long",
      seconds: LONG_SECONDS,
    });

    if (second.kind === "COMPLETED") {
      return ok({ key: value.key, warm, longNapCode: "COMPLETED" });
    }

    if (second.kind === "NOT_COMPLETED") {
      if (second.reason.kind === "BUILT_IN_FAILURE") {
        return ok({ key: value.key, warm, longNapCode: String(second.reason.code) });
      }

      return second;
    }

    throw new Error(`long_inline: a step end that the step does not have: ${JSON.stringify(second)}`);
  });

  const taskBodies: TaskImplementation[] = [napBody];
  const workflowBodies: WorkflowImplementation[] = [longInlineBody];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    longInline,
    nap,
  };

  programs.set(mode, result);

  return result;
}

/** The worker of one mode: isolated 2, one shared async process with 4 seats, and the wake-up time policy. */
export function worker(mode: Mode): Worker {
  return {
    name: `mod03-${mode}`,
    isolated: { count: ISOLATED_PROCESSES },
    sharedAsync: {
      count: 1,
      seatsPerProcess: SEATS_PER_SHARED_PROCESS,
      maxDrainTime: MAX_DRAIN_TIME,
    },
    workflows: {
      wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT,
      wakeUpTimeLimit: WAKE_UP_TIME_LIMIT,
      wakeUpTimeSlice: WAKE_UP_TIME_SLICE,
      linger: WAKE_UP_LINGER,
    },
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
