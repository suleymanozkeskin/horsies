// Scenario MOD-04, the linger and the suspend: a wake-up that waits for its queued steps beside a free seat.
//
// - `runHeldStep` runs the queued step `heldStep`. The step waits on its own queue `mod04_held_steps`, and its body stands
//   at the gate `mod04_held_step:<run>`: a scenario holds the step at the queue (a pause) or in its body (the gate).
// - `runQuickSteps` runs `QUICK_STEPS` queued steps one after the other. Each body works `QUICK_WORK`.
//
// The worker has two seats of the mode, so a step runs beside its lingering wake-up and never asks for its seat.
//
// The workers keep the default liveness of Perennial. A statement of a worker may wait one `beatInterval` for a lock (30 s,
// core/db/src/db/deadline.rs), and a silent worker is declared dead only after the death span of 185 s
// (core/worker/src/worker/liveness.rs: selfStopAfter 120 s + beatInterval 30 s + child kill wait 5 s + livenessMargin 30 s). Both
// are far above the holds and the bounds of the scenario.

import {
  Duration,
  Queue,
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
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  MAX_DRAIN_TIME,
  RETENTION,
  SHUTDOWN_WAIT_LIMIT,
  WAKE_UP_CRASH_LIMIT,
  executionOf,
  factsOf,
  scenarioDefinitions,
  type PortedMode,
} from "./common.ts";

export const QUICK_STEPS = 3;

/** The work of a quick step. A step begins only after the commit that made it, and its wake-up goes straight to the
 * wait after that commit; so each end comes during a wait. */
export const QUICK_WORK = Duration.milliseconds(500);

/** The time that a scenario has to lock a row while the wake-up lingers. The step body begins 0.15 to 0.25 s after
 * its wake-up (Python client, 16 cores, three test processes at once), and one poll of the harness is 0.2 s. */
export const SHORT_LINGER = Duration.seconds(8);

/** Far above the time from one step end to the next, 0.7 to 0.9 s (Python client, 16 cores, three test processes at
 * once). */
export const LONG_LINGER = Duration.seconds(20);

/** A wake-up lingers only inside its time slice. The three quick steps have ended 2.2 to 2.4 s after its begin
 * (Python client, 16 cores, three test processes at once). The slice and the longest linger stay below the wake-up
 * time limit of 60 s (`WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`). */
export const TIME_SLICE = Duration.seconds(30);

/** One seat for the wake-up and one for its step. */
export const SEATS = 2;

export const HELD_STEPS = Queue("mod04_held_steps", { priority: 50 });

export function heldGate(run: string): string {
  return `mod04_held_step:${run}`;
}

export function quickKey(run: string, number: number): string {
  return `${run}:${String(number)}`;
}

export interface RunIn {
  readonly run: string;
}

export interface Ran {
  readonly run: string;
  readonly steps: number;
}

export interface StepIn {
  readonly key: string;
}

export interface Stepped {
  readonly key: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly heldStep: TaskDefinition<StepIn, Stepped, never>;
  readonly quickStep: TaskDefinition<StepIn, Stepped, never>;
  readonly runHeldStep: DurableFunctionDefinition<RunIn, Ran, never>;
  readonly runQuickSteps: DurableFunctionDefinition<RunIn, Ran, never>;
}

function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

const programs = new Map<PortedMode, Program>();

export function program(mode: PortedMode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const step = h.object({ key: h.string() });
  const ran = h.object({ run: h.string(), steps: h.int() });

  const heldStep = defineTask({
    name: "mod04_held_step",
    input: step,
    output: step,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: HELD_STEPS,
  });

  const heldStepBody = implement(heldStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("held_step", value.key, facts);
    const closed = await ledger.waitGate(heldGate(value.key));

    if (closed !== undefined) {
      throw new Error(`held_step ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("held_step", value.key, facts);

    return ok({ key: value.key });
  });

  const quickStep = defineTask({
    name: "mod04_quick_step",
    input: step,
    output: step,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const quickStepBody = implement(quickStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("quick_step", value.key, facts);
    await sleepMs(QUICK_WORK.microseconds / 1000);
    await ledger.applyEffect("quick_step", value.key, facts);

    return ok({ key: value.key });
  });

  const runHeldStep = defineDurableFunction({
    name: "mod04_run_held_step",
    version: 1,
    input: h.object({ run: h.string() }),
    output: ran,
    execution,
    deadline: RunDeadline.NO_DEADLINE,
    retention: RETENTION,
  });

  const runHeldStepBody = implement(runHeldStep, async (ctx, value) => {
    const outcome = await ctx.runStep(heldStep, { key: value.run });

    return outcome.kind === "COMPLETED" ? ok({ run: value.run, steps: 1 }) : outcome;
  });

  const runQuickSteps = defineDurableFunction({
    name: "mod04_run_quick_steps",
    version: 1,
    input: h.object({ run: h.string() }),
    output: ran,
    execution,
    deadline: RunDeadline.NO_DEADLINE,
    retention: RETENTION,
  });

  const runQuickStepsBody = implement(runQuickSteps, async (ctx, value) => {
    for (let number = 1; number <= QUICK_STEPS; number += 1) {
      const outcome = await ctx.runStep(quickStep, { key: quickKey(value.run, number) });

      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }
    }

    return ok({ run: value.run, steps: QUICK_STEPS });
  });

  const result: Program = {
    definitions: scenarioDefinitions({
      tasks: [heldStepBody, quickStepBody],
      workflows: [runHeldStepBody, runQuickStepsBody],
    }),
    heldStep,
    quickStep,
    runHeldStep,
    runQuickSteps,
  };

  programs.set(mode, result);

  return result;
}

/** A worker with `SEATS` seats of `mode` and the default liveness. */
export function worker(mode: PortedMode, linger: Duration): Worker {
  const common = {
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT, wakeUpTimeSlice: TIME_SLICE, linger },
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };

  switch (mode) {
    case "isolated":
      return { name: "mod04-two-seats-isolated", isolated: { count: SEATS }, ...common };
    case "shared_async":
      return {
        name: "mod04-two-seats-shared-async",
        sharedAsync: { count: 1, seatsPerProcess: SEATS, maxDrainTime: MAX_DRAIN_TIME },
        ...common,
      };
  }
}
