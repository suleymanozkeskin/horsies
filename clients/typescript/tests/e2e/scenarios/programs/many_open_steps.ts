// A durable function with more waiting steps than the engine ends in one batch.
//
// - `heldStep` is a task on the queue `HELD`. The scenario pauses that queue first, so no run of the task begins.
// - The durable function `fanOut` starts as many steps of `heldStep` as its input says, and waits for the signal `StopThem`.
//   Then it stops all of them with one `stopSteps` call and gives their number.

import {
  Duration,
  Queue,
  Retry,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type Pending,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  scenarioDefinitions,
  type WorkerProfileOptions,
} from "./common.ts";

export const HELD = Queue("many_open_steps_held", { priority: 50 });

/** One more than the engine ends in one batch (`END_BATCH_MAXIMUM` of `core/model/src/core/defaults.rs`, 64). */
export const STEPS = 65;

/** The until bound of the wait: far above the scenario, so only the signal or the end of the run ends the wait. */
export const WAIT_WINDOW = Duration.minutes(5);

export const StopThem = defineSignal({
  name: "many_open_steps_stop_them",
  payload: h.object({ reason: h.string() }),
  bufferLimit: 1,
});

/** How many steps the function starts, and how many it stopped. */
export interface StepCount {
  readonly steps: number;
}

export interface StepNumber {
  readonly number: number;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly heldStep: TaskDefinition<StepNumber, StepNumber, never>;
  readonly fanOut: DurableFunctionDefinition<StepCount, StepCount, never>;
}

let built: Program | undefined;

export function program(): Program {
  if (built !== undefined) {
    return built;
  }

  const stepNumber = h.object({ number: h.int() });
  const stepCount = h.object({ steps: h.int() });

  const heldStep = defineTask({
    name: "many_open_steps_held_step",
    input: stepNumber,
    output: stepNumber,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: HELD,
  });

  const heldStepBody = implement(heldStep, async (attempt: Attempt, value) => {
    await ledger.recordStart("held_step", String(value.number), factsOf(attempt));

    return ok({ number: value.number });
  });

  const fanOut = defineDurableFunction({
    name: "many_open_steps_fan_out",
    version: 1,
    input: stepCount,
    output: stepCount,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [StopThem],
  });

  const fanOutBody = implement(fanOut, async (ctx, value) => {
    const steps: Pending<StepOutcome<StepNumber, never>>[] = [];

    for (let number = 1; number <= value.steps; number += 1) {
      steps.push(await ctx.startStep(heldStep, { number }));
    }

    const ended = await ctx.wait(StopThem.arrival(),{ until: WAIT_WINDOW });

    if (ended.kind === "TIME_REACHED") {
      throw new Error("no stop came within the window of the wait");
    }

    await ctx.stopSteps(steps);

    return ok({ steps: steps.length });
  });

  built = {
    definitions: scenarioDefinitions({ tasks: [heldStepBody], workflows: [fanOutBody] }),
    heldStep,
    fanOut,
  };

  return built;
}

export const PROFILE: WorkerProfileOptions = { isolated: 1, sharedSeats: 2 };
export const WORKER_NAME = "many-open-steps";
