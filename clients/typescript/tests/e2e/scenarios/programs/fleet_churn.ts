// Scenario FLT-10 fleet churn: ten durable runs, each starts twenty queued steps under a per-creating-run limit and a
// queue cap, then waits for two signals while the fleet loses workers.

import {
  Cap,
  Duration,
  Queue,
  Retry,
  RunDeadline,
  RunLimit,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type TaskDefinition,
  type WorkflowContext,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  factsOf,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const RUNS = 10;
export const STEPS_PER_RUN = 20;
export const SIGNALS_PER_RUN = 2;
export const TOTAL_STEPS = RUNS * STEPS_PER_RUN;
export const STEP_TASK_NAME = "flt10_step";
export const STEP_LIMIT_NAME = "flt10_churn_steps";
export const STEP_LIMIT_MAX_OPEN = 4;

/** One more than the async seats of three workers. Four workers serve the steps, so each of them holds one when the queue
 * is full, also a worker that came later: a worker whose step ends can take the next one before the others. */
export const STEP_QUEUE_CAP = 7;
export const STEP_ATTEMPTS = 5;
export const STEP_WORK_MS = 6000;
export const WAIT_WINDOW = Duration.minutes(10);
export const SHARED_SEATS = 2;
export const MIXED_ISOLATED = 3;
export const ISOLATED_ONLY_CHILDREN = 3;

export const STEP_LIMIT = RunLimit(STEP_LIMIT_NAME, {
  initialMaxOpen: STEP_LIMIT_MAX_OPEN,
  whenFull: "WAIT",
});

export const STEP_QUEUE = Queue("flt10_churn_steps", { priority: 5, cap: Cap.atMost(STEP_QUEUE_CAP) });

export const FleetSignal = defineSignal({
  name: "flt10_churn_signal",
  payload: h.object({ amount: h.int() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface ChurnIn {
  readonly label: string;
}

export interface ChurnOut {
  readonly label: string;
  readonly steps: number;
  readonly signals: number;
}

export interface StepIn {
  readonly label: string;
  readonly number: number;
}

export interface StepDone {
  readonly label: string;
  readonly number: number;
}

export function stepKey(label: string, number: number): string {
  return `${label}:${number}`;
}

export function expectedStepsSum(): number {
  return (STEPS_PER_RUN * (STEPS_PER_RUN + 1)) / 2;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly churn: DurableFunctionDefinition<ChurnIn, ChurnOut, never>;
  readonly step: TaskDefinition<StepIn, StepDone, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const step = defineTask({
    name: STEP_TASK_NAME,
    input: h.object({ label: h.string(), number: h.int() }),
    output: h.object({ label: h.string(), number: h.int() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: STEP_ATTEMPTS, delay: RETRY_DELAY, on: [...LOSS_CODES] }),
    retention: RETENTION,
    runLimit: STEP_LIMIT.perCreatingRun(),
    queue: STEP_QUEUE,
  });

  const stepBody = implement(step, async (attempt: Attempt, value: StepIn) => {
    const key = stepKey(value.label, value.number);
    const facts = factsOf(attempt);

    await ledger.recordStart("step", key, facts);
    await new Promise<void>((resolve) => {
      setTimeout(resolve, STEP_WORK_MS);
    });
    await ledger.applyEffect("step", key, facts);

    return ok({ label: value.label, number: value.number });
  });

  const churn = defineDurableFunction({
    name: "flt10_churn",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string(), steps: h.int(), signals: h.int() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [FleetSignal],
    otherTargets: [step],
  });

  const churnBody = implement(churn, async (ctx: WorkflowContext, value: ChurnIn) => {
    const pending = [];

    for (let number = 1; number <= STEPS_PER_RUN; number += 1) {
      pending.push(await ctx.startStep(step, { label: value.label, number }));
    }

    let signalTotal = 0;

    for (let received = 0; received < SIGNALS_PER_RUN; received += 1) {
      const answer = await ctx.wait(FleetSignal.arrival({ matchKey: value.label }), {
        until: WAIT_WINDOW,
      });

      if (answer.kind !== "SIGNAL_RECEIVED") {
        throw new Error(`${value.label}: no fleet signal within the wait window`);
      }

      signalTotal += answer.payload.amount;
    }

    let stepTotal = 0;
    const outcomes = await ctx.waitAllList(pending);

    for (const outcome of outcomes) {
      if (outcome.kind === "COMPLETED") {
        stepTotal += outcome.value.number;
      } else if (outcome.kind === "NOT_COMPLETED") {
        return outcome;
      } else {
        throw new Error(`${value.label}: unexpected step outcome ${JSON.stringify(outcome)}`);
      }
    }

    return ok({ label: value.label, steps: stepTotal, signals: signalTotal });
  });

  const definitions = scenarioDefinitions({
    tasks: [stepBody],
    workflows: [churnBody],
  });

  const result: Program = { definitions, churn, step };
  cached = result;

  return result;
}

export function workerProfile(kind: "mixed" | "isolated" | "shared"): WorkerProfileOptions {
  switch (kind) {
    case "mixed":
      return { isolated: MIXED_ISOLATED, sharedSeats: SHARED_SEATS, sharedThread: SHARED_SEATS };
    case "isolated":
      return { isolated: ISOLATED_ONLY_CHILDREN, sharedSeats: SHARED_SEATS };
    case "shared":
      return { sharedSeats: SHARED_SEATS, sharedThread: SHARED_SEATS };
  }
}

export function workerName(kind: "mixed" | "isolated" | "shared"): string {
  return `flt10-${kind}`;
}
