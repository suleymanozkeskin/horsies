// Scenario FLT-05: a rolling restart under a durable run.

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
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETRY_DELAY,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;
export const STEP_ATTEMPTS = 2;
export const QUICK_KEYS = ["k1", "k2", "k4", "k5", "k7", "k8"] as const;
export const DRAIN_KEY = "h-drain";
export const LONG_KEY = "h-long";
export const STEP_ORDER = ["k1", "k2", DRAIN_KEY, "k4", "k5", LONG_KEY, "k7", "k8"] as const;
export const HELD_KEYS = [DRAIN_KEY, LONG_KEY] as const;

export function holdGate(key: string): string {
  return `hold:${key}`;
}

export interface BatchIn {
  readonly batchId: string;
}

export interface StepIn {
  readonly batchId: string;
  readonly key: string;
}

export interface StepDone {
  readonly key: string;
}

export interface BatchDone {
  readonly batchId: string;
  readonly keys: readonly string[];
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly onboardingBatch: DurableFunctionDefinition<BatchIn, BatchDone, never>;
  readonly quick: TaskDefinition<StepIn, StepDone, never>;
  readonly held: TaskDefinition<StepIn, StepDone, never>;
}

const programs = new Map<Mode, Program>();

function isHeldKey(key: string): boolean {
  return key === DRAIN_KEY || key === LONG_KEY;
}

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const retry = Retry.fixed({ maxAttempts: STEP_ATTEMPTS, delay: RETRY_DELAY, on: LOSS_CODES });

  const quick = defineTask({
    name: "flt05_quick",
    input: h.object({ batchId: h.string(), key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry,
    retention: RETENTION,
  });

  const quickBody = implement(quick, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("quick", value.key, facts);
    await ledger.applyEffect("quick", value.key, facts);

    return ok({ key: value.key });
  });

  const held = defineTask({
    name: "flt05_held",
    input: h.object({ batchId: h.string(), key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry,
    retention: RETENTION,
  });

  const heldBody = implement(held, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("held", value.key, facts);
    const closed = await ledger.waitGate(holdGate(value.key));

    if (closed !== undefined) {
      throw new Error(`held ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("held", value.key, facts);

    return ok({ key: value.key });
  });

  const onboardingBatch = defineDurableFunction({
    name: "flt05_onboarding_batch",
    version: 1,
    input: h.object({ batchId: h.string() }),
    output: h.object({ batchId: h.string(), keys: h.array(h.string()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const onboardingBatchBody = implement(onboardingBatch, async (ctx, value) => {
    const done: string[] = [];

    for (const key of STEP_ORDER) {
      const outcome = await ctx.runStep(isHeldKey(key) ? held : quick, { batchId: value.batchId, key }, { among: [held, quick] });

      if (outcome.kind === "COMPLETED") {
        done.push(outcome.value.key);
      } else if (outcome.kind === "NOT_COMPLETED") {
        return outcome;
      } else {
        throw new Error(`onboarding_batch: a step end that the step does not have: ${JSON.stringify(outcome)}`);
      }
    }

    return ok({ batchId: value.batchId, keys: done });
  });

  const taskBodies: TaskImplementation[] = [quickBody, heldBody];
  const workflowBodies: WorkflowImplementation[] = [onboardingBatchBody];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    onboardingBatch,
    quick,
    held,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `flt05-${mode}`;
}
