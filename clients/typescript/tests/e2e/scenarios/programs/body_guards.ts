// Scenario VER-02, body guards: concurrent journal calls, a swallowed suspend and an undeclared step target.
//
// - `concurrent`: the body starts `ctx.now()` and `ctx.newId()` at the same time through an alias of `Promise.all`,
//   so the static scan sees no concurrency call; the second context call meets the in-flight latch and the run
//   quarantines.
// - `swallow`: the body catches the suspend and returns; the core sees a body that returned after its suspend was
//   armed and quarantines `DURABLE_SUSPEND_SWALLOWED`.
// - `undeclared`: the body calls `ctx.runStep` through a plain helper with an alias of the context, so the bounds of
//   the body scan do not list the task in the version's `step_definitions`; the call quarantines
//   `STEP_NOT_IN_DEFINITIONS` before a step row is written.

import {
  Definitions,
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
  type WorkflowContext,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";

export const SUSPEND_SLEEP = Duration.seconds(1);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;

export interface GuardIn {
  readonly label: string;
}

export interface GuardDone {
  readonly label: string;
}

async function runStepThroughAlias(
  ctxLike: WorkflowContext,
  task: TaskDefinition<GuardIn, GuardDone, never>,
  value: GuardIn,
): Promise<StepOutcome<GuardDone, never>> {
  return await ctxLike.runStep(task, value);
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly concurrent: DurableFunctionDefinition<GuardIn, GuardDone, never>;
  readonly swallow: DurableFunctionDefinition<GuardIn, GuardDone, never>;
  readonly undeclared: DurableFunctionDefinition<GuardIn, GuardDone, never>;
  readonly guardStep: TaskDefinition<GuardIn, GuardDone, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const guardStep = defineTask({
    name: "ver02_guard_step",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const concurrent = defineDurableFunction({
    name: "ver02_guard_concurrent",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const swallow = defineDurableFunction({
    name: "ver02_guard_swallow",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const undeclared = defineDurableFunction({
    name: "ver02_guard_undeclared",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    otherTargets: [concurrent],
  });

  const guardStepBody = implement(guardStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("guard_step", value.label, facts);
    await ledger.applyEffect("guard_step", value.label, facts);

    return ok({ label: value.label });
  });

  const concurrentBody = implement(concurrent, async (ctx, value) => {
    const all = Promise.all.bind(Promise);

    await all([ctx.now(), ctx.newId()]);

    return ok({ label: value.label });
  });

  const swallowBody = implement(swallow, async (ctx, value) => {
    try {
      await ctx.sleep(SUSPEND_SLEEP);
    } catch (error) {
      void error;
    }

    return ok({ label: value.label });
  });

  const undeclaredBody = implement(undeclared, async (ctx, value) => {
    const ctxAlias = ctx;
    const outcome = await runStepThroughAlias(ctxAlias, guardStep, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`ver02_guard_undeclared: guard_step ended ${JSON.stringify(outcome)}`);
  });

  const definitions: DefinitionsType = Definitions({
    tasks: [guardStepBody],
    workflows: [concurrentBody, swallowBody, undeclaredBody],
  });

  const result: Program = {
    mode,
    definitions,
    concurrent,
    swallow,
    undeclared,
    guardStep,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `body-guards-${mode}`;
}
