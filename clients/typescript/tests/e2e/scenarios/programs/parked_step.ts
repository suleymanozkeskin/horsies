// Scenario CTL-05 parked steps: a claimed step and a retry-due step across a pause and resume.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const RETRY_DELAY = Duration.seconds(3);
export const BLOCKER_GATE = "parked_blocker";

export const Busy = defineError("PARKED_BUSY", h.object({ key: h.string() }));

export interface ClaimIn {
  readonly key: string;
}

export interface StepDone {
  readonly key: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly parked: DurableFunctionDefinition<ClaimIn, StepDone, never>;
  readonly dueRetry: DurableFunctionDefinition<ClaimIn, StepDone, never>;
  readonly blocker: TaskDefinition<ClaimIn, StepDone, never>;
  readonly step: TaskDefinition<ClaimIn, StepDone, never>;
  readonly retryStep: TaskDefinition<ClaimIn, StepDone, ReturnType<typeof Busy>>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "ISOLATED" as const;

  const blocker = defineTask({
    name: "parked_blocker",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const blockerBody = implement(blocker, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("blocker", value.key, facts);
    const closed = await ledger.waitGate(BLOCKER_GATE);

    if (closed !== undefined) {
      throw new Error(`blocker ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("blocker", value.key, facts);

    return ok({ key: value.key });
  });

  const step = defineTask({
    name: "parked_step",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const stepBody = implement(step, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("step", value.key, facts);
    await ledger.applyEffect("step", value.key, facts);

    return ok({ key: value.key });
  });

  const retryStep = defineTask({
    name: "parked_retry_step",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    errors: [Busy],
    timeout: BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [Busy] }),
    retention: RETENTION,
  });

  const retryBody = implement(retryStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("retry_step", value.key, facts);

    if (attempt.number === 1) {
      return err(Busy({ key: value.key }));
    }

    await ledger.applyEffect("retry_step", value.key, facts);

    return ok({ key: value.key });
  });

  const parked = defineDurableFunction({
    name: "parked_run",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    otherTargets: [step],
  });

  const parkedBody = implement(parked, async (ctx, value) => {
    const outcome = await ctx.startStep(step, value);
    const outcomes = await ctx.waitAllList([outcome]);
    const first = outcomes[0];

    if (first === undefined) {
      throw new Error("parked_run: no outcome from wait_all_list");
    }

    if (first.kind === "COMPLETED") {
      return ok(first.value);
    }

    if (first.kind === "NOT_COMPLETED") {
      return first;
    }

    throw new Error(`parked_run: unexpected wait_all_list result ${JSON.stringify(first)}`);
  });

  const dueRetry = defineDurableFunction({
    name: "parked_due_retry",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    otherTargets: [retryStep],
  });

  const dueRetryBody = implement(dueRetry, async (ctx, value) => {
    const outcome = await ctx.runStep(retryStep, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`parked_due_retry: unexpected run_step result ${JSON.stringify(outcome)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [blockerBody, stepBody, retryBody],
    workflows: [parkedBody, dueRetryBody],
  });

  const result: Program = { definitions, parked, dueRetry, blocker, step, retryStep };
  cached = result;

  return result;
}

export function workerProfile(_mode: Mode, prefetch: boolean): WorkerProfileOptions {
  return {
    isolated: 1,
    sharedSeats: 4,
    sharedThread: 4,
    ...(prefetch ? { prefetchBuffer: 1 } : {}),
  };
}

export function workerName(prefetch: boolean): string {
  return prefetch ? "parked-prefetch" : "parked-no-prefetch";
}
