// Scenario FLT-06: a poison wake-up and its neighbour.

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
  type NotCompleted,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";
import type { StepEndReason, StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const INLINE_HOLD_TIMEOUT = Duration.seconds(50);
export const INLINE_TIMEOUT = Duration.seconds(30);
export const POISON_TRIES = 8;
export const NEIGHBOUR_TRIES = 4;
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;
export const NEIGHBOUR_GATE = "neighbour";
export const POISON_LABEL = "poison";
export const NEIGHBOUR_LABEL = "neighbour";

export interface Label {
  readonly label: string;
}

export interface Done {
  readonly label: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly poison: DurableFunctionDefinition<Label, Done, never>;
  readonly neighbour: DurableFunctionDefinition<Label, Done, never>;
  readonly killSelf: TaskDefinition<Label, Done, never>;
  readonly holdInline: TaskDefinition<Label, Done, never>;
  readonly finish: TaskDefinition<Label, Done, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const killSelf = defineTask({
    name: "flt06_kill_self",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: INLINE_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const killSelfBody = implement(killSelf, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("poison", value.label, facts);
    process.kill(process.pid, "SIGKILL");
    throw new Error("kill_self: the process outlived its own SIGKILL");
  });

  const holdInline = defineTask({
    name: "flt06_hold_inline",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: INLINE_HOLD_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const holdInlineBody = implement(holdInline, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("neighbour", value.label, facts);
    const closed = await ledger.waitGate(NEIGHBOUR_GATE);

    if (closed !== undefined) {
      throw new Error(`hold_inline ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("neighbour", value.label, facts);

    return ok({ label: value.label });
  });

  const finish = defineTask({
    name: "flt06_finish",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const finishBody = implement(finish, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("finish", value.label, facts);
    await ledger.applyEffect("finish", value.label, facts);

    return ok({ label: value.label });
  });

  const poison = defineDurableFunction({
    name: "flt06_poison",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const poisonBody = implement(poison, async (ctx, value) => {
    let failure: NotCompleted<StepEndReason> | undefined;

    for (let attempt = 0; attempt < POISON_TRIES; attempt += 1) {
      const outcome = await ctx.runInlineStep(killSelf, value);

      if (outcome.kind === "COMPLETED") {
        return ok(outcome.value);
      }

      if (outcome.kind === "NOT_COMPLETED") {
        failure = outcome;
      }
    }

    if (failure === undefined) {
      throw new Error("poison: no inline step outcome");
    }

    return failure;
  });

  const neighbour = defineDurableFunction({
    name: "flt06_neighbour",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const neighbourBody = implement(neighbour, async (ctx, value) => {
    let held: StepOutcome<Done, never> | undefined;

    for (let attempt = 0; attempt < NEIGHBOUR_TRIES; attempt += 1) {
      const outcome = await ctx.runInlineStep(holdInline, value);

      if (outcome.kind === "COMPLETED") {
        held = outcome;
        break;
      }

      if (outcome.kind === "NOT_COMPLETED") {
        held = outcome;
      }
    }

    if (held === undefined) {
      throw new Error("neighbour: no inline step outcome");
    }

    if (held.kind !== "COMPLETED") {
      return held;
    }

    const finished = await ctx.runStep(finish, value);

    if (finished.kind === "COMPLETED") {
      return ok(finished.value);
    }

    if (finished.kind === "NOT_COMPLETED") {
      return finished;
    }

    throw new Error(`neighbour: finish ended ${JSON.stringify(finished)}`);
  });

  const taskBodies: TaskImplementation[] = [killSelfBody, holdInlineBody, finishBody];
  const workflowBodies: WorkflowImplementation[] = [poisonBody, neighbourBody];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    poison,
    neighbour,
    killSelf,
    holdInline,
    finish,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `flt06-${mode}`;
}
