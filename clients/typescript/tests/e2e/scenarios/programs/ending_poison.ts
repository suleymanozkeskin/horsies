// Scenario VER-02, R29p: a run cancelled with LET_RUNNING_STEPS_FINISH while its wake-up crashes in its inline step.
//
// A worker whose `wakeUpCrashLimit` is 1 serves the durable function `ver02_ending_poison`. The body runs the inline
// step `ver02_ending_poison_step`, which records its start, waits at the gate `ending_poison`, then kills its own
// process with SIGKILL. The test cancels the run with LET_RUNNING_STEPS_FINISH while the step waits at the gate, opens
// the gate, and expects the run to end: the crash of a body that a cancel met does not count. The run end hook `ver02_ending_hook` starts only
// at the final end.

import {
  Duration,
  EndHook,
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
  RunDeadline,
  type RunEndHookInput,
  type TaskDefinition,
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
  scenarioDefinitions,
  type Mode,
} from "./common.ts";

export const INLINE_TIMEOUT = Duration.seconds(45);
/** The inline step's timeout: below the wake-up time limit (60 s). */

export const ENDING_CRASH_LIMIT = 1;
/** One crash reaches the limit. It quarantines an active run, and not a run that a cancel ends. */

export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;
export const GATE = "ending_poison";

/** A worker with this variable set to `1` runs the fixed build: the inline step returns and kills nothing. */
export const FIX_VARIABLE = "PERENNIAL_E2E_ENDING_POISON_FIX";
export const LABEL = "ending";

export const EndingNote = defineSignal({
  name: "ver02_ending_note",
  payload: h.object({ text: h.string() }),
  bufferLimit: 1,
});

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
  readonly poisonStep: TaskDefinition<Label, Done, never>;
  readonly hook: TaskDefinition<RunEndHookInput<Label, Done, never>, Done, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const labelSchema = h.object({ label: h.string() });
  const doneSchema = h.object({ label: h.string() });

  const poisonStep = defineTask({
    name: "ver02_ending_poison_step",
    input: labelSchema,
    output: doneSchema,
    execution: "SHARED_ASYNC",
    timeout: INLINE_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const hook = defineTask({
    name: "ver02_ending_hook",
    input: h.runEndHookInput({ input: labelSchema, output: doneSchema }),
    output: doneSchema,
    execution,
    timeout: Duration.seconds(60),
    retry: Retry.none(),
    retention: RETENTION,
  });

  const poison = defineDurableFunction({
    name: "ver02_ending_poison",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    endHooks: [EndHook.task(hook)],
    signals: [EndingNote],
  });

  const poisonStepBody = implement(poisonStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ending_poison", value.label, facts);
    const closed = await ledger.waitGate(GATE);

    if (closed !== undefined) {
      throw new Error(`ending_poison ${value.label}: the gate ${closed.gate} was never opened`);
    }

    if (process.env[FIX_VARIABLE] === "1") {
      return ok({ label: value.label });
    }

    process.kill(process.pid, "SIGKILL");
    throw new Error("ending_poison: the process outlived its own SIGKILL");
  });

  const hookBody = implement(hook, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const label = value.input.label;

    await ledger.recordStart("ending_hook", label, facts);
    await ledger.applyEffect("ending_hook", label, facts);

    return ok({ label });
  });

  const poisonBody = implement(poison, async (ctx, value) => {
    const outcome = await ctx.runInlineStep(poisonStep, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`ver02_ending_poison: poison_step ended ${JSON.stringify(outcome)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [poisonStepBody, hookBody],
    workflows: [poisonBody],
  });

  const result: Program = {
    mode,
    definitions,
    poison,
    poisonStep,
    hook,
  };

  programs.set(mode, result);

  return result;
}

export function worker(mode: Mode): Worker {
  return {
    name: `ending-poison-${mode}`,
    isolated: { count: ISOLATED_PROCESSES },
    sharedAsync: { count: 1, seatsPerProcess: SEATS_PER_SHARED_PROCESS, maxDrainTime: MAX_DRAIN_TIME },
    sharedThread: { count: 1, seatsPerProcess: SEATS_PER_SHARED_PROCESS, maxDrainTime: MAX_DRAIN_TIME },
    workflows: { wakeUpCrashLimit: ENDING_CRASH_LIMIT },
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}
