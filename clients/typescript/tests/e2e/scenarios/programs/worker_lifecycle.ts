// Scenario WRK-02: a durable function served by every worker entry under a worker kill and a SIGTERM drain.
//
// The durable function `run` runs two queued steps: `hold` records its start, waits at the gate `hold:<key>` and returns,
// and `step` records its start and applies the effect `step` under the key. `hold` retries on the process-loss codes, so a
// worker killed or drained while `hold` stands at the gate loses that attempt and completes it on the next start of the
// program.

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
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const SHUTDOWN_WAIT_LIMIT = Duration.seconds(2);

/** The shutdown wait limit of the program's workers: shorter than the gate wait, so a drain ends the held attempt. */
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const HOLD_ATTEMPTS = 2;

export interface RunIn {
  readonly key: string;
}

export interface Done {
  readonly key: string;
}

export function holdGate(key: string): string {
  return `hold:${key}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly run: DurableFunctionDefinition<RunIn, Done, never>;
  readonly hold: TaskDefinition<RunIn, Done, never>;
  readonly step: TaskDefinition<RunIn, Done, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const holdRetry = Retry.fixed({ maxAttempts: HOLD_ATTEMPTS, delay: RETRY_DELAY, on: [...LOSS_CODES] });

  const hold = defineTask({
    name: "wrk02_hold",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: holdRetry,
    retention: RETENTION,
  });

  const holdBody = implement(hold, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("hold", value.key, facts);
    const closed = await ledger.waitGate(holdGate(value.key));

    if (closed !== undefined) {
      throw new Error(`hold ${value.key}: the gate ${closed.gate} was never opened`);
    }

    return ok({ key: value.key });
  });

  const step = defineTask({
    name: "wrk02_step",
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

  const run = defineDurableFunction({
    name: "wrk02_run",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const runBody = implement(run, async (ctx, value) => {
    const held = await ctx.runStep(hold, value);

    if (held.kind === "NOT_COMPLETED") {
      return held;
    }

    if (held.kind !== "COMPLETED") {
      throw new Error(`run ${value.key}: hold ended ${JSON.stringify(held)}`);
    }

    const done = await ctx.runStep(step, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`run ${value.key}: step ended ${JSON.stringify(done)}`);
  });

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: [holdBody, stepBody], workflows: [runBody] }),
    run,
    hold,
    step,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return {
    isolated: ISOLATED_PROCESSES,
    sharedSeats: SEATS_PER_SHARED_PROCESS,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}

export function workerName(mode: Mode): string {
  return `wrk02-${mode}`;
}
