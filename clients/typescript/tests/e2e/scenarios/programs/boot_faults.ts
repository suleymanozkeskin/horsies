// Scenario MOD-06: child boot faults while runs wait for their first seat.
//
// The program is one task and one durable function (`boot_durable` runs the task as its step). The worker has exactly
// one child process slot of the mode under test. The environment of the worker process picks the boot fault
// (`E2E_BOOT_FAULT`) and a budget file (`E2E_BOOT_BUDGET`) that holds how many boots still fail; every boot of a child
// takes one from the budget while it is above 0:
// - `raise`: the child start hook raises;
// - `hang`: the child start hook blocks far past its `maxDuration`;
// - `loop`: a child process throws an EMFILE error while its app module loads, before it is ready (the module checks
//   the child state that the launcher records: only a child process fails).
// `none` is a worker with no fault.

import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type ChildProcessStart,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
  type Worker,
} from "../../../../perennial/src/index.ts";
import { readChildProcessState } from "../../../../perennial/src/engine/child_process_state.ts";

import * as ledger from "../ledger.ts";
import {
  BEAT_INTERVAL,
  BODY_TIMEOUT,
  CLAIM_LEASE,
  LIVENESS_MARGIN,
  MAX_DRAIN_TIME,
  RETENTION,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const FAULT_VARIABLE = "E2E_BOOT_FAULT";
export const BUDGET_VARIABLE = "E2E_BOOT_BUDGET";
export const HOOK_BOUND = Duration.seconds(3);

/** The `maxDuration` of the start hook. */
export const HANG_SECONDS = 60;

/** How long a hanging hook blocks: far past `HOOK_BOUND`, so only the bound ends the boot. */
export const WAKE_UP_CRASH_LIMIT = 3;
export const SHARED_SEATS = 4;

export type BootFault = "none" | "raise" | "hang" | "loop";

export interface Job {
  readonly key: string;
}

export interface Done {
  readonly key: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly bootDurable: DurableFunctionDefinition<Job, Done, never>;
  readonly bootTask: TaskDefinition<Job, Done, never>;
}

/** Lower the budget in the file by one when it is above 0; true when it was. */
export function takeOneFailure(budgetPath: string): boolean {
  const left = Number.parseInt(readFileSync(budgetPath, "ascii").trim() || "0", 10);

  if (!Number.isSafeInteger(left)) {
    throw new Error(`the boot budget ${JSON.stringify(budgetPath)} is not a whole number`);
  }

  if (left <= 0) {
    return false;
  }

  writeFileSync(budgetPath, String(left - 1), { encoding: "ascii" });

  return true;
}

function bootFaultFromEnvironment(): BootFault {
  const raw = process.env[FAULT_VARIABLE] ?? "none";

  switch (raw) {
    case "none":
    case "raise":
    case "hang":
    case "loop":
      return raw;
    default:
      throw new Error(`${FAULT_VARIABLE} must be one of none, raise, hang, loop, got ${JSON.stringify(raw)}`);
  }
}

// `loop`: a child process throws EMFILE while its app module loads, so it ends before it is ready. The parent worker is
// not a child process: its launcher state is undefined, and its module load does not fail.
if (bootFaultFromEnvironment() === "loop" && readChildProcessState() !== undefined) {
  const budgetPath = process.env[BUDGET_VARIABLE];

  if (budgetPath === undefined) {
    throw new Error(`${BUDGET_VARIABLE} is not set in the child process`);
  }

  if (takeOneFailure(budgetPath)) {
    const error: NodeJS.ErrnoException = new Error("Too many open files: the child could not create its event loop");

    error.code = "EMFILE";
    throw error;
  }
}

function blockEventLoop(seconds: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, seconds * 1000);
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const bootTask = defineTask({
    name: "mod06_boot_task",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const bootTaskBody = implement(bootTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("boot", value.key, facts);
    await ledger.applyEffect("boot", value.key, facts);

    return ok({ key: value.key });
  });

  const bootDurable = defineDurableFunction({
    name: "mod06_boot_durable",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const bootDurableBody = implement(bootDurable, async (ctx, value) => {
    const outcome = await ctx.runStep(bootTask, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`boot_durable: a step end that the step does not have: ${JSON.stringify(outcome)}`);
  });

  const taskBodies: TaskImplementation[] = [bootTaskBody];
  const workflowBodies: WorkflowImplementation[] = [bootDurableBody];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    bootDurable,
    bootTask,
  };

  programs.set(mode, result);

  return result;
}

/** The file, beside the budget file, that a hook which fails writes the pid of its process to. */
export const HOOK_PID_FILE = "hook_pid";

function recordHookProcess(budgetPath: string): void {
  writeFileSync(path.join(path.dirname(budgetPath), HOOK_PID_FILE), String(process.pid), { encoding: "ascii" });
}

/** The child start hook of a fault that the hook injects; undefined for the faults that it does not. */
function startHook(fault: BootFault): ChildProcessStart | undefined {
  const budgetPath = process.env[BUDGET_VARIABLE] ?? "";

  switch (fault) {
    case "raise":
      return {
        run: async () => {
          if (takeOneFailure(budgetPath)) {
            recordHookProcess(budgetPath);
            throw new Error("boot fault: the start hook failed on purpose");
          }
        },
        maxDuration: HOOK_BOUND,
      };
    case "hang":
      return {
        run: async () => {
          if (takeOneFailure(budgetPath)) {
            recordHookProcess(budgetPath);
            blockEventLoop(HANG_SECONDS);
          }
        },
        maxDuration: HOOK_BOUND,
      };
    case "none":
    case "loop":
      return undefined;
    default:
      return fault satisfies never;
  }
}

export function worker(mode: Mode): Worker {
  const policy = { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT };

  const liveness = {
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };

  const childProcessStart = startHook(bootFaultFromEnvironment());

  switch (mode) {
    case "isolated": {
      const base: Worker = {
        name: "mod06-isolated",
        isolated: { count: 1 },
        workflows: policy,
        ...liveness,
      };

      return childProcessStart === undefined ? base : { ...base, childProcessStart };
    }

    case "shared_async": {
      const base: Worker = {
        name: "mod06-shared-async",
        sharedAsync: {
          count: 1,
          seatsPerProcess: SHARED_SEATS,
          maxDrainTime: MAX_DRAIN_TIME,
        },
        workflows: policy,
        ...liveness,
      };

      return childProcessStart === undefined ? base : { ...base, childProcessStart };
    }

    case "shared_thread": {
      const base: Worker = {
        name: "mod06-shared-thread",
        sharedThread: {
          count: 1,
          seatsPerProcess: SHARED_SEATS,
          maxDrainTime: MAX_DRAIN_TIME,
        },
        workflows: policy,
        ...liveness,
      };

      return childProcessStart === undefined ? base : { ...base, childProcessStart };
    }

    default:
      return mode satisfies never;
  }
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: SHARED_SEATS };
}
