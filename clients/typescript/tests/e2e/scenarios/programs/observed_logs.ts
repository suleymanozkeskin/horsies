// Scenario OBS-01: durable runs on a live worker that writes JSON log lines to stderr.
//
// The durable function `e13p_duty` runs the shared task `e13p_slow`, whose body sleeps past its one-second timeout. The
// deadline log line names the task run, its attempt and its step in the API text form.
//
// The durable function `e13p_held` blocks its isolated child past the wake-up time limit and the cancel grace, so the
// worker kills the child. Its worker has a wake-up crash limit of 1: the run is quarantined after that one wake-up, and
// the log line names the run and that wake-up.
//
// The worker apps set `Telemetry(logs=JSON)`.

import {
  Duration,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type TaskDefinition,
  type Worker,
} from "../../../../horsies/src/index.ts";

import { getAddon, unwrapSync } from "../../../../horsies/src/engine/bridge.ts";
import type { NativeEnvelope } from "../../../../horsies/src/native/call/envelope.ts";
import {
  BEAT_INTERVAL,
  CLAIM_LEASE,
  LIVENESS_MARGIN,
  RETENTION,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  scenarioDefinitions,
  type WorkerProfileOptions,
} from "./common.ts";

interface LogLevelsAddon {
  setLogLevels(levels: {
    readonly defaultLevel: "INFO";
    readonly loggers: readonly [];
  }): NativeEnvelope<undefined>;
}

/** Raise the process log threshold to INFO, as the Python scenario raises its root logger level. */
export function enableInfoLogs(): void {
  const addon = getAddon() as Partial<LogLevelsAddon>;

  if (addon.setLogLevels === undefined) {
    throw new Error("the addon has no setLogLevels");
  }

  const setLogLevels = addon.setLogLevels.bind(addon);

  unwrapSync("setLogLevels", () => setLogLevels({ defaultLevel: "INFO", loggers: [] }));
}

export const STEP_TIMEOUT = Duration.seconds(1);
export const SLOW_SLEEP = Duration.seconds(5);

/** The wake-up time limit of the worker that serves `e13p_held`. */
export const HELD_TIME_LIMIT = Duration.seconds(2);
const HELD_TIME_SLICE = Duration.milliseconds(500);
const HELD_LINGER = Duration.milliseconds(500);

/** The body of `e13p_held` blocks its child for longer than the limit and the cancel grace: the worker ends it. */
const HELD_SLEEP_MS = 120_000;

export interface LogIn {
  readonly label: string;
}

export interface LogOut {
  readonly label: string;
  readonly timedOut: boolean;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly duty: DurableFunctionDefinition<LogIn, LogOut, never>;
  readonly slow: TaskDefinition<LogIn, LogOut, never>;
}

let cached: Program | undefined;

function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const logIn = h.object({ label: h.string() });
  const logOut = h.object({ label: h.string(), timedOut: h.bool() });

  const slow = defineTask({
    name: "e13p_slow",
    input: logIn,
    output: logOut,
    execution: "SHARED_ASYNC",
    timeout: STEP_TIMEOUT,
    retention: RETENTION,
  });

  const duty = defineDurableFunction({
    name: "e13p_duty",
    version: 1,
    input: logIn,
    output: logOut,
    execution: "SHARED_ASYNC",
    deadline: Duration.minutes(10),
    retention: RETENTION,
  });

  const slowBody = implement(slow, async (_attempt, value) => {
    await sleepMs(SLOW_SLEEP.microseconds / 1000);

    return ok({ label: value.label, timedOut: false });
  });

  const dutyBody = implement(duty, async (ctx, value) => {
    const outcome = await ctx.runStep(slow, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return ok({ label: value.label, timedOut: true });
    }

    throw new Error(`e13p_duty: slow ended ${JSON.stringify(outcome)}`);
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [slowBody],
      workflows: [dutyBody],
    }),
    duty,
    slow,
  };

  return cached;
}

export interface HeldProgram {
  readonly definitions: DefinitionsType;
  readonly held: DurableFunctionDefinition<LogIn, LogOut, never>;
}

let cachedHeld: HeldProgram | undefined;

export function heldProgram(): HeldProgram {
  if (cachedHeld !== undefined) {
    return cachedHeld;
  }

  const held = defineDurableFunction({
    name: "e13p_held",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string(), timedOut: h.bool() }),
    execution: "ISOLATED",
    deadline: Duration.minutes(10),
    retention: RETENTION,
  });

  const heldBody = implement(held, async (_ctx, value) => {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, HELD_SLEEP_MS);

    return ok({ label: value.label, timedOut: false });
  });

  cachedHeld = { definitions: scenarioDefinitions({ tasks: [], workflows: [heldBody] }), held };

  return cachedHeld;
}

export function heldWorker(): Worker {
  return {
    name: "e13p-held-worker",
    isolated: { count: 1 },
    workflows: {
      wakeUpCrashLimit: 1,
      wakeUpTimeLimit: HELD_TIME_LIMIT,
      wakeUpTimeSlice: HELD_TIME_SLICE,
      linger: HELD_LINGER,
    },
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}

export function profile(): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 2 };
}

export function workerName(): string {
  return "e13p-worker";
}
