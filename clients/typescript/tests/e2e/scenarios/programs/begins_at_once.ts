// Program for concurrent wake-up begin live tests.
//
// The worker has 80 shared async seats in one child process. That derives a
// parent pool of 8 connections (4 places for concurrent begins) and opens 4
// connections at once in the child. All wake-ups share one queue so a test can
// pause the queue, enqueue runs together, lock one run, and resume the queue.

import {
  Queue,
  RunDeadline,
  defineDurableFunction,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";

import {
  BEAT_INTERVAL,
  CLAIM_LEASE,
  LIVENESS_MARGIN,
  MAX_DRAIN_TIME,
  RETENTION,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  WAKE_UP_CRASH_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  scenarioDefinitions,
} from "./common.ts";

/** Derives parent pool size 8 (4 begin places) and opens 4 child connections at once. */
export const SHARED_SEATS = 80;
export const QUEUE = Queue("begins_at_once_queue", { priority: 20 });

export interface RunIn {
  readonly key: string;
}

export interface Done {
  readonly key: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly quick: DurableFunctionDefinition<RunIn, Done, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const keyPayload = h.object({ key: h.string() });

  const quick = defineDurableFunction({
    name: "begins_at_once_quick",
    version: 1,
    input: keyPayload,
    output: keyPayload,
    execution: executionOf("shared_async"),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    queue: QUEUE,
  });

  const body = implement(quick, async (_ctx, value) => ok({ key: value.key }));

  cached = {
    definitions: scenarioDefinitions({ tasks: [], workflows: [body] }),
    quick,
  };

  return cached;
}

export function worker(): Worker {
  return {
    name: "begins-at-once",
    sharedAsync: {
      count: 1,
      seatsPerProcess: SHARED_SEATS,
      maxDrainTime: MAX_DRAIN_TIME,
    },
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT },
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}
