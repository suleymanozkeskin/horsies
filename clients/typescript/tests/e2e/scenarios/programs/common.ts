// What every scenario program shares: the seat modes the TypeScript client supports, the worker profile, and the
// ledger facts of an attempt.

import {
  Duration,
  Retention,
  type ExecutionKind,
  type Worker,
} from "../../../../horsies/src/index.ts";

import type { AttemptFacts } from "../ledger.ts";
import * as ledger from "../ledger.ts";

/** The TypeScript client supports ISOLATED and SHARED_ASYNC seats. It has no SHARED_THREAD seat
 * (`SUPPORTED_EXECUTION_KINDS` has those two kinds). */
export type Mode = "isolated" | "shared_async";

export const MODES: readonly Mode[] = ["isolated", "shared_async"];

export function executionOf(mode: Mode): ExecutionKind {
  return mode === "isolated" ? "ISOLATED" : "SHARED_ASYNC";
}

/** The execution of a task declared on a shared seat (an inline step is never isolated). The TypeScript client has no
 * thread seat, so a shared-seat task on every mode uses the shared async seat. */
export function sharedExecutionOf(_mode: Mode): ExecutionKind {
  return "SHARED_ASYNC";
}

export const RETRY_DELAY = Duration.seconds(1);

export const BODY_TIMEOUT = Duration.seconds(60);

export const GATED_BODY_TIMEOUT = Duration.milliseconds(ledger.GATE_BOUND_MS + 60_000);

export const WORKFLOW_DEADLINE = Duration.minutes(15);

export const MAX_DRAIN_TIME = Duration.seconds(5);

export const WAKE_UP_CRASH_LIMIT = 3;

// The liveness of every scenario worker: short, so that a killed worker is declared dead after
// self_stop_after + liveness_margin = 4 s (the death span) and its work is recovered soon after.
export const CLAIM_LEASE = Duration.seconds(3);
export const BEAT_INTERVAL = Duration.seconds(1);
export const SELF_STOP_AFTER = Duration.seconds(3);
export const LIVENESS_MARGIN = Duration.seconds(1);
export const DEATH_SPAN_MS = SELF_STOP_AFTER.microseconds / 1000 + LIVENESS_MARGIN.microseconds / 1000;
export const SHUTDOWN_WAIT_LIMIT = Duration.seconds(10);

export const RETENTION = Retention.days(7);

export interface WorkerProfileOptions {
  readonly isolated: number;
  readonly sharedSeats: number;
  readonly databaseStepConnections?: number;
}

export function mixedWorker(name: string, options: WorkerProfileOptions): Worker {
  return {
    name,
    isolated: { count: options.isolated },
    sharedAsync: {
      count: 1,
      seatsPerProcess: options.sharedSeats,
      maxDrainTime: MAX_DRAIN_TIME,
      ...(options.databaseStepConnections === undefined
        ? {}
        : { databaseStepConnections: options.databaseStepConnections }),
    },
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT },
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}

export function factsOf(attempt: {
  readonly operationKey: string;
  readonly number: number;
  readonly fencingToken: number;
}): AttemptFacts {
  return {
    operationKey: attempt.operationKey,
    attempt: attempt.number,
    fencingToken: attempt.fencingToken,
  };
}
