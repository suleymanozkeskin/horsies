// Scenario QUE-01 extra tasks: claim order of a retried run, a claim that no seat began, and a late release.
//
// - `orderedRetry` fails with `RetryLater` on its first attempt after the gate `queue_claims_retry` opens.
// - `orderedOk` completes at once.
// - `hold` waits at the gate `queue_claims_hold:<key>`, also through a database outage, and retries on the process-loss
//   codes.
// - `quick` completes at once.
// - `quickGated` waits at the gate `queue_claims_quick:<key>`.
// - `gatedRetry` fails with `RetryLater` on its first attempt and completes on its second. Each attempt waits at a gate
//   of its own, `queue_claims_attempt:<key>:<number>`.
//
// The durable function `runQuick` runs `quick` as a queued step. The tasks run on isolated seats, the wake-ups on shared
// async seats.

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
  type DurableFunctionDefinition,
  type Definitions as DefinitionsType,
  RunDeadline,
  type TaskDefinition,
  type WorkflowContext,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  factsOf,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const RETRY_GATE = "queue_claims_retry";
const WAKE_UP_SEATS = 4;

const LONG_CLAIM_LEASE = Duration.minutes(10);
/** Above every bound of these scenarios: while it runs, a claimed task comes back only by the stop or the death of its
 * worker. */

const PATIENT_SELF_STOP_AFTER = Duration.minutes(2);
/** Above the time between two full recovery passes of a worker (30 s, the default `check_interval` of
 * core/model/src/core/config/recovery.rs) and the claim lease together. The death span is above it. */

const PATIENT_SHUTDOWN_WAIT_LIMIT = Duration.seconds(2);
/** Shorter than the gate wait of `hold`: a patient worker that stops ends the held attempt soon. */

export function holdGate(key: string): string {
  return `queue_claims_hold:${key}`;
}

export function quickGate(key: string): string {
  return `queue_claims_quick:${key}`;
}

export function attemptGate(key: string, number: number): string {
  return `queue_claims_attempt:${key}:${String(number)}`;
}

export const RetryLater = defineError("QUEUE_CLAIM_RETRY_LATER", h.object({ key: h.string() }));

export interface ClaimIn {
  readonly key: string;
}

export interface Claimed {
  readonly key: string;
}

export interface HoldIn {
  readonly key: string;
}

export interface Held {
  readonly key: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly orderedRetry: TaskDefinition<ClaimIn, Claimed, ReturnType<typeof RetryLater>>;
  readonly orderedOk: TaskDefinition<ClaimIn, Claimed, never>;
  readonly hold: TaskDefinition<HoldIn, Held, never>;
  readonly quick: TaskDefinition<ClaimIn, Claimed, never>;
  readonly quickGated: TaskDefinition<ClaimIn, Claimed, never>;
  readonly gatedRetry: TaskDefinition<ClaimIn, Claimed, ReturnType<typeof RetryLater>>;
  readonly runQuick: DurableFunctionDefinition<ClaimIn, Claimed, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "ISOLATED" as const;
  const input = h.object({ key: h.string() });
  const output = h.object({ key: h.string() });

  const orderedRetry = defineTask({
    name: "qc_ordered_retry",
    input,
    output,
    errors: [RetryLater],
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [RetryLater] }),
    retention: RETENTION,
  });

  const orderedRetryBody = implement(orderedRetry, async (attempt: Attempt, value: ClaimIn) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("claim_order", value.key, facts);

    if (attempt.number === 1) {
      const closed = await ledger.waitGate(RETRY_GATE);

      if (closed !== undefined) {
        throw new Error(`ordered_retry ${value.key}: the gate ${closed.gate} was never opened`);
      }

      return err(RetryLater({ key: value.key }));
    }

    await ledger.applyEffect("claim_order", value.key, facts);

    return ok({ key: value.key });
  });

  const orderedOk = defineTask({
    name: "qc_ordered_ok",
    input,
    output,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const orderedOkBody = implement(orderedOk, async (attempt: Attempt, value: ClaimIn) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("claim_order", value.key, facts);
    await ledger.applyEffect("claim_order", value.key, facts);

    return ok({ key: value.key });
  });

  const hold = defineTask({
    name: "qc_hold",
    input,
    output,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [...LOSS_CODES] }),
    retention: RETENTION,
  });

  const holdBody = implement(hold, async (attempt: Attempt, value: HoldIn) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("hold", value.key, facts);
    const closed = await ledger.waitGateThroughOutages(holdGate(value.key));

    if (closed !== undefined) {
      throw new Error(`hold ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("hold", value.key, facts);

    return ok({ key: value.key });
  });

  const quick = defineTask({
    name: "qc_quick",
    input,
    output,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const quickBody = implement(quick, async (attempt: Attempt, value: ClaimIn) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("quick", value.key, facts);
    await ledger.applyEffect("quick", value.key, facts);

    return ok({ key: value.key });
  });

  const quickGated = defineTask({
    name: "qc_quick_gated",
    input,
    output,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const quickGatedBody = implement(quickGated, async (attempt: Attempt, value: ClaimIn) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("quick_gated", value.key, facts);
    const closed = await ledger.waitGate(quickGate(value.key));

    if (closed !== undefined) {
      throw new Error(`quick_gated ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("quick_gated", value.key, facts);

    return ok({ key: value.key });
  });

  const gatedRetry = defineTask({
    name: "qc_gated_retry",
    input,
    output,
    errors: [RetryLater],
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [RetryLater] }),
    retention: RETENTION,
  });

  const gatedRetryBody = implement(gatedRetry, async (attempt: Attempt, value: ClaimIn) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("gated_retry", value.key, facts);
    const closed = await ledger.waitGate(attemptGate(value.key, attempt.number));

    if (closed !== undefined) {
      throw new Error(`gated_retry ${value.key}: the gate ${closed.gate} was never opened`);
    }

    if (attempt.number === 1) {
      return err(RetryLater({ key: value.key }));
    }

    await ledger.applyEffect("gated_retry", value.key, facts);

    return ok({ key: value.key });
  });

  const runQuick = defineDurableFunction({
    name: "qc_run_quick",
    version: 1,
    input,
    output,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(GATED_BODY_TIMEOUT),
    retention: RETENTION,
  });

  const runQuickBody = implement(runQuick, async (ctx: WorkflowContext, value: ClaimIn) => {
    const outcome = await ctx.runStep(quick, value);

    if (outcome.kind !== "COMPLETED") {
      return outcome;
    }

    return ok(outcome.value);
  });

  const definitions = scenarioDefinitions({
    tasks: [orderedRetryBody, orderedOkBody, holdBody, quickBody, quickGatedBody, gatedRetryBody],
    workflows: [runQuickBody],
  });

  const result: Program = { definitions, orderedRetry, orderedOk, hold, quick, quickGated, gatedRetry, runQuick };
  cached = result;

  return result;
}

/** The workers of the program.
 *
 * - `one_seat`: one seat for a task and no claim ahead.
 * - `prefetch`: one seat, and one task claimed ahead of it.
 * - `prefetch_long_lease`: the same, with a claim lease that does not end during a scenario.
 * - `peer`: it recovers the work of other workers and takes none: its definitions hold one task that no test sends.
 *
 * Two workers are patient: they stop themselves, and declare a silent worker dead, only after minutes. So a claim lease
 * ends, and a recovery pass gives the task back, while its worker lives on:
 *
 * - `peer_patient`: the peer that takes no work.
 * - `prefetch_two_patient`: one seat, and two tasks claimed ahead of it. */
export const WORKER_KINDS = [
  "one_seat",
  "prefetch",
  "prefetch_long_lease",
  "peer",
  "peer_patient",
  "prefetch_two_patient",
] as const;

export type WorkerKind = (typeof WORKER_KINDS)[number];

export function workerProfile(kind: WorkerKind): WorkerProfileOptions {
  switch (kind) {
    case "one_seat":
      return { isolated: 1, sharedSeats: WAKE_UP_SEATS };
    case "prefetch":
      return { isolated: 1, sharedSeats: WAKE_UP_SEATS, prefetchBuffer: 1 };
    case "prefetch_long_lease":
      return { isolated: 1, sharedSeats: WAKE_UP_SEATS, prefetchBuffer: 1, claimLease: LONG_CLAIM_LEASE };
    case "peer":
      return { sharedSeats: 1 };
    case "peer_patient":
      return { sharedSeats: 1, selfStopAfter: PATIENT_SELF_STOP_AFTER };
    case "prefetch_two_patient":
      return {
        isolated: 1,
        sharedSeats: WAKE_UP_SEATS,
        prefetchBuffer: 2,
        selfStopAfter: PATIENT_SELF_STOP_AFTER,
        shutdownWaitLimit: PATIENT_SHUTDOWN_WAIT_LIMIT,
      };
  }
}

/** The definitions that a worker of `kind` serves. A peer takes no work of the scenarios: a worker needs at least one
 * definition, and a seat for the execution of each. */
export function workerDefinitions(kind: WorkerKind): DefinitionsType {
  switch (kind) {
    case "peer":
    case "peer_patient":
      return peerDefinitions();
    case "one_seat":
    case "prefetch":
    case "prefetch_long_lease":
    case "prefetch_two_patient":
      return program().definitions;
  }
}

function peerDefinitions(): DefinitionsType {
  const neverSent = defineTask({
    name: "qc_never_sent",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  return scenarioDefinitions({
    tasks: [
      implement(neverSent, async (attempt: Attempt, value: ClaimIn) => {
        throw new Error(`no test sends this task: ${value.key}, attempt ${String(attempt.number)}`);
      }),
    ],
    workflows: [],
  });
}

export function workerName(kind: WorkerKind): string {
  return `qc-${kind.replaceAll("_", "-")}`;
}
