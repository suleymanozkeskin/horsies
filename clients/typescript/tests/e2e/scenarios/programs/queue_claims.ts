// Scenario QUE-01 extra tasks: claim order of a retried run, a claim ahead during child death, and a stale release.

import {
  Retry,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type TaskDefinition,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const RETRY_GATE = "queue_claims_retry";
export const PREFETCH_BUFFER = 1;

export function holdGate(key: string): string {
  return `queue_claims_hold:${key}`;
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
    const closed = await ledger.waitGate(holdGate(value.key));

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

  const definitions = scenarioDefinitions({
    tasks: [orderedRetryBody, orderedOkBody, holdBody, quickBody],
    workflows: [],
  });

  const result: Program = { definitions, orderedRetry, orderedOk, hold, quick };
  cached = result;

  return result;
}

export function workerProfile(_mode: Mode, prefetch: boolean): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 4, ...(prefetch ? { prefetchBuffer: PREFETCH_BUFFER } : {}) };
}

export function workerName(prefetch: boolean): string {
  return prefetch ? "qc-prefetch" : "qc-one-seat";
}
