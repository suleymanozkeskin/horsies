// Scenario QUE-01 queue wakes: a capped queue with one gated and one quick task on one worker seat.
//
// Tasks record body starts and effects in the ledger under body names `wake_hold` and `wake_quick`. The queue
// `que01_wake_queue` has a cap of one attempt.

import {
  Cap,
  Queue,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type TaskDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BEAT_INTERVAL,
  BODY_TIMEOUT,
  CLAIM_LEASE,
  GATED_BODY_TIMEOUT,
  LIVENESS_MARGIN,
  RETENTION,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  factsOf,
  scenarioDefinitions,
} from "./common.ts";

export const QUEUE = Queue("que01_wake_queue", { priority: 1, cap: Cap.atMost(1) });
export const WAKE_GATE = "que01_wake_hold";

export interface WakeIn {
  readonly key: string;
}

export interface Woke {
  readonly key: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly hold: TaskDefinition<WakeIn, Woke, never>;
  readonly quick: TaskDefinition<WakeIn, Woke, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "ISOLATED";
  const wakeIn = h.object({ key: h.string() });
  const woke = h.object({ key: h.string() });

  const hold = defineTask({
    name: "que01_wake_hold",
    input: wakeIn,
    output: woke,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: QUEUE,
  });

  const quick = defineTask({
    name: "que01_wake_quick",
    input: wakeIn,
    output: woke,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: QUEUE,
  });

  const holdBody = implement(hold, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("wake_hold", value.key, facts);
    const closed = await ledger.waitGate(WAKE_GATE);

    if (closed !== undefined) {
      throw new Error(`wake_hold ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("wake_hold", value.key, facts);

    return ok({ key: value.key });
  });

  const quickBody = implement(quick, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("wake_quick", value.key, facts);
    await ledger.applyEffect("wake_quick", value.key, facts);

    return ok({ key: value.key });
  });

  cached = {
    definitions: scenarioDefinitions({ tasks: [holdBody, quickBody], workflows: [] }),
    hold,
    quick,
  };

  return cached;
}

export function worker(): Worker {
  return {
    name: "que01-wake",
    isolated: { count: 1 },
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}
