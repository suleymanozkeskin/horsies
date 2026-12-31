// Scenario QUE-01, the places of a capped queue, and the queue of a wake-up.
//
// - `holdPlace` waits on the queue `CAPPED` (two places). It stands at the gate `queue_places_hold:<key>` and does not react
//   to a stop request.
// - `afterCapped` waits on the queue `AFTER_CAPPED`, which is claimed after `CAPPED`, and completes at once. When a run of it
//   has completed, a claim has passed over the runs that waited on `CAPPED` when it was sent.
// - The durable function `holdAPlaceAwake` has its wake-ups on `CAPPED`. It starts two `holdPlace` steps, runs the inline
//   step `stayAwake`, which stands at the gate `queue_places_stay_awake`, and then waits for the two steps.
// - The durable functions `waitOnEast` and `waitOnWest` have their wake-ups on the queues `EAST` and `WEST`, and wait for the
//   signal `Go`.
//
// The tasks run on isolated seats and the wake-ups on shared async seats. The worker `claims_ahead` has one task seat and
// claims one task ahead of it; the worker `free_task_seats` has `FREE_TASK_SEATS` task seats and claims nothing ahead. They
// keep the default liveness of perennial: no scenario of this program ends a worker.

import {
  Cap,
  Duration,
  Queue,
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
  type TaskDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  MAX_DRAIN_TIME,
  RETENTION,
  SHUTDOWN_WAIT_LIMIT,
  WAKE_UP_CRASH_LIMIT,
  WORKFLOW_DEADLINE,
  factsOf,
  scenarioDefinitions,
} from "./common.ts";

export const CAP = 2;
export const FREE_TASK_SEATS = 4;
export const WAKE_UP_SEATS = 4;
export const STAY_AWAKE_GATE = "queue_places_stay_awake";

/** Far above the time that a scenario keeps the wake-up open: the four scenarios of this program take 43 s together
 * (Python client, 16 cores, three test processes at once). */
export const STAY_AWAKE_TIMEOUT = Duration.minutes(4);

/** Above `STAY_AWAKE_TIMEOUT`: the check asks it of every inline step
 * (`INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). */
export const WAKE_UP_TIME_LIMIT = Duration.minutes(5);

/** The bound of the wait for `Go`: far above the scenario (see `STAY_AWAKE_TIMEOUT`), so only the signal ends the
 * wait. */
export const GO_WITHIN = Duration.minutes(10);

export const CAPPED = Queue("queue_places_capped", { priority: 1, cap: Cap.atMost(CAP) });
export const AFTER_CAPPED = Queue("queue_places_after_capped", { priority: 90 });
export const EAST = Queue("queue_places_east", { priority: 20 });
export const WEST = Queue("queue_places_west", { priority: 21 });

export const Go = defineSignal({ name: "queue_places_go", payload: h.object({ note: h.string() }), bufferLimit: 1 });

export function holdGate(key: string): string {
  return `queue_places_hold:${key}`;
}

/** The keys of the two `holdPlace` steps of a run of `holdAPlaceAwake`. */
export function awakeStepKeys(key: string): readonly [string, string] {
  return [`${key}:1`, `${key}:2`];
}

export interface PlaceIn {
  readonly key: string;
}

export type Waiter = DurableFunctionDefinition<PlaceIn, PlaceIn, never>;

export interface Program {
  readonly definitions: DefinitionsType;
  readonly holdPlace: TaskDefinition<PlaceIn, PlaceIn, never>;
  readonly afterCapped: TaskDefinition<PlaceIn, PlaceIn, never>;
  readonly stayAwake: TaskDefinition<PlaceIn, PlaceIn, never>;
  readonly holdAPlaceAwake: Waiter;
  readonly waitOnEast: Waiter;
  readonly waitOnWest: Waiter;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const place = h.object({ key: h.string() });

  const holdPlace = defineTask({
    name: "queue_places_hold_place",
    input: place,
    output: place,
    execution: "ISOLATED",
    onStopRequest: "LEAVE_TO_BODY",
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: CAPPED,
  });

  const holdPlaceBody = implement(holdPlace, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("hold_place", value.key, facts);
    const closed = await ledger.waitGate(holdGate(value.key));

    if (closed !== undefined) {
      throw new Error(`hold_place ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("hold_place", value.key, facts);

    return ok({ key: value.key });
  });

  const afterCapped = defineTask({
    name: "queue_places_after_capped",
    input: place,
    output: place,
    execution: "ISOLATED",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: AFTER_CAPPED,
  });

  const afterCappedBody = implement(afterCapped, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("after_capped", value.key, facts);
    await ledger.applyEffect("after_capped", value.key, facts);

    return ok({ key: value.key });
  });

  const stayAwake = defineTask({
    name: "queue_places_stay_awake",
    input: place,
    output: place,
    execution: "SHARED_ASYNC",
    timeout: STAY_AWAKE_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const stayAwakeBody = implement(stayAwake, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("stay_awake", value.key, facts);
    const closed = await ledger.waitGate(STAY_AWAKE_GATE);

    if (closed !== undefined) {
      throw new Error(`stay_awake ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("stay_awake", value.key, facts);

    return ok({ key: value.key });
  });

  const holdAPlaceAwake = defineDurableFunction({
    name: "queue_places_hold_a_place_awake",
    version: 1,
    input: place,
    output: place,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    queue: CAPPED,
  });

  const holdAPlaceAwakeBody = implement(holdAPlaceAwake, async (ctx, value) => {
    const [firstKey, secondKey] = awakeStepKeys(value.key);
    const first = await ctx.startStep(holdPlace, { key: firstKey });
    const second = await ctx.startStep(holdPlace, { key: secondKey });
    const stayed = await ctx.runInlineStep(stayAwake, value);

    if (stayed.kind !== "COMPLETED") {
      return stayed;
    }

    for (const outcome of await ctx.waitAllList([first, second])) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }
    }

    return ok({ key: value.key });
  });

  const waitOnEast = defineDurableFunction({
    name: "queue_places_wait_on_east",
    version: 1,
    input: place,
    output: place,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    queue: EAST,
    signals: [Go],
  });

  const waitOnEastBody = implement(waitOnEast, async (ctx, value) => {
    const answer = await ctx.wait(Go.arrival(), { until: GO_WITHIN });

    if (answer.kind === "TIME_REACHED") {
      throw new Error(`${value.key}: no Go within its bound`);
    }

    return ok({ key: value.key });
  });

  const waitOnWest = defineDurableFunction({
    name: "queue_places_wait_on_west",
    version: 1,
    input: place,
    output: place,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    queue: WEST,
    signals: [Go],
  });

  const waitOnWestBody = implement(waitOnWest, async (ctx, value) => {
    const answer = await ctx.wait(Go.arrival(), { until: GO_WITHIN });

    if (answer.kind === "TIME_REACHED") {
      throw new Error(`${value.key}: no Go within its bound`);
    }

    return ok({ key: value.key });
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [holdPlaceBody, afterCappedBody, stayAwakeBody],
      workflows: [holdAPlaceAwakeBody, waitOnEastBody, waitOnWestBody],
    }),
    holdPlace,
    afterCapped,
    stayAwake,
    holdAPlaceAwake,
    waitOnEast,
    waitOnWest,
  };

  return cached;
}

/** The two workers of the program: how many task seats, and how many tasks claimed ahead of them. */
export type WorkerKind = "claims_ahead" | "free_task_seats";

export function worker(kind: WorkerKind): Worker {
  const common = {
    sharedAsync: { count: 1, seatsPerProcess: WAKE_UP_SEATS, maxDrainTime: MAX_DRAIN_TIME },
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT, wakeUpTimeLimit: WAKE_UP_TIME_LIMIT },
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };

  switch (kind) {
    case "claims_ahead":
      return { name: "queue-places-claims-ahead", isolated: { count: 1 }, prefetchBuffer: 1, ...common };
    case "free_task_seats":
      return { name: "queue-places-free-task-seats", isolated: { count: FREE_TASK_SEATS }, ...common };
  }
}
