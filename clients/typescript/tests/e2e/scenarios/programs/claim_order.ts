// Scenario QUE-01, the claim order of one queue: due times, ids, a retry, and a step whose input has the names of its
// options.
//
// Every task runs on isolated seats, and the worker has one of them and claims nothing ahead. So a scenario holds the
// seat, lets runs wait, frees the seat, and the body starts in the ledger give the claim order.
//
// - `hold` stands at the gate `claim_order_hold:<key>`.
// - `ordered` completes at once.
// - `orderedRetry` stands at the gate `claim_order_retry` on its first attempt, ends it with `TryLater`, and completes on
//   its second attempt.
// - `namedLikeOptions` takes an input whose fields are named like the options of a step call, and gives them back.
// - The durable function `callWithOptions` runs `namedLikeOptions` as a step with other values in the options of the same
//   names. Its wake-ups run on a shared seat.
//
// `ordered`, `orderedRetry` and `namedLikeOptions` record their starts under the body name `ordered`.

import {
  FirstAttempt,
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
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  factsOf,
  mixedWorker,
  scenarioDefinitions,
} from "./common.ts";

export const RETRY_GATE = "claim_order_retry";

/** The priority of the step call: before every run of the default priority. */
export const OPTION_PRIORITY = 1;

/** The time that the step call gives its first attempt. It never passes: the three scenarios of this program take
 * 37 s together (Python client, 16 cores, three test processes at once). */
export const OPTION_START_BY = Duration.minutes(10);

export function holdGate(key: string): string {
  return `claim_order_hold:${key}`;
}

export const TryLater = defineError("CLAIM_ORDER_TRY_LATER", h.object({ key: h.string() }));

export interface OrderIn {
  readonly key: string;
}

/** An input whose fields have the names of the options of a step call. */
export interface NamedLikeOptions {
  readonly key: string;
  readonly priority: number;
  readonly startBy: string;
  readonly endHooks: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly hold: TaskDefinition<OrderIn, OrderIn, never>;
  readonly ordered: TaskDefinition<OrderIn, OrderIn, never>;
  readonly orderedRetry: TaskDefinition<OrderIn, OrderIn, ReturnType<typeof TryLater>>;
  readonly namedLikeOptions: TaskDefinition<NamedLikeOptions, NamedLikeOptions, never>;
  readonly callWithOptions: DurableFunctionDefinition<NamedLikeOptions, NamedLikeOptions, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "ISOLATED" as const;
  const order = h.object({ key: h.string() });

  const named = h.object({
    key: h.string(),
    priority: h.int(),
    startBy: h.string(),
    endHooks: h.string(),
  });

  const hold = defineTask({
    name: "claim_order_hold",
    input: order,
    output: order,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const holdBody = implement(hold, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("hold", value.key, facts);
    const closed = await ledger.waitGate(holdGate(value.key));

    if (closed !== undefined) {
      throw new Error(`hold ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("hold", value.key, facts);

    return ok({ key: value.key });
  });

  const ordered = defineTask({
    name: "claim_order_ordered",
    input: order,
    output: order,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const orderedBody = implement(ordered, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ordered", value.key, facts);
    await ledger.applyEffect("ordered", value.key, facts);

    return ok({ key: value.key });
  });

  const orderedRetry = defineTask({
    name: "claim_order_ordered_retry",
    input: order,
    output: order,
    errors: [TryLater],
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [TryLater] }),
    retention: RETENTION,
  });

  const orderedRetryBody = implement(orderedRetry, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ordered", value.key, facts);

    if (attempt.number === 1) {
      const closed = await ledger.waitGate(RETRY_GATE);

      if (closed !== undefined) {
        throw new Error(`ordered_retry ${value.key}: the gate ${closed.gate} was never opened`);
      }

      return err(TryLater({ key: value.key }));
    }

    await ledger.applyEffect("ordered", value.key, facts);

    return ok({ key: value.key });
  });

  const namedLikeOptions = defineTask({
    name: "claim_order_named_like_options",
    input: named,
    output: named,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const namedLikeOptionsBody = implement(namedLikeOptions, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ordered", value.key, facts);
    await ledger.applyEffect("ordered", value.key, facts);

    return ok(value);
  });

  const callWithOptions = defineDurableFunction({
    name: "claim_order_call_with_options",
    version: 1,
    input: named,
    output: named,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const callWithOptionsBody = implement(callWithOptions, async (ctx, value) => {
    const outcome = await ctx.runStep(namedLikeOptions, value, {
      priority: OPTION_PRIORITY,
      startBy: FirstAttempt(OPTION_START_BY),
      endHooks: [],
    });

    return outcome.kind === "COMPLETED" ? ok(outcome.value) : outcome;
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [holdBody, orderedBody, orderedRetryBody, namedLikeOptionsBody],
      workflows: [callWithOptionsBody],
    }),
    hold,
    ordered,
    orderedRetry,
    namedLikeOptions,
    callWithOptions,
  };

  return cached;
}

/** A worker with one task seat and nothing claimed ahead. */
export function worker(): Worker {
  return mixedWorker("claim-order-one-task-seat", { isolated: 1, sharedSeats: 1 });
}
