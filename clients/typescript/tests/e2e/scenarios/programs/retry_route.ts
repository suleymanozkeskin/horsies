// Scenario DUR-03, the route of a retry: the queue, the priority and the seat kind of a step whose first attempt did not end
// well.
//
// - `routed` waits on the queue `ROUTED` for a shared async seat. Its first attempt stands at the gate `retry_route_first`
//   and then ends with `TryLater`; its second attempt completes.
// - `sibling` waits on the same queue for the same seat kind, and completes at once.
// - `unrouted` waits on the default queue for the same seat kind, and completes at once.
// - `isolatedSibling` waits on the queue `ROUTED` for an isolated seat, and completes at once. It is there so that the queue
//   has a route to an isolated seat too.
// - The durable function `runRouted` runs `routed` as a step, with the priority `STEP_PRIORITY` in the call. Its wake-ups run
//   on isolated seats.
//
// The worker has one shared async seat, so the body starts of `routed`, `sibling` and `unrouted` give their claim order, and
// they all run in one child process.

import {
  Duration,
  Queue,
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
  type ExecutionKind,
  type Queue as QueueType,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  mixedWorker,
  scenarioDefinitions,
} from "./common.ts";

export const FIRST_ATTEMPT_GATE = "retry_route_first";
export const STEP_PRIORITY = 7;

/** Between the priority of the step and the priority of the queue, which a run with no priority of its own gets: a retry
 * that lost the priority of its call goes after the sibling. */
export const SIBLING_PRIORITY = 20;

/** The time in which a scenario sends the sibling after the first attempt ended: so the sibling is due before the
 * retry. The sibling is due 0.05 to 0.15 s after that end (Python client, 16 cores, three test processes at once). */
export const RETRY_DELAY = Duration.seconds(3);

export const ROUTED = Queue("retry_route_routed", { priority: 50 });

export const TryLater = defineError("RETRY_ROUTE_TRY_LATER", h.object({ key: h.string() }));

export interface RouteIn {
  readonly key: string;
}

export type QuickTask = TaskDefinition<RouteIn, RouteIn, never>;

export interface Program {
  readonly definitions: DefinitionsType;
  readonly routed: TaskDefinition<RouteIn, RouteIn, ReturnType<typeof TryLater>>;
  readonly sibling: QuickTask;
  readonly unrouted: QuickTask;
  readonly isolatedSibling: QuickTask;
  readonly runRouted: DurableFunctionDefinition<RouteIn, RouteIn, ReturnType<typeof TryLater>>;
}

function quickTask(
  name: string,
  body: string,
  execution: Extract<ExecutionKind, "ISOLATED" | "SHARED_ASYNC">,
  queue?: QueueType,
): { readonly definition: QuickTask; readonly body: TaskImplementation } {
  const key = h.object({ key: h.string() });

  const definition = defineTask({
    name,
    input: key,
    output: key,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue,
  });

  return {
    definition,
    body: implement(definition, async (attempt: Attempt, value) => {
      const facts = factsOf(attempt);

      await ledger.recordStart(body, value.key, facts);
      await ledger.applyEffect(body, value.key, facts);

      return ok({ key: value.key });
    }),
  };
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const key = h.object({ key: h.string() });

  const routed = defineTask({
    name: "retry_route_routed",
    input: key,
    output: key,
    errors: [TryLater],
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [TryLater, ...LOSS_CODES] }),
    retention: RETENTION,
    queue: ROUTED,
  });

  const routedBody = implement(routed, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("routed", value.key, facts);

    if (attempt.number === 1) {
      const closed = await ledger.waitGate(FIRST_ATTEMPT_GATE);

      if (closed !== undefined) {
        throw new Error(`routed ${value.key}: the gate ${closed.gate} was never opened`);
      }

      return err(TryLater({ key: value.key }));
    }

    await ledger.applyEffect("routed", value.key, facts);

    return ok({ key: value.key });
  });

  const sibling = quickTask("retry_route_sibling", "sibling", "SHARED_ASYNC", ROUTED);
  const unrouted = quickTask("retry_route_unrouted", "unrouted", "SHARED_ASYNC");
  const isolatedSibling = quickTask("retry_route_isolated_sibling", "isolated_sibling", "ISOLATED", ROUTED);

  const runRouted = defineDurableFunction({
    name: "retry_route_run_routed",
    version: 1,
    input: key,
    output: key,
    errors: [TryLater],
    execution: "ISOLATED",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const runRoutedBody = implement(runRouted, async (ctx, value) => {
    const outcome = await ctx.runStep(routed, value, { priority: STEP_PRIORITY });

    switch (outcome.kind) {
      case "COMPLETED":
        return ok(outcome.value);
      case "RETRY_ROUTE_TRY_LATER":
        return err(outcome);
      case "NOT_COMPLETED":
        return outcome;
    }
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [routedBody, sibling.body, unrouted.body, isolatedSibling.body],
      workflows: [runRoutedBody],
    }),
    routed,
    sibling: sibling.definition,
    unrouted: unrouted.definition,
    isolatedSibling: isolatedSibling.definition,
    runRouted,
  };

  return cached;
}

/** A worker with one shared async seat, and isolated seats for the wake-ups. */
export function worker(): Worker {
  return mixedWorker("retry-route-one-shared-seat", { isolated: 2, sharedSeats: 1 });
}
