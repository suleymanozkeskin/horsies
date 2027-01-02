// Scenario LIM-03: checkout keys.
//
// The task `charge`, the graph `fulfil` (one node, the task `fulfil_node`) and the durable function `checkout` (one
// step, the task `checkout_step`) are sent or started with `Once` keys. Each of the three task bodies records its start
// and applies one effect keyed `<ref>:<task run id>`, so every run that is made applies one effect of its own. A body
// with `hold` set waits at the gate `lim03_hold:<ref>` before its effect.

import {
  AllOf,
  Duration,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type TaskRunId,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 8;

export interface OrderIn {
  readonly ref: string;
  /** The task body waits at `holdGate(ref)` before it applies its effect. */
  readonly hold: boolean;
}

export function holdGate(ref: string): string {
  return `lim03_hold:${ref}`;
}

export interface Charged {
  readonly ref: string;
}

export function effectKey(ref: string, taskRun: TaskRunId): string {
  return `${ref}:${taskRun.toText()}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly charge: TaskDefinition<OrderIn, Charged, never>;
  readonly fulfilNode: TaskDefinition<OrderIn, Charged, never>;
  readonly checkoutStep: TaskDefinition<OrderIn, Charged, never>;
  readonly fulfil: GraphDefinition<OrderIn, Charged>;
  readonly checkout: DurableFunctionDefinition<OrderIn, Charged, never>;
}

function bodyOf(effect: string, name: string): {
  readonly definition: TaskDefinition<OrderIn, Charged, never>;
  readonly body: TaskImplementation;
} {
  const definition = defineTask({
    name,
    input: h.object({ ref: h.string(), hold: h.bool() }),
    output: h.object({ ref: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const body = implement(definition, async (attempt: Attempt, value) => {
    const key = effectKey(value.ref, attempt.runId);
    const facts = factsOf(attempt);

    await ledger.recordStart(effect, key, facts);

    if (value.hold) {
      const closed = await ledger.waitGate(holdGate(value.ref));

      if (closed !== undefined) {
        throw new Error(`${name} ${value.ref}: gate ${holdGate(value.ref)} timed out`);
      }
    }

    await ledger.applyEffect(effect, key, facts);

    return ok({ ref: value.ref });
  });

  return { definition, body };
}

let cached: Program | undefined;

export function program(mode: Mode): Program {
  if (cached !== undefined) {
    return cached;
  }

  const charge = bodyOf("charge", "lim03_charge");
  const fulfilNode = bodyOf("fulfil", "lim03_fulfil_node");
  const checkoutStep = bodyOf("checkout", "lim03_checkout_step");

  const fulfil = defineGraph({
    name: "lim03_fulfil",
    version: 1,
    input: h.object({ ref: h.string(), hold: h.bool() }),
    output: h.object({ ref: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const checkout = defineDurableFunction({
    name: "lim03_checkout",
    version: 1,
    input: h.object({ ref: h.string(), hold: h.bool() }),
    output: h.object({ ref: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const fulfilBody = implement(fulfil, {
    checkInputs: [{ ref: "check", hold: false }],
    build(g, value) {
      const pay = g.task("pay", fulfilNode.definition, value);

      return g.end({ output: pay, completesWhen: AllOf([pay]) });
    },
  });

  const checkoutBody = implement(checkout, async (ctx, value) => {
    const step = await ctx.runStep(checkoutStep.definition, value);

    if (step.kind === "COMPLETED") {
      return ok(step.value);
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`checkout: step ended ${JSON.stringify(step)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [charge.body, fulfilNode.body, checkoutStep.body],
    workflows: [fulfilBody, checkoutBody],
  });

  cached = {
    mode,
    definitions,
    charge: charge.definition,
    fulfilNode: fulfilNode.definition,
    checkoutStep: checkoutStep.definition,
    fulfil,
    checkout,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(_mode: Mode): string {
  return "lim03-shared-async";
}
