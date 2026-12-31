// Scenario RET-01: retention under a running worker.
//
// The short task and workflow classes keep one day, the keyed workflow class two days and the forever task class
// forever. The workflow `ret01_parent` starts `ret01_hold` with `KEEP_RUNNING` and ends while its child waits for the
// signal `ret01_go`. The workflow `ret01_lone` of the short class has no child: it ends in the same range as the
// parent. The task `ret01_keyed_task` records its start in the ledger.

import {
  Duration,
  Retry,
  Retention,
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
  factsOf,
  mixedWorker,
  scenarioDefinitions,
} from "./common.ts";

export const WORKFLOW_DEADLINE = Duration.days(60);
export const HOLD_WINDOW = Duration.days(30);
export const SHORT = Retention.days(1);
export const KEYED_CLASS = Retention.days(2);
export const PROBE_CLASS = Retention.days(3);
export const FOREVER = Retention.forever();
export const KEY_KEEP = Duration.days(20);
export const SIGNAL_NAME = "ret01_go";
export const WORKER_NAME = "ret01-worker";

export const Go = defineSignal({
  name: SIGNAL_NAME,
  payload: h.object({ label: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface RetIn {
  readonly label: string;
}

export interface RetOut {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly shortTask: TaskDefinition<RetIn, RetOut, never>;
  readonly foreverTask: TaskDefinition<RetIn, RetOut, never>;
  readonly probeTask: TaskDefinition<RetIn, RetOut, never>;
  readonly keyedTask: TaskDefinition<RetIn, RetOut, never>;
  readonly quickTask: TaskDefinition<RetIn, RetOut, never>;
  readonly loneFlow: DurableFunctionDefinition<RetIn, RetOut, never>;
  readonly keyedFlow: DurableFunctionDefinition<RetIn, RetOut, never>;
  readonly hold: DurableFunctionDefinition<RetIn, RetOut, never>;
  readonly parent: DurableFunctionDefinition<RetIn, RetOut, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "SHARED_ASYNC";
  const retIn = h.object({ label: h.string() });
  const retOut = h.object({ label: h.string() });
  const taskBody = async (_attempt: Attempt, value: RetIn) => ok({ label: value.label });
  const flowBody = async (_ctx: unknown, value: RetIn) => ok({ label: value.label });

  const shortTask = defineTask({
    name: "ret01_short_task",
    input: retIn,
    output: retOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: SHORT,
  });

  const foreverTask = defineTask({
    name: "ret01_forever_task",
    input: retIn,
    output: retOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: FOREVER,
  });

  const probeTask = defineTask({
    name: "ret01_probe",
    input: retIn,
    output: retOut,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: PROBE_CLASS,
  });

  const keyedTask = defineTask({
    name: "ret01_keyed_task",
    input: retIn,
    output: retOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: SHORT,
  });

  const quickTask = defineTask({
    name: "ret01_quick_task",
    input: retIn,
    output: retOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: PROBE_CLASS,
  });

  const loneFlow = defineDurableFunction({
    name: "ret01_lone",
    version: 1,
    input: retIn,
    output: retOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: SHORT,
  });

  const keyedFlow = defineDurableFunction({
    name: "ret01_keyed_flow",
    version: 1,
    input: retIn,
    output: retOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: KEYED_CLASS,
  });

  const hold = defineDurableFunction({
    name: "ret01_hold",
    version: 1,
    input: retIn,
    output: retOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: SHORT,
    signals: [Go],
  });

  const parent = defineDurableFunction({
    name: "ret01_parent",
    version: 1,
    input: retIn,
    output: retOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: SHORT,
    otherTargets: [hold],
  });

  const shortTaskBody = implement(shortTask, taskBody);
  const foreverTaskBody = implement(foreverTask, taskBody);

  const probeBody = implement(probeTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ret01_probe", value.label, facts);
    const closed = await ledger.waitGate("ret01_probe");

    if (closed !== undefined) {
      throw new Error(`ret01_probe ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("ret01_probe", value.label, facts);

    return ok({ label: value.label });
  });

  const keyedTaskBody = implement(keyedTask, async (attempt: Attempt, value) => {
    await ledger.recordStart("ret01_keyed_task", value.label, factsOf(attempt));

    return ok({ label: value.label });
  });

  const quickTaskBody = implement(quickTask, taskBody);
  const loneFlowBody = implement(loneFlow, flowBody);
  const keyedFlowBody = implement(keyedFlow, flowBody);

  const holdBody = implement(hold, async (ctx, value) => {
    const wait = await ctx.wait(Go.arrival({ matchKey: value.label }), { until: HOLD_WINDOW });

    if (wait.kind === "SIGNAL_RECEIVED") {
      return ok({ label: value.label });
    }

    if (wait.kind === "TIME_REACHED") {
      throw new Error(`ret01_hold ${value.label}: no signal within ${HOLD_WINDOW.microseconds} us`);
    }

    throw new Error(`ret01_hold ${value.label}: wait_first gave ${JSON.stringify(wait)}`);
  });

  const parentBody = implement(parent, async (ctx, value) => {
    await ctx.startChild(hold, value, { whenParentEnds: "KEEP_RUNNING" });

    return ok({ label: value.label });
  });

  const definitions = scenarioDefinitions({
    tasks: [shortTaskBody, foreverTaskBody, probeBody, keyedTaskBody, quickTaskBody],
    workflows: [keyedFlowBody, holdBody, parentBody, loneFlowBody],
  });

  cached = {
    definitions,
    shortTask,
    foreverTask,
    probeTask,
    keyedTask,
    quickTask,
    loneFlow,
    keyedFlow,
    hold,
    parent,
  };

  return cached;
}

export function workerName(): string {
  return WORKER_NAME;
}

export function worker(): Worker {
  return mixedWorker(WORKER_NAME, { isolated: 1, sharedSeats: 4 });
}
