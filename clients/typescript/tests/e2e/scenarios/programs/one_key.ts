// Scenario LIM-04: one run limit key for every path that makes a run.
//
// One run limit `lim04_tenant` (`WAIT`, one open run per key, key = the field `tenant`) names the task `work`.
// `work` stands at the gate `work:<ref>` before its effect, so the harness frees one place at a time.
//
// - `step_flow` (a durable function, no limit) runs `work` as a step.
// - `send_flow` (a durable function, no limit) records a send of `work` and ends.
// - `keyed_graph` (a graph, no limit) runs the unlimited task `prepare`, then `work` as its second node: the keyed
//   node starts in a slice after the build.

import {
  AllOf,
  RunDeadline,
  RunLimit,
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
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const TENANT_NAME = "lim04_tenant";
export const ISOLATED_PROCESSES = 6;

/** Isolated seats: the gated runs of one key run one at a time; the flows and the graph wake up beside them. */
export const SEATS_PER_SHARED_PROCESS = 8;

export const TENANT = RunLimit(TENANT_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

/** The gate that the run `ref` of `work` waits at. */
export function workGate(ref: string): string {
  return `work:${ref}`;
}

export interface WorkIn {
  readonly tenant: string;
  readonly ref: string;
}

export interface Worked {
  readonly ref: string;
}

export interface Prepared {
  readonly ref: string;
}

export interface FlowOut {
  readonly ref: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly work: TaskDefinition<WorkIn, Worked, never>;
  readonly prepare: TaskDefinition<WorkIn, Prepared, never>;
  readonly stepFlow: DurableFunctionDefinition<WorkIn, FlowOut, never>;
  readonly sendFlow: DurableFunctionDefinition<WorkIn, FlowOut, never>;
  readonly keyedGraph: GraphDefinition<WorkIn, Worked>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const work = defineTask({
    name: "lim04_work",
    input: h.object({ tenant: h.string(), ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
    runLimit: TENANT.perKey({ field: "tenant" }),
  });

  const prepare = defineTask({
    name: "lim04_prepare",
    input: h.object({ tenant: h.string(), ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const stepFlow = defineDurableFunction({
    name: "lim04_step_flow",
    version: 1,
    input: h.object({ tenant: h.string(), ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const sendFlow = defineDurableFunction({
    name: "lim04_send_flow",
    version: 1,
    input: h.object({ tenant: h.string(), ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const keyedGraph = defineGraph({
    name: "lim04_keyed_graph",
    version: 1,
    input: h.object({ tenant: h.string(), ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const workBody = implement(work, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("work", value.ref, facts);
    const closed = await ledger.waitGate(workGate(value.ref));

    if (closed !== undefined) {
      throw new Error(`work ${value.ref}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("work", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const prepareBody = implement(prepare, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("prepare", value.ref, facts);
    await ledger.applyEffect("prepare", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const stepFlowBody = implement(stepFlow, async (ctx, value) => {
    const step = await ctx.runStep(work, value);

    if (step.kind === "COMPLETED") {
      return ok({ ref: step.value.ref });
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`step_flow: the step ended ${JSON.stringify(step)}`);
  });

  const sendFlowBody = implement(sendFlow, async (ctx, value) => {
    const sent = await ctx.send(work, value);

    if (sent.kind !== "SENT") {
      throw new Error(`send_flow: the recorded send of ${value.ref} was not sent: ${JSON.stringify(sent)}`);
    }

    return ok({ ref: value.ref });
  });

  const keyedGraphBody = implement(keyedGraph, {
    checkInputs: [{ tenant: "check", ref: "check" }],
    build(g, value) {
      const first = g.task("prepare", prepare, value);
      const keyed = g.task("work", work, value, { waitsFor: AllOf([first]) });

      return g.end({ output: keyed, completesWhen: AllOf([keyed]) });
    },
  });

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({
      tasks: [workBody, prepareBody],
      workflows: [stepFlowBody, sendFlowBody, keyedGraphBody],
    }),
    work,
    prepare,
    stepFlow,
    sendFlow,
    keyedGraph,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `lim04-${mode}`;
}
