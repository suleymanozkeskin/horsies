// Scenario FLT-02: draining nodes.

import {
  AllOf,
  Duration,
  Retry,
  defineGraph,
  h,
  implement,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";

import {
  LOSS_CODES,
  RETRY_DELAY,
  RETENTION,
  executionOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const ISOLATED_PROCESSES = 3;
export const SEATS_PER_SHARED_PROCESS = 4;
export const DRAIN_STAGE = "drain";
export const RETRIED_LABEL = "R";
export const DEFAULT_LABEL = "D";
export const RETRIED_ATTEMPTS = 2;

export function drainGate(label: string): string {
  return `${DRAIN_STAGE}:${label}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly drainRetried: GraphDefinition<Label, Done>;
  readonly drainDefault: GraphDefinition<Label, Done>;
  readonly retriedNode: TaskDefinition<Label, Done, never>;
  readonly defaultNode: TaskDefinition<Label, Done, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const retriedNode = gatedTask("flt02_retried_node", DRAIN_STAGE, mode, {
    cooperative: false,
    retry: Retry.fixed({ maxAttempts: RETRIED_ATTEMPTS, delay: RETRY_DELAY, on: LOSS_CODES }),
  });

  const defaultNode = gatedTask("flt02_default_node", DRAIN_STAGE, mode, { cooperative: false });

  const drainRetried = defineGraph({
    name: "flt02_drain_retried",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const drainRetriedBody = implement(drainRetried, {
    checkInputs: [{ label: RETRIED_LABEL }],
    build(g, value) {
      const node = g.task("node", retriedNode.definition, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const drainDefault = defineGraph({
    name: "flt02_drain_default",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const drainDefaultBody = implement(drainDefault, {
    checkInputs: [{ label: DEFAULT_LABEL }],
    build(g, value) {
      const node = g.task("node", defaultNode.definition, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const taskBodies: TaskImplementation[] = [retriedNode.body, defaultNode.body];
  const workflowBodies: WorkflowImplementation[] = [drainRetriedBody, drainDefaultBody];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    drainRetried,
    drainDefault,
    retriedNode: retriedNode.definition,
    defaultNode: defaultNode.definition,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `flt02-${mode}`;
}
