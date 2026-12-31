// Scenario MOD-05: worker topologies.
//
// One program with a family per seat mode: a task, a durable function that runs the task as a step, and a graph with the
// task as its only node. `Job.hold` makes a task body stand at the gate `topology-hold` until the harness opens it (so
// a seat stays busy); without it the body returns at once.
//
// Three workers serve the program, each with its own child groups:
// - `isolated_only`: isolated children only; it runs every family (isolated seats serve the shared routes);
// - `shared_only`: shared async children only, and the definitions of the shared family only (a profile without a seat
//   for a mode refuses the definitions that need it, so this worker is built from the shared definitions); the isolated
//   family waits on a route that no live worker serves;
// - `mixed`: one isolated child and one shared async child with one seat; all families.

import {
  AllOf,
  Retry,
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
  type WorkflowImplementation,
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BEAT_INTERVAL,
  CLAIM_LEASE,
  GATED_BODY_TIMEOUT,
  LIVENESS_MARGIN,
  MAX_DRAIN_TIME,
  MODES,
  RETENTION,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type PortedMode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const HOLD_GATE = "topology-hold";
export const WAKE_UP_CRASH_LIMIT = 3;
export const ISOLATED_ONLY_CHILDREN = 4;

/** Isolated children of the isolated-only worker: a task, a wake-up and a node run at the same time at most. */
export const SHARED_ONLY_SEATS = 4;
export const MIXED_SEATS_OF_EACH_MODE = 1;
/** The mixed worker has one seat of each mode: its claims for a mode may not exceed this. */

export interface Job {
  readonly key: string;
  readonly hold: boolean;
}

export interface Done {
  readonly key: string;
}

/** The definitions of one seat mode. */
export interface Family {
  readonly mode: Mode;
  readonly task: TaskDefinition<Job, Done, never>;
  readonly durable: DurableFunctionDefinition<Job, Done, never>;
  readonly graph: GraphDefinition<Job, Done>;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly sharedDefinitions: DefinitionsType;
  readonly families: Readonly<Record<PortedMode, Family>>;
}

export type TopologyVariant = "isolated_only" | "shared_only" | "mixed";

/** The ledger name of the bodies of one family. */
export function bodyName(mode: Mode): string {
  return `top_${mode}`;
}

const JOB_INPUT = h.object({ key: h.string(), hold: h.bool() });
const DONE_OUTPUT = h.object({ key: h.string() });

function taskBodyOf(mode: Mode, task: TaskDefinition<Job, Done, never>): TaskImplementation {
  const ledgerName = bodyName(mode);

  return implement(task, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(ledgerName, value.key, facts);

    if (value.hold) {
      const closed = await ledger.waitGate(HOLD_GATE);

      if (closed !== undefined) {
        throw new Error(`${ledgerName} ${value.key}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect(ledgerName, value.key, facts);

    return ok({ key: value.key });
  });
}

interface BuiltFamily {
  readonly family: Family;
  readonly taskBody: TaskImplementation;
  readonly workflowBodies: readonly WorkflowImplementation[];
}

function buildIsolatedFamily(): BuiltFamily {
  const mod05_task_isolated = defineTask({
    name: "mod05_task_isolated",
    input: JOB_INPUT,
    output: DONE_OUTPUT,
    execution: executionOf("isolated"),
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const taskBody = taskBodyOf("isolated", mod05_task_isolated);

  const durable = defineDurableFunction({
    name: "mod05_durable_isolated",
    version: 1,
    input: JOB_INPUT,
    output: DONE_OUTPUT,
    execution: executionOf("isolated"),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const durableBody = implement(durable, async (ctx, value) => {
    const outcome = await ctx.runStep(mod05_task_isolated, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`durable isolated: a step end that the step does not have: ${JSON.stringify(outcome)}`);
  });

  const graph = defineGraph({
    name: "mod05_graph_isolated",
    version: 1,
    input: JOB_INPUT,
    output: DONE_OUTPUT,
    execution: executionOf("isolated"),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const graphBody = implement(graph, {
    checkInputs: [{ key: "check", hold: false }],
    build(g, value) {
      const node = g.task("only", mod05_task_isolated, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  return {
    family: { mode: "isolated", task: mod05_task_isolated, durable, graph },
    taskBody,
    workflowBodies: [durableBody, graphBody],
  };
}

function buildSharedAsyncFamily(): BuiltFamily {
  const mod05_task_shared_async = defineTask({
    name: "mod05_task_shared_async",
    input: JOB_INPUT,
    output: DONE_OUTPUT,
    execution: executionOf("shared_async"),
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const taskBody = taskBodyOf("shared_async", mod05_task_shared_async);

  const durable = defineDurableFunction({
    name: "mod05_durable_shared_async",
    version: 1,
    input: JOB_INPUT,
    output: DONE_OUTPUT,
    execution: executionOf("shared_async"),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const durableBody = implement(durable, async (ctx, value) => {
    const outcome = await ctx.runStep(mod05_task_shared_async, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`durable shared_async: a step end that the step does not have: ${JSON.stringify(outcome)}`);
  });

  const graph = defineGraph({
    name: "mod05_graph_shared_async",
    version: 1,
    input: JOB_INPUT,
    output: DONE_OUTPUT,
    execution: executionOf("shared_async"),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const graphBody = implement(graph, {
    checkInputs: [{ key: "check", hold: false }],
    build(g, value) {
      const node = g.task("only", mod05_task_shared_async, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  return {
    family: { mode: "shared_async", task: mod05_task_shared_async, durable, graph },
    taskBody,
    workflowBodies: [durableBody, graphBody],
  };
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const isolated = buildIsolatedFamily();
  const sharedAsync = buildSharedAsyncFamily();
  const built: Readonly<Record<PortedMode, BuiltFamily>> = { isolated, shared_async: sharedAsync };

  const families: Readonly<Record<PortedMode, Family>> = {
    isolated: isolated.family,
    shared_async: sharedAsync.family,
  };

  const definitionsOf = (modes: readonly PortedMode[]): DefinitionsType => {
    const tasks: TaskImplementation[] = [];
    const workflows: WorkflowImplementation[] = [];

    for (const mode of modes) {
      const selected = built[mode];

      tasks.push(selected.taskBody);
      workflows.push(...selected.workflowBodies);
    }

    return scenarioDefinitions({ tasks, workflows });
  };

  cached = {
    definitions: definitionsOf(MODES),
    sharedDefinitions: definitionsOf(MODES.filter((mode) => mode !== "isolated")),
    families,
  };

  return cached;
}

export function worker(variant: TopologyVariant): Worker {
  const policy = { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT };

  const liveness = {
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };

  switch (variant) {
    case "isolated_only":
      return {
        name: "mod05-isolated-only",
        isolated: { count: ISOLATED_ONLY_CHILDREN },
        workflows: policy,
        ...liveness,
      };
    case "shared_only":
      return {
        name: "mod05-shared-only",
        sharedAsync: {
          count: 1,
          seatsPerProcess: SHARED_ONLY_SEATS,
          maxDrainTime: MAX_DRAIN_TIME,
        },
        workflows: policy,
        ...liveness,
      };
    case "mixed":
      return {
        name: "mod05-mixed",
        isolated: { count: MIXED_SEATS_OF_EACH_MODE },
        sharedAsync: {
          count: 1,
          seatsPerProcess: MIXED_SEATS_OF_EACH_MODE,
          maxDrainTime: MAX_DRAIN_TIME,
        },
        workflows: policy,
        ...liveness,
      };
    default:
      return variant satisfies never;
  }
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_ONLY_CHILDREN, sharedSeats: SHARED_ONLY_SEATS };
}
