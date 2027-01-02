// Scenario FLT-03: region sync, a composed program that lives through database outages.

import {
  AllOf,
  Duration,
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
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETRY_DELAY,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const SYNC_GATE = "sync";
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const ISOLATED_PROCESSES = 6;
export const SEATS_PER_SHARED_PROCESS = 8;
export const SYNC_ATTEMPTS = 2;
export const ROOT_KEY = "root";
export const GRAPH_LEAF_KEY = "g-leaf";
export const REGION_A_KEY = "region-a";
export const DURABLE_LEAF_KEY = "d-leaf";
export const GRAPH_IN_DURABLE_KEY = "g-in-d";
export const REGION_B_KEY = "region-b";

export const STEP_KEYS = [
  ROOT_KEY,
  GRAPH_LEAF_KEY,
  REGION_A_KEY,
  DURABLE_LEAF_KEY,
  GRAPH_IN_DURABLE_KEY,
  REGION_B_KEY,
] as const;

export const FIRST_WAVE_KEYS = STEP_KEYS.slice(0, 5) as readonly string[];

export interface RegionIn {
  readonly regionId: string;
}

export interface SyncIn {
  readonly key: string;
}

export interface Synced {
  readonly key: string;
}

export interface RegionDone {
  readonly regionId: string;
  readonly keys: readonly string[];
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly regionSync: GraphDefinition<RegionIn, RegionDone>;
  readonly leafGraph: GraphDefinition<SyncIn, Synced>;
  readonly leafDurable: DurableFunctionDefinition<SyncIn, Synced, never>;
  readonly regionDurable: DurableFunctionDefinition<RegionIn, RegionDone, never>;
  readonly sync: TaskDefinition<SyncIn, Synced, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const retry = Retry.fixed({ maxAttempts: SYNC_ATTEMPTS, delay: RETRY_DELAY, on: LOSS_CODES });

  const sync = defineTask({
    name: "flt03_sync",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry,
    retention: RETENTION,
  });

  const syncBody = implement(sync, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("sync", value.key, facts);
    const closed = await ledger.waitGateThroughOutages(SYNC_GATE);

    if (closed !== undefined) {
      throw new Error(`sync ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("sync", value.key, facts);

    return ok({ key: value.key });
  });

  const leafGraph = defineGraph({
    name: "flt03_leaf_graph",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const leafGraphBody = implement(leafGraph, {
    checkInputs: [{ key: "check" }],
    build(g, value) {
      const node = g.task("sync", sync, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const leafDurable = defineDurableFunction({
    name: "flt03_leaf_durable",
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const leafDurableBody = implement(leafDurable, async (ctx, value) => {
    const outcome = await ctx.runStep(sync, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`leaf_durable ${value.key}: sync ended ${JSON.stringify(outcome)}`);
  });

  const regionDurable = defineDurableFunction({
    name: "flt03_region_durable",
    version: 1,
    input: h.object({ regionId: h.string() }),
    output: h.object({ regionId: h.string(), keys: h.array(h.string()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const regionDurableBody = implement(regionDurable, async (ctx, value) => {
    const step = await ctx.startStep(sync, { key: REGION_A_KEY });

    const durableChild = await ctx.startChild(
      leafDurable,
      { key: DURABLE_LEAF_KEY },
      { whenParentEnds: "CANCEL" },
    );

    const graphChild = await ctx.startChild(
      leafGraph,
      { key: GRAPH_IN_DURABLE_KEY },
      { whenParentEnds: "CANCEL" },
    );

    const results = await ctx.waitAll([step, durableChild, graphChild]);
    const first = results[0];
    const second = results[1];
    const third = results[2];

    if (
      first !== undefined
      && second !== undefined
      && third !== undefined
      && first.kind === "COMPLETED"
      && second.kind === "COMPLETED"
      && third.kind === "COMPLETED"
    ) {
      const last = await ctx.runStep(sync, { key: REGION_B_KEY });

      if (last.kind === "COMPLETED") {
        return ok({
          regionId: value.regionId,
          keys: [first.value.key, second.value.key, third.value.key, last.value.key],
        });
      }

      if (last.kind === "NOT_COMPLETED") {
        return last;
      }

      throw new Error(`region_durable: last sync ended ${JSON.stringify(last)}`);
    }

    if (first !== undefined && first.kind === "NOT_COMPLETED") {
      return first;
    }

    if (second !== undefined && second.kind === "NOT_COMPLETED") {
      return second;
    }

    if (third !== undefined && third.kind === "NOT_COMPLETED") {
      return third;
    }

    throw new Error(`region_durable: an end that no member has: ${JSON.stringify(results)}`);
  });

  const regionSync = defineGraph({
    name: "flt03_region_sync",
    version: 1,
    input: h.object({ regionId: h.string() }),
    output: h.object({ regionId: h.string(), keys: h.array(h.string()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const regionSyncBody = implement(regionSync, {
    checkInputs: [{ regionId: "check" }],
    build(g, value) {
      const root = g.task("root_sync", sync, { key: ROOT_KEY });
      const graphChild = g.child("g_child", leafGraph, { key: GRAPH_LEAF_KEY });
      const durableChild = g.child("d_child", regionDurable, value);

      return g.end({ output: durableChild, completesWhen: AllOf([root, graphChild, durableChild]) });
    },
  });

  const taskBodies: TaskImplementation[] = [syncBody];

  const workflowBodies: WorkflowImplementation[] = [
    regionSyncBody,
    leafGraphBody,
    leafDurableBody,
    regionDurableBody,
  ];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    regionSync,
    leafGraph,
    leafDurable,
    regionDurable,
    sync,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `flt03-${mode}`;
}
