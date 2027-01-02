// Scenario GRF-01 publish_as: a graph node publishes its output value with its node completion.

import {
  AllOf,
  Retry,
  defineGraph,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const PUBLISHED_VALUE = 42;
export const PUBLISH_GATE = "grf01_publish";
export const AFTER_GATE = "grf01_after";
export const NODE_VALUE = definePublishedValue({ name: "grf01_published_node_value", value: h.int() });

export interface NodeIn {
  readonly label: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly publishGraph: GraphDefinition<NodeIn, number>;
  readonly produce: TaskDefinition<NodeIn, number, never>;
  readonly afterTask: TaskDefinition<NodeIn, number, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const produce = defineTask({
    name: "grf01_publish_produce",
    input: h.object({ label: h.string() }),
    output: h.int(),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const produceBody = implement(produce, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("publish_produce", value.label, facts);
    const closed = await ledger.waitGate(PUBLISH_GATE);

    if (closed !== undefined) {
      throw new Error(`produce ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("publish_produce", value.label, facts);

    return ok(PUBLISHED_VALUE);
  });

  const after = defineTask({
    name: "grf01_publish_after",
    input: h.object({ label: h.string() }),
    output: h.int(),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES }),
    retention: RETENTION,
  });

  const afterBody = implement(after, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("publish_after", value.label, facts);
    const closed = await ledger.waitGate(AFTER_GATE);

    if (closed !== undefined) {
      throw new Error(`after ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("publish_after", value.label, facts);

    return ok(0);
  });

  const publishGraph = defineGraph({
    name: "grf01_publish_graph",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.int(),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    published: [NODE_VALUE],
  });

  const publishBody = implement(publishGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const published = g.task("publish", produce, value, { publishAs: NODE_VALUE });
      const afterNode = g.task("after", after, value, { waitsFor: AllOf([published]) });

      return g.end({ output: afterNode, completesWhen: AllOf([afterNode]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [produceBody, afterBody],
    workflows: [publishBody],
  });

  const result: Program = { mode, definitions, publishGraph, produce, afterTask: after };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 2, sharedSeats: 4 };
}

export function workerName(mode: Mode): string {
  return `grf01-publish-${mode}`;
}
