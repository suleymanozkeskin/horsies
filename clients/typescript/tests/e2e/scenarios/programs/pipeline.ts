// Scenario CTL-01: a data pipeline of graphs, a child graph with a grandchild graph, and a child durable function.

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
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const ISOLATED_PROCESSES = 8;
export const SEATS_PER_SHARED_PROCESS = 8;
export const STAGES = ["extract", "clean", "normalize", "load"] as const;

export interface Published {
  readonly label: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly pipeline: GraphDefinition<Label, Published>;
  readonly transform: GraphDefinition<Label, Done>;
  readonly normalize: GraphDefinition<Label, Done>;
  readonly load: DurableFunctionDefinition<Label, Done, never>;
  readonly extract: TaskDefinition<Label, Done, never>;
  readonly clean: TaskDefinition<Label, Done, never>;
  readonly normalizeTask: TaskDefinition<Label, Done, never>;
  readonly loadStep: TaskDefinition<Label, Done, never>;
  readonly publish: TaskDefinition<Label, Published, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const extract = gatedTask("ctl01_extract", "extract", mode);
  const clean = gatedTask("ctl01_clean", "clean", mode);
  const normalizeTask = gatedTask("ctl01_normalize_task", "normalize", mode);
  const loadStep = gatedTask("ctl01_load_step", "load", mode);

  const publish = defineTask({
    name: "ctl01_publish",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const normalize = defineGraph({
    name: "ctl01_normalize",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const transform = defineGraph({
    name: "ctl01_transform",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const load = defineDurableFunction({
    name: "ctl01_load",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const pipeline = defineGraph({
    name: "ctl01_pipeline",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const publishBody = implement(publish, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("publish", value.label, facts);
    await ledger.applyEffect("publish", value.label, facts);

    return ok({ label: value.label });
  });

  const normalizeBody = implement(normalize, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const node = g.task("normalize_task", normalizeTask.definition, value);

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const transformBody = implement(transform, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const cleaned = g.task("clean", clean.definition, value);
      const grandchild = g.child("normalize", normalize, value);

      return g.end({ output: cleaned, completesWhen: AllOf([cleaned, grandchild]) });
    },
  });

  const loadBody = implement(load, async (ctx, value) => {
    const loaded = await ctx.runStep(loadStep.definition, value);

    if (loaded.kind === "COMPLETED") {
      return ok(loaded.value);
    }

    if (loaded.kind === "NOT_COMPLETED") {
      return loaded;
    }

    throw new Error(`load: step ended ${JSON.stringify(loaded)}`);
  });

  const pipelineBody = implement(pipeline, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const extracted = g.task("extract", extract.definition, value);
      const transformed = g.child("transform", transform, value);
      const loaded = g.child("load", load, value);
      const published = g.task("publish", publish, value, { waitsFor: AllOf([transformed, loaded]) });

      return g.end({ output: published, completesWhen: AllOf([extracted, published]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [extract.body, clean.body, normalizeTask.body, loadStep.body, publishBody],
    workflows: [pipelineBody, transformBody, normalizeBody, loadBody],
  });

  const result: Program = {
    mode,
    definitions,
    pipeline,
    transform,
    normalize,
    load,
    extract: extract.definition,
    clean: clean.definition,
    normalizeTask: normalizeTask.definition,
    loadStep: loadStep.definition,
    publish,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ctl01-${mode}`;
}
