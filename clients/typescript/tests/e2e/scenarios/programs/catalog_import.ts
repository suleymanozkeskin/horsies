// Scenario CMP-05: catalog import, a deploy bug and its bulk repair.
//
// Two builds of one program, chosen by the environment variable `PERENNIAL_E2E_CMP05_BUILD` that a worker reads at import:
// - build 1 has a bug: the durable function `normalize_item` raises for a sku that starts with `X`, and the graph builder
//   `shard_index` builds two nodes with one id when the shard count is 3 (a graph that the engine refuses, so no node
//   was made and no body ran);
// - build 2 is fixed.
// The code of both builds is the same text: only the variable differs, so a run that build 1 quarantined holds no journal
// that build 2 could contradict.
//
// Parents: graph `import_catalog` (a child durable `normalize_item` for each sku, a child graph `shard_index`, a report
// task) and durable `rebuild_index` (starts the child graph `shard_index` and the child durable `normalize_item` for one
// sku, and waits for both).

import {
  AllOf,
  Retry,
  defineDurableFunction,
  Duration,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  ignore,
  implement,
  ok,
  RunDeadline,
  valuesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { stopRequested } from "./gated.ts";

export const BUILD_VARIABLE = "PERENNIAL_E2E_CMP05_BUILD";
export const BUILD_WITH_BUG = "1";
export const BUILD_FIXED = "2";
export const BUG_IN_THIS_PROCESS = (process.env[BUILD_VARIABLE] ?? BUILD_FIXED) === BUILD_WITH_BUG;

/** True in a worker of build 1. Read once at import, as a deployed build is fixed for the life of its process. */
export const BUGGY_SHARD_COUNT = 3;
export const BUGGY_SKU_PREFIX = "X";
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 6;
export const EXPLODE_SHARDS = 4;

/** The signal that lets `frontier` go on to its escaping exception. */
export const FrontierSignal = defineSignal({
  name: "cmp05_frontier_signal",
  payload: h.object({ label: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export const CATALOG_ID = "c1";
export const REBUILD_ID = "r1";

export interface Catalog {
  readonly catalogId: string;
  readonly skus: readonly string[];
  readonly shards: number;
}

export interface Rebuild {
  readonly rebuildId: string;
  readonly sku: string;
  readonly shards: number;
}

export interface Item {
  readonly sku: string;
}

export interface Normalized {
  readonly sku: string;
  readonly text: string;
}

export interface ShardIn {
  readonly label: string;
  readonly count: number;
}

export interface ShardTaskIn {
  readonly label: string;
  readonly number: number;
}

export interface ShardPart {
  readonly label: string;
  readonly number: number;
}

export interface CollectIn {
  readonly label: string;
  readonly parts: readonly ShardPart[];
}

export interface Sharded {
  readonly label: string;
  readonly parts: readonly number[];
}

export interface ReportIn {
  readonly catalogId: string;
  readonly items: readonly Normalized[];
  readonly sharded: Sharded;
}

export interface Report {
  readonly catalogId: string;
  readonly items: readonly Normalized[];
  readonly sharded: Sharded;
}

export interface Rebuilt {
  readonly rebuildId: string;
  readonly sharded: Sharded;
  readonly item: Normalized;
}

/** The wait of `frontier` and its child for their signal: far above the scenario. */
const FRONTIER_WINDOW = Duration.minutes(10);

export function normalizedText(sku: string): string {
  return `normalized:${sku}`;
}

function effectBody<I, O>(
  body: string,
  keyOf: (value: I) => string,
  resultOf: (value: I) => O,
): (attempt: Attempt, value: I) => Promise<ReturnType<typeof ok<O>>> {
  return async (attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart(body, key, facts);
    await ledger.applyEffect(body, key, facts);

    return ok(resultOf(value));
  };
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly importCatalog: GraphDefinition<Catalog, Report>;
  readonly rebuildIndex: DurableFunctionDefinition<Rebuild, Rebuilt, never>;
  readonly normalizeItem: DurableFunctionDefinition<Item, Normalized, never>;
  readonly shardIndex: GraphDefinition<ShardIn, Sharded>;
  readonly normalizeStep: TaskDefinition<Item, Normalized, never>;
  readonly shardTask: TaskDefinition<ShardTaskIn, ShardPart, never>;
  readonly collectTask: TaskDefinition<CollectIn, Sharded, never>;
  readonly reportTask: TaskDefinition<ReportIn, Report, never>;
  readonly explodeIndex: GraphDefinition<ShardIn, Sharded>;
  readonly frontier: DurableFunctionDefinition<Item, Normalized, never>;
  readonly frontierKid: DurableFunctionDefinition<Item, Normalized, never>;
  readonly frontierStep: TaskDefinition<Item, Normalized, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const normalizeStep = defineTask({
    name: "cmp05_normalize_step",
    input: h.object({ sku: h.string() }),
    output: h.object({ sku: h.string(), text: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const shardTask = defineTask({
    name: "cmp05_shard",
    input: h.object({ label: h.string(), number: h.int() }),
    output: h.object({ label: h.string(), number: h.int() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const collectTask = defineTask({
    name: "cmp05_collect",
    input: h.object({
      label: h.string(),
      parts: h.array(h.object({ label: h.string(), number: h.int() })),
    }),
    output: h.object({ label: h.string(), parts: h.array(h.int()) }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const reportTask = defineTask({
    name: "cmp05_report",
    input: h.object({
      catalogId: h.string(),
      items: h.array(h.object({ sku: h.string(), text: h.string() })),
      sharded: h.object({ label: h.string(), parts: h.array(h.int()) }),
    }),
    output: h.object({
      catalogId: h.string(),
      items: h.array(h.object({ sku: h.string(), text: h.string() })),
      sharded: h.object({ label: h.string(), parts: h.array(h.int()) }),
    }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const normalizeItem = defineDurableFunction({
    name: "cmp05_normalize_item",
    version: 1,
    input: h.object({ sku: h.string() }),
    output: h.object({ sku: h.string(), text: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const shardIndex = defineGraph({
    name: "cmp05_shard_index",
    version: 1,
    input: h.object({ label: h.string(), count: h.int() }),
    output: h.object({ label: h.string(), parts: h.array(h.int()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const explodeIndex = defineGraph({
    name: "cmp05_explode_index",
    version: 1,
    input: h.object({ label: h.string(), count: h.int() }),
    output: h.object({ label: h.string(), parts: h.array(h.int()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const frontierStep = defineTask({
    name: "cmp05_frontier_step",
    input: h.object({ sku: h.string() }),
    output: h.object({ sku: h.string(), text: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const frontierKid = defineDurableFunction({
    name: "cmp05_frontier_kid",
    version: 1,
    input: h.object({ sku: h.string() }),
    output: h.object({ sku: h.string(), text: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [FrontierSignal],
  });

  const frontier = defineDurableFunction({
    name: "cmp05_frontier",
    version: 1,
    input: h.object({ sku: h.string() }),
    output: h.object({ sku: h.string(), text: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [FrontierSignal],
  });

  const importCatalog = defineGraph({
    name: "cmp05_import_catalog",
    version: 1,
    input: h.object({ catalogId: h.string(), skus: h.array(h.string()), shards: h.int() }),
    output: h.object({
      catalogId: h.string(),
      items: h.array(h.object({ sku: h.string(), text: h.string() })),
      sharded: h.object({ label: h.string(), parts: h.array(h.int()) }),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const rebuildIndex = defineDurableFunction({
    name: "cmp05_rebuild_index",
    version: 1,
    input: h.object({ rebuildId: h.string(), sku: h.string(), shards: h.int() }),
    output: h.object({
      rebuildId: h.string(),
      sharded: h.object({ label: h.string(), parts: h.array(h.int()) }),
      item: h.object({ sku: h.string(), text: h.string() }),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const normalizeBody = implement(
    normalizeStep,
    effectBody<Item, Normalized>(
      "normalize",
      (value) => value.sku,
      (value) => ({ sku: value.sku, text: normalizedText(value.sku) }),
    ),
  );

  const shardBody = implement(
    shardTask,
    effectBody<ShardTaskIn, ShardPart>(
      "shard",
      (value) => `${value.label}:${String(value.number)}`,
      (value) => ({ label: value.label, number: value.number }),
    ),
  );

  const collectBody = implement(
    collectTask,
    effectBody<CollectIn, Sharded>(
      "collect",
      (value) => value.label,
      (value) => ({ label: value.label, parts: value.parts.map((part) => part.number) }),
    ),
  );

  const reportBody = implement(
    reportTask,
    effectBody<ReportIn, Report>(
      "report",
      (value) => value.catalogId,
      (value) => ({ catalogId: value.catalogId, items: value.items, sharded: value.sharded }),
    ),
  );

  const normalizeItemBody = implement(normalizeItem, async (ctx, value) => {
    if (BUG_IN_THIS_PROCESS && value.sku.startsWith(BUGGY_SKU_PREFIX)) {
      throw new Error(`normalize_item ${value.sku}: the bug of build 1`);
    }

    const result = await ctx.runStep(normalizeStep, value);

    if (result.kind === "COMPLETED") {
      return ok(result.value);
    }

    return result;
  });

  const shardIndexBody = implement(shardIndex, {
    checkInputs: [{ label: "check", count: 2 }],
    build(g, value) {
      const numbers = Array.from({ length: value.count }, (_, index) => index);

      if (BUG_IN_THIS_PROCESS && value.count === BUGGY_SHARD_COUNT) {
        const last = numbers.length - 1;

        numbers[last] = numbers[last - 1] ?? 0; // the bug of build 1: two shard nodes with one id
      }

      const shards = numbers.map((number) =>
        g.task(`shard_${String(number)}`, shardTask, { label: value.label, number }),
      );

      const collect = g.task(
        "collect",
        collectTask,
        { label: value.label, parts: valuesOf(shards) },
        { waitsFor: AllOf(membersOf(shards)) },
      );

      return g.end({ output: collect, completesWhen: AllOf([collect]) });
    },
  });

  const explodeIndexBody = implement(explodeIndex, {
    checkInputs: [{ label: "check", count: 2 }],
    build(g, value) {
      if (BUG_IN_THIS_PROCESS && value.count === EXPLODE_SHARDS) {
        throw new Error("explode_index: the bug of build 1");
      }

      const shards = Array.from({ length: value.count }, (_, number) =>
        g.task(`shard_${String(number)}`, shardTask, { label: value.label, number }),
      );

      const collect = g.task(
        "collect",
        collectTask,
        { label: value.label, parts: valuesOf(shards) },
        { waitsFor: AllOf(membersOf(shards)) },
      );

      return g.end({ output: collect, completesWhen: AllOf([collect]) });
    },
  });

  // The step stands at its gate until the test opens it or asks the attempt to stop.
  const frontierStepBody = implement(frontierStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("frontier_step", value.sku, facts);
    const closed = await ledger.waitGateOrStop(`frontier_step:${value.sku}`, () => stopRequested(attempt));

    if (closed !== undefined && closed.kind === "GATE_STOPPED") {
      return ok({ sku: value.sku, text: "stopped" });
    }

    if (closed !== undefined) {
      throw new Error(`frontier_step ${value.sku}: gate ${closed.gate} never opened`);
    }

    await ledger.applyEffect("frontier_step", value.sku, facts);

    return ok({ sku: value.sku, text: normalizedText(value.sku) });
  });

  const frontierKidBody = implement(frontierKid, async (ctx, value) => {
    const arrived = await ctx.wait(FrontierSignal.arrival({ matchKey: `kid:${value.sku}` }), {
      until: FRONTIER_WINDOW,
    });

    if (arrived.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`frontier_kid ${value.sku}: no signal`);
    }

    return ok({ sku: value.sku, text: "kid-done" });
  });

  const frontierBody = implement(frontier, async (ctx, value) => {
    await ctx.startStep(frontierStep, value);
    await ctx.startChild(frontierKid, value, { whenParentEnds: "CANCEL" });
    ignore(await ctx.wait(FrontierSignal.arrival({ matchKey: value.sku }), { until: FRONTIER_WINDOW }));

    throw new Error(`frontier ${value.sku}: escaping exception`);
  });

  const importCatalogBody = implement(importCatalog, {
    checkInputs: [{ catalogId: "check", skus: ["A1"], shards: 2 }],
    build(g, value) {
      const items = value.skus.map((sku) => g.child(`n_${sku}`, normalizeItem, { sku }));
      const shards = g.child("shards", shardIndex, { label: "import", count: value.shards });

      const explode = g.child("explode", explodeIndex, { label: "explode", count: EXPLODE_SHARDS });

      const report = g.task(
        "report",
        reportTask,
        { catalogId: value.catalogId, items: valuesOf(items), sharded: shards.value() },
        { waitsFor: AllOf(membersOf([...items, shards, explode])) },
      );

      return g.end({ output: report, completesWhen: AllOf([report]) });
    },
  });

  const rebuildIndexBody = implement(rebuildIndex, async (ctx, value) => {
    const cancel = "CANCEL" as const;

    const shards = await ctx.startChild(
      shardIndex,
      { label: "rebuild", count: value.shards },
      { whenParentEnds: cancel },
    );

    const item = await ctx.startChild(normalizeItem, { sku: value.sku }, { whenParentEnds: cancel });
    const results = await ctx.waitAll([shards, item]);
    const sharded = results[0];
    const normalized = results[1];

    if (sharded === undefined || normalized === undefined) {
      throw new Error("rebuild_index: waitAll gave no outcome");
    }

    if (sharded.kind === "COMPLETED" && normalized.kind === "COMPLETED") {
      return ok({ rebuildId: value.rebuildId, sharded: sharded.value, item: normalized.value });
    }

    if (sharded.kind === "NOT_COMPLETED") {
      return sharded;
    }

    if (normalized.kind === "NOT_COMPLETED") {
      return normalized;
    }

    throw new Error(`rebuild_index: an end that no child of it has: ${JSON.stringify(results)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [normalizeBody, shardBody, collectBody, reportBody, frontierStepBody],
    workflows: [
      importCatalogBody,
      rebuildIndexBody,
      normalizeItemBody,
      shardIndexBody,
      explodeIndexBody,
      frontierBody,
      frontierKidBody,
    ],
  });

  const result: Program = {
    mode,
    definitions,
    importCatalog,
    rebuildIndex,
    normalizeItem,
    shardIndex,
    normalizeStep,
    shardTask,
    collectTask,
    reportTask,
    explodeIndex,
    frontier,
    frontierKid,
    frontierStep,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `cmp05-${mode}`;
}
