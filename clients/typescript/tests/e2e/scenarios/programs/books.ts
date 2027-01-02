// Scenario MIX-02: the nightly ledger graph across the three seat kinds.
//
// The graph `close_books` (wake-ups on isolated seats) has three nodes that start together and each stand at their gate:
// `extract` (isolated child), `transform` (shared async seat) and `load` (a shared thread seat). `reconcile` (isolated)
// waits for all three and reads their values. The first attempt of `transform` blocks the shared event loop when the
// input asks for it (the blocked-loop event).

import {
  AllOf,
  Retry,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  type RetryableBuiltInCode,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const EXTRACT_GATE = "extract";
export const TRANSFORM_GATE = "transform";
export const LOAD_GATE = "load";
export const ROWS_EXTRACTED = 120;
export const ROWS_DROPPED = 8;
export const ROWS_LOADED_PER_ROW = 1;
export const ISOLATED_PROCESSES = 3;
export const SEATS_PER_SHARED_PROCESS = 4;

const BLOCK_RETRY_ON: readonly RetryableBuiltInCode[] = Object.freeze([
  "TASK_BLOCKED_EVENT_LOOP",
  ...LOSS_CODES,
]);

export interface Books {
  readonly period: string;
  readonly blockSeconds: number;
}

export interface ExtractIn {
  readonly period: string;
}

export interface Extracted {
  readonly period: string;
  readonly rows: number;
}

export interface TransformIn {
  readonly period: string;
  readonly blockSeconds: number;
}

export interface Transformed {
  readonly period: string;
  readonly rowsDropped: number;
}

export interface LoadIn {
  readonly period: string;
}

export interface Loaded {
  readonly period: string;
  readonly perRow: number;
}

export interface ReconcileIn {
  readonly period: string;
  readonly extracted: Extracted;
  readonly transformed: Transformed;
  readonly loaded: Loaded;
}

export interface Closed {
  readonly period: string;
  readonly rowsKept: number;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly closeBooks: GraphDefinition<Books, Closed>;
  readonly extractLedger: TaskDefinition<ExtractIn, Extracted, never>;
  readonly transformEntries: TaskDefinition<TransformIn, Transformed, never>;
  readonly loadWarehouse: TaskDefinition<LoadIn, Loaded, never>;
  readonly reconcileBooks: TaskDefinition<ReconcileIn, Closed, never>;
}

const ExtractedSchema = h.object({ period: h.string(), rows: h.int() });
const TransformedSchema = h.object({ period: h.string(), rowsDropped: h.int() });
const LoadedSchema = h.object({ period: h.string(), perRow: h.int() });

function blockEventLoop(seconds: number): void {
  const signal = new Int32Array(new SharedArrayBuffer(4));

  Atomics.wait(signal, 0, 0, seconds * 1000);
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const gatedRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES });
  const transformRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: BLOCK_RETRY_ON });

  const extractLedger = defineTask({
    name: "mix02_extract_ledger",
    input: h.object({ period: h.string() }),
    output: ExtractedSchema,
    execution: "ISOLATED",
    timeout: GATED_BODY_TIMEOUT,
    retry: gatedRetry,
    retention: RETENTION,
  });

  const transformEntries = defineTask({
    name: "mix02_transform_entries",
    input: h.object({ period: h.string(), blockSeconds: h.float() }),
    output: TransformedSchema,
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retry: transformRetry,
    retention: RETENTION,
  });

  const loadWarehouse = defineTask({
    name: "mix02_load_warehouse",
    input: h.object({ period: h.string() }),
    output: LoadedSchema,
    execution: "SHARED_THREAD",
    timeout: GATED_BODY_TIMEOUT,
    retry: gatedRetry,
    retention: RETENTION,
  });

  const reconcileBooks = defineTask({
    name: "mix02_reconcile_books",
    input: h.object({
      period: h.string(),
      extracted: ExtractedSchema,
      transformed: TransformedSchema,
      loaded: LoadedSchema,
    }),
    output: h.object({ period: h.string(), rowsKept: h.int() }),
    execution: "ISOLATED",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const extractBody = implement(extractLedger, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("extract", value.period, facts);
    const closed = await ledger.waitGate(EXTRACT_GATE);

    if (closed !== undefined) {
      throw new Error(`extract ${value.period}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("extract", value.period, facts);

    return ok({ period: value.period, rows: ROWS_EXTRACTED });
  });

  const transformBody = implement(transformEntries, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("transform", value.period, facts);

    if (attempt.number === 1 && value.blockSeconds > 0) {
      blockEventLoop(value.blockSeconds);
    }

    const closed = await ledger.waitGate(TRANSFORM_GATE);

    if (closed !== undefined) {
      throw new Error(`transform ${value.period}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("transform", value.period, facts);

    return ok({ period: value.period, rowsDropped: ROWS_DROPPED });
  });

  const loadBody = implement(loadWarehouse, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("load", value.period, facts);
    const closed = await ledger.waitGate(LOAD_GATE);

    if (closed !== undefined) {
      throw new Error(`load ${value.period}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("load", value.period, facts);

    return ok({ period: value.period, perRow: ROWS_LOADED_PER_ROW });
  });

  const reconcileBody = implement(reconcileBooks, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("reconcile", value.period, facts);
    await ledger.applyEffect("reconcile", value.period, facts);
    const kept = (value.extracted.rows - value.transformed.rowsDropped) * value.loaded.perRow;

    return ok({ period: value.period, rowsKept: kept });
  });

  const closeBooks = defineGraph({
    name: "mix02_close_books",
    version: 1,
    input: h.object({ period: h.string(), blockSeconds: h.float() }),
    output: h.object({ period: h.string(), rowsKept: h.int() }),
    execution: "ISOLATED",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const closeBooksBody = implement(closeBooks, {
    checkInputs: [{ period: "check", blockSeconds: 0 }],
    build(g, value) {
      const extract = g.task("extract", extractLedger, { period: value.period });

      const transform = g.task("transform", transformEntries, {
        period: value.period,
        blockSeconds: value.blockSeconds,
      });

      const load = g.task("load", loadWarehouse, { period: value.period });

      const reconcile = g.task(
        "reconcile",
        reconcileBooks,
        {
          period: value.period,
          extracted: extract.value(),
          transformed: transform.value(),
          loaded: load.value(),
        },
        { waitsFor: AllOf([extract, transform, load]) },
      );

      return g.end({ output: reconcile, completesWhen: AllOf([reconcile]) });
    },
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [extractBody, transformBody, loadBody, reconcileBody],
      workflows: [closeBooksBody],
    }),
    closeBooks,
    extractLedger,
    transformEntries,
    loadWarehouse,
    reconcileBooks,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return {
    isolated: ISOLATED_PROCESSES,
    sharedSeats: SEATS_PER_SHARED_PROCESS,
    sharedThread: SEATS_PER_SHARED_PROCESS,
  };
}

export function workerName(_mode: Mode): string {
  return "mix02";
}
