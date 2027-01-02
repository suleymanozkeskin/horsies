// Scenario FLT-04: a durable batch import with six queued steps at the gate `import`.
//
// The durable function `batch_import` starts six `import_item` steps at once and waits for all of them. Each step
// records its body start, waits at the gate `import` and applies the effect `import` under its key. The step retries on
// the process-loss codes, so an attempt lost with its worker retries on the next worker.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const IMPORT_GATE = "import";
export const BATCH_ID = "flt04-b1";
export const ITEMS: readonly string[] = ["i1", "i2", "i3", "i4", "i5", "i6"];
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const IMPORT_ATTEMPTS = 2;
export const ISOLATED_PROCESSES = 8;

/** Isolated children: six at the gate plus the durable wake-up that starts them. */
export const SEATS_PER_SHARED_PROCESS = 8;
/** Shared async seats: six steps at the gate plus the durable wake-up. */

export interface BatchIn {
  readonly batchId: string;
  readonly items: readonly string[];
}

export interface ImportIn {
  readonly key: string;
}

export interface Imported {
  readonly key: string;
}

export interface Batched {
  readonly count: number;
}

export function itemKey(item: string): string {
  return `${BATCH_ID}:${item}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly batchImport: DurableFunctionDefinition<BatchIn, Batched, never>;
  readonly importItem: TaskDefinition<ImportIn, Imported, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const importRetry = Retry.fixed({ maxAttempts: IMPORT_ATTEMPTS, delay: RETRY_DELAY, on: [...LOSS_CODES] });

  const importItem = defineTask({
    name: "flt04_import_item",
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: importRetry,
    retention: RETENTION,
  });

  const importItemBody = implement(importItem, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("import", value.key, facts);
    const closed = await ledger.waitGate(IMPORT_GATE);

    if (closed !== undefined) {
      throw new Error(`import ${value.key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("import", value.key, facts);

    return ok({ key: value.key });
  });

  const batchImport = defineDurableFunction({
    name: "flt04_batch_import",
    version: 1,
    input: h.object({ batchId: h.string(), items: h.array(h.string()) }),
    output: h.object({ count: h.int() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const batchImportBody = implement(batchImport, async (ctx, value) => {
    const pending = [];

    for (const item of value.items) {
      pending.push(await ctx.startStep(importItem, { key: `${value.batchId}:${item}` }));
    }

    const outcomes = await ctx.waitAllList(pending);

    for (const outcome of outcomes) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }
    }

    return ok({ count: value.items.length });
  });

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: [importItemBody], workflows: [batchImportBody] }),
    batchImport,
    importItem,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `flt04-${mode}`;
}
