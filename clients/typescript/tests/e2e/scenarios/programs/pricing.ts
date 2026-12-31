// Scenario VER-03: a pricing engine in three versions, and a family that starts it as a child.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type ExecutionKind,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowContext,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const VERSIONS_VARIABLE = "PERENNIAL_E2E_VER03_VERSIONS";
export const ALL_VERSIONS = [1, 2, 3] as const;
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const GO_WINDOW = Duration.minutes(10);

/** The until bound of the wait: far above the scenario; only a missing signal reaches it. */
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 6;

export const Go = defineSignal({
  name: "ver03_go",
  payload: h.object({ by: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export const Begin = defineSignal({
  name: "ver03_begin",
  payload: h.object({ by: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export interface Label {
  readonly label: string;
}

export interface Step {
  readonly label: string;
  readonly step: string;
}

export interface Priced {
  readonly label: string;
  readonly codeVersion: number;
}

export interface Program {
  readonly mode: Mode;
  readonly versions: readonly number[];
  readonly definitions: DefinitionsType;
  readonly priceRuns: ReadonlyMap<number, DurableFunctionDefinition<Label, Priced, never>>;
  readonly priceFamily: DurableFunctionDefinition<Label, Priced, never>;
  readonly tasks: ReadonlyMap<string, TaskDefinition<Label, Step, never>>;
}

function stepTask(
  name: string,
  effect: string,
  execution: ExecutionKind,
): { readonly definition: TaskDefinition<Label, Step, never>; readonly body: TaskImplementation } {
  const task = defineTask({
    name,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string(), step: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const body = implement(task, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(effect, value.label, facts);
    await ledger.applyEffect(effect, value.label, facts);

    return ok({ label: value.label, step: effect });
  });

  return { definition: task, body };
}

const programs = new Map<string, Program>();

export function program(mode: Mode, versions: readonly number[]): Program {
  const sorted = [...new Set(versions)].sort((left, right) => left - right);
  const cacheKey = `${mode}:${sorted.join(",")}`;
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  if (sorted.length === 0 || sorted.some((version) => !(ALL_VERSIONS as readonly number[]).includes(version))) {
    throw new Error(`VER-03 versions must be a non-empty subset of ${JSON.stringify(ALL_VERSIONS)}, got ${JSON.stringify(versions)}`);
  }

  const execution = executionOf(mode);
  const quote = stepTask("ver03_quote", "quote", execution);
  const finalize = stepTask("ver03_finalize", "finalize", execution);
  const audit = stepTask("ver03_audit", "audit", execution);
  const screen = stepTask("ver03_screen", "screen", execution);

  const awaitGo = async (ctx: WorkflowContext, value: Label): Promise<void> => {
    const waited = await ctx.wait(Go.arrival({ matchKey: value.label }), { until: GO_WINDOW });

    if (waited.kind === "SIGNAL_RECEIVED") {
      return;
    }

    if (waited.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Go within the window`);
    }

    throw new Error(`${value.label}: unexpected Go wait ${JSON.stringify(waited)}`);
  };

  const priceRuns = new Map<number, DurableFunctionDefinition<Label, Priced, never>>();
  const workflowBodies: WorkflowImplementation[] = [];

  for (const version of sorted) {
    const definition = defineDurableFunction({
      name: "ver03_price_run",
      version,
      input: h.object({ label: h.string() }),
      output: h.object({ label: h.string(), codeVersion: h.int() }),
      execution,
      deadline: RunDeadline.after(WORKFLOW_DEADLINE),
      retention: RETENTION,
      signals: [Go],
    });

    const body = implement(definition, async (ctx, value) => {
      if (version === 3) {
        const screened = await ctx.runStep(screen.definition, value);

        if (screened.kind === "NOT_COMPLETED") {
          return screened;
        }

        if (screened.kind !== "COMPLETED") {
          throw new Error(`${value.label}: screen ended ${JSON.stringify(screened)}`);
        }
      }

      const quoted = await ctx.runStep(quote.definition, value);

      if (quoted.kind === "NOT_COMPLETED") {
        return quoted;
      }

      if (quoted.kind !== "COMPLETED") {
        throw new Error(`${value.label}: quote ended ${JSON.stringify(quoted)}`);
      }

      await awaitGo(ctx, value);
      const finalized = await ctx.runStep(finalize.definition, value);

      if (finalized.kind === "NOT_COMPLETED") {
        return finalized;
      }

      if (finalized.kind !== "COMPLETED") {
        throw new Error(`${value.label}: finalize ended ${JSON.stringify(finalized)}`);
      }

      if (version === 2) {
        const audited = await ctx.runStep(audit.definition, value);

        if (audited.kind === "NOT_COMPLETED") {
          return audited;
        }

        if (audited.kind !== "COMPLETED") {
          throw new Error(`${value.label}: audit ended ${JSON.stringify(audited)}`);
        }
      }

      return ok({ label: value.label, codeVersion: version });
    });

    workflowBodies.push(body);
    priceRuns.set(version, definition);
  }

  const newest = Math.max(...sorted);
  const childDefinition = priceRuns.get(newest);

  if (childDefinition === undefined) {
    throw new Error(`VER-03 has no child definition for version ${String(newest)}`);
  }

  const priceFamily = defineDurableFunction({
    name: "ver03_price_family",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string(), codeVersion: h.int() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Begin],
  });

  const familyBody = implement(priceFamily, async (ctx, value) => {
    const begun = await ctx.wait(Begin.arrival({ matchKey: value.label }),{ until: GO_WINDOW });

    if (begun.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Begin within the window`);
    }

    if (begun.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.label}: unexpected Begin wait ${JSON.stringify(begun)}`);
    }

    const child = await ctx.runChild(childDefinition, { label: `${value.label}-child` });

    if (child.kind === "COMPLETED") {
      return ok(child.value);
    }

    if (child.kind === "NOT_COMPLETED") {
      return child;
    }

    throw new Error(`${value.label}: family child ended ${JSON.stringify(child)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [quote.body, finalize.body, audit.body, screen.body],
    workflows: [...workflowBodies, familyBody],
  });

  const result: Program = {
    mode,
    versions: sorted,
    definitions,
    priceRuns,
    priceFamily,
    tasks: new Map<string, TaskDefinition<Label, Step, never>>([
      ["quote", quote.definition],
      ["finalize", finalize.definition],
      ["audit", audit.definition],
      ["screen", screen.definition],
    ]),
  };

  programs.set(cacheKey, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ver03-${mode}`;
}
