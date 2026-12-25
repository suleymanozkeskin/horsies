// The palette tasks and their bodies (the same definitions as the Python palette).

import {
  Duration,
  PROCESS_LOSS_CODES,
  Retry,
  RunLimit,
  TaskRunRef,
  defineDatabaseStepTask,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "../../../horsies/src/index.ts";
import type { ExecutionKind, RetryableBuiltInCode } from "../../../horsies/src/index.ts";
import type { ErrorOf, GraphNodeEndReason, NodeOutcome as ProductNodeOutcome, Schema } from "../../../horsies/src/api/types.ts";
import { unionSchema } from "../../../horsies/src/engine/schema.ts";

import * as ledger from "./ledger.ts";
import { digestOfBound } from "./views.ts";
import { HoldGateNeverOpened, bodyTimeout, gateName, isHeld, plantedBug } from "./live_hold.ts";
import type { HookLog } from "./support.ts";
import { ScriptedRaise } from "./support.ts";
import type { JsonObject } from "./json.ts";
import type { Mode } from "./case.ts";
import { GenNotePayloadSchema, GenTightPayloadSchema, RunSummarySchema } from "./signals.ts";

export const TIME_UNIT = Duration.hours(1);
export const FAST_RETRY_DELAY = Duration.seconds(1);
export const EXPONENTIAL_MAX_DELAY = Duration.seconds(4);
export const FANOUT_PLACES = 4;
export const RUN_LIMIT_PLACES = 1;
export const KEY_KEEP_LONG_UNITS = 13;

export const DB_STEP_FACTS = { operationKey: "dbstep", attempt: 0, fencingToken: 0 } as const;

export const LOSS_CODES: readonly RetryableBuiltInCode[] = Object.freeze([
  ...PROCESS_LOSS_CODES,
  "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
]);

export const GenError = defineError(
  "GEN_ERROR",
  h.object({
    error_code: h.string(),
    path: h.string(),
    trail: h.array(h.string()),
  }),
);

export type ScriptBehaviour = "ok" | "declared" | "raises";

export interface ScriptStep {
  readonly behaviour: ScriptBehaviour;
  readonly error_code: string | null;
}

export interface BoundSpec {
  readonly bound: "value" | "outcome";
  readonly node: string;
}

export interface WorkOut {
  readonly path: string;
}

export interface RunSummary {
  readonly path: string;
  readonly entries: readonly string[];
}

export interface GenNoteValue {
  readonly text: string;
}

export interface GenTightValue {
  readonly word: string;
}

export type NodeValue = WorkOut | RunSummary | GenNoteValue | GenTightValue;

export type NodeOutcome = ProductNodeOutcome<NodeValue | null, ErrorOf<typeof GenError>, GraphNodeEndReason>;

export const BoundSpecSchema = h.object({
  bound: h.enumOf(["value", "outcome"] as const),
  node: h.string(),
});

export const NodeValueSchema = unionSchema<NodeValue>([
  RunSummarySchema,
  h.object({ path: h.string() }),
  GenNotePayloadSchema,
  GenTightPayloadSchema,
]);

const NodeOutcomeSchema = h.nodeOutcome({
  input: h.json(),
  output: unionSchema<NodeValue | null>([NodeValueSchema, h.none()]),
  errors: [GenError],
} as never) as unknown as Schema<NodeOutcome>;

const ScriptStepSchema = h.object({
  behaviour: h.enumOf(["ok", "declared", "raises"] as const),
  error_code: unionSchema<string | null>([h.string(), h.none()]),
});

export const WorkInSchema = h.object({
  path: h.string(),
  script: h.array(ScriptStepSchema),
  step_kind: h.enumOf(["queued", "inline", "database"] as const),
  bind: h.array(BoundSpecSchema),
  values: h.array(NodeValueSchema),
  outcomes: h.array(NodeOutcomeSchema),
});

export const WorkOutSchema = h.object({ path: h.string() });

export interface WorkInput {
  readonly path: string;
  readonly script: readonly ScriptStep[];
  readonly step_kind: "queued" | "inline" | "database";
  readonly bind: readonly BoundSpec[];
  readonly values: readonly NodeValue[];
  readonly outcomes: readonly NodeOutcome[];
}

export type PaletteTaskName =
  | "gen_task_none"
  | "gen_task_declared"
  | "gen_task_loss"
  | "gen_task_exponential"
  | "gen_task_slow"
  | "gen_task_fanout"
  | "gen_task_refuse"
  | "gen_task_wait"
  | "gen_db_step"
  | "gen_db_step_retry"
  | "gen_hook_task";

export type RetryTrigger = "DECLARED" | "LOSS";

export interface RetrySpec {
  readonly max_attempts: number;
  readonly delay_units: number;
  readonly retry_on: readonly RetryTrigger[];
}

export const ALL_PALETTE_TASKS: readonly PaletteTaskName[] = [
  "gen_task_none",
  "gen_task_declared",
  "gen_task_loss",
  "gen_task_exponential",
  "gen_task_slow",
  "gen_task_fanout",
  "gen_task_refuse",
  "gen_task_wait",
  "gen_db_step",
  "gen_db_step_retry",
  "gen_hook_task",
];

export const QUEUED_TASKS: readonly PaletteTaskName[] = [
  "gen_task_none",
  "gen_task_declared",
  "gen_task_loss",
  "gen_task_exponential",
  "gen_task_slow",
];

export const RETRY_SPECS: Readonly<Record<PaletteTaskName, RetrySpec>> = {
  gen_task_none: { max_attempts: 1, delay_units: 0, retry_on: [] },
  gen_task_declared: { max_attempts: 3, delay_units: 0, retry_on: ["DECLARED"] },
  gen_task_loss: { max_attempts: 3, delay_units: 0, retry_on: ["LOSS"] },
  gen_task_exponential: { max_attempts: 3, delay_units: 0, retry_on: ["DECLARED", "LOSS"] },
  gen_task_slow: { max_attempts: 2, delay_units: 1, retry_on: ["DECLARED"] },
  gen_task_fanout: { max_attempts: 1, delay_units: 0, retry_on: [] },
  gen_task_refuse: { max_attempts: 1, delay_units: 0, retry_on: [] },
  gen_task_wait: { max_attempts: 2, delay_units: 1, retry_on: ["DECLARED"] },
  gen_db_step: { max_attempts: 1, delay_units: 0, retry_on: [] },
  gen_db_step_retry: { max_attempts: 2, delay_units: 0, retry_on: ["DECLARED"] },
  gen_hook_task: { max_attempts: 1, delay_units: 0, retry_on: [] },
};

export interface Placement {
  readonly execution: ExecutionKind;
}

const ISOLATED: Placement = { execution: "ISOLATED" };
const SHARED_ASYNC: Placement = { execution: "SHARED_ASYNC" };

export interface ModePlan {
  readonly mode: Mode;
  readonly tasks: Readonly<Record<PaletteTaskName, Placement>>;
  readonly durable: Placement;
  readonly graph: Placement;
}

const MIXED_TASK_PLACEMENTS: Readonly<Record<PaletteTaskName, Placement>> = {
  gen_task_none: ISOLATED,
  gen_task_declared: SHARED_ASYNC,
  gen_task_loss: SHARED_ASYNC,
  gen_task_exponential: ISOLATED,
  gen_task_slow: SHARED_ASYNC,
  gen_task_fanout: SHARED_ASYNC,
  gen_task_refuse: SHARED_ASYNC,
  gen_task_wait: ISOLATED,
  gen_db_step: SHARED_ASYNC,
  gen_db_step_retry: SHARED_ASYNC,
  gen_hook_task: ISOLATED,
};

function all(placement: Placement): Record<PaletteTaskName, Placement> {
  const found = {} as Record<PaletteTaskName, Placement>;

  for (const name of ALL_PALETTE_TASKS) {
    found[name] = placement;
  }

  return found;
}

export function planOf(mode: Mode): ModePlan {
  switch (mode) {
    case "isolated":
      return { mode, tasks: all(ISOLATED), durable: ISOLATED, graph: ISOLATED };
    case "shared_async":
    case "shared_thread":
      // The TypeScript client has no thread seat; a shared thread case runs on the shared async seat.
      return { mode, tasks: all(SHARED_ASYNC), durable: SHARED_ASYNC, graph: SHARED_ASYNC };
    case "mixed":
      return { mode, tasks: MIXED_TASK_PLACEMENTS, durable: SHARED_ASYNC, graph: ISOLATED };
  }
}

export function inlineAllowed(plan: ModePlan): boolean {
  if (plan.durable.execution !== "SHARED_ASYNC") {
    return false;
  }

  return QUEUED_TASKS.every((name) => plan.tasks[name].execution === plan.durable.execution);
}

function scriptedResult(value: WorkInput, number: number): unknown {
  if (value.script.length === 0) {
    throw new ScriptedRaise(`${value.path}: an empty script`);
  }

  const index = Math.min(number, value.script.length) - 1;
  const step = value.script[index];

  if (step === undefined) {
    throw new ScriptedRaise(`${value.path}: no script entry for attempt ${String(number)}`);
  }

  switch (step.behaviour) {
    case "ok":
      return ok({ path: value.path });
    case "declared": {
      if (step.error_code === null || step.error_code === undefined) {
        throw new ScriptedRaise(`${value.path}: a declared entry without a code`);
      }

      return err(GenError({ error_code: step.error_code, path: value.path, trail: [] }));
    }

    case "raises":
      throw new ScriptedRaise(`${value.path}: scripted raise on attempt ${String(number)}`);
  }
}

function factsOfAttempt(attempt: { readonly operationKey: string; readonly number: number; readonly fencingToken: number }): ledger.AttemptFacts {
  return { operationKey: attempt.operationKey, attempt: attempt.number, fencingToken: attempt.fencingToken };
}

async function taskBody(attempt: {
  readonly operationKey: string;
  readonly number: number;
  readonly fencingToken: number;
  readonly runId: { readonly toText?: () => string } | string;
}, value: WorkInput): Promise<unknown> {
  const facts = factsOfAttempt(attempt);
  const runId = typeof attempt.runId === "string" ? attempt.runId : typeof attempt.runId.toText === "function" ? attempt.runId.toText() : String(attempt.runId);

  await ledger.recordStart(
    value.step_kind,
    value.path,
    facts,
    runId,
    digestOfBound(value.bind, value.values, value.outcomes),
  );
  await holdAt("before_effect", value.path);
  const result = scriptedResult(value, attempt.number);

  if (result !== null && typeof result === "object" && (result as { readonly kind?: unknown }).kind === "OK") {
    await ledger.applyEffect(value.step_kind, value.path, facts);
    await holdAt("after_effect", value.path);
  }

  return result;
}

async function holdAt(stage: "before_effect" | "after_effect", path: string): Promise<void> {
  if (!isHeld(stage, path)) {
    return;
  }

  const closed = await ledger.waitGate(gateName(stage, path));

  if (closed !== undefined) {
    throw new HoldGateNeverOpened(`${path}: gate ${closed.gate} not opened within the gate bound`);
  }
}

async function databaseBody(
  tx: { readonly connection: { readonly query: (sql: string, values: readonly unknown[]) => Promise<unknown> } },
  value: WorkInput,
): Promise<unknown> {
  const number = await ledger.recordCountedStart("database", value.path, DB_STEP_FACTS);

  await tx.connection.query(ledger.DB_ROW_INSERT, [value.path]);

  return scriptedResult(value, number);
}

function retryOn(spec: RetrySpec): readonly (typeof GenError | RetryableBuiltInCode)[] {
  switch (spec.retry_on.join(",")) {
    case "DECLARED":
      return [GenError];
    case "LOSS":
      return LOSS_CODES;
    default:
      return [GenError, ...LOSS_CODES];
  }
}

export function retryOf(name: PaletteTaskName): Retry<typeof GenError> {
  const spec = RETRY_SPECS[name];

  if (spec.max_attempts === 1) {
    return Retry.none();
  }

  if (plantedBug() === "no_loss_retry" && spec.retry_on.includes("LOSS")) {
    return Retry.none();
  }

  const on = retryOn(spec);
  const delay = spec.delay_units > 0 ? Duration.hours(spec.delay_units) : FAST_RETRY_DELAY;

  if (name === "gen_task_exponential") {
    return Retry.exponential({
      maxAttempts: spec.max_attempts,
      base: FAST_RETRY_DELAY,
      maxDelay: EXPONENTIAL_MAX_DELAY,
      jitterPct: 0,
      on,
    });
  }

  return Retry.fixed({ maxAttempts: spec.max_attempts, delay, on });
}

export function runLimitOf(name: PaletteTaskName): unknown {
  switch (name) {
    case "gen_task_fanout":
      return RunLimit("gen_fanout_places", { initialMaxOpen: FANOUT_PLACES, whenFull: "WAIT" }).perCreatingRun();
    case "gen_task_refuse":
      return RunLimit("gen_refuse_place", { initialMaxOpen: RUN_LIMIT_PLACES, whenFull: "REFUSE" });
    case "gen_task_wait":
      return RunLimit("gen_wait_place", { initialMaxOpen: RUN_LIMIT_PLACES, whenFull: "WAIT" });
    case "gen_task_none":
    case "gen_task_declared":
    case "gen_task_loss":
    case "gen_task_exponential":
    case "gen_task_slow":
    case "gen_db_step":
    case "gen_db_step_retry":
    case "gen_hook_task":
      return undefined;
    default: {
      const unreachable: never = name;

      throw new Error(`a palette task that the run limits do not name: ${String(unreachable)}`);
    }
  }
}

function definePaletteTask(name: PaletteTaskName, placement: Placement): { readonly definition: unknown; readonly implementation: unknown } {
  const runLimit = runLimitOf(name);

  const declaration = {
    name,
    input: WorkInSchema,
    output: WorkOutSchema,
    errors: [GenError] as const,
    execution: placement.execution,
    timeout: bodyTimeout(),
    retry: retryOf(name),
    ...(runLimit !== undefined ? { runLimit } : {}),
  };

  const task = defineTask(declaration as never);

  return { definition: task, implementation: implement(task as never, taskBody as never) };
}

function defineHookTask(
  placement: Placement,
  hookLog: HookLog,
  referenceTask: unknown,
): { readonly definition: unknown; readonly implementation: unknown } {
  const declaration = {
    name: "gen_hook_task",
    input: h.stepEndHookInput(referenceTask as never),
    output: WorkOutSchema,
    errors: [GenError] as const,
    execution: placement.execution,
    timeout: bodyTimeout(),
    retry: Retry.none(),
  };

  const task = defineTask(declaration as never);

  const hookBody = async (
    attempt: {
      readonly operationKey: string;
      readonly number: number;
      readonly fencingToken: number;
      readonly runId: { readonly toText: () => string };
    },
    value: { readonly input: { readonly path: string } },
  ): Promise<unknown> => {
    const subject = value.input.path;
    const path = `${subject}.hook`;

    hookLog.records.push({ path, subject, run: TaskRunRef.ofId(attempt.runId as never) });
    const facts = factsOfAttempt(attempt);
    await ledger.recordStart("hook", path, facts, attempt.runId.toText(), null);
    await ledger.applyEffect("hook", path, facts);

    return ok({ path });
  };

  return { definition: task, implementation: implement(task as never, hookBody as never) };
}

function definePaletteDatabaseTask(name: "gen_db_step" | "gen_db_step_retry"): { readonly definition: unknown; readonly implementation: unknown } {
  const task = defineDatabaseStepTask({
    name,
    input: WorkInSchema,
    output: WorkOutSchema,
    errors: [GenError],
    timeout: bodyTimeout(),
    retry: retryOf(name),
  });

  return { definition: task, implementation: implement(task, databaseBody as never) };
}

export interface TaskSet {
  readonly byName: Readonly<Record<PaletteTaskName, unknown>>;
  readonly implementations: readonly unknown[];
  readonly hookDefinition: unknown;
}

export function buildTasks(plan: ModePlan, hookLog: HookLog): TaskSet {
  const byName = {} as Record<PaletteTaskName, unknown>;
  const implementations: unknown[] = [];

  for (const name of ALL_PALETTE_TASKS) {
    if (name === "gen_hook_task") {
      continue;
    }

    const made = name === "gen_db_step" || name === "gen_db_step_retry"
      ? definePaletteDatabaseTask(name)
      : definePaletteTask(name, plan.tasks[name]);

    byName[name] = made.definition;
    implementations.push(made.implementation);
  }

  const hook = defineHookTask(plan.tasks.gen_hook_task, hookLog, byName.gen_task_none);

  byName.gen_hook_task = hook.definition;
  implementations.push(hook.implementation);

  return { byName, implementations, hookDefinition: hook.definition };
}

export type PaletteJson = JsonObject;
