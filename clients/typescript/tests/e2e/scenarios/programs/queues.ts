// Scenario QUE-01: shared infrastructure queues.
//
// Queues: `que01_urgent` (priority 1), `que01_reports` (priority 5), `que01_bulk` (priority 9, `Cap.atMost(2)`); the
// cluster cap is 3. The workflow wake-ups run on the seat kind that the tasks do not use (the scenario runs the two
// modes isolated and shared_async, so the durable functions and the graph use the other kind: SHARED_ASYNC when the
// tasks are ISOLATED, ISOLATED when the tasks are SHARED_ASYNC), and the worker has THREAD_SEATS wake-up seats of that
// kind.
// The tasks run on the seat kind of the mode, so a worker with one seat of that kind runs the steps one at a time while
// the wake-ups still have seats.
//
// - `sweep` starts six `bulk_step` steps with the step priorities 4, 2, 6, 1, 5 and 3, and waits for all of them.
// - `rush` starts three `urgent_step` steps, runs the child graph `report_graph` (two `report_task` nodes on the reports
//   queue), and waits.
// - `pause_watch` runs one `bulk_step` with `FirstAttempt(2 s)` and returns the text of its end.
// - `capped_fan` (its wake-ups on the bulk queue) starts four gated `hold_bulk` steps; `cluster_fan` starts five gated
//   `hold_urgent` and four gated `hold_bulk` steps. Their gates are named by the input (`que01_fan`, `que01_cluster`).
// - `blocker` holds the only seat at the gate `que01_blocker`; a single `hold_bulk` run waits at `que01_single_hold`.

import {
  AllOf,
  Cap,
  FirstAttempt,
  Duration,
  Queue,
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
  type ExecutionKind,
  type GraphDefinition,
  type Pending,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
} from "../../../../perennial/src/index.ts";
import type { GraphChildOutcome, StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const BULK_CAP = 2;
export const CLUSTER_CAP = 3;
export const SWEEP_PRIORITIES = [4, 2, 6, 1, 5, 3] as const;

/** The step priorities of `sweep`, in the order that the durable body starts its steps. */
export const URGENT_STEPS = 3;
export const REPORT_NODES = 2;
export const CAPPED_FAN_STEPS = 4;
export const CLUSTER_FAN_URGENT = 5;
export const CLUSTER_FAN_BULK = 4;
export const PAUSE_START_BY = Duration.seconds(2);
export const BLOCKER_GATE = "que01_blocker";
export const SINGLE_HOLD_GATE = "que01_single_hold";
export const FAN_GATE = "que01_fan";
export const CLUSTER_GATE = "que01_cluster";
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const MANY_ISOLATED = 10;
export const MANY_SEATS = 10;
export const THREAD_SEATS = 12;
/** Wake-up seats for the durable functions and the graph, in every profile. The scenario runs isolated and
 * shared_async; these seats are on the kind that the tasks do not use. */

export const URGENT = Queue("que01_urgent", { priority: 1 });
export const REPORTS = Queue("que01_reports", { priority: 5 });
export const BULK = Queue("que01_bulk", { priority: 9, cap: Cap.atMost(BULK_CAP) });

export interface StepIn {
  readonly key: string;
  /** The gate that a gated task waits at (empty for a task that does not wait). */
  readonly gate: string;
}

export interface Stepped {
  readonly key: string;
}

export interface RunIn {
  readonly label: string;
}

export interface Ran {
  readonly label: string;
  readonly detail: string;
}

type TaskKey = "blocker" | "urgent_step" | "report_task" | "bulk_step" | "hold_urgent" | "hold_bulk";

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly tasks: Readonly<Record<TaskKey, TaskDefinition<StepIn, Stepped, never>>>;
  readonly sweep: DurableFunctionDefinition<RunIn, Ran, never>;
  readonly rush: DurableFunctionDefinition<RunIn, Ran, never>;
  readonly pauseWatch: DurableFunctionDefinition<RunIn, Ran, never>;
  readonly cappedFan: DurableFunctionDefinition<RunIn, Ran, never>;
  readonly clusterFan: DurableFunctionDefinition<RunIn, Ran, never>;
  readonly reportGraph: GraphDefinition<RunIn, Stepped>;
}

const StepInSchema = h.object({ key: h.string(), gate: h.string() });
const SteppedSchema = h.object({ key: h.string() });
const RunInSchema = h.object({ label: h.string() });
const RanSchema = h.object({ label: h.string(), detail: h.string() });

function workflowExecutionOf(mode: Mode): ExecutionKind {
  return mode === "isolated" ? "SHARED_ASYNC" : "ISOLATED";
}

function taskOf(
  name: string,
  effect: string,
  execution: ExecutionKind,
  queue: Queue | undefined,
  gated: boolean,
): { readonly definition: TaskDefinition<StepIn, Stepped, never>; readonly body: TaskImplementation } {
  const definition = defineTask({
    name,
    input: StepInSchema,
    output: SteppedSchema,
    execution,
    timeout: gated ? GATED_BODY_TIMEOUT : BODY_TIMEOUT,
    retry: Retry.none(),
    ...(queue === undefined ? {} : { queue }),
    retention: RETENTION,
  });

  const body = implement(definition, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(effect, value.key, facts);

    if (gated) {
      const closed = await ledger.waitGate(value.gate);

      if (closed !== undefined) {
        throw new Error(`${effect} ${value.key}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect(effect, value.key, facts);

    return ok({ key: value.key });
  });

  return { definition, body };
}

export function describe(outcome: { readonly kind: string; readonly reason?: unknown }): string {
  if (outcome.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (outcome.kind === "NOT_COMPLETED") {
    const reason = outcome.reason as { readonly code?: string } | undefined;

    return String(reason?.code);
  }

  return `UNEXPECTED ${outcome.kind}`;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const workflowExecution = workflowExecutionOf(mode);

  const blocker = taskOf("que01_blocker", "blocker", execution, undefined, true);
  const urgentStep = taskOf("que01_urgent_step", "urgent", execution, URGENT, false);
  const reportTask = taskOf("que01_report_task", "report", execution, REPORTS, false);
  const bulkStep = taskOf("que01_bulk_step", "bulk", execution, BULK, false);
  const holdUrgent = taskOf("que01_hold_urgent", "hold_urgent", execution, URGENT, true);
  const holdBulk = taskOf("que01_hold_bulk", "hold_bulk", execution, BULK, true);

  const reportGraph = defineGraph({
    name: "que01_report_graph",
    version: 1,
    input: RunInSchema,
    output: SteppedSchema,
    execution: workflowExecution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const sweep = defineDurableFunction({
    name: "que01_sweep",
    version: 1,
    input: RunInSchema,
    output: RanSchema,
    execution: workflowExecution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const rush = defineDurableFunction({
    name: "que01_rush",
    version: 1,
    input: RunInSchema,
    output: RanSchema,
    execution: workflowExecution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    otherTargets: [reportGraph],
    retention: RETENTION,
  });

  const pauseWatch = defineDurableFunction({
    name: "que01_pause_watch",
    version: 1,
    input: RunInSchema,
    output: RanSchema,
    execution: workflowExecution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const cappedFan = defineDurableFunction({
    name: "que01_capped_fan",
    version: 1,
    input: RunInSchema,
    output: RanSchema,
    execution: workflowExecution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    queue: BULK,
    retention: RETENTION,
  });

  const clusterFan = defineDurableFunction({
    name: "que01_cluster_fan",
    version: 1,
    input: RunInSchema,
    output: RanSchema,
    execution: workflowExecution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const reportGraphBody = implement(reportGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const first = g.task("first", reportTask.definition, { key: `${value.label}-1`, gate: "" });
      const second = g.task("second", reportTask.definition, { key: `${value.label}-2`, gate: "" });

      return g.end({ output: second, completesWhen: AllOf([first, second]) });
    },
  });

  const sweepBody = implement(sweep, async (ctx, value) => {
    const steps: Pending<StepOutcome<Stepped, never>>[] = [];

    for (const priority of SWEEP_PRIORITIES) {
      steps.push(await ctx.startStep(bulkStep.definition, { key: `p${String(priority)}`, gate: "" }, { priority }));
    }

    const ends = (await ctx.waitAllList(steps)).map(describe);

    return ok({ label: value.label, detail: ends.join(",") });
  });

  const rushBody = implement(rush, async (ctx, value) => {
    const steps: Pending<StepOutcome<Stepped, never>>[] = [];

    for (let number = 1; number <= URGENT_STEPS; number += 1) {
      steps.push(await ctx.startStep(urgentStep.definition, { key: `u${String(number)}`, gate: "" }));
    }

    const child = await ctx.startChild(reportGraph, { label: value.label }, { whenParentEnds: "CANCEL" });

    const pending: Pending<StepOutcome<Stepped, never> | GraphChildOutcome<Stepped>>[] = [
      ...steps,
      child,
    ];

    const ends = (await ctx.waitAllList(pending)).map(describe);

    return ok({ label: value.label, detail: ends.join(",") });
  });

  const pauseWatchBody = implement(pauseWatch, async (ctx, value) => {
    const outcome = await ctx.runStep(
      bulkStep.definition,
      { key: "paused", gate: "" },
      { startBy: FirstAttempt(PAUSE_START_BY) },
    );

    return ok({ label: value.label, detail: describe(outcome) });
  });

  const cappedFanBody = implement(cappedFan, async (ctx, value) => {
    const steps: Pending<StepOutcome<Stepped, never>>[] = [];

    for (let number = 1; number <= CAPPED_FAN_STEPS; number += 1) {
      steps.push(await ctx.startStep(holdBulk.definition, { key: `c${String(number)}`, gate: FAN_GATE }));
    }

    const ends = (await ctx.waitAllList(steps)).map(describe);

    return ok({ label: value.label, detail: ends.join(",") });
  });

  const clusterFanBody = implement(clusterFan, async (ctx, value) => {
    const steps: Pending<StepOutcome<Stepped, never>>[] = [];

    for (let number = 1; number <= CLUSTER_FAN_URGENT; number += 1) {
      steps.push(await ctx.startStep(holdUrgent.definition, { key: `h${String(number)}`, gate: CLUSTER_GATE }));
    }

    for (let number = 1; number <= CLUSTER_FAN_BULK; number += 1) {
      steps.push(await ctx.startStep(holdBulk.definition, { key: `b${String(number)}`, gate: CLUSTER_GATE }));
    }

    const ends = (await ctx.waitAllList(steps)).map(describe);

    return ok({ label: value.label, detail: ends.join(",") });
  });

  const definitions = scenarioDefinitions({
    tasks: [blocker.body, urgentStep.body, reportTask.body, bulkStep.body, holdUrgent.body, holdBulk.body],
    workflows: [reportGraphBody, sweepBody, rushBody, pauseWatchBody, cappedFanBody, clusterFanBody],
    cluster: { clusterCap: Cap.atMost(CLUSTER_CAP) },
  });

  const result: Program = {
    mode,
    definitions,
    tasks: {
      blocker: blocker.definition,
      urgent_step: urgentStep.definition,
      report_task: reportTask.definition,
      bulk_step: bulkStep.definition,
      hold_urgent: holdUrgent.definition,
      hold_bulk: holdBulk.definition,
    },
    sweep,
    rush,
    pauseWatch,
    cappedFan,
    clusterFan,
    reportGraph,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(mode: Mode, oneSeat = false): WorkerProfileOptions {
  const taskIsolated = mode === "isolated";
  const taskSeats = oneSeat ? 1 : MANY_SEATS;
  const isolated = taskIsolated ? (oneSeat ? 1 : MANY_ISOLATED) : THREAD_SEATS;
  const sharedSeats = taskIsolated ? THREAD_SEATS : taskSeats;

  return { isolated, sharedSeats };
}

export function workerName(mode: Mode, oneSeat = false): string {
  return `que01-${oneSeat ? "one-" : ""}${mode}`;
}
