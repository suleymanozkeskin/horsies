// Scenario SCH-01: back office.
//
// One scheduler (inside the worker) fires three schedules every 2 s:
// - `rollup` fires the graph `daily_rollup` (one node, the task `rollup_node`), catch-up 1;
// - `sync` fires the durable function `sync_accounts` (one step, the task `sync_step`), catch-up 2;
// - `quota` fires the durable function `quota_check` under the run limit `sch01_quota` (one open run, `REFUSE`),
//   catch-up 1. Its step `quota_step` is limited too (`sch01_quota_step`, 3 open runs, `WAIT`). A run of `quota_check`
//   with `hold=true` stands at the gate `quota_hold` in its step. `quota_check` has the run end hook `quota_report`
//   (a durable function), which runs one step `report_step` per ended run.
//
// Every task body applies one effect: `rollup`, `sync` and `quota` are keyed by the fire time of the schedule (or
// `hand` for a run that the test starts), `report` by the id of the ended `quota_check` run.

import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  AllOf,
  Duration,
  EndHook,
  Retry,
  RunDeadline,
  RunLimit,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  Queue,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type Origin,
  type RunEndHookInput,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const EVERY = Duration.seconds(2);

/** The queue of the `daily_rollup` wake-ups: a pause of it keeps a fired graph unbuilt. */
export const ROLLUP_QUEUE = Queue("sch01_rollup", { priority: 50 });

/** The file that records the process of each `daily_rollup` graph build of one scenario database. */
function rollupBuildFile(url: string): string {
  return join(tmpdir(), `sch01_rollup_builds_${new URL(url).pathname.slice(1)}`);
}

export function rollupBuildPids(url: string): number[] {
  const file = rollupBuildFile(url);

  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line !== "").map(Number) : [];
}

export const SYNC_CATCH_UP = 2;
export const QUOTA_LIMIT_NAME = "sch01_quota";
export const QUOTA_HOLD_GATE = "quota_hold";
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 8;

export const QUOTA = RunLimit(QUOTA_LIMIT_NAME, { initialMaxOpen: 1, whenFull: "REFUSE" });
export const QUOTA_STEP = RunLimit("sch01_quota_step", { initialMaxOpen: 3, whenFull: "WAIT" });

const LabelSchema = h.object({ label: h.string() });
const QuotaInSchema = h.object({ label: h.string(), hold: h.bool() });
const DoneSchema = h.object({ label: h.string() });

export interface Label {
  readonly label: string;
}

export interface QuotaIn {
  readonly label: string;
  readonly hold: boolean;
}

export interface Done {
  readonly label: string;
}

export interface ReportIn {
  readonly endedRun: string;
}

/** The effect key of a body: the fire time of the schedule that made the run, or `hand` for a run of the test. */
export function fireKey(origin: Origin): string {
  switch (origin.kind) {
    case "SCHEDULED_FIRE":
      return origin.fireTime.toDate().toISOString();
    case "SENT_BY_CALLER":
      return "hand";
    case "END_HOOK_OF":
    case "RERUN_OF":
    case "SENT_BY_RUN":
      throw new Error(`a run with the origin ${JSON.stringify(origin)}`);
    default: {
      const unreachable: never = origin;

      throw new Error(`an origin that the client does not name: ${JSON.stringify(unreachable)}`);
    }
  }
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly rollupNode: TaskDefinition<Label, Done, never>;
  readonly syncStep: TaskDefinition<Label, Done, never>;
  readonly quotaStep: TaskDefinition<QuotaIn, Done, never>;
  readonly reportStep: TaskDefinition<ReportIn, Done, never>;
  readonly dailyRollup: GraphDefinition<Label, Done>;
  readonly syncAccounts: DurableFunctionDefinition<Label, Done, never>;
  readonly quotaCheck: DurableFunctionDefinition<QuotaIn, Done, never>;
  readonly quotaReport: DurableFunctionDefinition<RunEndHookInput<QuotaIn, Done, never>, Done, never>;
}

export function program(mode: Mode): Program {
  if (mode !== "shared_async") {
    throw new Error(`SCH-01 runs on shared_async, got ${mode}`);
  }

  const rollupNode = defineTask({
    name: "sch01_rollup_node",
    input: LabelSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const syncStep = defineTask({
    name: "sch01_sync_step",
    input: LabelSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const quotaStep = defineTask({
    name: "sch01_quota_step",
    input: QuotaInSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    runLimit: QUOTA_STEP,
    retention: RETENTION,
  });

  const reportStep = defineTask({
    name: "sch01_report_step",
    input: h.object({ endedRun: h.string() }),
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const dailyRollup = defineGraph({
    name: "sch01_daily_rollup",
    version: 1,
    queue: ROLLUP_QUEUE,
    input: LabelSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const syncAccounts = defineDurableFunction({
    name: "sch01_sync_accounts",
    version: 1,
    input: LabelSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const quotaReport = defineDurableFunction({
    name: "sch01_quota_report",
    version: 1,
    input: h.runEndHookInput({ input: QuotaInSchema, output: DoneSchema }),
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const quotaCheck = defineDurableFunction({
    name: "sch01_quota_check",
    version: 1,
    input: QuotaInSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    runLimit: QUOTA,
    endHooks: [EndHook.workflow(quotaReport)],
  });

  const rollupBody = implement(rollupNode, async (attempt: Attempt, value) => {
    const key = fireKey(attempt.rootOrigin);
    const facts = factsOf(attempt);

    await ledger.recordStart("rollup", key, facts);
    await ledger.applyEffect("rollup", key, facts);

    return ok({ label: value.label });
  });

  const syncBody = implement(syncStep, async (attempt, value) => {
    const key = fireKey(attempt.rootOrigin);
    const facts = factsOf(attempt);

    await ledger.recordStart("sync", key, facts);
    await ledger.applyEffect("sync", key, facts);

    return ok({ label: value.label });
  });

  const quotaBody = implement(quotaStep, async (attempt, value) => {
    const key = fireKey(attempt.rootOrigin);
    const facts = factsOf(attempt);

    await ledger.recordStart("quota", key, facts);

    if (value.hold) {
      const closed = await ledger.waitGate(QUOTA_HOLD_GATE);

      if (closed !== undefined) {
        throw new Error(`quota ${key}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("quota", key, facts);

    return ok({ label: value.label });
  });

  const reportBody = implement(reportStep, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("report", value.endedRun, facts);
    await ledger.applyEffect("report", value.endedRun, facts);

    return ok({ label: value.endedRun });
  });

  const dailyRollupBody = implement(dailyRollup, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const url = process.env[ledger.DATABASE_URL_VARIABLE];

      if (value.label !== "check" && url !== undefined) {
        appendFileSync(rollupBuildFile(url), `${String(process.pid)}\n`);
      }

      const roll = g.task("roll", rollupNode, { label: value.label });

      return g.end({ output: roll, completesWhen: AllOf([roll]) });
    },
  });

  const syncAccountsBody = implement(syncAccounts, async (ctx, value) => {
    const step = await ctx.runStep(syncStep, { label: value.label });

    if (step.kind === "COMPLETED") {
      return ok(step.value);
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`sync_accounts: step ended ${JSON.stringify(step)}`);
  });

  const quotaReportBody = implement(quotaReport, async (ctx, value) => {
    const step = await ctx.runStep(reportStep, { endedRun: value.run.id.toText() });

    if (step.kind === "COMPLETED") {
      return ok(step.value);
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`quota_report: step ended ${JSON.stringify(step)}`);
  });

  const quotaCheckBody = implement(quotaCheck, async (ctx, value) => {
    const step = await ctx.runStep(quotaStep, value);

    if (step.kind === "COMPLETED") {
      return ok(step.value);
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`quota_check: step ended ${JSON.stringify(step)}`);
  });

  const schedules = [
    Schedule({
      name: "rollup",
      target: dailyRollup,
      input: { label: "rollup" },
      pattern: SchedulePattern.interval(EVERY),
      timezone: "UTC",
      catchUp: 1,
    }),
    Schedule({
      name: "sync",
      target: syncAccounts,
      input: { label: "sync" },
      pattern: SchedulePattern.interval(EVERY),
      timezone: "UTC",
      catchUp: SYNC_CATCH_UP,
    }),
    Schedule({
      name: "quota",
      target: quotaCheck,
      input: { label: "quota", hold: false },
      pattern: SchedulePattern.interval(EVERY),
      timezone: "UTC",
      catchUp: 1,
    }),
  ];

  const definitions = scenarioDefinitions({
    tasks: [rollupBody, syncBody, quotaBody, reportBody],
    workflows: [dailyRollupBody, syncAccountsBody, quotaCheckBody, quotaReportBody],
    schedules: ScheduleSet({ name: "test", schedules }),
  });

  return {
    mode,
    definitions,
    rollupNode,
    syncStep,
    quotaStep,
    reportStep,
    dailyRollup,
    syncAccounts,
    quotaCheck,
    quotaReport,
  };
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(_mode: Mode): string {
  return "sch01-shared-async";
}
