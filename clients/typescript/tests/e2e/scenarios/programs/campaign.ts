// Scenario CMP-06: campaign launch.
//
// Durable `launch_campaign` starts four child workflow runs and returns. Each child holds in its first step or node at the
// gate `wave:<label>`:
// - `send_wave` (durable) and `wave_report` (graph) start with `KEEP_RUNNING` and a step end hook `record_child_end`;
// - `audit_wave` (durable) and `audit_report` (graph) start with `CANCEL`.
// The step `announce` of the parent waits at the gate `announce:<campaign>`, so the harness sees every child stand at its
// gate before the parent returns. The gated bodies end at the first stop request.

import {
  AllOf,
  EndHook,
  Retry,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  ignore,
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

export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 8;

/** Isolated seats: five bodies stand at gates at once (announce and four waves), and the wake-ups need seats too. */
export const CAMPAIGN_ID = "c1";
export const WAVE_LABELS = ["send", "report", "audit", "audit_report"] as const;
/** The labels of the four children, in the order that the parent starts them (steps 1 to 4). */

export interface Campaign {
  readonly campaignId: string;
}

export interface Launched {
  readonly campaignId: string;
}

export interface HookDone {
  readonly hook: string;
}

export interface Recorded {
  readonly key: string;
}

/** The business key of one step end hook run: the step of the parent and the child that it released. */
export function hookKey(step: number, child: string): string {
  return `${String(step)}|CHILD_KEPT_RUNNING|${child}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly launchCampaign: DurableFunctionDefinition<Campaign, Launched, never>;
  readonly sendWave: DurableFunctionDefinition<Label, Done, never>;
  readonly auditWave: DurableFunctionDefinition<Label, Done, never>;
  readonly waveReport: GraphDefinition<Label, Done>;
  readonly auditReport: GraphDefinition<Label, Done>;
  readonly waveStep: TaskDefinition<Label, Done, never>;
  readonly waveNode: TaskDefinition<Label, Done, never>;
  readonly announceStep: TaskDefinition<Label, Done, never>;
  /** Starts two gated steps, waits for the first, and returns while the other stands at its gate. */
  readonly raceReturn: DurableFunctionDefinition<Campaign, Launched, never>;
  readonly sideStep: TaskDefinition<Label, Done, never>;
  readonly raceA: TaskDefinition<Label, Done, never>;
  readonly raceB: TaskDefinition<Label, Done, never>;
  readonly recordChildEnd: TaskDefinition<any, HookDone, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const waveStep = gatedTask("cmp06_wave_step", "wave", mode);
  const waveNode = gatedTask("cmp06_wave_node", "wave", mode);
  const announceStep = gatedTask("cmp06_announce", "announce", mode);
  const sideStep = gatedTask("cmp06_side", "side", mode);
  const raceA = gatedTask("cmp06_race_a", "race_a", mode);
  const raceB = gatedTask("cmp06_race_b", "race_b", mode);

  const raceReturn = defineDurableFunction({
    name: "cmp06_race_return",
    version: 1,
    input: h.object({ campaignId: h.string() }),
    output: h.object({ campaignId: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const sendWave = defineDurableFunction({
    name: "cmp06_send_wave",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const auditWave = defineDurableFunction({
    name: "cmp06_audit_wave",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const waveReport = defineGraph({
    name: "cmp06_wave_report",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const auditReport = defineGraph({
    name: "cmp06_audit_report",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const recordChildEnd = defineTask({
    name: "cmp06_record_child_end",
    input: h.stepEndHookInput(sendWave),
    output: h.object({ hook: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const launchCampaign = defineDurableFunction({
    name: "cmp06_launch_campaign",
    version: 1,
    input: h.object({ campaignId: h.string() }),
    output: h.object({ campaignId: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const recordChildEndBody = implement(recordChildEnd, async (attempt: Attempt, value) => {
    const end = value.end;

    if (end.kind !== "NOT_COMPLETED" || end.reason.kind !== "CHILD_STEP_KEPT_RUNNING") {
      throw new Error(`record_child_end: an end that is not a child step release: ${JSON.stringify(value.end)}`);
    }

    const key = hookKey(value.step, end.reason.child.toText());
    const facts = factsOf(attempt);

    await ledger.recordStart("hook_record", key, facts);
    await ledger.applyEffect("hook_record", key, facts);

    return ok({ hook: key });
  });

  const sendWaveBody = implement(sendWave, async (ctx, value) => {
    const done = await ctx.runStep(waveStep.definition, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`send_wave: wave step ended ${JSON.stringify(done)}`);
  });

  const auditWaveBody = implement(auditWave, async (ctx, value) => {
    const done = await ctx.runStep(waveStep.definition, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`audit_wave: wave step ended ${JSON.stringify(done)}`);
  });

  const waveReportBody = implement(waveReport, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const wave = g.task("wave", waveNode.definition, value);

      return g.end({ output: wave, completesWhen: AllOf([wave]) });
    },
  });

  const auditReportBody = implement(auditReport, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const wave = g.task("wave", waveNode.definition, value);

      return g.end({ output: wave, completesWhen: AllOf([wave]) });
    },
  });

  const launchCampaignBody = implement(launchCampaign, async (ctx, value) => {
    const keep = "KEEP_RUNNING" as const;
    const cancel = "CANCEL" as const;
    const hook = [EndHook.task(recordChildEnd)];

    await ctx.startChild(sendWave, { label: "send" }, { whenParentEnds: keep, endHooks: hook });
    await ctx.startChild(waveReport, { label: "report" }, { whenParentEnds: keep, endHooks: hook as never });
    await ctx.startChild(auditWave, { label: "audit" }, { whenParentEnds: cancel });
    await ctx.startChild(auditReport, { label: "audit_report" }, { whenParentEnds: cancel });
    await ctx.startStep(sideStep.definition, { label: value.campaignId });
    const announced = await ctx.runStep(announceStep.definition, { label: value.campaignId });

    if (announced.kind === "COMPLETED") {
      return ok({ campaignId: value.campaignId });
    }

    if (announced.kind === "NOT_COMPLETED") {
      return announced;
    }

    throw new Error(`launch_campaign: announce ended ${JSON.stringify(announced)}`);
  });

  const raceReturnBody = implement(raceReturn, async (ctx, value) => {
    const first = await ctx.startStep(raceA.definition, { label: value.campaignId });
    const second = await ctx.startStep(raceB.definition, { label: value.campaignId });

    ignore(await ctx.waitFirst({ raceA: first, raceB: second }, { until: WORKFLOW_DEADLINE }));

    return ok({ campaignId: value.campaignId });
  });

  const definitions = scenarioDefinitions({
    tasks: [waveStep.body, waveNode.body, announceStep.body, sideStep.body, raceA.body, raceB.body, recordChildEndBody],
    workflows: [launchCampaignBody, raceReturnBody, sendWaveBody, auditWaveBody, waveReportBody, auditReportBody],
  });

  const result: Program = {
    mode,
    definitions,
    launchCampaign,
    sendWave,
    auditWave,
    waveReport,
    auditReport,
    waveStep: waveStep.definition,
    waveNode: waveNode.definition,
    announceStep: announceStep.definition,
    raceReturn,
    sideStep: sideStep.definition,
    raceA: raceA.definition,
    raceB: raceB.definition,
    recordChildEnd,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `cmp06-${mode}`;
}
