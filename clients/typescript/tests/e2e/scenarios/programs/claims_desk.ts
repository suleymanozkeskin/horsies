// Scenario CTL-05: the claims desk, a durable function that is paused while it waits.
//
// Durable `claim(ClaimIn)` starts the step `assess` (gate `assess:<label>`) and the child durable function `verify`
// (its step stands at the gate `verify:<label>`), sleeps `sleepSeconds`, waits for an `Evidence` signal of its label
// (`wait`, with a bound that only a missing signal reaches), waits for the step and the child (`waitAll`), and
// runs the step `settle`. Every step and the child are started before the run is paused; `settle` is the work that a
// paused run must not start.
//
// `program(mode)` builds the definitions on one seat mode. The bodies end at the first stop request; with
// `cooperative: false` they never look at it (the stubborn program of the bug test).

import {
  ChangeOf,
  Duration,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type DurableFunctionDefinition,
  type Definitions as DefinitionsType,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gateName, gatedTask, stopRequested, type Done, type Label } from "./gated.ts";

export const EVIDENCE_WINDOW = Duration.minutes(5);

/** The bound of the Evidence wait: far above the scenario's run time, so only a signal ends the wait. */
export const ISOLATED_PROCESSES = 10;

/** Seats of the isolated group: two gated bodies of each of three runs at once, and the wake-ups. */
export const SEATS_PER_SHARED_PROCESS = 8;

export interface ClaimIn {
  readonly label: string;
  readonly sleepSeconds: number;
}

export interface Settled {
  readonly label: string;
  readonly evidence: string;
}

export const Evidence = defineSignal({
  name: "evidence",
  payload: h.object({ note: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface Program {
  readonly mode: Mode;
  readonly cooperative: boolean;
  readonly definitions: DefinitionsType;
  readonly claim: DurableFunctionDefinition<ClaimIn, Settled, never>;
  readonly verify: DurableFunctionDefinition<Label, Done, never>;
  readonly assess: TaskDefinition<Label, Done, never>;
  readonly verifyStep: TaskDefinition<Label, Done, never>;
  readonly settle: TaskDefinition<Label, Done, never>;
  readonly idleWait: DurableFunctionDefinition<Label, Done, never>;
  readonly watchTask: TaskDefinition<Label, Done, never>;
  readonly watch: DurableFunctionDefinition<Label, Done, never>;
  readonly inlineAssess: TaskDefinition<Label, Done, never>;
  readonly inlineThenSettle: DurableFunctionDefinition<Label, Done, never>;
}

const programs = new Map<string, Program>();

export function program(mode: Mode, options: { readonly cooperative?: boolean } = {}): Program {
  const cooperative = options.cooperative ?? true;
  const cacheKey = `${mode}:${String(cooperative)}`;
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const assess = gatedTask("ctl05_assess", "assess", mode, { cooperative });
  const verifyStep = gatedTask("ctl05_verify_step", "verify", mode, { cooperative });
  const settle = gatedTask("ctl05_settle", "settle", mode, { cooperative });
  const watchTask = gatedTask("ctl05_watch_task", "watch_task", mode, { cooperative });

  const inlineAssess = defineTask({
    name: "ctl05_inline_assess",
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    // An isolated task never runs inline (check code INLINE_STEP_ISOLATION_REFUSED).
    execution: execution === "ISOLATED" ? "SHARED_ASYNC" : execution,
    timeout: Duration.seconds(30),
  });

  const inlineAssessBody = implement(inlineAssess, async (attempt, value) => {
    await ledger.recordStart("inline_assess", value.label, factsOf(attempt));

    const closed = await ledger.waitGateOrStop(
      gateName("inline_assess", value.label),
      () => cooperative && stopRequested(attempt),
    );

    if (closed !== undefined && closed.kind === "GATE_STOPPED") {
      return ok({ stage: "inline_assess", label: value.label });
    }

    if (closed !== undefined) {
      throw new Error(`inline_assess ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("inline_assess", value.label, factsOf(attempt));

    return ok({ stage: "inline_assess", label: value.label });
  });

  const idleWait = defineDurableFunction({
    name: "ctl05_idle_wait",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.NO_DEADLINE,
    signals: [Evidence],
  });

  const idleWaitBody = implement(idleWait, async (ctx, value) => {
    const arrived = await ctx.wait(Evidence.arrival({ matchKey: value.label }), {
      until: EVIDENCE_WINDOW,
    });

    if (arrived.kind === "SIGNAL_RECEIVED") {
      return ok({ stage: "idle", label: value.label });
    }

    throw new Error(`${value.label}: no Evidence within the bound`);
  });

  const watch = defineDurableFunction({
    name: "ctl05_watch",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.NO_DEADLINE,
    otherTargets: [watchTask.definition],
  });

  const watchBody = implement(watch, async (ctx, value) => {
    const sent = await ctx.send(watchTask.definition, value);

    if (sent.kind !== "SENT") {
      throw new Error(`${value.label}: send watch_task ${JSON.stringify(sent)}`);
    }

    const changed = await ctx.wait(ChangeOf.end(sent.run), { until: EVIDENCE_WINDOW });

    if (changed.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: watch wait ${JSON.stringify(changed)}`);
    }

    return ok({ stage: "watch_task", label: value.label });
  });

  const inlineThenSettle = defineDurableFunction({
    name: "ctl05_inline_then_settle",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.NO_DEADLINE,
  });

  const inlineThenSettleBody = implement(inlineThenSettle, async (ctx, value) => {
    const first = await ctx.runInlineStep(inlineAssess, value);

    if (first.kind === "NOT_COMPLETED") {
      return first;
    }

    const settled = await ctx.runStep(settle.definition, value);

    if (settled.kind === "COMPLETED") {
      return ok(settled.value);
    }

    if (settled.kind === "NOT_COMPLETED") {
      return settled;
    }

    throw new Error(`${value.label}: settle ended ${JSON.stringify(settled)}`);
  });

  const verify = defineDurableFunction({
    name: "ctl05_verify",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.NO_DEADLINE,
  });

  const verifyBody = implement(verify, async (ctx, value) => {
    const done = await ctx.runStep(verifyStep.definition, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`verify ${value.label}: verify step ended ${JSON.stringify(done)}`);
  });

  const claim = defineDurableFunction({
    name: "ctl05_claim",
    version: 1,
    input: h.object({ label: h.string(), sleepSeconds: h.int() }),
    output: h.object({ label: h.string(), evidence: h.string() }),
    execution,
    deadline: RunDeadline.NO_DEADLINE,
    signals: [Evidence],
  });

  const claimBody = implement(claim, async (ctx, value) => {
    const label: Label = { label: value.label };
    const assessing = await ctx.startStep(assess.definition, label);
    const verifying = await ctx.startChild(verify, label, { whenParentEnds: "CANCEL" });

    await ctx.sleep(Duration.seconds(value.sleepSeconds));

    const arrived = await ctx.wait(Evidence.arrival({ matchKey: value.label }), {
      until: EVIDENCE_WINDOW,
    });

    if (arrived.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Evidence within the bound`);
    }

    if (arrived.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.label}: unexpected Evidence wait ${JSON.stringify(arrived)}`);
    }

    const note = arrived.payload.note;
    const outcomes = await ctx.waitAll([assessing, verifying]);

    for (const outcome of outcomes) {
      if (outcome.kind === "NOT_COMPLETED") {
        return outcome;
      }
    }

    const settled = await ctx.runStep(settle.definition, label);

    if (settled.kind === "COMPLETED") {
      return ok({ label: value.label, evidence: note });
    }

    if (settled.kind === "NOT_COMPLETED") {
      return settled;
    }

    throw new Error(`${value.label}: settle ended ${JSON.stringify(settled)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [assess.body, verifyStep.body, settle.body, watchTask.body, inlineAssessBody],
    workflows: [claimBody, verifyBody, idleWaitBody, watchBody, inlineThenSettleBody],
  });

  const result: Program = {
    mode,
    cooperative,
    definitions,
    claim,
    verify,
    assess: assess.definition,
    verifyStep: verifyStep.definition,
    settle: settle.definition,
    idleWait,
    watchTask: watchTask.definition,
    watch,
    inlineAssess,
    inlineThenSettle,
  };

  programs.set(cacheKey, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ctl05-${mode}`;
}
