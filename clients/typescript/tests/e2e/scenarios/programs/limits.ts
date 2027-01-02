// Scenario LIM-01: vendor API quotas.
//
// One run limit `lim01_vendor` (one open run, `REFUSE`) names the task `call_vendor` and the durable function
// `vendor_session`. A call_vendor run holds the only place at the gate `vendor`. While it holds the place, every way of
// making a run meets the full limit: a caller send, a caller start, a durable that steps and runs a child, a graph with
// a child node, and a send delayed past its arrival. A batch that meets the limit on its second item writes nothing,
// not even its first item (checked while the place is free). A refused call of a durable is recorded; the replay after
// a worker kill, with the place free again, reads the same refusal.

import {
  AllOf,
  Duration,
  RunDeadline,
  RunLimit,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  ignore,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const LIMIT_NAME = "lim01_vendor";
export const LIMIT_MAX_OPEN = 1;
export const VENDOR_GATE = "vendor";
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const RESUME_WINDOW = Duration.minutes(5);

/** The until bound of the wait for the Resume signal: far above the scenario's run time, so only the signal ends it. */
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;

export const LIMIT = RunLimit(LIMIT_NAME, { initialMaxOpen: LIMIT_MAX_OPEN, whenFull: "REFUSE" });

export interface CallIn {
  readonly ref: string;
  readonly hold: boolean;
}

export interface SessionIn {
  readonly ref: string;
}

export interface SessionOut {
  readonly ref: string;
}

export interface OrchestrateIn {
  readonly ref: string;
}

/** What the orchestrating durable read from its two refused calls. */
export interface Refusals {
  readonly stepCode: string;
  readonly childCode: string;
}

export const Resume = defineSignal({
  name: "lim01_resume",
  payload: h.object({ note: h.string() }),
  bufferLimit: 1,
});

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly callVendor: TaskDefinition<CallIn, string, never>;
  readonly vendorSession: DurableFunctionDefinition<SessionIn, SessionOut, never>;
  readonly orchestrate: DurableFunctionDefinition<OrchestrateIn, Refusals, never>;
  readonly vendorGraph: GraphDefinition<SessionIn, SessionOut>;
  readonly twoSteps: DurableFunctionDefinition<SessionIn, string, never>;
}

const programs = new Map<Mode, Program>();

function codeOf(outcome: { readonly kind: string; readonly reason?: unknown }): string {
  // The code of a refused call, or COMPLETED when the call was not refused (Python `code_of`).
  if (outcome.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (outcome.kind === "NOT_COMPLETED") {
    const reason = outcome.reason as { readonly code?: string } | undefined;

    return String(reason?.code);
  }

  return `UNEXPECTED ${outcome.kind}`;
}

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const callVendor = defineTask({
    name: "lim01_call_vendor",
    input: h.object({ ref: h.string(), hold: h.bool() }),
    output: h.string(),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    runLimit: LIMIT,
    retention: RETENTION,
  });

  const vendorSession = defineDurableFunction({
    name: "lim01_vendor_session",
    version: 1,
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    runLimit: LIMIT,
    retention: RETENTION,
  });

  const orchestrate = defineDurableFunction({
    name: "lim01_orchestrate",
    version: 1,
    input: h.object({ ref: h.string() }),
    output: h.object({ stepCode: h.string(), childCode: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    signals: [Resume],
    otherTargets: [callVendor, vendorSession],
    retention: RETENTION,
  });

  const twoSteps = defineDurableFunction({
    name: "lim01_two_steps",
    version: 1,
    input: h.object({ ref: h.string() }),
    output: h.string(),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    otherTargets: [callVendor],
    retention: RETENTION,
  });

  const vendorGraph = defineGraph({
    name: "lim01_vendor_graph",
    version: 1,
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const callVendorBody = implement(callVendor, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("vendor", value.ref, facts);

    if (value.hold) {
      const closed = await ledger.waitGate(VENDOR_GATE);

      if (closed !== undefined) {
        throw new Error(`vendor ${value.ref}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("vendor", value.ref, facts);

    return ok(value.ref);
  });

  const vendorSessionBody = implement(vendorSession, async (_ctx, value) => ok({ ref: value.ref }));

  const orchestrateBody = implement(orchestrate, async (ctx, value) => {
    const step: StepOutcome<string, never> = await ctx.runStep(callVendor, {
      ref: `${value.ref}-step`,
      hold: false,
    });

    const child = await ctx.runChild(vendorSession, { ref: `${value.ref}-child` });
    const refusals: Refusals = { stepCode: codeOf(step), childCode: codeOf(child) };
    const waited = await ctx.wait(Resume.arrival(), { until: RESUME_WINDOW });

    if (waited.kind === "SIGNAL_RECEIVED") {
      return ok(refusals);
    }

    if (waited.kind === "TIME_REACHED") {
      return ok({ stepCode: "RESUME_NEVER_CAME", childCode: "RESUME_NEVER_CAME" });
    }

    throw new Error(`orchestrate: wait gave ${JSON.stringify(waited)}`);
  });

  const twoStepsBody = implement(twoSteps, async (ctx, value) => {
    // The first step takes the only place and keeps it at the gate, so the full limit refuses the second step.
    const first = await ctx.startStep(callVendor, { ref: `${value.ref}-first`, hold: true });

    const second: StepOutcome<string, never> = await ctx.runStep(callVendor, {
      ref: `${value.ref}-second`,
      hold: false,
    });

    for (const outcome of await ctx.waitAllList([first])) {
      ignore(outcome);
    }

    return ok(codeOf(second));
  });

  const vendorGraphBody = implement(vendorGraph, {
    checkInputs: [{ ref: "check" }],
    build(g, value) {
      const session = g.child("session", vendorSession, value);

      return g.end({ output: session, completesWhen: AllOf([session]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [callVendorBody],
    workflows: [vendorSessionBody, orchestrateBody, vendorGraphBody, twoStepsBody],
  });

  const result: Program = {
    mode,
    definitions,
    callVendor,
    vendorSession,
    orchestrate,
    vendorGraph,
    twoSteps,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `lim01-${mode}`;
}
