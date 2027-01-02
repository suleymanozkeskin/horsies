// Scenario VER-01: a loan application and a deploy that patches it.

import {
  Duration,
  Patch,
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
  RunDeadline,
  type TaskDefinition,
  type WorkflowContext,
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

export const BUILD_VARIABLE = "PERENNIAL_E2E_VER01_BUILD";
export const UNPATCHED_BUILD = 1;
export const PATCHED_BUILD = 2;
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const APPROVAL_WINDOW = Duration.minutes(10);

/** The until bound of the approval wait: far above the scenario; only a missing approval reaches it. */
export const ISOLATED_PROCESSES = 3;
export const SEATS_PER_SHARED_PROCESS = 6;
export const FRAUD_PATCH = Patch("ver01_fraud_check");
export const CREDIT = "credit";
export const FRAUD = "fraud";

export const Approval = defineSignal({
  name: "ver01_approval",
  payload: h.object({ approver: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export interface Loan {
  readonly loanId: string;
}

export interface Check {
  readonly loanId: string;
  readonly kind: string;
}

export interface Checked {
  readonly loanId: string;
  readonly kind: string;
}

export interface Disbursed {
  readonly loanId: string;
  readonly approver: string;
}

export interface Program {
  readonly mode: Mode;
  readonly build: number;
  readonly definitions: DefinitionsType;
  readonly loanApplication: DurableFunctionDefinition<Loan, Disbursed, never>;
  readonly check: TaskDefinition<Check, Checked, never>;
  readonly disburse: TaskDefinition<Loan, Disbursed, never>;
}

const programs = new Map<string, Program>();

export function program(mode: Mode, build: number): Program {
  const cacheKey = `${mode}:${String(build)}`;
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  if (build !== UNPATCHED_BUILD && build !== PATCHED_BUILD) {
    throw new Error(`VER-01 build must be ${String(UNPATCHED_BUILD)} or ${String(PATCHED_BUILD)}, got ${String(build)}`);
  }

  const execution = executionOf(mode);

  const check = defineTask({
    name: "ver01_check",
    input: h.object({ loanId: h.string(), kind: h.string() }),
    output: h.object({ loanId: h.string(), kind: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const disburse = defineTask({
    name: "ver01_disburse",
    input: h.object({ loanId: h.string() }),
    output: h.object({ loanId: h.string(), approver: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const checkBody = implement(check, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(value.kind, value.loanId, facts);
    await ledger.applyEffect(value.kind, value.loanId, facts);

    return ok({ loanId: value.loanId, kind: value.kind });
  });

  const disburseBody = implement(disburse, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("disburse", value.loanId, facts);
    await ledger.applyEffect("disburse", value.loanId, facts);

    return ok({ loanId: value.loanId, approver: "approved" });
  });

  const approvalThenDisburse = async (ctx: WorkflowContext, value: Loan) => {
    const approval = await ctx.wait(Approval.arrival({ matchKey: value.loanId }), {
      until: APPROVAL_WINDOW,
    });

    if (approval.kind === "TIME_REACHED") {
      throw new Error(`loan ${value.loanId}: no approval within the window`);
    }

    if (approval.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`loan ${value.loanId}: unexpected approval wait ${JSON.stringify(approval)}`);
    }

    const approver = approval.payload.approver;
    const done = await ctx.runStep(disburse, value);

    if (done.kind === "COMPLETED") {
      return ok({ loanId: done.value.loanId, approver });
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`loan ${value.loanId}: disburse ended ${JSON.stringify(done)}`);
  };

  /** Whether the run has the second check. Only the patched build asks: only its definition declares the patch. */
  const hasFraudCheck = async (ctx: WorkflowContext): Promise<boolean> => build === PATCHED_BUILD && (await ctx.patchApplies(FRAUD_PATCH));

  const loanApplication = defineDurableFunction({
    name: "ver01_loan_application",
    version: 1,
    input: h.object({ loanId: h.string() }),
    output: h.object({ loanId: h.string(), approver: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Approval],
    ...(build === PATCHED_BUILD ? { patches: [FRAUD_PATCH] } : {}),
  });

  const loanBody = implement(loanApplication, async (ctx, value) => {
    const credit = await ctx.runStep(check, { loanId: value.loanId, kind: CREDIT });

    if (credit.kind === "NOT_COMPLETED") {
      return credit;
    }

    if (credit.kind !== "COMPLETED") {
      throw new Error(`loan ${value.loanId}: credit check ended ${JSON.stringify(credit)}`);
    }

    if (await hasFraudCheck(ctx)) {
      const fraud = await ctx.runStep(check, { loanId: value.loanId, kind: FRAUD });

      if (fraud.kind === "NOT_COMPLETED") {
        return fraud;
      }

      if (fraud.kind !== "COMPLETED") {
        throw new Error(`loan ${value.loanId}: fraud check ended ${JSON.stringify(fraud)}`);
      }
    }

    return await approvalThenDisburse(ctx, value);
  });

  const definitions = scenarioDefinitions({
    tasks: [checkBody, disburseBody],
    workflows: [loanBody],
  });

  const result: Program = {
    mode,
    build,
    definitions,
    loanApplication,
    check,
    disburse,
  };

  programs.set(cacheKey, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ver01-${mode}`;
}
