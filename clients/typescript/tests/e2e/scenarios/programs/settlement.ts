// Scenario CMP-04: account settlement.
//
// Durable `settle_accounts` starts eight children and waits for all of them (`wait_all_list`), then records how each one
// ended in one step:
// - `settle_account` (a durable function) for five accounts: a1 runs a step at the gate `settle:a1` and completes (the
//   step is retried on the process-loss codes); a2 returns the declared error AccountFrozen; a3 runs a step whose body
//   raises on every attempt (two attempts, retried on UNHANDLED_EXCEPTION) and returns the failed outcome of the step;
//   a4 waits for a Hold signal that never comes (the operator cancels it); a5 does the same under a child deadline.
// - `ledger_check` (a graph) for three ledgers: its one node stands at the gate `ledger:<label>`; the operator fails l1
//   and cancels l2; l3 has a child deadline.
// The bodies at gates end at the first stop request, so a stop of the operator or of a deadline ends them.

import {
  AllOf,
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type Pending,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";
import type { DurableChildOutcome, GraphChildOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const HOLD_WINDOW = Duration.minutes(5);

/** The wait of a child that holds for an operator: far above the run time of the scenario. */
export const CHILD_DEADLINE = Duration.seconds(4);

/** The deadline of a5 and l3: shorter than the recovery after a kill, so each ends by its deadline. */
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 4;
export const BATCH_ID = "batch1";
export const ACCOUNTS: readonly string[] = ["a1", "a2", "a3", "a4", "a5"];
export const LEDGERS: readonly string[] = ["l1", "l2", "l3"];
export const FROZEN_REASON = "chargeback";

export interface Accounts {
  readonly batchId: string;
}

export interface AccountIn {
  readonly name: string;
  readonly kind: string;
}

export interface Settled {
  readonly name: string;
}

export interface Settlement {
  readonly batchId: string;
  readonly ends: readonly (readonly string[])[];
}

export interface Recorded {
  readonly batchId: string;
}

export const AccountFrozen = defineError(
  "ACCOUNT_FROZEN",
  h.object({ name: h.string(), reason: h.string() }),
);

export const Hold = defineSignal({
  name: "cmp04_hold",
  payload: h.object({ reason: h.string() }),
  bufferLimit: 1,
});

export function describe(outcome: unknown): string {
  /** The end text of one child: the end kind and its exact code (a declared error shows its own code and reason). */
  const value = outcome as {
    readonly kind?: string;
    readonly reason?: string | { readonly kind?: string; readonly code?: string };
  };

  if (value.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (value.kind === "ACCOUNT_FROZEN") {
    return `DECLARED ACCOUNT_FROZEN ${String(value.reason)}`;
  }

  if (value.kind === "NOT_COMPLETED" && typeof value.reason === "object" && value.reason !== null) {
    const reason = value.reason;

    if (reason.kind === "BUILT_IN_FAILURE") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason.kind === "FAILED_OUTCOME_RETURNED") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason.kind === "CANCELLED") {
      return `CANCELLED ${String(reason.code)}`;
    }

    if (reason.kind === "DEADLINE_PASSED") {
      return `DEADLINE_PASSED ${String(reason.code)}`;
    }
  }

  return `OTHER ${JSON.stringify(outcome)}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly settleAccounts: DurableFunctionDefinition<Accounts, Settlement, never>;
  readonly settleAccount: DurableFunctionDefinition<AccountIn, Settled, ReturnType<typeof AccountFrozen>>;
  readonly ledgerCheck: GraphDefinition<Label, Done>;
  readonly settleStep: TaskDefinition<Label, Done, never>;
  readonly flakyStep: TaskDefinition<Label, Done, never>;
  readonly ledgerStep: TaskDefinition<Label, Done, never>;
  readonly recordSettlement: TaskDefinition<Settlement, Recorded, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const lossRetry = Retry.fixed({ maxAttempts: 3, delay: RETRY_DELAY, on: [...LOSS_CODES] });
  const exceptionRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: ["UNHANDLED_EXCEPTION"] });
  const settleStep = gatedTask("cmp04_settle", "settle", mode, { retry: lossRetry });
  const ledgerStep = gatedTask("cmp04_ledger", "ledger", mode, { retry: lossRetry });

  const flakyStep = defineTask({
    name: "cmp04_flaky",
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: exceptionRetry,
    retention: RETENTION,
  });

  const flakyBody = implement(flakyStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("flaky", value.label, facts);
    throw new Error(`flaky ${value.label}: raises on every attempt, on purpose`);
  });

  const recordSettlement = defineTask({
    name: "cmp04_record_settlement",
    input: h.object({ batchId: h.string(), ends: h.array(h.array(h.string())) }),
    output: h.object({ batchId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const recordSettlementBody = implement(recordSettlement, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("settlement", value.batchId, facts);
    await ledger.applyEffect("settlement", value.batchId, facts);

    return ok({ batchId: value.batchId });
  });

  const ledgerCheck = defineGraph({
    name: "cmp04_ledger_check",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const ledgerCheckBody = implement(ledgerCheck, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const check = g.task("check", ledgerStep.definition, value);

      return g.end({ output: check, completesWhen: AllOf([check]) });
    },
  });

  const settleAccount = defineDurableFunction({
    name: "cmp04_settle_account",
    version: 1,
    input: h.object({ name: h.string(), kind: h.string() }),
    output: h.object({ name: h.string() }),
    errors: [AccountFrozen],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Hold],
  });

  const settleAccountBody = implement(settleAccount, async (ctx, value) => {
    const label: Label = { label: value.name };

    if (value.kind === "complete") {
      const done = await ctx.runStep(settleStep.definition, label);

      if (done.kind === "COMPLETED") {
        return ok({ name: value.name });
      }

      if (done.kind === "NOT_COMPLETED") {
        return done;
      }

      throw new Error(`settle_account ${value.name}: step ended ${JSON.stringify(done)}`);
    }

    if (value.kind === "frozen") {
      return err(AccountFrozen({ name: value.name, reason: FROZEN_REASON }));
    }

    if (value.kind === "exhaust") {
      const done = await ctx.runStep(flakyStep, label);

      if (done.kind === "COMPLETED") {
        return ok({ name: value.name });
      }

      if (done.kind === "NOT_COMPLETED") {
        return done;
      }

      throw new Error(`settle_account ${value.name}: flaky step ended ${JSON.stringify(done)}`);
    }

    const waited = await ctx.wait(Hold.arrival(), { until: HOLD_WINDOW });

    if (waited.kind === "SIGNAL_RECEIVED") {
      return ok({ name: value.name });
    }

    if (waited.kind === "TIME_REACHED") {
      return ok({ name: `${value.name} expired` });
    }

    throw new Error(`settle_account ${value.name}: unexpected wait ${JSON.stringify(waited)}`);
  });

  const settleAccounts = defineDurableFunction({
    name: "cmp04_settle_accounts",
    version: 1,
    input: h.object({ batchId: h.string() }),
    output: h.object({ batchId: h.string(), ends: h.array(h.array(h.string())) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const settleAccountsBody = implement(settleAccounts, async (ctx, value) => {
    const cancel = "CANCEL" as const;
    const a1 = await ctx.startChild(settleAccount, { name: "a1", kind: "complete" }, { whenParentEnds: cancel });
    const a2 = await ctx.startChild(settleAccount, { name: "a2", kind: "frozen" }, { whenParentEnds: cancel });
    const a3 = await ctx.startChild(settleAccount, { name: "a3", kind: "exhaust" }, { whenParentEnds: cancel });
    const a4 = await ctx.startChild(settleAccount, { name: "a4", kind: "hold" }, { whenParentEnds: cancel });

    const a5 = await ctx.startChild(
      settleAccount,
      { name: "a5", kind: "hold" },
      { whenParentEnds: cancel, deadline: CHILD_DEADLINE },
    );

    const l1 = await ctx.startChild(ledgerCheck, { label: "l1" }, { whenParentEnds: cancel });
    const l2 = await ctx.startChild(ledgerCheck, { label: "l2" }, { whenParentEnds: cancel });
    const l3 = await ctx.startChild(ledgerCheck, { label: "l3" }, { whenParentEnds: cancel, deadline: CHILD_DEADLINE });

    const pending: Pending<DurableChildOutcome<Settled, ReturnType<typeof AccountFrozen>> | GraphChildOutcome<Done>>[] = [
      a1,
      a2,
      a3,
      a4,
      a5,
      l1,
      l2,
      l3,
    ];

    const ended = await ctx.waitAllList(pending);
    const names = [...ACCOUNTS, ...LEDGERS];

    if (ended.length !== names.length) {
      throw new Error(`settle_accounts: ${String(ended.length)} child ends for ${String(names.length)} names`);
    }

    const ends = names.map((name, index) => [name, describe(ended[index])] as const);
    const settlement: Settlement = { batchId: value.batchId, ends };
    const recorded = await ctx.runStep(recordSettlement, settlement);

    if (recorded.kind === "NOT_COMPLETED") {
      return recorded;
    }

    if (recorded.kind !== "COMPLETED") {
      throw new Error(`settle_accounts: record step ended ${JSON.stringify(recorded)}`);
    }

    return ok(settlement);
  });

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({
      tasks: [
        settleStep.body,
        flakyBody,
        ledgerStep.body,
        recordSettlementBody,
      ],
      workflows: [settleAccountsBody, settleAccountBody, ledgerCheckBody],
    }),
    settleAccounts,
    settleAccount,
    ledgerCheck,
    settleStep: settleStep.definition,
    flakyStep,
    ledgerStep: ledgerStep.definition,
    recordSettlement,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `cmp04-${mode}`;
}
