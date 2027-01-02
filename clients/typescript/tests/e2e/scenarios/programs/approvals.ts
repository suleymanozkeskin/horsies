// Scenario SIG-03: expense approval, a graph with signal-wait nodes; and a graph with a sleep node before its one task.

import {
  AllOf,
  Duration,
  Retry,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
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

export const MANAGER_WINDOW = Duration.seconds(60);
export const FINANCE_WINDOW = Duration.seconds(3);
export const COOL_OFF = Duration.seconds(2);

/** The sleep of the node `nap`: long enough for one send, one claim and one short body on a loaded machine. Measured in
 * the Python client with three test files at a time: that body begins 4.8 s before the sleep ends. */
export const NAP = Duration.seconds(5);

export const ManagerApproval = defineSignal({
  name: "sig03_manager_approval",
  payload: h.object({ approver: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export const FinanceApproval = defineSignal({
  name: "sig03_finance_approval",
  payload: h.object({ approver: h.string() }),
  bufferLimit: 1,
});

export const RaceSignal = defineSignal({
  name: "sig03_race_signal",
  payload: h.object({ label: h.string() }),
  bufferLimit: 1,
  matchKey: "REQUIRED",
});

export interface Expense {
  readonly expenseId: string;
}

export interface Payment {
  readonly expenseId: string;
  readonly approver: string;
}

export interface Audited {
  readonly expenseId: string;
}

export interface RaceIn {
  readonly label: string;
  readonly timeoutMs: number;
}

export interface RaceDone {
  readonly label: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly expenseApproval: GraphDefinition<Expense, Payment>;
  readonly signalRace: GraphDefinition<RaceIn, RaceDone>;
  readonly sleepThenObserve: GraphDefinition<RaceDone, RaceDone>;
  readonly submit: TaskDefinition<Label, Done, never>;
  readonly pay: TaskDefinition<any, Payment, never>;
  readonly book: TaskDefinition<Expense, Done, never>;
  readonly audit: TaskDefinition<any, Audited, never>;
  readonly raceObserve: TaskDefinition<RaceDone, RaceDone, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const submit = gatedTask("sig03_submit", "submit", mode);

  const pay = defineTask({
    name: "sig03_pay",
    input: h.object({ expenseId: h.string(), approval: h.object({ approver: h.string() }) }),
    output: h.object({ expenseId: h.string(), approver: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const book = defineTask({
    name: "sig03_book",
    input: h.object({ expenseId: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const audit = defineTask({
    name: "sig03_audit",
    input: h.object({ expenseId: h.string() }),
    output: h.object({ expenseId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const raceObserve = defineTask({
    name: "sig03_race_observe",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const signalRace = defineGraph({
    name: "sig03_signal_race",
    version: 1,
    input: h.object({ label: h.string(), timeoutMs: h.int() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [RaceSignal],
  });

  const expenseApproval = defineGraph({
    name: "sig03_expense_approval",
    version: 1,
    input: h.object({ expenseId: h.string() }),
    output: h.object({ expenseId: h.string(), approver: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [ManagerApproval, FinanceApproval],
  });

  const sleepThenObserve = defineGraph({
    name: "sig03_sleep_then_observe",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const payBody = implement(pay, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("pay", value.expenseId, facts);
    await ledger.applyEffect("pay", value.expenseId, facts);

    return ok({ expenseId: value.expenseId, approver: value.approval.approver });
  });

  const bookBody = implement(book, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("book", value.expenseId, facts);
    await ledger.applyEffect("book", value.expenseId, facts);

    return ok({ stage: "book", label: value.expenseId });
  });

  const auditBody = implement(audit, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("audit", value.expenseId, facts);
    await ledger.applyEffect("audit", value.expenseId, facts);

    return ok({ expenseId: value.expenseId });
  });

  const raceObserveBody = implement(raceObserve, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("race_observe", value.label, facts);
    await ledger.applyEffect("race_observe", value.label, facts);

    return ok({ label: value.label });
  });

  const signalRaceBody = implement(signalRace, {
    checkInputs: [{ label: "check", timeoutMs: 1000 }],
    build(g, value) {
      const wait = g.signalWait("wait", RaceSignal, {
        until: Duration.milliseconds(value.timeoutMs),
        matchKey: value.label,
      });

      const observe = g.task("observe", raceObserve, { label: value.label }, { waitsFor: AllOf([wait.ended()]) });

      return g.end({ output: observe, completesWhen: AllOf([observe]) });
    },
  });

  const sleepThenObserveBody = implement(sleepThenObserve, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const nap = g.sleep("nap", NAP);
      const observe = g.task("observe", raceObserve, { label: value.label }, { waitsFor: AllOf([nap]) });

      return g.end({ output: observe, completesWhen: AllOf([observe]) });
    },
  });

  const expenseApprovalBody = implement(expenseApproval, {
    checkInputs: [{ expenseId: "check" }],
    build(g, value) {
      const submitted = g.task("submit", submit.definition, { label: value.expenseId });

      const manager = g.signalWait("manager", ManagerApproval, {
        until: MANAGER_WINDOW,
        matchKey: value.expenseId,
        waitsFor: AllOf([submitted]),
      });

      const coolOff = g.sleep("cool_off", COOL_OFF, { waitsFor: AllOf([manager]) });

      const paid = g.task(
        "pay",
        pay,
        { expenseId: value.expenseId, approval: manager.value() },
        { waitsFor: AllOf([manager, coolOff]) },
      );

      const finance = g.signalWait("finance", FinanceApproval, {
        until: FINANCE_WINDOW,
        waitsFor: AllOf([submitted]),
      });

      const booked = g.task("book", book, value, { waitsFor: AllOf([finance]) });

      const audited = g.task(
        "audit",
        audit,
        { expenseId: value.expenseId },
        { waitsFor: AllOf([manager, finance.ended()]) },
      );

      return g.end({ output: paid, completesWhen: AllOf([paid, audited, booked.ended()]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [submit.body, payBody, bookBody, auditBody, raceObserveBody],
    workflows: [expenseApprovalBody, signalRaceBody, sleepThenObserveBody],
  });

  const result: Program = {
    mode,
    definitions,
    expenseApproval,
    signalRace,
    sleepThenObserve,
    submit: submit.definition,
    pay,
    book,
    audit,
    raceObserve,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 6, sharedSeats: 8 };
}

export function workerName(mode: Mode): string {
  return `sig03-${mode}`;
}

/** A worker with one shared async seat, for the wake-ups of the graphs and for the tasks. */
export const ONE_SEAT_PROFILE: WorkerProfileOptions = { isolated: 1, sharedSeats: 1 };
export const ONE_SEAT_WORKER_NAME = "sig03-one-seat";
