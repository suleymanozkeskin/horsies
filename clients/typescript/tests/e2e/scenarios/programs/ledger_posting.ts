// Scenario DUR-02: ledger posting.
//
// Durable function post_ledger posts one entry through five inline steps and four database steps:
// - compute_fee: inline, retried on the declared error FeeServiceBusy; fails twice, completes in the same wake-up
//   (the retry delay is shorter than the linger window).
// - quote_fx: inline, retried on FxQuoteBusy; its retry delay is longer than the linger window, so the wake-up
//   suspends and the retry runs in the next wake-up.
// - check_limits: inline, two attempts that both fail with FeeServiceBusy: the retry is exhausted and the declared error
//   comes back; the body goes on.
// - sign: inline, no retry; waits at the gate `inline_a`: a kill of the worker loses its attempt.
// - stamp: inline, retried on the loss codes; waits at the gate `inline_b`: lost once, then completes.
// - post_entry: database step; inserts a row, sends the task notify and starts the durable function reconcile in its
//   transaction, and waits at the gate `db` with the transaction open: a kill rolls all of it back.
// - reject_entry: database step; inserts a row, returns the declared error EntryRejected: the row is rolled back.
// - flaky_entry: database step retried on its declared error; attempt 1 inserts a row and fails (the savepoint rolls it
//   back), attempt 2 inserts a row and completes.
// - bad_entry: database step; inserts a row and raises: UNHANDLED_EXCEPTION, the row is rolled back, the body goes on.
//
// An inline step must be declared on a shared seat kind (never isolated); the queued tasks follow the seat kind of the
// mode.

import assert from "node:assert/strict";

import { Client } from "pg";

import {
  Duration,
  Retry,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type DatabaseStepTaskDefinition,
  type TaskDefinition,
  type Worker,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WAKE_UP_CRASH_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  mixedWorker,
  type Mode,
  scenarioDefinitions,
} from "./common.ts";

export const LINGER = Duration.seconds(3);

/** The linger window of the worker: above the delay of compute_fee and check_limits (1 s), below the delay of quote_fx. */
export const LONG_RETRY_DELAY = Duration.seconds(5);

/** The retry delay of quote_fx: longer than `LINGER`. */
export const INLINE_TIMEOUT = Duration.seconds(30);

/** The timeout of an inline step: below the 60 s wake-up time limit (a configuration rule), far above its work. */
export const INLINE_GATED_TIMEOUT = Duration.seconds(45);

/** The timeout of an inline step that waits at a gate: below the 60 s wake-up time limit (a configuration rule), far
 * above the seconds that the harness takes to place a kill. */
export const DB_STEP_TIMEOUT = Duration.seconds(45);
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 2;
export const DATABASE_STEP_CONNECTIONS = 2;
/** Connections per shared child process for database steps (a shared group refuses a database step without them). */

export const GATE_SIGN = "inline_a";
export const GATE_STAMP = "inline_b";
export const GATE_POST_ENTRY = "db";
export const POST_ENTRY_OPEN = "post_entry_open";
/** The ledger body that post_entry records when its transaction holds its writes and waits at the gate: the harness
 * reads it to kill the worker while the transaction is open. */

export function openFacts(number: number): ledger.AttemptFacts {
  /** A database step body has no attempt object: its facts in the ledger carry the number of its start. */
  return { operationKey: "database-step", attempt: number, fencingToken: 0 };
}

export const ROWS_SCHEMA = `
CREATE TABLE IF NOT EXISTS e2e_ledger_rows (
    entry text NOT NULL,
    kind text NOT NULL,
    attempt integer NOT NULL
);
CREATE TABLE IF NOT EXISTS e2e_db_step_starts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL
);
`;

export const INSERT_ROW = "INSERT INTO e2e_ledger_rows (entry, kind, attempt) VALUES ($1, $2, $3)";

// --- Harness side: the rows of the database steps and their starts (tables of the scenario database)

async function withRowsClient<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

export async function installRows(url: string): Promise<void> {
  await withRowsClient(url, async (client) => {
    await client.query(ROWS_SCHEMA);
  });
}

export type LedgerRow = readonly [entry: string, kind: string, attempt: number];

export async function ledgerRows(url: string): Promise<LedgerRow[]> {
  return await withRowsClient(url, async (client) => {
    const picked = await client.query(
      "SELECT entry, kind, attempt FROM e2e_ledger_rows ORDER BY kind, attempt",
    );

    return picked.rows.map((row) => [String(row.entry), String(row.kind), Number(row.attempt)] as const);
  });
}

export async function dbStepStarts(url: string): Promise<Readonly<Record<string, number>>> {
  return await withRowsClient(url, async (client) => {
    const picked = await client.query("SELECT body, count(*)::int AS count FROM e2e_db_step_starts GROUP BY body");
    const counts: Record<string, number> = {};

    for (const row of picked.rows) {
      counts[String(row.body)] = Number(row.count);
    }

    return counts;
  });
}

// --- Body side: a start of a database step, recorded on a connection of its own (it survives a rollback)

const START_ROW = "INSERT INTO e2e_db_step_starts (body, key) VALUES ($1, $2)";
const COUNT_STARTS = "SELECT count(*)::int AS count FROM e2e_db_step_starts WHERE body = $1 AND key = $2";

export async function recordDbStepStart(body: string, key: string): Promise<number> {
  /** Record a start and give its 1-based number among the starts of this body and key. */
  const url = process.env[ledger.DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    throw new Error(`record_db_step_start: ${ledger.DATABASE_URL_VARIABLE} is not set in this process`);
  }

  return await withRowsClient(url, async (client) => {
    await client.query(START_ROW, [body, key]);
    const row = await client.query(COUNT_STARTS, [body, key]);
    const count = Number((row.rows[0] as { readonly count?: unknown } | undefined)?.count ?? -1);

    assert.ok(count >= 1, `record_db_step_start: no count for ${body} ${key}`);

    return count;
  });
}

// --- Types

export interface PostingRef {
  readonly entryId: string;
}

export interface Fee {
  readonly entryId: string;
}

export interface FxQuote {
  readonly entryId: string;
}

export interface LimitsChecked {
  readonly entryId: string;
}

export interface Signed {
  readonly entryId: string;
}

export interface Stamped {
  readonly entryId: string;
}

export interface EntryPosted {
  readonly entryId: string;
}

export interface EntryFlaked {
  readonly entryId: string;
}

export interface NotifyIn {
  readonly entryId: string;
}

export interface Notified {
  readonly entryId: string;
}

export interface ReconcileIn {
  readonly entryId: string;
}

export interface Reconciled {
  readonly entryId: string;
}

export interface Posted {
  /** What each step of the posting gave, as text: `COMPLETED <step name>`, the code of a declared error, or the code
   * of a built-in failure. */
  readonly entryId: string;
  readonly fee: string;
  readonly fx: string;
  readonly limits: string;
  readonly sign: string;
  readonly stamp: string;
  readonly entry: string;
  readonly reject: string;
  readonly flaky: string;
  readonly bad: string;
}

export const FeeServiceBusy = defineError("FEE_SERVICE_BUSY", h.object({ entryId: h.string() }));
export const FxQuoteBusy = defineError("FX_QUOTE_BUSY", h.object({ entryId: h.string() }));
export const EntryRejected = defineError("ENTRY_REJECTED", h.object({ entryId: h.string() }));
export const FlakyEntry = defineError("FLAKY_ENTRY", h.object({ entryId: h.string() }));

export interface StepOutcomeSummary {
  readonly kind: string;
  readonly reason?: { readonly kind?: string; readonly code?: string } | undefined;
}

export function describe(outcome: StepOutcomeSummary, completedName: string): string {
  /** The text of a step outcome that `Posted` carries. */
  if (outcome.kind === "COMPLETED") {
    return `COMPLETED ${completedName}`;
  }

  if (
    outcome.kind === "FEE_SERVICE_BUSY"
    || outcome.kind === "FX_QUOTE_BUSY"
    || outcome.kind === "ENTRY_REJECTED"
    || outcome.kind === "FLAKY_ENTRY"
  ) {
    return outcome.kind;
  }

  if (outcome.kind === "NOT_COMPLETED") {
    if (outcome.reason?.kind === "SYSTEM_FAILURE") {
      return String(outcome.reason.code);
    }

    return `OTHER ${JSON.stringify(outcome)}`;
  }

  return `OTHER ${JSON.stringify(outcome)}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly postLedger: DurableFunctionDefinition<PostingRef, Posted, never>;
  readonly reconcile: DurableFunctionDefinition<ReconcileIn, Reconciled, never>;
  readonly computeFee: TaskDefinition<PostingRef, Fee, ReturnType<typeof FeeServiceBusy>>;
  readonly quoteFx: TaskDefinition<PostingRef, FxQuote, ReturnType<typeof FxQuoteBusy>>;
  readonly checkLimits: TaskDefinition<PostingRef, LimitsChecked, ReturnType<typeof FeeServiceBusy>>;
  readonly sign: TaskDefinition<PostingRef, Signed, never>;
  readonly stamp: TaskDefinition<PostingRef, Stamped, never>;
  readonly notify: TaskDefinition<NotifyIn, Notified, never>;
  readonly reconcileStep: TaskDefinition<ReconcileIn, Reconciled, never>;
  readonly postEntry: DatabaseStepTaskDefinition<PostingRef, EntryPosted, never>;
  readonly rejectEntry: DatabaseStepTaskDefinition<PostingRef, EntryPosted, ReturnType<typeof EntryRejected>>;
  readonly flakyEntry: DatabaseStepTaskDefinition<PostingRef, EntryFlaked, ReturnType<typeof FlakyEntry>>;
  readonly badEntry: DatabaseStepTaskDefinition<PostingRef, EntryPosted, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const inlineExecution = "SHARED_ASYNC" as const;
  const queuedExecution = executionOf(mode);
  const feeRetry = Retry.fixed({ maxAttempts: 3, delay: RETRY_DELAY, on: [FeeServiceBusy] });
  const fxRetry = Retry.fixed({ maxAttempts: 2, delay: LONG_RETRY_DELAY, on: [FxQuoteBusy] });
  const limitsRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [FeeServiceBusy] });
  const stampRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [...LOSS_CODES] });

  const computeFee = defineTask({
    name: "dur02_compute_fee",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    errors: [FeeServiceBusy],
    execution: inlineExecution,
    timeout: INLINE_TIMEOUT,
    retry: feeRetry,
    retention: RETENTION,
  });

  const quoteFx = defineTask({
    name: "dur02_quote_fx",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    errors: [FxQuoteBusy],
    execution: inlineExecution,
    timeout: INLINE_TIMEOUT,
    retry: fxRetry,
    retention: RETENTION,
  });

  const checkLimits = defineTask({
    name: "dur02_check_limits",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    errors: [FeeServiceBusy],
    execution: inlineExecution,
    timeout: INLINE_TIMEOUT,
    retry: limitsRetry,
    retention: RETENTION,
  });

  const sign = defineTask({
    name: "dur02_sign",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    execution: inlineExecution,
    timeout: INLINE_GATED_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const stamp = defineTask({
    name: "dur02_stamp",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    execution: inlineExecution,
    timeout: INLINE_GATED_TIMEOUT,
    retry: stampRetry,
    retention: RETENTION,
  });

  const notify = defineTask({
    name: "dur02_notify",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    execution: queuedExecution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const reconcileStep = defineTask({
    name: "dur02_reconcile_step",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    execution: queuedExecution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const computeFeeBody = implement(computeFee, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("compute_fee", value.entryId, facts);

    if (facts.attempt < 3) {
      return err(FeeServiceBusy({ entryId: value.entryId }));
    }

    await ledger.applyEffect("fee", value.entryId, facts);

    return ok({ entryId: value.entryId });
  });

  const quoteFxBody = implement(quoteFx, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("quote_fx", value.entryId, facts);

    if (facts.attempt < 2) {
      return err(FxQuoteBusy({ entryId: value.entryId }));
    }

    await ledger.applyEffect("fx", value.entryId, facts);

    return ok({ entryId: value.entryId });
  });

  const checkLimitsBody = implement(checkLimits, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("check_limits", value.entryId, facts);

    return err(FeeServiceBusy({ entryId: value.entryId }));
  });

  const signBody = implement(sign, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("sign", value.entryId, facts);

    const closed = await ledger.waitGate(GATE_SIGN);

    if (closed !== undefined) {
      throw new Error(`sign: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("sign", value.entryId, facts);

    return ok({ entryId: value.entryId });
  });

  const stampBody = implement(stamp, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("stamp", value.entryId, facts);

    const closed = await ledger.waitGate(GATE_STAMP);

    if (closed !== undefined) {
      throw new Error(`stamp: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("stamp", value.entryId, facts);

    return ok({ entryId: value.entryId });
  });

  const notifyBody = implement(notify, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("notify", value.entryId, facts);
    await ledger.applyEffect("notify", value.entryId, facts);

    return ok({ entryId: value.entryId });
  });

  const reconcileStepBody = implement(reconcileStep, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("reconcile", value.entryId, facts);
    await ledger.applyEffect("reconcile", value.entryId, facts);

    return ok({ entryId: value.entryId });
  });

  const reconcile = defineDurableFunction({
    name: "dur02_reconcile",
    version: 1,
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    execution: queuedExecution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const reconcileBody = implement(reconcile, async (ctx, value) => {
    const done = await ctx.runStep(reconcileStep, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`reconcile ${value.entryId}: step ended ${JSON.stringify(done)}`);
  });

  const flakyRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [FlakyEntry] });

  const postEntry = defineDatabaseStepTask({
    name: "dur02_post_entry",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    timeout: DB_STEP_TIMEOUT,
  });

  const rejectEntry = defineDatabaseStepTask({
    name: "dur02_reject_entry",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    errors: [EntryRejected],
    timeout: DB_STEP_TIMEOUT,
  });

  const flakyEntry = defineDatabaseStepTask({
    name: "dur02_flaky_entry",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    errors: [FlakyEntry],
    timeout: DB_STEP_TIMEOUT,
    retry: flakyRetry,
  });

  const badEntry = defineDatabaseStepTask({
    name: "dur02_bad_entry",
    input: h.object({ entryId: h.string() }),
    output: h.object({ entryId: h.string() }),
    timeout: DB_STEP_TIMEOUT,
  });

  const postEntryBody = implement(postEntry, async (tx, value) => {
    const number = await recordDbStepStart("post_entry", value.entryId);

    await tx.connection.query(INSERT_ROW, [value.entryId, "post", number]);
    const sent = await tx.send(notify, { entryId: value.entryId });

    assert.equal(sent.kind, "SENT_ON_COMMIT", JSON.stringify(sent));

    if (sent.kind !== "SENT_ON_COMMIT") {
      throw new Error(`post_entry: send gave ${JSON.stringify(sent)}`);
    }

    const started = await tx.start(reconcile, { entryId: value.entryId });

    assert.equal(started.kind, "START_HELD", JSON.stringify(started));

    if (started.kind !== "START_HELD") {
      throw new Error(`post_entry: start gave ${JSON.stringify(started)}`);
    }

    await ledger.recordStart(POST_ENTRY_OPEN, value.entryId, openFacts(number));
    const closed = await ledger.waitGate(GATE_POST_ENTRY);

    if (closed !== undefined) {
      throw new Error(`post_entry: the gate ${closed.gate} was never opened`);
    }

    return ok({ entryId: value.entryId });
  });

  const rejectEntryBody = implement(rejectEntry, async (tx, value) => {
    const number = await recordDbStepStart("reject_entry", value.entryId);

    await tx.connection.query(INSERT_ROW, [value.entryId, "reject", number]);

    return err(EntryRejected({ entryId: value.entryId }));
  });

  const flakyEntryBody = implement(flakyEntry, async (tx, value) => {
    const number = await recordDbStepStart("flaky_entry", value.entryId);

    await tx.connection.query(INSERT_ROW, [value.entryId, "flaky", number]);

    if (number === 1) {
      return err(FlakyEntry({ entryId: value.entryId }));
    }

    return ok({ entryId: value.entryId });
  });

  const badEntryBody = implement(badEntry, async (tx, value) => {
    const number = await recordDbStepStart("bad_entry", value.entryId);

    await tx.connection.query(INSERT_ROW, [value.entryId, "bad", number]);

    throw new Error("bad_entry raises on purpose");
  });

  const postLedger = defineDurableFunction({
    name: "dur02_post_ledger",
    version: 1,
    input: h.object({ entryId: h.string() }),
    output: h.object({
      entryId: h.string(),
      fee: h.string(),
      fx: h.string(),
      limits: h.string(),
      sign: h.string(),
      stamp: h.string(),
      entry: h.string(),
      reject: h.string(),
      flaky: h.string(),
      bad: h.string(),
    }),
    execution: queuedExecution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const postLedgerBody = implement(postLedger, async (ctx, value) => {
    const fee = await ctx.runInlineStep(computeFee, value);
    const fx = await ctx.runInlineStep(quoteFx, value);
    const limits = await ctx.runInlineStep(checkLimits, value);
    const signed = await ctx.runInlineStep(sign, value);
    const stamped = await ctx.runInlineStep(stamp, value);
    const entry = await ctx.runDatabaseStep(postEntry, value);
    const rejected = await ctx.runDatabaseStep(rejectEntry, value);
    const flaky = await ctx.runDatabaseStep(flakyEntry, value);
    const bad = await ctx.runDatabaseStep(badEntry, value);

    return ok({
      entryId: value.entryId,
      fee: describe(fee, "Fee"),
      fx: describe(fx, "FxQuote"),
      limits: describe(limits, "LimitsChecked"),
      sign: describe(signed, "Signed"),
      stamp: describe(stamped, "Stamped"),
      entry: describe(entry, "EntryPosted"),
      reject: describe(rejected, "EntryPosted"),
      flaky: describe(flaky, "EntryFlaked"),
      bad: describe(bad, "EntryPosted"),
    });
  });

  const definitions = scenarioDefinitions({
    tasks: [
      computeFeeBody,
      quoteFxBody,
      checkLimitsBody,
      signBody,
      stampBody,
      notifyBody,
      reconcileStepBody,
      postEntryBody,
      rejectEntryBody,
      flakyEntryBody,
      badEntryBody,
    ],
    workflows: [postLedgerBody, reconcileBody],
  });

  const result: Program = {
    mode,
    definitions,
    postLedger,
    reconcile,
    computeFee,
    quoteFx,
    checkLimits,
    sign,
    stamp,
    notify,
    reconcileStep,
    postEntry,
    rejectEntry,
    flakyEntry,
    badEntry,
  };

  programs.set(mode, result);

  return result;
}

export function worker(mode: Mode): Worker {
  /** All child groups; the shared groups hold connections for database steps; the linger window is `LINGER`. */
  const base = mixedWorker(`dur02-${mode}`, {
    isolated: ISOLATED_PROCESSES,
    sharedSeats: SEATS_PER_SHARED_PROCESS,
    databaseStepConnections: DATABASE_STEP_CONNECTIONS,
  });

  return {
    ...base,
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT, linger: LINGER },
  };
}

export function workerName(mode: Mode): string {
  return `dur02-${mode}`;
}
