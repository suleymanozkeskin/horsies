// Entry point for TypeScript fault worker, children, and black-box `ctl` CLI.

import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { isMainThread } from "node:worker_threads";

import pg from "pg";
import postgres from "postgres";

import type { CallerTransaction } from "../../../../clients/typescript/horsies/src/caller/caller.ts";
import { pgTransaction } from "../../../../clients/typescript/horsies/src/caller/pg.ts";
import {
  postgresTransaction,
  type PostgresTransactionSql,
} from "../../../../clients/typescript/horsies/src/caller/postgres.ts";
import {
  allowAll,
  cli,
  createMonitoringHandler,
  type CommandResult,
  type Horsies,
  type RerunApplied,
  type RerunCommand,
  type RerunEnqueuePolicy,
  type RerunRefused,
  TaskId,
  type TaskSendApplied,
  type TaskSendRefused,
} from "../../../../clients/typescript/horsies/src/index.ts";
import { requireDevAddon } from "../../../../clients/typescript/horsies/src/native/dev-addon.ts";
import {
  buildApp,
  faultEcho,
  faultHealthcheck,
  faultL2FinalizeOnce,
  faultL2FinalizeRetryable,
  faultL3StartProbe,
  faultL47SendInEcho,
  faultL48RerunSource,
  faultL48SendInEcho,
  faultL5Zombie,
  faultL5ZombieDefaultPolicy,
  faultL5ZombieSharedAsync,
  faultL5ZombieSharedThread,
  normalizeDetail,
  type NormalizedTaskDetail,
  waitForGate,
  writeMarker,
} from "./app.ts";
import {
  connectError,
  type OrderInsert,
  parseOrderInsert,
  parseTxDriver,
  parseTxGate,
  phaseError,
  sendPhaseError,
  type TxDriver,
  type TxGate,
  type TxOutcome,
  type TxPhaseError,
} from "./caller-tx.ts";

if (isMainThread) {
  void requireDevAddon();
}

const TERMINAL_STATUSES = new Set(["COMPLETED", "FAILED", "CANCELLED", "EXPIRED"]);
const HEALTHCHECK_WAIT_SLICE_MS = 5_000;
const HEALTHCHECK_WAIT_MIN_MS = 500;
const HEALTHCHECK_POLL_MS = 250;
const GATED_SEND_WAIT_S = 30;
const APP_DB_NAME = "core";
const WAIT_TASKS_POLL_MS = 100;
const WORKER_STATE_POLL_MS = 200;

// ---------------------------------------------------------------------------
// Caller-transaction rows (L47, L48): one caller transaction per ctl run
// ---------------------------------------------------------------------------

/** The page size and the page bound of `list-task-ids`; one more page fails closed. */
const LIST_TASKS_PAGE_LIMIT = 200;
const LIST_TASK_IDS_MAX_PAGES = 50;
/**
 * The rerun policy of every client's caller-transaction rows: a 30-day retention class, the input kept, a 24-hour
 * reservation window.
 */
const RERUN_RETENTION_DAYS = 30;
const RERUN_RESERVATION_HOURS = 24;

const INSERT_ORDER_SQL = "INSERT INTO fault_send_in_orders (order_key) VALUES ($1)";
const INSERT_ORDER_IF_ABSENT_SQL =
  "INSERT INTO fault_send_in_orders (order_key) VALUES ($1) ON CONFLICT (order_key) DO NOTHING";

type SendInContract = typeof faultL47SendInEcho | typeof faultL48SendInEcho;
type TxAction =
  | { readonly kind: "sendIn"; readonly contract: SendInContract; readonly idemKey: string; readonly label: string }
  | { readonly kind: "rerunIn"; readonly command: RerunCommand; readonly policy: RerunEnqueuePolicy };

interface TxRequest {
  readonly driver: TxDriver;
  readonly dbUrl: string;
  readonly appName: string;
  readonly order: OrderInsert;
  readonly gate: TxGate;
  readonly action: TxAction;
}

type Settled<T> = { readonly ok: true; readonly value: T } | { readonly ok: false; readonly cause: unknown };
type SendStep = { readonly ok: true; readonly commandId: string } | { readonly ok: false; readonly error: TxPhaseError };

/** A throw that ends a `postgres.js` transaction body after its outcome is recorded; `sql.begin` rolls back. */
class TxBodyEnded extends Error {}

async function settle<T>(promise: Promise<T>): Promise<Settled<T>> {
  try {
    return { ok: true, value: await promise };
  } catch (cause) {
    return { ok: false, cause };
  }
}

function withApplicationName(rawUrl: string, appName: string): string {
  const parsed = new URL(rawUrl);
  parsed.searchParams.set("application_name", appName);
  return parsed.toString();
}

async function runTxAction(app: Horsies, transaction: CallerTransaction, action: TxAction): Promise<SendStep> {
  switch (action.kind) {
    case "sendIn": {
      const queued = await app.sendIn(
        { transaction, database: APP_DB_NAME },
        action.contract,
        { label: action.label },
        { idempotencyKey: action.idemKey },
      );
      return queued.ok ? { ok: true, commandId: queued.value.commandId.text } : { ok: false, error: sendPhaseError(queued.error) };
    }
    case "rerunIn": {
      const queued = await app.rerunTaskIn({ transaction, database: APP_DB_NAME }, action.command, action.policy);
      return queued.ok ? { ok: true, commandId: queued.value.commandId.text } : { ok: false, error: sendPhaseError(queued.error) };
    }
  }
}

/** After a queued send: write the ready marker and wait for the commit gate. Throws when the marker write fails. */
async function holdAtGate(gate: TxGate, commandId: string): Promise<"released" | "notReleased"> {
  switch (gate.kind) {
    case "ungated":
      return "released";
    case "gated": {
      writeMarker(gate.runId, gate.readyMarker, { command_id: commandId });
      return (await waitForGate(gate.runId, gate.commitGate, gate.waitS)) ? "released" : "notReleased";
    }
  }
}

function insertOrderSql(order: OrderInsert & { readonly kind: "insert" }): string {
  switch (order.onConflict) {
    case "fail":
      return INSERT_ORDER_SQL;
    case "doNothing":
      return INSERT_ORDER_IF_ABSENT_SQL;
  }
}

/** One caller transaction on one `pg` client. Every phase error becomes a `TxOutcome`; `end()` rolls back. */
async function runPgTx(app: Horsies, request: TxRequest): Promise<TxOutcome> {
  const client = new pg.Client({ connectionString: withApplicationName(request.dbUrl, request.appName) });
  // The socket error of the fault reaches the pending query; without a listener it would end the process.
  client.on("error", () => undefined);
  try {
    const connected = await settle(client.connect());
    if (!connected.ok) {
      return { outcome: "not_opened", error: connectError(connected.cause) };
    }
    return await runPgTxOn(app, client, request);
  } finally {
    await client.end().catch(() => undefined);
  }
}

async function runPgTxOn(app: Horsies, client: pg.Client, request: TxRequest): Promise<TxOutcome> {
  const begun = await settle(client.query("BEGIN"));
  if (!begun.ok) {
    return { outcome: "not_opened", error: phaseError("pg", "begin", begun.cause) };
  }
  if (request.order.kind === "insert") {
    const inserted = await settle(client.query(insertOrderSql(request.order), [request.order.orderKey]));
    if (!inserted.ok) {
      return { outcome: "not_opened", error: phaseError("pg", "insert", inserted.cause) };
    }
  }
  const sent = await runTxAction(app, pgTransaction(client), request.action);
  if (!sent.ok) {
    return { outcome: "send_not_queued", error: sent.error };
  }
  if ((await holdAtGate(request.gate, sent.commandId)) === "notReleased") {
    return { outcome: "gate_not_released", command_id: sent.commandId };
  }
  const committed = await settle(client.query("COMMIT"));
  return committed.ok
    ? { outcome: "committed", command_id: sent.commandId }
    : { outcome: "commit_failed", command_id: sent.commandId, error: phaseError("pg", "commit", committed.cause) };
}

/**
 * What a `postgres.js` transaction body reached before `sql.begin` settled: not entered, ended with an outcome, threw
 * (a defect, or a failed marker write: the ctl fails), or ready for `COMMIT`.
 */
type PostgresBodyStage =
  | { readonly stage: "notEntered" }
  | { readonly stage: "ended"; readonly outcome: TxOutcome }
  | { readonly stage: "threw"; readonly cause: unknown }
  | { readonly stage: "commit"; readonly commandId: string };

/**
 * One caller transaction on a `postgres.js` pool of one connection, by the rules of `runPgTx`. `postgres.js` opens its
 * connection on `BEGIN` and sends `COMMIT` after the body returns, so a rejection of `sql.begin` is placed by the stage
 * that the body reached: none (connect or `BEGIN`), ended with an outcome, or `COMMIT`.
 */
async function runPostgresTx(app: Horsies, request: TxRequest): Promise<TxOutcome> {
  const sql = postgres(withApplicationName(request.dbUrl, request.appName), {
    max: 1,
    onnotice: () => undefined,
    connection: { application_name: request.appName },
  });
  let reached: PostgresBodyStage = { stage: "notEntered" };
  try {
    const settled = await settle(
      sql.begin(async (txSql) => {
        try {
          reached = await runPostgresBody(app, txSql as unknown as PostgresTransactionSql<unknown>, request);
        } catch (cause) {
          reached = { stage: "threw", cause };
          throw cause;
        }
        if (reached.stage === "ended") {
          throw new TxBodyEnded(reached.outcome.outcome);
        }
      }),
    );
    return postgresOutcome(reached, settled);
  } finally {
    await sql.end({ timeout: 0 }).catch(() => undefined);
  }
}

async function runPostgresBody(
  app: Horsies,
  txSql: PostgresTransactionSql<unknown>,
  request: TxRequest,
): Promise<PostgresBodyStage> {
  if (request.order.kind === "insert") {
    const inserted = await settle(Promise.resolve(txSql.unsafe(insertOrderSql(request.order), [request.order.orderKey])));
    if (!inserted.ok) {
      return { stage: "ended", outcome: { outcome: "not_opened", error: phaseError("postgres-js", "insert", inserted.cause) } };
    }
  }
  const sent = await runTxAction(app, postgresTransaction(txSql), request.action);
  if (!sent.ok) {
    return { stage: "ended", outcome: { outcome: "send_not_queued", error: sent.error } };
  }
  if ((await holdAtGate(request.gate, sent.commandId)) === "notReleased") {
    return { stage: "ended", outcome: { outcome: "gate_not_released", command_id: sent.commandId } };
  }
  return { stage: "commit", commandId: sent.commandId };
}

function postgresOutcome(reached: PostgresBodyStage, settled: Settled<unknown>): TxOutcome {
  switch (reached.stage) {
    case "notEntered":
      return settled.ok
        ? unreachableOutcome("postgres.js committed a transaction whose body never ran")
        : { outcome: "not_opened", error: phaseError("postgres-js", "begin", settled.cause) };
    case "ended":
      return reached.outcome;
    case "threw":
      throw reached.cause;
    case "commit":
      return settled.ok
        ? { outcome: "committed", command_id: reached.commandId }
        : {
            outcome: "commit_failed",
            command_id: reached.commandId,
            error: phaseError("postgres-js", "commit", settled.cause),
          };
  }
}

function unreachableOutcome(message: string): never {
  throw new Error(`defect: ${message}`);
}

async function runCallerTx(app: Horsies, request: TxRequest): Promise<TxOutcome> {
  switch (request.driver) {
    case "pg":
      return runPgTx(app, request);
    case "postgres-js":
      return runPostgresTx(app, request);
  }
}

function parseSendInContract(raw: string): SendInContract {
  switch (raw) {
    case "l47":
      return faultL47SendInEcho;
    case "l48_send_in":
      return faultL48SendInEcho;
    default:
      throw new Error(`unknown send-in task kind ${JSON.stringify(raw)}`);
  }
}

function rerunPolicy(): RerunEnqueuePolicy {
  return {
    retention: { kind: "period", days: RERUN_RETENTION_DAYS },
    retainRerunInput: "keep",
    reservationWindow: Temporal.Duration.from({ hours: RERUN_RESERVATION_HOURS }),
  };
}

/**
 * `send-in-tx <driver> <db_url> <app_name> <task_kind> <order_key|-> <on_conflict_do_nothing> <idempotency_key>
 * <label> <run_id> <ready_marker|-> <commit_gate|-> <gate_wait_s|->`.
 */
function parseSendInTx(args: readonly string[]): TxRequest {
  if (args.length !== 12) {
    throw new Error(`send-in-tx takes 12 arguments, got ${args.length}`);
  }
  const [driver, dbUrl, appName, taskKind, orderKey, onConflict, idemKey, label, runId, marker, gate, wait] =
    args as readonly [string, string, string, string, string, string, string, string, string, string, string, string];
  return {
    driver: parseTxDriver(driver),
    dbUrl,
    appName,
    order: parseOrderInsert(orderKey, onConflict),
    gate: parseTxGate(runId, marker, gate, wait),
    action: { kind: "sendIn", contract: parseSendInContract(taskKind), idemKey, label },
  };
}

/**
 * `rerun-in-tx <driver> <db_url> <app_name> <source_task_id> <order_key|-> <on_conflict_do_nothing> <idempotency_key>
 * <run_id> <ready_marker|-> <commit_gate|-> <gate_wait_s|->`.
 */
function parseRerunInTx(args: readonly string[]): TxRequest {
  if (args.length !== 11) {
    throw new Error(`rerun-in-tx takes 11 arguments, got ${args.length}`);
  }
  const [driver, dbUrl, appName, sourceRaw, orderKey, onConflict, idemKey, runId, marker, gate, wait] =
    args as readonly [string, string, string, string, string, string, string, string, string, string, string];
  const source = TaskId.parse(sourceRaw);
  if (!source.ok) {
    throw new Error(`bad source_task_id ${JSON.stringify(sourceRaw)}`);
  }
  const command: RerunCommand = { sourceTaskId: source.value, goodUntil: { kind: "none" }, idempotencyKey: idemKey };
  return {
    driver: parseTxDriver(driver),
    dbUrl,
    appName,
    order: parseOrderInsert(orderKey, onConflict),
    gate: parseTxGate(runId, marker, gate, wait),
    action: { kind: "rerunIn", command, policy: rerunPolicy() },
  };
}

type CommandReadReply =
  | { readonly kind: "not_parsed" }
  | { readonly kind: "not_recorded" }
  | { readonly kind: "pending" }
  | { readonly kind: "task_enqueued"; readonly task_id: string }
  | { readonly kind: "task_key_replayed"; readonly task_id: string }
  | {
      readonly kind: "rerun_enqueued";
      readonly task_id: string;
      readonly source_task_id: string;
      readonly rerun_root_task_id: string;
    }
  | { readonly kind: "rerun_key_replayed"; readonly task_id: string }
  | { readonly kind: "refused"; readonly detail: string };

function sendCommandRead(res: CommandResult<TaskSendApplied<string, never>, TaskSendRefused>): CommandReadReply {
  switch (res.kind) {
    case "commandNotRecorded":
      return { kind: "not_recorded" };
    case "commandPending":
      return { kind: "pending" };
    case "commandRefused":
      return { kind: "refused", detail: JSON.stringify(res.refusal) };
    case "commandApplied":
      switch (res.answer.kind) {
        case "taskEnqueued":
          return { kind: "task_enqueued", task_id: res.answer.handle.taskId };
        case "taskKeyReplayed":
          return { kind: "task_key_replayed", task_id: res.answer.handle.taskId };
      }
  }
}

function rerunCommandRead(res: CommandResult<RerunApplied, RerunRefused>): CommandReadReply {
  switch (res.kind) {
    case "commandNotRecorded":
      return { kind: "not_recorded" };
    case "commandPending":
      return { kind: "pending" };
    case "commandRefused":
      return { kind: "refused", detail: JSON.stringify(res.refusal) };
    case "commandApplied":
      switch (res.answer.kind) {
        case "enqueued":
          return {
            kind: "rerun_enqueued",
            task_id: res.answer.newTaskId,
            source_task_id: res.answer.sourceTaskId,
            rerun_root_task_id: res.answer.rerunRootTaskId,
          };
        case "keyReplay":
          return { kind: "rerun_key_replayed", task_id: res.answer.existingTaskId };
      }
  }
}

async function readCommand(app: Horsies, cmdKind: string, cmdText: string): Promise<CommandReadReply> {
  switch (cmdKind) {
    case "l47":
    case "l48_send_in": {
      const parsed = app.parseCommandId(parseSendInContract(cmdKind), cmdText);
      if (!parsed.ok) {
        return { kind: "not_parsed" };
      }
      const res = await app.commandResult(parsed.value);
      if (!res.ok) {
        throw new Error(`commandResult(${cmdKind}) failed: ${JSON.stringify(res.error)}`);
      }
      return sendCommandRead(res.value);
    }
    case "l48_rerun": {
      const parsed = app.parseRerunCommandId(cmdText);
      if (!parsed.ok) {
        return { kind: "not_parsed" };
      }
      const res = await app.commandResult(parsed.value);
      if (!res.ok) {
        throw new Error(`commandResult(l48_rerun) failed: ${JSON.stringify(res.error)}`);
      }
      return rerunCommandRead(res.value);
    }
    default:
      throw new Error(`unknown cmd_kind ${JSON.stringify(cmdKind)}`);
  }
}

type ResultReadReply =
  | { readonly kind: "succeeded"; readonly value: string }
  | { readonly kind: "failed"; readonly error_code: string }
  | { readonly kind: "read_error"; readonly detail: string };

function resultContract(taskKind: string): SendInContract | typeof faultL48RerunSource {
  switch (taskKind) {
    case "l47":
    case "l48_send_in":
      return parseSendInContract(taskKind);
    case "l48_rerun":
      return faultL48RerunSource;
    default:
      throw new Error(`unknown task_kind ${JSON.stringify(taskKind)}`);
  }
}

async function readTaskResult(app: Horsies, taskKind: string, rawId: string, waitRaw: string): Promise<ResultReadReply> {
  const parsedTid = TaskId.parse(rawId);
  if (!parsedTid.ok) {
    throw new Error(`bad task_id ${JSON.stringify(rawId)}`);
  }
  const waitMs = parseFiniteNumber(waitRaw, "wait_ms");
  if (!Number.isSafeInteger(waitMs) || waitMs <= 0) {
    throw new Error(`wait_ms ${JSON.stringify(waitRaw)} must be a positive whole number`);
  }
  const read = await app.taskHandle(resultContract(taskKind), parsedTid.value).get({ waitMs });
  if (!read.ok) {
    return { kind: "read_error", detail: JSON.stringify(read.error) };
  }
  return read.value.kind === "succeeded"
    ? { kind: "succeeded", value: read.value.value }
    : { kind: "failed", error_code: read.value.error.code };
}

/** The ids of every task named `taskName`, page by page, at most `LIST_TASK_IDS_MAX_PAGES` pages. */
async function listTaskIds(app: Horsies, taskName: string): Promise<string[]> {
  const ids: string[] = [];
  let offset = 0;
  for (let page = 0; page < LIST_TASK_IDS_MAX_PAGES; page += 1) {
    const read = await app.monitoring.listTasks({ taskNames: [taskName], offset, limit: LIST_TASKS_PAGE_LIMIT });
    if (!read.ok) {
      throw new Error(`listTasks(${taskName}) failed: ${JSON.stringify(read.error)}`);
    }
    ids.push(...read.value.rows.map((row) => row.taskId));
    offset += read.value.rows.length;
    if (read.value.rows.length === 0 || offset >= read.value.total) {
      return ids;
    }
  }
  throw new Error(`list-task-ids ${taskName}: more than ${LIST_TASK_IDS_MAX_PAGES} pages of ${LIST_TASKS_PAGE_LIMIT}`);
}

function parseBool(raw: string, label: string): boolean {
  if (raw === "true") {
    return true;
  }
  if (raw === "false") {
    return false;
  }
  throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
}

function parseFiniteNumber(raw: string, label: string): number {
  const value = Number(raw);
  if (!Number.isFinite(value)) {
    throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
  }
  return value;
}

async function runCtl(app: Horsies, args: readonly string[]): Promise<unknown> {
  const cmd = args[0];

  if (cmd === "healthcheck" && args.length === 2) {
    const timeoutS = Math.max(1, parseFiniteNumber(args[1]!, "timeout_s"));
    const deadlineMs = Date.now() + timeoutS * 1000;
    let lastErr = "";
    while (Date.now() < deadlineMs) {
      const sent = await app.send(faultHealthcheck, {});
      if (sent.ok) {
        const remMs = Math.max(
          HEALTHCHECK_WAIT_MIN_MS,
          Math.min(HEALTHCHECK_WAIT_SLICE_MS, Math.floor(deadlineMs - Date.now())),
        );
        const res = await sent.value.get({ waitMs: remMs });
        if (res.ok && res.value.kind === "succeeded") {
          return { task_id: sent.value.taskId };
        }
        lastErr = JSON.stringify(res);
      } else {
        lastErr = JSON.stringify(sent.error);
      }
      await new Promise((resolve) => setTimeout(resolve, HEALTHCHECK_POLL_MS));
    }
    throw new Error(`healthcheck timed out: ${lastErr}`);
  }

  if (cmd === "send-echo" && args.length === 3) {
    const prefix = args[1]!;
    const count = Math.trunc(parseFiniteNumber(args[2]!, "count"));
    if (count < 0) {
      throw new Error(`bad count ${args[2]}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultEcho, { label: `${prefix}_${i}` }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-echo failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-echo-gated" && args.length === 6) {
    const runId = args[1]!;
    const readyName = args[2]!;
    const gateName = args[3]!;
    const prefix = args[4]!;
    const count = Math.trunc(parseFiniteNumber(args[5]!, "count"));
    if (count < 0) {
      throw new Error(`bad count ${args[5]}`);
    }
    const ping = await app.pingDatabase();
    if (!ping.ok) {
      throw new Error(`pingDatabase failed: ${JSON.stringify(ping.error)}`);
    }
    writeMarker(runId, readyName, { ready: true });
    const released = await waitForGate(runId, gateName, GATED_SEND_WAIT_S);
    if (!released) {
      throw new Error(`send-echo-gated timed out waiting for gate ${gateName}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultEcho, { label: `${prefix}_${i}` }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-echo-gated failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-l3-start" && args.length === 5) {
    const runId = args[1]!;
    const prefix = args[2]!;
    const count = Math.trunc(parseFiniteNumber(args[3]!, "count"));
    const sleepMs = Math.trunc(parseFiniteNumber(args[4]!, "sleep_ms"));
    if (count < 0 || sleepMs < 0) {
      throw new Error(`bad count/sleep_ms ${args[3]} ${args[4]}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultL3StartProbe, {
        run_id: runId,
        label: `${prefix}_${i}`,
        sleep_ms: sleepMs,
      }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-l3-start failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-l3-start-gated" && args.length === 7) {
    const runId = args[1]!;
    const readyName = args[2]!;
    const gateName = args[3]!;
    const prefix = args[4]!;
    const count = Math.trunc(parseFiniteNumber(args[5]!, "count"));
    const sleepMs = Math.trunc(parseFiniteNumber(args[6]!, "sleep_ms"));
    if (count < 0 || sleepMs < 0) {
      throw new Error(`bad count/sleep_ms ${args[5]} ${args[6]}`);
    }
    const ping = await app.pingDatabase();
    if (!ping.ok) {
      throw new Error(`pingDatabase failed: ${JSON.stringify(ping.error)}`);
    }
    writeMarker(runId, readyName, { ready: true });
    const released = await waitForGate(runId, gateName, GATED_SEND_WAIT_S);
    if (!released) {
      throw new Error(`send-l3-start-gated timed out waiting for gate ${gateName}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultL3StartProbe, {
        run_id: runId,
        label: `${prefix}_${i}`,
        sleep_ms: sleepMs,
      }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-l3-start-gated failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-l2" && args.length === 5) {
    const runId = args[1]!;
    const caseId = args[2]!;
    const retryable = parseBool(args[3]!, "retryable");
    const holdTimeoutS = parseFiniteNumber(args[4]!, "hold_timeout_s");
    const contract = retryable ? faultL2FinalizeRetryable : faultL2FinalizeOnce;
    const sent = await app.send(contract, {
      run_id: runId,
      case_id: caseId,
      hold_timeout_s: holdTimeoutS,
    });
    if (!sent.ok) {
      throw new Error(`send-l2 failed: ${JSON.stringify(sent.error)}`);
    }
    return { task_id: sent.value.taskId };
  }

  if (cmd === "send-l5" && args.length === 6) {
    const runId = args[1]!;
    const caseId = args[2]!;
    const mode = args[3]!;
    const retryable = parseBool(args[4]!, "retryable");
    const holdTimeoutS = parseFiniteNumber(args[5]!, "hold_timeout_s");
    const payload = { run_id: runId, case_id: caseId, hold_timeout_s: holdTimeoutS };

    let sent;
    if (mode === "ISOLATED" && retryable) {
      sent = await app.send(faultL5Zombie, payload);
    } else if (mode === "ISOLATED" && !retryable) {
      sent = await app.send(faultL5ZombieDefaultPolicy, payload);
    } else if (mode === "SHARED_ASYNC" && retryable) {
      sent = await app.send(faultL5ZombieSharedAsync, payload);
    } else if (mode === "SHARED_THREAD" && retryable) {
      sent = await app.send(faultL5ZombieSharedThread, payload);
    } else {
      throw new Error(`unsupported send-l5 mode=${mode} retryable=${retryable}`);
    }
    if (!sent.ok) {
      throw new Error(`send-l5 failed: ${JSON.stringify(sent.error)}`);
    }
    return { task_id: sent.value.taskId };
  }

  if (cmd === "task-details" && args.length >= 2) {
    const out: Array<NormalizedTaskDetail | null> = [];
    for (const taskId of args.slice(1)) {
      const read = await app.monitoring.getTaskDetail(taskId);
      if (!read.ok) {
        throw new Error(`getTaskDetail(${taskId}) failed: ${JSON.stringify(read.error)}`);
      }
      if (read.value.kind === "found") {
        out.push(normalizeDetail(read.value.taskDetail));
      } else {
        out.push(null);
      }
    }
    return out;
  }

  if (cmd === "wait-tasks" && args.length >= 3) {
    const timeoutS = Math.max(1, parseFiniteNumber(args[1]!, "timeout_s"));
    const taskIds = args.slice(2);
    const deadlineMs = Date.now() + timeoutS * 1000;
    const settled = new Map<string, NormalizedTaskDetail>();

    while (settled.size < taskIds.length && Date.now() < deadlineMs) {
      for (const taskId of taskIds) {
        if (settled.has(taskId)) {
          continue;
        }
        const read = await app.monitoring.getTaskDetail(taskId);
        if (
          read.ok &&
          read.value.kind === "found" &&
          TERMINAL_STATUSES.has(read.value.taskDetail.taskRow.status)
        ) {
          settled.set(taskId, normalizeDetail(read.value.taskDetail));
        }
      }
      if (settled.size < taskIds.length) {
        await new Promise((resolve) => setTimeout(resolve, WAIT_TASKS_POLL_MS));
      }
    }

    if (settled.size < taskIds.length) {
      throw new Error(
        `wait-tasks timed out after ${timeoutS}s: ${settled.size}/${taskIds.length} terminal`,
      );
    }

    return taskIds.map((id) => settled.get(id)!);
  }

  if (cmd === "wait-worker-state" && args.length === 4) {
    const hostname = args[1]!;
    const sinceEpochS = parseFiniteNumber(args[2]!, "since_epoch_s");
    const timeoutS = Math.max(1, parseFiniteNumber(args[3]!, "timeout_s"));
    const deadlineMs = Date.now() + timeoutS * 1000;
    let lastErr = "";
    while (Date.now() < deadlineMs) {
      const read = await app.monitoring.listWorkerStates();
      if (read.ok) {
        for (const state of read.value) {
          const snapS = state.snapshotAt.epochMilliseconds / 1000;
          if (state.hostname === hostname && snapS >= sinceEpochS) {
            return { worker_id: state.workerId, hostname: state.hostname };
          }
        }
      } else {
        lastErr = JSON.stringify(read.error);
      }
      await new Promise((resolve) => setTimeout(resolve, WORKER_STATE_POLL_MS));
    }
    throw new Error(
      `worker state for hostname=${JSON.stringify(hostname)} not published within ${timeoutS}s: ${lastErr}`,
    );
  }

  if (cmd === "list-task-ids" && args.length === 2) {
    return { task_ids: await listTaskIds(app, args[1]!) };
  }

  if (cmd === "send-l48-rerun-source" && args.length === 4) {
    const sent = await app.send(faultL48RerunSource, {
      run_id: args[1]!,
      case_id: args[2]!,
      label: args[3]!,
    });
    if (!sent.ok) {
      throw new Error(`send-l48-rerun-source failed: ${JSON.stringify(sent.error)}`);
    }
    return { task_id: sent.value.taskId };
  }

  if (cmd === "send-echo-keyed" && args.length === 4) {
    const taskKind = args[1]!;
    const idemKey = args[2]!;
    const label = args[3]!;
    const sent = await app.send(parseSendInContract(taskKind), { label }, { idempotencyKey: idemKey });
    if (!sent.ok) {
      throw new Error(`send-echo-keyed failed: ${JSON.stringify(sent.error)}`);
    }
    return { task_id: sent.value.taskId };
  }

  if (cmd === "task-result" && args.length === 4) {
    return readTaskResult(app, args[1]!, args[2]!, args[3]!);
  }

  if (cmd === "command-result" && args.length === 3) {
    return readCommand(app, args[1]!, args[2]!);
  }

  if (cmd === "send-in-tx") {
    return runCallerTx(app, parseSendInTx(args.slice(1)));
  }

  if (cmd === "rerun-in-tx") {
    return runCallerTx(app, parseRerunInTx(args.slice(1)));
  }

  throw new Error(`unknown ctl args: ${JSON.stringify(args)}`);
}

async function readNodeRequestBody(incoming: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of incoming) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : Buffer.from(chunk as Uint8Array));
  }
  return Buffer.concat(chunks);
}

async function runWebMount(app: Horsies, args: readonly string[]): Promise<number> {
  let host = "0.0.0.0";
  let port = 8082;
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === "--host" && i + 1 < args.length) {
      host = args[i + 1]!;
      i += 1;
    } else if (arg === "--port" && i + 1 < args.length) {
      port = Math.trunc(parseFiniteNumber(args[i + 1]!, "port"));
      i += 1;
    } else {
      process.stderr.write(`horsies-fault-ts web-mount unknown arg: ${JSON.stringify(arg)}\n`);
      return 2;
    }
  }

  const handler = createMonitoringHandler(app, {
    authorizationPolicy: allowAll(),
    basePath: "/monitoring",
  });

  const server = createServer((incoming: IncomingMessage, outgoing: ServerResponse) => {
    void (async () => {
      try {
        const method = incoming.method ?? "GET";
        const url = `http://${incoming.headers.host ?? `127.0.0.1:${port}`}${incoming.url ?? "/"}`;
        const headers = new Headers();
        for (const [key, value] of Object.entries(incoming.headers)) {
          if (value === undefined) {
            continue;
          }
          if (Array.isArray(value)) {
            for (const item of value) {
              headers.append(key, item);
            }
          } else {
            headers.set(key, value);
          }
        }
        const hasBody = method !== "GET" && method !== "HEAD";
        const body = hasBody ? await readNodeRequestBody(incoming) : undefined;
        const fetchReq = new Request(url, {
          method,
          headers,
          body: body && body.length > 0 ? body : undefined,
        });
        const response = await handler(fetchReq);
        const outHeaders: Record<string, string | string[]> = {};
        response.headers.forEach((v, k) => {
          outHeaders[k] = v;
        });
        outgoing.writeHead(response.status, outHeaders);
        const payload = Buffer.from(await response.arrayBuffer());
        outgoing.end(payload);
      } catch (cause) {
        const msg = cause instanceof Error ? cause.message : String(cause);
        process.stderr.write(`horsies-fault-ts web-mount request error: ${msg}\n`);
        if (!outgoing.headersSent) {
          outgoing.writeHead(500, { "content-type": "text/plain" });
        }
        outgoing.end("Internal Server Error");
      }
    })();
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen({ host, port }, () => {
      server.off("error", reject);
      resolve();
    });
  });

  await new Promise<void>((resolve) => {
    const stop = (): void => {
      void handler.close().catch(() => undefined);
      server.close(() => resolve());
      server.closeIdleConnections();
      setTimeout(() => {
        server.closeAllConnections();
        resolve();
      }, 2_000).unref();
    };
    process.once("SIGTERM", stop);
    process.once("SIGINT", stop);
  });
  return 0;
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  if (argv[0] === "web-mount") {
    const built = buildApp(undefined, { observeOnly: true });
    if (!built.ok) {
      process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
      process.exitCode = 1;
      return;
    }
    process.exitCode = await runWebMount(built.value, argv.slice(1));
    return;
  }
  if (argv[0] === "metrics") {
    const built = buildApp(undefined, { observeOnly: true });
    if (!built.ok) {
      process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
      process.exitCode = 1;
      return;
    }
    process.exitCode = await cli.run(built.value);
    return;
  }
  if (argv[0] === "ctl") {
    const directUrl = process.env["FAULT_DIRECT_DB_URL"] ?? "";
    const built = buildApp(directUrl.length > 0 ? directUrl : undefined);
    if (!built.ok) {
      process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
      process.exit(1);
    }
    try {
      const value = await runCtl(built.value, argv.slice(1));
      process.stdout.write(`${JSON.stringify(value)}\n`, () => process.exit(0));
      return;
    } catch (cause) {
      const msg = cause instanceof Error ? cause.message : String(cause);
      process.stderr.write(`horsies-fault-ts ctl error: ${msg}\n`, () => process.exit(1));
      return;
    }
  }

  const built = buildApp();
  if (!built.ok) {
    process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
    process.exitCode = 1;
    return;
  }
  process.exitCode = await cli.run(built.value);
}

await main();
