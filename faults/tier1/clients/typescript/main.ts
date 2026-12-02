// Entry point for TypeScript fault worker, children, and black-box `ctl` CLI.

import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { isMainThread } from "node:worker_threads";

import pg from "pg";
import postgres from "postgres";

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

if (isMainThread) {
  void requireDevAddon();
}

const TERMINAL_STATUSES = new Set(["COMPLETED", "FAILED", "CANCELLED", "EXPIRED"]);
const HEALTHCHECK_WAIT_SLICE_MS = 5_000;
const HEALTHCHECK_WAIT_MIN_MS = 500;
const HEALTHCHECK_POLL_MS = 250;
const GATED_SEND_WAIT_S = 30;
const TX_COMMIT_GATE_WAIT_S = 45;
const APP_DB_NAME = "core";
const RERUN_RETENTION_DAYS = 30;
const RERUN_RESERVATION_HOURS = 24;
const LIST_TASKS_PAGE_LIMIT = 200;
const PG_CONNECTION_SQLSTATE_PREFIX = "08";
const WAIT_TASKS_POLL_MS = 100;
const WORKER_STATE_POLL_MS = 200;

const TRANSPORT_ERROR_CODES = new Set([
  "ECONNRESET",
  "EPIPE",
  "ECONNREFUSED",
  "ETIMEDOUT",
  "ECONNABORTED",
  "ENETUNREACH",
  "EHOSTUNREACH",
  "CONNECTION_ENDED",
  "CONNECTION_CLOSED",
  "CONNECTION_DESTROYED",
  "CONNECT_TIMEOUT",
]);

function withApplicationName(rawUrl: string, appName: string): string {
  const parsed = new URL(rawUrl);
  parsed.searchParams.set("application_name", appName);
  return parsed.toString();
}

function insertOrderSql(onConflictDoNothing: boolean): string {
  return onConflictDoNothing
    ? "INSERT INTO fault_send_in_orders (order_key) VALUES ($1) ON CONFLICT (order_key) DO NOTHING"
    : "INSERT INTO fault_send_in_orders (order_key) VALUES ($1)";
}

function isPgConnectionCommitError(err: unknown): boolean {
  if (typeof err !== "object" || err === null) {
    return false;
  }
  const rec = err as Record<string, unknown>;
  const code = typeof rec["code"] === "string" ? rec["code"] : null;
  if (code !== null) {
    // Reject PostgreSQL SQL-level errors (e.g. 23505, 42601, 22P02); accept 08* and transport codes.
    if (/^[0-9A-Z]{5}$/.test(code)) {
      return code.startsWith(PG_CONNECTION_SQLSTATE_PREFIX);
    }
    if (TRANSPORT_ERROR_CODES.has(code)) {
      return true;
    }
  }
  const msg = (typeof rec["message"] === "string" ? rec["message"] : String(err)).toLowerCase();
  return (
    msg.includes("connection terminated") ||
    msg.includes("connection ended") ||
    msg.includes("connection closed") ||
    msg.includes("connection reset") ||
    msg.includes("socket") ||
    msg.includes("econnreset") ||
    msg.includes("epipe") ||
    msg.includes("broken pipe") ||
    msg.includes("write after end")
  );
}

function errorClassName(err: unknown): string {
  if (err instanceof Error) {
    const code = (err as { readonly code?: unknown }).code;
    return typeof code === "string" ? `${err.name}(${code})` : err.name;
  }
  return typeof err;
}

function serializeSendCommandResult(
  res: CommandResult<TaskSendApplied<string, never>, TaskSendRefused>,
): Record<string, unknown> {
  if (res.kind === "commandNotRecorded") {
    return { parsed: true, kind: "not_recorded", task_id: null };
  }
  if (res.kind === "commandPending") {
    return { parsed: true, kind: "pending", task_id: null };
  }
  if (res.kind === "commandApplied") {
    if (res.answer.kind === "taskEnqueued") {
      return { parsed: true, kind: "enqueued", task_id: res.answer.handle.taskId };
    }
    return { parsed: true, kind: "key_replayed", task_id: res.answer.handle.taskId };
  }
  return {
    parsed: true,
    kind: "refused",
    task_id: null,
    detail: JSON.stringify(res.refusal),
  };
}

function serializeRerunCommandResult(
  res: CommandResult<RerunApplied, RerunRefused>,
): Record<string, unknown> {
  if (res.kind === "commandNotRecorded") {
    return {
      parsed: true,
      kind: "not_recorded",
      task_id: null,
      source_task_id: null,
      rerun_root_task_id: null,
    };
  }
  if (res.kind === "commandPending") {
    return {
      parsed: true,
      kind: "pending",
      task_id: null,
      source_task_id: null,
      rerun_root_task_id: null,
    };
  }
  if (res.kind === "commandApplied") {
    if (res.answer.kind === "enqueued") {
      return {
        parsed: true,
        kind: "rerun_enqueued",
        task_id: res.answer.newTaskId,
        source_task_id: res.answer.sourceTaskId,
        rerun_root_task_id: res.answer.rerunRootTaskId,
      };
    }
    return {
      parsed: true,
      kind: "rerun_key_replayed",
      task_id: res.answer.existingTaskId,
      source_task_id: null,
      rerun_root_task_id: null,
    };
  }
  return {
    parsed: true,
    kind: "refused",
    task_id: null,
    source_task_id: null,
    rerun_root_task_id: null,
    detail: JSON.stringify(res.refusal),
  };
}

interface SendInTxParams {
  readonly driver: string;
  readonly proxyDbUrl: string;
  readonly appName: string;
  readonly taskKind: string;
  readonly orderKey: string;
  readonly onConflictDoNothing: boolean;
  readonly idemKey: string;
  readonly label: string;
  readonly runId: string;
  readonly readyMarker: string;
  readonly commitGate: string;
}

async function runSendInTx(app: Horsies, p: SendInTxParams): Promise<Record<string, unknown>> {
  const connUrl = withApplicationName(p.proxyDbUrl, p.appName);
  const contract =
    p.taskKind === "l47"
      ? faultL47SendInEcho
      : p.taskKind === "l48_send_in"
        ? faultL48SendInEcho
        : null;
  if (contract === null) {
    throw new Error(`unknown task_kind ${JSON.stringify(p.taskKind)}`);
  }

  if (p.driver === "pg") {
    const client = new pg.Client({ connectionString: connUrl });
    client.on("error", () => undefined);
    await client.connect();
    let txEntered = false;
    let commitAttempted = false;
    try {
      await client.query("BEGIN");
      txEntered = true;
      if (p.orderKey !== "-") {
        await client.query(insertOrderSql(p.onConflictDoNothing), [p.orderKey]);
      }
      const queued = await app.sendIn(
        { transaction: pgTransaction(client), database: APP_DB_NAME },
        contract,
        { label: p.label },
        { idempotencyKey: p.idemKey },
      );
      if (!queued.ok) {
        throw new Error(`pg sendIn failed: ${JSON.stringify(queued.error)}`);
      }
      const cmdText = queued.value.commandId.text;
      if (p.readyMarker !== "-") {
        writeMarker(p.runId, p.readyMarker, { queued: true, command_id: cmdText });
      }
      if (p.commitGate !== "-") {
        const released = await waitForGate(p.runId, p.commitGate, TX_COMMIT_GATE_WAIT_S);
        if (!released) {
          throw new Error(`pg send-in-tx timed out waiting for commit gate ${p.commitGate}`);
        }
      }
      commitAttempted = true;
      try {
        await client.query("COMMIT");
      } catch (err) {
        return {
          queued: true,
          command_id: cmdText,
          committed: false,
          commit_error_class: errorClassName(err),
          commit_connection_error: isPgConnectionCommitError(err),
          commit_error_detail: err instanceof Error ? err.message : String(err),
        };
      }
      return {
        queued: true,
        command_id: cmdText,
        committed: true,
        commit_error_class: null,
        commit_connection_error: false,
        commit_error_detail: null,
      };
    } finally {
      if (txEntered && !commitAttempted) {
        await client.query("ROLLBACK").catch(() => undefined);
      }
      await client.end().catch(() => undefined);
    }
  }

  if (p.driver === "postgres-js") {
    const sql = postgres(connUrl, {
      max: 1,
      onnotice: () => undefined,
      connection: { application_name: p.appName },
    });
    let cmdText = "";
    let bodyDone = false;
    try {
      await sql.begin(async (txSql) => {
        if (p.orderKey !== "-") {
          await txSql.unsafe(insertOrderSql(p.onConflictDoNothing), [p.orderKey]);
        }
        const callerTx = postgresTransaction(
          txSql as unknown as PostgresTransactionSql<unknown>,
        );
        const queued = await app.sendIn(
          { transaction: callerTx, database: APP_DB_NAME },
          contract,
          { label: p.label },
          { idempotencyKey: p.idemKey },
        );
        if (!queued.ok) {
          throw new Error(`postgres-js sendIn failed: ${JSON.stringify(queued.error)}`);
        }
        cmdText = queued.value.commandId.text;
        if (p.readyMarker !== "-") {
          writeMarker(p.runId, p.readyMarker, { queued: true, command_id: cmdText });
        }
        if (p.commitGate !== "-") {
          const released = await waitForGate(p.runId, p.commitGate, TX_COMMIT_GATE_WAIT_S);
          if (!released) {
            throw new Error(`postgres-js send-in-tx timed out waiting for commit gate ${p.commitGate}`);
          }
        }
        bodyDone = true;
      });
      return {
        queued: true,
        command_id: cmdText,
        committed: true,
        commit_error_class: null,
        commit_connection_error: false,
        commit_error_detail: null,
      };
    } catch (err) {
      if (!bodyDone) {
        throw err;
      }
      return {
        queued: true,
        command_id: cmdText,
        committed: false,
        commit_error_class: errorClassName(err),
        commit_connection_error: isPgConnectionCommitError(err),
        commit_error_detail: err instanceof Error ? err.message : String(err),
      };
    } finally {
      await sql.end({ timeout: 0 }).catch(() => undefined);
    }
  }

  throw new Error(`unsupported ts send-in driver ${JSON.stringify(p.driver)}`);
}

interface RerunInTxParams {
  readonly driver: string;
  readonly proxyDbUrl: string;
  readonly appName: string;
  readonly sourceTaskId: TaskId;
  readonly orderKey: string;
  readonly onConflictDoNothing: boolean;
  readonly idemKey: string;
  readonly runId: string;
  readonly readyMarker: string;
  readonly commitGate: string;
}

async function runRerunInTx(app: Horsies, p: RerunInTxParams): Promise<Record<string, unknown>> {
  const connUrl = withApplicationName(p.proxyDbUrl, p.appName);
  const command: RerunCommand = {
    sourceTaskId: p.sourceTaskId,
    goodUntil: { kind: "none" },
    idempotencyKey: p.idemKey,
  };
  const policy: RerunEnqueuePolicy = {
    retention: { kind: "period", days: RERUN_RETENTION_DAYS },
    retainRerunInput: "keep",
    reservationWindow: Temporal.Duration.from({ hours: RERUN_RESERVATION_HOURS }),
  };

  if (p.driver === "pg") {
    const client = new pg.Client({ connectionString: connUrl });
    client.on("error", () => undefined);
    await client.connect();
    let txEntered = false;
    let commitAttempted = false;
    try {
      await client.query("BEGIN");
      txEntered = true;
      if (p.orderKey !== "-") {
        await client.query(insertOrderSql(p.onConflictDoNothing), [p.orderKey]);
      }
      const queued = await app.rerunTaskIn(
        { transaction: pgTransaction(client), database: APP_DB_NAME },
        command,
        policy,
      );
      if (!queued.ok) {
        throw new Error(`pg rerunTaskIn failed: ${JSON.stringify(queued.error)}`);
      }
      const cmdText = queued.value.commandId.text;
      if (p.readyMarker !== "-") {
        writeMarker(p.runId, p.readyMarker, { queued: true, command_id: cmdText });
      }
      if (p.commitGate !== "-") {
        const released = await waitForGate(p.runId, p.commitGate, TX_COMMIT_GATE_WAIT_S);
        if (!released) {
          throw new Error(`pg rerun-in-tx timed out waiting for commit gate ${p.commitGate}`);
        }
      }
      commitAttempted = true;
      try {
        await client.query("COMMIT");
      } catch (err) {
        return {
          queued: true,
          command_id: cmdText,
          committed: false,
          commit_error_class: errorClassName(err),
          commit_connection_error: isPgConnectionCommitError(err),
          commit_error_detail: err instanceof Error ? err.message : String(err),
        };
      }
      return {
        queued: true,
        command_id: cmdText,
        committed: true,
        commit_error_class: null,
        commit_connection_error: false,
        commit_error_detail: null,
      };
    } finally {
      if (txEntered && !commitAttempted) {
        await client.query("ROLLBACK").catch(() => undefined);
      }
      await client.end().catch(() => undefined);
    }
  }

  if (p.driver === "postgres-js") {
    const sql = postgres(connUrl, {
      max: 1,
      onnotice: () => undefined,
      connection: { application_name: p.appName },
    });
    let cmdText = "";
    let bodyDone = false;
    try {
      await sql.begin(async (txSql) => {
        if (p.orderKey !== "-") {
          await txSql.unsafe(insertOrderSql(p.onConflictDoNothing), [p.orderKey]);
        }
        const callerTx = postgresTransaction(
          txSql as unknown as PostgresTransactionSql<unknown>,
        );
        const queued = await app.rerunTaskIn(
          { transaction: callerTx, database: APP_DB_NAME },
          command,
          policy,
        );
        if (!queued.ok) {
          throw new Error(`postgres-js rerunTaskIn failed: ${JSON.stringify(queued.error)}`);
        }
        cmdText = queued.value.commandId.text;
        if (p.readyMarker !== "-") {
          writeMarker(p.runId, p.readyMarker, { queued: true, command_id: cmdText });
        }
        if (p.commitGate !== "-") {
          const released = await waitForGate(p.runId, p.commitGate, TX_COMMIT_GATE_WAIT_S);
          if (!released) {
            throw new Error(`postgres-js rerun-in-tx timed out waiting for commit gate ${p.commitGate}`);
          }
        }
        bodyDone = true;
      });
      return {
        queued: true,
        command_id: cmdText,
        committed: true,
        commit_error_class: null,
        commit_connection_error: false,
        commit_error_detail: null,
      };
    } catch (err) {
      if (!bodyDone) {
        throw err;
      }
      return {
        queued: true,
        command_id: cmdText,
        committed: false,
        commit_error_class: errorClassName(err),
        commit_connection_error: isPgConnectionCommitError(err),
        commit_error_detail: err instanceof Error ? err.message : String(err),
      };
    } finally {
      await sql.end({ timeout: 0 }).catch(() => undefined);
    }
  }

  throw new Error(`unsupported ts rerun-in driver ${JSON.stringify(p.driver)}`);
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
    const taskName = args[1]!;
    const ids: string[] = [];
    let offset = 0;
    for (;;) {
      const page = await app.monitoring.listTasks({
        taskNames: [taskName],
        offset,
        limit: LIST_TASKS_PAGE_LIMIT,
      });
      if (!page.ok) {
        throw new Error(`listTasks(${taskName}) failed: ${JSON.stringify(page.error)}`);
      }
      for (const row of page.value.rows) {
        ids.push(row.taskId);
      }
      offset += page.value.rows.length;
      if (page.value.rows.length === 0 || offset >= page.value.total) {
        break;
      }
    }
    return { task_ids: ids };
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
    const contract =
      taskKind === "l47"
        ? faultL47SendInEcho
        : taskKind === "l48_send_in"
          ? faultL48SendInEcho
          : null;
    if (contract === null) {
      throw new Error(`unknown task_kind ${JSON.stringify(taskKind)}`);
    }
    const sent = await app.send(contract, { label }, { idempotencyKey: idemKey });
    if (!sent.ok) {
      throw new Error(`send-echo-keyed failed: ${JSON.stringify(sent.error)}`);
    }
    return { task_id: sent.value.taskId };
  }

  if (cmd === "task-result" && args.length === 4) {
    const taskKind = args[1]!;
    const parsedTid = TaskId.parse(args[2]!);
    if (!parsedTid.ok) {
      throw new Error(`bad task_id ${JSON.stringify(args[2])}`);
    }
    const waitMs = Math.max(100, Math.trunc(parseFiniteNumber(args[3]!, "wait_ms")));
    const contract =
      taskKind === "l47"
        ? faultL47SendInEcho
        : taskKind === "l48_send_in"
          ? faultL48SendInEcho
          : taskKind === "l48_rerun"
            ? faultL48RerunSource
            : null;
    if (contract === null) {
      throw new Error(`unknown task_kind ${JSON.stringify(taskKind)}`);
    }
    const read = await app.taskHandle(contract, parsedTid.value).get({ waitMs });
    if (!read.ok) {
      return {
        ok: false,
        kind: "read_error",
        value: null,
        error_code: JSON.stringify(read.error),
      };
    }
    if (read.value.kind === "succeeded") {
      return { ok: true, kind: "succeeded", value: read.value.value, error_code: null };
    }
    return { ok: true, kind: "failed", value: null, error_code: read.value.error.code };
  }

  if (cmd === "command-result" && args.length === 3) {
    const cmdKind = args[1]!;
    const cmdText = args[2]!;
    if (cmdKind === "l47" || cmdKind === "l48_send_in") {
      const contract = cmdKind === "l47" ? faultL47SendInEcho : faultL48SendInEcho;
      const parsed = app.parseCommandId(contract, cmdText);
      if (!parsed.ok) {
        return { parsed: false };
      }
      const res = await app.commandResult(parsed.value);
      if (!res.ok) {
        throw new Error(`commandResult(${cmdKind}) failed: ${JSON.stringify(res.error)}`);
      }
      return serializeSendCommandResult(res.value);
    }
    if (cmdKind === "l48_rerun") {
      const parsed = app.parseRerunCommandId(cmdText);
      if (!parsed.ok) {
        return { parsed: false };
      }
      const res = await app.commandResult(parsed.value);
      if (!res.ok) {
        throw new Error(`commandResult(l48_rerun) failed: ${JSON.stringify(res.error)}`);
      }
      return serializeRerunCommandResult(res.value);
    }
    throw new Error(`unknown cmd_kind ${JSON.stringify(cmdKind)}`);
  }

  if (cmd === "send-in-tx" && args.length === 12) {
    return runSendInTx(app, {
      driver: args[1]!,
      proxyDbUrl: args[2]!,
      appName: args[3]!,
      taskKind: args[4]!,
      orderKey: args[5]!,
      onConflictDoNothing: parseBool(args[6]!, "on_conflict_do_nothing"),
      idemKey: args[7]!,
      label: args[8]!,
      runId: args[9]!,
      readyMarker: args[10]!,
      commitGate: args[11]!,
    });
  }

  if (cmd === "rerun-in-tx" && args.length === 11) {
    const parsedSource = TaskId.parse(args[4]!);
    if (!parsedSource.ok) {
      throw new Error(`bad source_task_id ${JSON.stringify(args[4])}`);
    }
    return runRerunInTx(app, {
      driver: args[1]!,
      proxyDbUrl: args[2]!,
      appName: args[3]!,
      sourceTaskId: parsedSource.value,
      orderKey: args[5]!,
      onConflictDoNothing: parseBool(args[6]!, "on_conflict_do_nothing"),
      idemKey: args[7]!,
      runId: args[8]!,
      readyMarker: args[9]!,
      commitGate: args[10]!,
    });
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
