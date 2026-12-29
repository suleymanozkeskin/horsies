// Entry point for TypeScript fault worker, children, mounted web UI, metrics server, and `ctl` CLI.

import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { isMainThread } from "node:worker_threads";

import pg from "pg";
import postgres from "postgres";

import { Duration, HeldCall, Perennial, Once, TaskRunId, TaskRunRef } from "../../../../clients/typescript/perennial/src/index.ts";
import type {
  Instant,
  AttemptFacts,
  CallerConnection,
  Perennial as PerennialApp,
  TaskRunFacts,
  TaskRunState,
} from "../../../../clients/typescript/perennial/src/index.ts";
import { makeTaskRunIdFromUuid, taskRunIdToUuid } from "../../../../clients/typescript/perennial/src/engine/ids.ts";
import { requireDevAddon } from "../../../../clients/typescript/perennial/src/native/dev-addon.ts";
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
  waitForGate,
  writeMarker,
  type FaultWorkerProfile,
} from "./app.ts";

if (isMainThread) {
  void requireDevAddon();
}

const TERMINAL_STATUSES = new Set(["COMPLETED", "FAILED", "CANCELLED", "EXPIRED"]);
const HEALTHCHECK_WAIT_SLICE_MS = 5_000;
const HEALTHCHECK_WAIT_MIN_MS = 500;
const HEALTHCHECK_POLL_MS = 250;
const GATED_SEND_WAIT_S = 30;
const WAIT_TASKS_POLL_MS = 100;
const WORKER_STATE_POLL_MS = 200;
const RERUN_KEEP = Duration.days(1);

interface TaskMeta {
  readonly maxRetries: number;
  readonly execution: string;
}

const TASK_META: ReadonlyMap<string, TaskMeta> = new Map([
  ["fault_healthcheck", { maxRetries: 0, execution: "ISOLATED" }],
  ["fault_echo", { maxRetries: 0, execution: "ISOLATED" }],
  ["fault_l3_start_probe", { maxRetries: 0, execution: "ISOLATED" }],
  ["fault_l2_finalize_once", { maxRetries: 0, execution: "ISOLATED" }],
  ["fault_l2_finalize_retryable", { maxRetries: 1, execution: "ISOLATED" }],
  ["fault_l5_zombie", { maxRetries: 1, execution: "ISOLATED" }],
  ["fault_l5_zombie_default_policy", { maxRetries: 0, execution: "ISOLATED" }],
  ["fault_l5_zombie_shared_async", { maxRetries: 1, execution: "SHARED_ASYNC" }],
  ["fault_l47_send_in_echo", { maxRetries: 0, execution: "ISOLATED" }],
  ["fault_l48_send_in_echo", { maxRetries: 0, execution: "ISOLATED" }],
  ["fault_l48_rerun_source", { maxRetries: 0, execution: "ISOLATED" }],
]);

function taskIdFromRaw(raw: string): TaskRunId {
  if (/^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/u.test(raw)) {
    return makeTaskRunIdFromUuid(raw);
  }
  const parsed = TaskRunId.parse(raw);
  if (parsed.kind !== "OK") {
    throw new Error(`bad task_id ${JSON.stringify(raw)}: ${parsed.error.code}`);
  }
  return parsed.value;
}

function utcText(time: Instant | undefined): string | null {
  return time === undefined ? null : time.toJSON();
}

function taskStatusText(status: TaskRunState): string {
  if (status.kind === "OPEN") {
    switch (status.code) {
      case "WAITING":
      case "WAITS_FOR_WORKFLOW_RUN":
        return "PENDING";
      case "CLAIMED":
        return "CLAIMED";
      case "RUNNING":
      case "CANCELLING":
        return "RUNNING";
    }
  }
  return status.end === "DEADLINE_PASSED" ? "EXPIRED" : status.end;
}

function attemptOutcome(fact: AttemptFacts): string {
  if (fact.kind === "OPEN") {
    return fact.beganAt === undefined ? "CLAIMED" : "RUNNING";
  }
  if (fact.kind === "RELEASED_AT_DRAIN") {
    return "RELEASED_AT_DRAIN";
  }
  switch (fact.end.kind) {
    case "ATTEMPT_COMPLETED":
      return "COMPLETED";
    case "ATTEMPT_FAILED":
      return "FAILED";
    case "ATTEMPT_CANCELLED":
      return "CANCELLED";
    case "ATTEMPT_ENDED_BY_ENGINE":
      return "WORKER_FAILURE";
  }
}

function attemptErrorCode(fact: AttemptFacts): string | null {
  if (fact.kind !== "ENDED") {
    return null;
  }
  switch (fact.end.kind) {
    case "ATTEMPT_FAILED":
      return fact.end.error.code;
    case "ATTEMPT_ENDED_BY_ENGINE":
      return fact.end.code;
    case "ATTEMPT_CANCELLED":
      return String(fact.end.cause);
    case "ATTEMPT_COMPLETED":
      return null;
  }
}

function attemptRecordedByRecovery(fact: AttemptFacts): boolean {
  return fact.kind === "ENDED" && fact.end.kind === "ATTEMPT_ENDED_BY_ENGINE" && fact.end.endedBy === "RECOVERY";
}

function attemptEndedAt(fact: AttemptFacts): Instant | undefined {
  if (fact.kind === "ENDED") {
    return fact.end.endedAt;
  }
  if (fact.kind === "RELEASED_AT_DRAIN") {
    return fact.releasedAt;
  }
  return undefined;
}

function attemptBeganAt(fact: AttemptFacts): Instant | undefined {
  if (fact.kind === "OPEN") {
    return fact.beganAt;
  }
  return fact.beganAt;
}

function normalizeAttempt(fact: AttemptFacts): Record<string, unknown> {
  return {
    attempt: fact.number,
    outcome: attemptOutcome(fact),
    error_code: attemptErrorCode(fact),
    claims_count: fact.claims,
    reclaim_delay_s: 0.0,
    finalizing_marked: false,
    recorded_by_recovery: attemptRecordedByRecovery(fact),
    worker_id: fact.worker.toText(),
    started_at: utcText(attemptBeganAt(fact)),
    finished_at: utcText(attemptEndedAt(fact)),
    claimed_at: fact.claimedAt.toJSON(),
  };
}

function normalizeDetail(
  rawId: string,
  state: TaskRunFacts,
  attempts: readonly AttemptFacts[],
): Record<string, unknown> {
  const status = taskStatusText(state.state);
  const normalizedAttempts = attempts.map(normalizeAttempt);
  const starts = attempts
    .map((attempt) => attemptBeganAt(attempt))
    .filter((value): value is Instant => value !== undefined);
  const ends = attempts
    .map((attempt) => attemptEndedAt(attempt))
    .filter((value): value is Instant => value !== undefined);
  const startedAt = starts.reduce<Instant | undefined>((first, time) => (first === undefined || time < first ? time : first), undefined);
  const lastEnd = ends.reduce<Instant | undefined>((last, time) => (last === undefined || time > last ? time : last), undefined);
  const errorCode =
    [...attempts]
      .reverse()
      .map(attemptErrorCode)
      .find((code) => code !== null) ?? null;
  const meta = TASK_META.get(state.taskName) ?? { maxRetries: Math.max(0, attempts.length - 1), execution: "ISOLATED" };
  return {
    task_id: rawId,
    status,
    error_code: errorCode,
    max_retries: meta.maxRetries,
    execution: meta.execution,
    started_at: utcText(startedAt),
    completed_at: status === "COMPLETED" ? utcText(lastEnd) : null,
    attempts: normalizedAttempts,
  };
}

function isAbsentReason(reason: { readonly code?: string }): boolean {
  return (
    reason.code === "RUN_NOT_FOUND" ||
    reason.code === "RUN_DROPPED_BY_RETENTION" ||
    reason.code === "RUN_DROPPED_OUTSIDE_RETENTION" ||
    reason.code === "RUN_NOT_FOUND_MAY_STILL_COMMIT" ||
    reason.code === "RUN_OF_ANOTHER_DEFINITION"
  );
}

async function readTaskDetail(app: PerennialApp, rawId: string): Promise<Record<string, unknown> | null> {
  const ref = TaskRunRef.ofId(taskIdFromRaw(rawId));
  const stateRead = await app.state(ref as never);
  if (stateRead.kind === "NOT_READ") {
    if (isAbsentReason(stateRead.reason)) {
      return null;
    }
    throw new Error(`state(${rawId}) failed: ${JSON.stringify(stateRead.reason)}`);
  }
  const attemptsRead = await app.attempts(ref as never);
  if (attemptsRead.kind === "NOT_READ") {
    if (isAbsentReason(attemptsRead.reason)) {
      return null;
    }
    throw new Error(`attempts(${rawId}) failed: ${JSON.stringify(attemptsRead.reason)}`);
  }
  return normalizeDetail(rawId, stateRead.value, attemptsRead.value);
}

function sentRunId(outcome: object, label: string): string {
  const kind = Reflect.get(outcome, "kind");
  if (kind === "SENT" || kind === "ALREADY_SENT" || kind === "KEY_CONFLICT" || kind === "RERUN" || kind === "ALREADY_RERUN") {
    const run = Reflect.get(outcome, "run") as { readonly id: TaskRunId };
    return taskRunIdToUuid(run.id);
  }
  throw new Error(`${label} failed: ${JSON.stringify(outcome)}`);
}

async function sendEchoParallel(app: PerennialApp, prefix: string, count: number): Promise<string[]> {
  const promises = Array.from({ length: count }, async (_, i) => {
    const sent = await app.send(faultEcho, { label: `${prefix}_${i}` });
    return sentRunId(sent, "send-echo");
  });
  return Promise.all(promises);
}

async function sendL3StartParallel(
  app: PerennialApp,
  runId: string,
  prefix: string,
  count: number,
  sleepMs: number,
): Promise<string[]> {
  const promises = Array.from({ length: count }, async (_, i) => {
    const sent = await app.send(faultL3StartProbe, {
      run_id: runId,
      label: `${prefix}_${i}`,
      sleep_ms: sleepMs,
    });
    return sentRunId(sent, "send-l3-start");
  });
  return Promise.all(promises);
}

async function pingDatabase(app: PerennialApp): Promise<void> {
  const ping = await app.ops.databaseTime();
  if (ping.kind !== "FOUND") {
    throw new Error(`pingDatabase failed: ${JSON.stringify(ping)}`);
  }
}

function parseFiniteNumber(raw: string, label: string): number {
  const value = Number(raw);
  if (!Number.isFinite(value)) {
    throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
  }
  return value;
}

function parseCount(raw: string): number {
  const count = Math.trunc(parseFiniteNumber(raw, "count"));
  if (count < 0) {
    throw new Error(`bad count ${raw}`);
  }
  return count;
}

async function runCtl(app: PerennialApp, args: readonly string[]): Promise<unknown> {
  const cmd = args[0];

  if (cmd === "healthcheck" && args.length === 2) {
    const timeoutS = Math.max(1, parseFiniteNumber(args[1]!, "timeout_s"));
    const deadlineMs = Date.now() + timeoutS * 1000;
    let lastErr = "";
    while (Date.now() < deadlineMs) {
      const sent = await app.send(faultHealthcheck, {});
      if (sent.kind === "SENT") {
        const remMs = Math.max(
          HEALTHCHECK_WAIT_MIN_MS,
          Math.min(HEALTHCHECK_WAIT_SLICE_MS, Math.floor(deadlineMs - Date.now())),
        );
        const res = await app.wait(sent.run, { maxWait: Duration.milliseconds(remMs) });
        if (res.kind === "COMPLETED") {
          return { task_id: taskRunIdToUuid(sent.run.id) };
        }
        lastErr = JSON.stringify(res);
      } else {
        lastErr = JSON.stringify(sent);
      }
      await new Promise((resolve) => setTimeout(resolve, HEALTHCHECK_POLL_MS));
    }
    throw new Error(`healthcheck timed out: ${lastErr}`);
  }

  if (cmd === "send-echo" && args.length === 3) {
    return { task_ids: await sendEchoParallel(app, args[1]!, parseCount(args[2]!)) };
  }

  if (cmd === "send-echo-gated" && args.length === 6) {
    const runId = args[1]!;
    const readyName = args[2]!;
    const gateName = args[3]!;
    const prefix = args[4]!;
    const count = parseCount(args[5]!);
    await pingDatabase(app);
    writeMarker(runId, readyName, { ready: true });
    if (!(await waitForGate(runId, gateName, GATED_SEND_WAIT_S))) {
      throw new Error(`send-echo-gated timed out waiting for gate ${gateName}`);
    }
    return { task_ids: await sendEchoParallel(app, prefix, count) };
  }

  if (cmd === "send-l3-start" && args.length === 5) {
    const sleepMs = Math.trunc(parseFiniteNumber(args[4]!, "sleep_ms"));
    if (sleepMs < 0) {
      throw new Error(`bad sleep_ms ${args[4]}`);
    }
    return {
      task_ids: await sendL3StartParallel(app, args[1]!, args[2]!, parseCount(args[3]!), sleepMs),
    };
  }

  if (cmd === "send-l3-start-gated" && args.length === 7) {
    const runId = args[1]!;
    const readyName = args[2]!;
    const gateName = args[3]!;
    const prefix = args[4]!;
    const count = parseCount(args[5]!);
    const sleepMs = Math.trunc(parseFiniteNumber(args[6]!, "sleep_ms"));
    if (sleepMs < 0) {
      throw new Error(`bad sleep_ms ${args[6]}`);
    }
    await pingDatabase(app);
    writeMarker(runId, readyName, { ready: true });
    if (!(await waitForGate(runId, gateName, GATED_SEND_WAIT_S))) {
      throw new Error(`send-l3-start-gated timed out waiting for gate ${gateName}`);
    }
    return { task_ids: await sendL3StartParallel(app, runId, prefix, count, sleepMs) };
  }

  if (cmd === "send-l2" && args.length === 5) {
    const runId = args[1]!;
    const caseId = args[2]!;
    const retryable = args[3] === "true";
    const holdTimeoutS = parseFiniteNumber(args[4]!, "hold_timeout_s");
    const contract = retryable ? faultL2FinalizeRetryable : faultL2FinalizeOnce;
    const sent = await app.send(contract, {
      run_id: runId,
      case_id: caseId,
      hold_timeout_s: holdTimeoutS,
    });
    return { task_id: sentRunId(sent, "send-l2") };
  }

  if (cmd === "send-l5" && args.length === 6) {
    const payload = {
      run_id: args[1]!,
      case_id: args[2]!,
      hold_timeout_s: parseFiniteNumber(args[5]!, "hold_timeout_s"),
    };
    const mode = args[3]!;
    const retryable = args[4] === "true";
    let sent;
    if (mode === "ISOLATED" && retryable) {
      sent = await app.send(faultL5Zombie, payload);
    } else if (mode === "ISOLATED" && !retryable) {
      sent = await app.send(faultL5ZombieDefaultPolicy, payload);
    } else if (mode === "SHARED_ASYNC" && retryable) {
      sent = await app.send(faultL5ZombieSharedAsync, payload);
    } else {
      throw new Error(`unsupported send-l5 mode=${mode} retryable=${String(retryable)}`);
    }
    return { task_id: sentRunId(sent, "send-l5") };
  }

  if (cmd === "task-details" && args.length >= 2) {
    const out: Array<Record<string, unknown> | null> = [];
    for (const rawId of args.slice(1)) {
      out.push(await readTaskDetail(app, rawId));
    }
    return out;
  }

  if (cmd === "wait-tasks" && args.length >= 3) {
    const timeoutS = Math.max(1, parseFiniteNumber(args[1]!, "timeout_s"));
    const taskIds = args.slice(2);
    const deadlineMs = Date.now() + timeoutS * 1000;
    const settled = new Map<string, Record<string, unknown>>();
    while (settled.size < taskIds.length && Date.now() < deadlineMs) {
      for (const taskId of taskIds) {
        if (settled.has(taskId)) {
          continue;
        }
        try {
          const detail = await readTaskDetail(app, taskId);
          if (detail !== null && TERMINAL_STATUSES.has(String(detail["status"]))) {
            settled.set(taskId, detail);
          }
        } catch {
          // Transient read failure: poll again until the bound.
        }
      }
      if (settled.size < taskIds.length) {
        await new Promise((resolve) => setTimeout(resolve, WAIT_TASKS_POLL_MS));
      }
    }
    if (settled.size < taskIds.length) {
      throw new Error(`wait-tasks timed out after ${timeoutS}s: ${settled.size}/${taskIds.length} terminal`);
    }
    return taskIds.map((id) => settled.get(id));
  }

  if (cmd === "wait-worker-state" && args.length === 4) {
    const hostname = args[1]!;
    const sinceEpochS = parseFiniteNumber(args[2]!, "since_epoch_s");
    const timeoutS = Math.max(1, parseFiniteNumber(args[3]!, "timeout_s"));
    const deadlineMs = Date.now() + timeoutS * 1000;
    let lastErr = "";
    while (Date.now() < deadlineMs) {
      const read = await app.ops.health();
      if (read.kind === "FOUND") {
        for (const worker of read.value.workers) {
          if (
            worker.kind === "WORKER_FACTS" &&
            worker.hostname === hostname &&
            worker.snapshotAt.toDate().getTime() / 1000 >= sinceEpochS
          ) {
            return { worker_id: worker.id.toText(), hostname: worker.hostname };
          }
        }
      } else {
        lastErr = JSON.stringify(read);
      }
      await new Promise((resolve) => setTimeout(resolve, WORKER_STATE_POLL_MS));
    }
    throw new Error(`worker state for hostname=${JSON.stringify(hostname)} not published within ${timeoutS}s: ${lastErr}`);
  }

  if (cmd === "list-task-ids" && args.length === 2) {
    const dbUrl = process.env["FAULT_DIRECT_DB_URL"] ?? process.env["FAULT_DB_URL"] ?? "";
    if (dbUrl.length === 0) {
      throw new Error("list-task-ids needs FAULT_DIRECT_DB_URL or FAULT_DB_URL");
    }
    const client = new pg.Client({ connectionString: dbUrl });
    await client.connect();
    try {
      const res = await client.query(
        `SELECT t.id::text AS task_run_id
         FROM perennial.perennial_task_runs t
         JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id
         WHERE n.name = $1
         UNION
         SELECT e.task_run_id::text AS task_run_id
         FROM perennial.perennial_task_run_ends e
         JOIN perennial.perennial_task_names n ON n.task_name_id = e.task_name_id
         WHERE n.name = $1
         ORDER BY task_run_id`,
        [args[1]!],
      );
      return { task_ids: res.rows.map((row) => String(row.task_run_id)) };
    } finally {
      await client.end().catch(() => undefined);
    }
  }

  if (cmd === "send-l48-rerun-source" && args.length === 4) {
    const sent = await app.send(faultL48RerunSource, {
      run_id: args[1]!,
      case_id: args[2]!,
      label: args[3]!,
    });
    return { task_id: sentRunId(sent, "send-l48-rerun-source") };
  }

  if (cmd === "send-echo-keyed" && args.length === 4) {
    const taskKind = args[1]!;
    const idemKey = args[2]!;
    const label = args[3]!;
    const contract = parseSendInContract(taskKind);
    const sent = await app.sendKeyed(
      contract,
      { label },
      { key: Once(idemKey, { keep: RERUN_KEEP }) },
    );
    return { task_id: sentRunId(sent, "send-echo-keyed") };
  }

  if (cmd === "task-result" && args.length === 4) {
    return readTaskResult(app, args[1]!, args[2]!, args[3]!);
  }

  if (cmd === "command-result" && (args.length === 3 || (args.length === 4 && args[3] === "wait"))) {
    return readCommand(app, args[1]!, args[2]!, args.length === 4);
  }

  if (cmd === "send-in-tx") {
    return runCallerTx(app, parseSendInTx(args.slice(1)));
  }

  if (cmd === "rerun-in-tx") {
    return runCallerTx(app, parseRerunInTx(args.slice(1)));
  }

  throw new Error(`unknown ctl args: ${JSON.stringify(args)}`);
}

type SendInContract = typeof faultL47SendInEcho | typeof faultL48SendInEcho;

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

async function readTaskResult(
  app: PerennialApp,
  taskKind: string,
  rawId: string,
  waitRaw: string,
): Promise<Record<string, unknown>> {
  const id = taskIdFromRaw(rawId);
  const waitMs = parseFiniteNumber(waitRaw, "wait_ms");
  if (!Number.isSafeInteger(waitMs) || waitMs <= 0) {
    throw new Error(`wait_ms ${JSON.stringify(waitRaw)} must be a positive whole number`);
  }
  const ref =
    taskKind === "l47"
      ? faultL47SendInEcho.ref(id)
      : taskKind === "l48_send_in"
        ? faultL48SendInEcho.ref(id)
        : taskKind === "l48_rerun"
          ? faultL48RerunSource.ref(id)
          : (() => {
              throw new Error(`unknown task_kind ${JSON.stringify(taskKind)}`);
            })();
  const outcome = await app.wait(ref, { maxWait: Duration.milliseconds(waitMs) });
  if (outcome.kind === "COMPLETED") {
    return { kind: "succeeded", value: String(outcome.value) };
  }
  if (outcome.kind === "STILL_OPEN" || outcome.kind === "NOT_COMPLETED" || outcome.kind === "NOT_READ") {
    return { kind: "read_error", detail: JSON.stringify(outcome) };
  }
  const code = Reflect.get(outcome, "kind");
  if (typeof code === "string") {
    return { kind: "failed", error_code: code };
  }
  return { kind: "read_error", detail: JSON.stringify(outcome) };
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

async function readCommand(
  app: PerennialApp,
  cmdKind: string,
  cmdText: string,
  waitApplied: boolean,
): Promise<CommandReadReply> {
  if (cmdKind !== "l47" && cmdKind !== "l48_send_in" && cmdKind !== "l48_rerun") {
    throw new Error(`unknown cmd_kind ${JSON.stringify(cmdKind)}`);
  }
  const parsed = HeldCall.parse(cmdText);
  if (parsed.kind !== "OK") {
    return { kind: "not_parsed" };
  }
  const deadlineMs = Date.now() + 30_000;
  for (;;) {
    const answer = await app.heldAnswer(parsed.value as never);
    // The call is of a kind that only its stored text names, so the answer can be the one of a send or of a rerun.
    const kind: string = answer.kind;
    if (
      waitApplied &&
      (kind === "CALL_NOT_COMMITTED_YET" || kind === "CALL_NOT_YET_APPLIED") &&
      Date.now() < deadlineMs
    ) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      continue;
    }
    switch (kind) {
      case "CALL_NOT_COMMITTED_YET":
      case "CALL_NOT_COMMITTED":
        return { kind: "not_recorded" };
      case "CALL_NOT_YET_APPLIED":
        return { kind: "pending" };
      case "NOT_READ":
        return { kind: "refused", detail: JSON.stringify(answer) };
      case "SENT":
      case "ALREADY_SENT": {
        const run = Reflect.get(answer, "run") as { readonly id: TaskRunId };
        const already = kind === "ALREADY_SENT";
        if (cmdKind === "l48_rerun") {
          return { kind: "refused", detail: `unexpected SENT for rerun: ${JSON.stringify(answer)}` };
        }
        return already
          ? { kind: "task_key_replayed", task_id: taskRunIdToUuid(run.id) }
          : { kind: "task_enqueued", task_id: taskRunIdToUuid(run.id) };
      }
      case "RERUN":
      case "ALREADY_RERUN": {
        const run = Reflect.get(answer, "run") as { readonly id: TaskRunId };
        const already = kind === "ALREADY_RERUN";
        if (cmdKind !== "l48_rerun") {
          return { kind: "refused", detail: `unexpected RERUN for send: ${JSON.stringify(answer)}` };
        }
        return already
          ? { kind: "rerun_key_replayed", task_id: taskRunIdToUuid(run.id) }
          : {
              kind: "rerun_enqueued",
              task_id: taskRunIdToUuid(run.id),
              source_task_id: "",
              rerun_root_task_id: taskRunIdToUuid(run.id),
            };
      }
      case "NOT_SENT":
      case "NOT_RERUN":
      case "KEY_CONFLICT":
      case "MAYBE_KEYED_SENT":
      case "MAYBE_KEYED_RERUN":
        return { kind: "refused", detail: JSON.stringify(answer) };
      default:
        return { kind: "refused", detail: JSON.stringify(answer) };
    }
  }
}

// ---------------------------------------------------------------------------
// Caller-transaction rows (L47, L48)
// ---------------------------------------------------------------------------

const ABSENT_ARG = "-";
const INSERT_ORDER_SQL = "INSERT INTO fault_send_in_orders (order_key) VALUES ($1)";
const INSERT_ORDER_IF_ABSENT_SQL =
  "INSERT INTO fault_send_in_orders (order_key) VALUES ($1) ON CONFLICT (order_key) DO NOTHING";

type TxPhase = "connect" | "begin" | "insert" | "send_in" | "commit";
type TxErrorKind = "connection" | "sql" | "refused" | "driver";

interface TxPhaseError {
  readonly phase: TxPhase;
  readonly kind: TxErrorKind;
  readonly sqlstate: string | null;
  readonly detail: string;
}

interface TxRequest {
  readonly driver: string;
  readonly dbUrl: string;
  readonly appName: string;
  readonly orderKey: string | null;
  readonly onConflict: boolean;
  readonly action:
    | { readonly kind: "send_in"; readonly contract: SendInContract; readonly idemKey: string; readonly label: string }
    | { readonly kind: "rerun_in"; readonly sourceTaskId: string; readonly idemKey: string };
  readonly runId: string;
  readonly readyMarker: string;
  readonly commitGate: string;
  readonly gateWaitS: number | null;
}

function parseOrderArgs(orderKey: string, onConflictRaw: string): { orderKey: string | null; onConflict: boolean } {
  if (onConflictRaw !== "true" && onConflictRaw !== "false") {
    throw new Error(`bad on_conflict_do_nothing ${JSON.stringify(onConflictRaw)}`);
  }
  return { orderKey: orderKey === ABSENT_ARG ? null : orderKey, onConflict: onConflictRaw === "true" };
}

function parseGateArgs(runId: string, marker: string, gate: string, waitRaw: string): {
  runId: string;
  readyMarker: string;
  commitGate: string;
  gateWaitS: number | null;
} {
  const absent = [marker, gate, waitRaw].filter((value) => value === ABSENT_ARG).length;
  if (absent === 3) {
    return { runId, readyMarker: ABSENT_ARG, commitGate: ABSENT_ARG, gateWaitS: null };
  }
  if (absent !== 0) {
    throw new Error("ready marker, commit gate and gate wait must be all given or all absent");
  }
  const wait = parseFiniteNumber(waitRaw, "gate_wait_s");
  if (wait <= 0) {
    throw new Error(`gate wait ${JSON.stringify(waitRaw)} must be a positive number of seconds`);
  }
  return { runId, readyMarker: marker, commitGate: gate, gateWaitS: wait };
}

function parseSendInTx(args: readonly string[]): TxRequest {
  if (args.length !== 12) {
    throw new Error(`send-in-tx takes 12 arguments, got ${args.length}`);
  }
  const [driver, dbUrl, appName, taskKind, orderKey, onConflict, idemKey, label, runId, marker, gate, wait] =
    args as readonly [string, string, string, string, string, string, string, string, string, string, string, string];
  return {
    driver,
    dbUrl,
    appName,
    ...parseOrderArgs(orderKey, onConflict),
    ...parseGateArgs(runId, marker, gate, wait),
    action: { kind: "send_in", contract: parseSendInContract(taskKind), idemKey, label },
  };
}

function parseRerunInTx(args: readonly string[]): TxRequest {
  if (args.length !== 11) {
    throw new Error(`rerun-in-tx takes 11 arguments, got ${args.length}`);
  }
  const [driver, dbUrl, appName, sourceRaw, orderKey, onConflict, idemKey, runId, marker, gate, wait] =
    args as readonly [string, string, string, string, string, string, string, string, string, string, string];
  taskIdFromRaw(sourceRaw);
  return {
    driver,
    dbUrl,
    appName,
    ...parseOrderArgs(orderKey, onConflict),
    ...parseGateArgs(runId, marker, gate, wait),
    action: { kind: "rerun_in", sourceTaskId: sourceRaw, idemKey },
  };
}

function sqlStateOf(error: unknown): string | null {
  if (typeof error === "object" && error !== null) {
    const code = Reflect.get(error, "code");
    if (typeof code === "string" && /^[0-9A-Z]{5}$/u.test(code)) {
      return code;
    }
  }
  return null;
}

function kindOfError(error: unknown, driver: string): TxErrorKind {
  const sqlstate = sqlStateOf(error);
  if (sqlstate !== null) {
    return sqlstate.startsWith("08") || sqlstate === "57P01" || sqlstate === "57P02" || sqlstate === "57P03"
      ? "connection"
      : "sql";
  }
  const message = error instanceof Error ? error.message : String(error);
  if (
    message.includes("Connection terminated") ||
    message.includes("ECONNRESET") ||
    message.includes("EPIPE") ||
    message.includes("CONNECTION_CLOSED") ||
    message.includes("CONNECTION_ENDED")
  ) {
    return "connection";
  }
  return driver === "pg" ? "driver" : "driver";
}

function errorText(error: unknown): string {
  return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
}

function phaseErrorOf(phase: TxPhase, error: unknown, driver: string): TxPhaseError {
  return {
    phase,
    kind: kindOfError(error, driver),
    sqlstate: sqlStateOf(error),
    detail: errorText(error),
  };
}

function withApplicationName(rawUrl: string, appName: string): string {
  const parsed = new URL(rawUrl);
  parsed.searchParams.set("application_name", appName);
  return parsed.toString();
}

function reasonKind(reason: unknown): TxErrorKind {
  if (typeof reason === 'object' && reason !== null) {
    const code = Reflect.get(reason, 'code');
    if (typeof code === 'string') {
      if (
        code === 'DATABASE_CONNECTION_LOST' ||
        code === 'DATABASE_UNREACHABLE' ||
        code === 'DATABASE_POOL_WAIT_TIMED_OUT' ||
        code === 'DATABASE_SERVER_UNAVAILABLE' ||
        code === 'DATABASE_CONNECTION_LIMIT_REACHED'
      ) {
        return 'connection';
      }
      if (code === 'CALLER_TRANSACTION_FAILED') {
        const cause = Reflect.get(reason, 'cause');
        if (typeof cause === 'string' && (cause.startsWith('08') || cause === '57P01' || cause === '57P02' || cause === '57P03')) {
          return 'connection';
        }
        if (typeof cause === 'string' && cause.startsWith('DATABASE_')) {
          return 'connection';
        }
      }
    }
    const kind = Reflect.get(reason, 'kind');
    if (kind === 'TRANSIENT_ERROR') {
      return 'connection';
    }
  }
  return 'driver';
}

function phaseErrorFromReason(phase: TxPhase, reason: unknown): TxPhaseError {
  const detail =
    typeof reason === 'object' && reason !== null && typeof Reflect.get(reason, 'detail') === 'string'
      ? String(Reflect.get(reason, 'detail'))
      : JSON.stringify(reason);
  return { phase, kind: reasonKind(reason), sqlstate: null, detail };
}

async function runCallerTx(app: PerennialApp, request: TxRequest): Promise<Record<string, unknown>> {
  const dbUrl = withApplicationName(request.dbUrl, request.appName);
  let connection: CallerConnection;
  let closeConnection: () => Promise<void>;
  if (request.driver === "pg") {
    const client = new pg.Client({ connectionString: dbUrl });
    client.on("error", () => undefined);
    try {
      await client.connect();
    } catch (error) {
      return { outcome: "not_opened", error: phaseErrorOf("connect", error, "pg") };
    }
    connection = client as unknown as CallerConnection;
    closeConnection = async () => {
      await client.end().catch(() => undefined);
    };
  } else if (request.driver === "postgres-js") {
    const sql = postgres(dbUrl, {
      max: 1,
      onnotice: () => undefined,
      connection: { application_name: request.appName },
    });
    let reserved;
    try {
      reserved = await sql.reserve();
    } catch (error) {
      await sql.end({ timeout: 0 }).catch(() => undefined);
      return { outcome: "not_opened", error: phaseErrorOf("connect", error, "postgres-js") };
    }
    connection = {
      async query(text: string, params?: readonly postgres.ParameterOrJSON<never>[]): Promise<unknown> {
        return await reserved.unsafe(text, params === undefined ? [] : [...params]);
      },
    };
    closeConnection = async () => {
      try {
        reserved.release();
      } catch {
        // Already released.
      }
      await sql.end({ timeout: 0 }).catch(() => undefined);
    };
  } else {
    throw new Error(`unsupported typescript caller driver ${JSON.stringify(request.driver)}`);
  }

  let gateCommandId: string | null = null;
  let sendError: TxPhaseError | null = null;
  let enteredBody = false;
  try {
    const outcome = await app.inTransaction(connection, async (tx) => {
      enteredBody = true;
      if (request.orderKey !== null) {
        try {
          const sql = request.onConflict ? INSERT_ORDER_IF_ABSENT_SQL : INSERT_ORDER_SQL;
          await tx.connection.query(sql, [request.orderKey]);
        } catch (error) {
          sendError = phaseErrorOf("insert", error, request.driver);
          return { kind: "insert_failed" };
        }
      }
      let queued;
      if (request.action.kind === "send_in") {
        queued = await tx.afterCommit.sendKeyed(
          request.action.contract,
          { label: request.action.label },
          { key: Once(request.action.idemKey, { keep: RERUN_KEEP }) },
        );
      } else {
        const source = taskIdFromRaw(request.action.sourceTaskId);
        queued = await tx.afterCommit.rerunKeyed(faultL48RerunSource.ref(source), {
          reason: "l48 fault rerun",
          key: Once(request.action.idemKey, { keep: RERUN_KEEP }),
        });
      }
      const heldKind = Reflect.get(queued, "kind");
      if (heldKind === "NOT_SENT" || heldKind === "NOT_RERUN") {
        const reason = Reflect.get(queued, "reason");
        sendError = {
          phase: "send_in",
          kind: reasonKind(reason),
          sqlstate: null,
          detail: JSON.stringify(queued),
        };
        return { kind: "send_failed" };
      }
      const call = Reflect.get(queued, "call") as { toText(): string };
      const commandId = call.toText();
      if (request.readyMarker !== ABSENT_ARG) {
        writeMarker(request.runId, request.readyMarker, { command_id: commandId });
        if (!(await waitForGate(request.runId, request.commitGate, request.gateWaitS ?? 0))) {
          return { kind: "gate_not_released", command_id: commandId };
        }
      }
      gateCommandId = commandId;
      return { kind: "queued", command_id: commandId };
    });

    if (sendError !== null) {
      const failed = sendError as TxPhaseError;
      if (failed.phase === "insert") {
        return { outcome: "not_opened", error: failed };
      }
      return { outcome: "send_not_queued", error: failed };
    }
    const value =
      outcome.kind === "COMMITTED" || outcome.kind === "ROLLED_BACK" || outcome.kind === "MAYBE_COMMITTED"
        ? (Reflect.get(outcome, "value") as { readonly kind?: string; readonly command_id?: string | undefined } | undefined)
        : undefined;
    if (value !== undefined && value.kind === "gate_not_released") {
      return { outcome: "gate_not_released", command_id: value.command_id ?? "" };
    }
    switch (outcome.kind) {
      case "COMMITTED":
        return { outcome: "committed", command_id: gateCommandId ?? value?.command_id ?? "" };
      case "ROLLED_BACK":
        return {
          outcome: "send_not_queued",
          error: { phase: "send_in", kind: "refused", sqlstate: null, detail: "transaction rolled back" },
        };
      case "NOT_COMMITTED": {
        const reason = Reflect.get(outcome, "reason");
        if (enteredBody && gateCommandId !== null) {
          return {
            outcome: "commit_failed",
            command_id: gateCommandId,
            error: phaseErrorFromReason("commit", reason),
          };
        }
        return { outcome: "not_opened", error: phaseErrorFromReason(enteredBody ? "commit" : "begin", reason) };
      }
      case "MAYBE_COMMITTED": {
        const reason = Reflect.get(outcome, "reason");
        const detail =
          typeof reason === "object" && reason !== null && typeof Reflect.get(reason, "detail") === "string"
            ? String(Reflect.get(reason, "detail"))
            : JSON.stringify(reason);
        return {
          outcome: "commit_failed",
          command_id: gateCommandId ?? "",
          error: { phase: "commit", kind: "connection", sqlstate: null, detail },
        };
      }
      default:
        return {
          outcome: "not_opened",
          error: { phase: "begin", kind: "driver", sqlstate: null, detail: JSON.stringify(outcome) },
        };
    }
  } catch (error) {
    if (sendError !== null) {
      const failed = sendError as TxPhaseError;
      if (failed.phase === "insert") {
        return { outcome: "not_opened", error: failed };
      }
      return { outcome: "send_not_queued", error: failed };
    }
    return { outcome: "not_opened", error: phaseErrorOf(enteredBody ? "commit" : "begin", error, request.driver) };
  } finally {
    await closeConnection();
  }
}

// ---------------------------------------------------------------------------
// Worker, web mount, metrics server
// ---------------------------------------------------------------------------

async function runWorker(args: readonly string[]): Promise<number> {
  let profile: FaultWorkerProfile = "fault-worker";
  for (let i = 0; i < args.length; i += 1) {
    if (args[i] === "--profile" && i + 1 < args.length) {
      const raw = args[i + 1]!;
      if (raw !== "fault-worker" && raw !== "fault-reaper") {
        process.stderr.write(`perennial-fault-ts: unknown worker profile ${raw}\n`);
        return 2;
      }
      profile = raw;
      i += 1;
    }
  }
  const built = buildApp(undefined, profile);
  if (!built.ok) {
    process.stderr.write(`perennial-fault-ts: buildApp refused: ${built.message}\n`);
    return 1;
  }
  const stopped = await built.app.serve();
  await built.app.close().catch(() => undefined);
  if (stopped.kind === "OK") {
    return 0;
  }
  process.stderr.write(`perennial-fault-ts: serve refused [${stopped.error.code}]: ${stopped.error.detail}\n`);
  return 1;
}

async function readNodeRequestBody(incoming: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of incoming) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : Buffer.from(chunk as Uint8Array));
  }
  return Buffer.concat(chunks);
}

function parseHostPort(raw: string, label: string): { host: string; port: number } {
  const lastColon = raw.lastIndexOf(":");
  if (lastColon < 0) {
    throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
  }
  const host = raw.slice(0, lastColon) || "0.0.0.0";
  const port = Number(raw.slice(lastColon + 1));
  if (!Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
  }
  return { host, port };
}

function forwardHeaders(headers: ReadonlyMap<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [key, value] of headers.entries()) {
    out[key] = value;
  }
  return out;
}

async function runWebMount(app: PerennialApp, args: readonly string[]): Promise<number> {
  let host = "0.0.0.0";
  let port = 8082;
  for (let i = 0; i < args.length; i += 1) {
    if (args[i] === "--host" && i + 1 < args.length) {
      host = args[i + 1]!;
      i += 1;
    } else if (args[i] === "--port" && i + 1 < args.length) {
      port = Math.trunc(parseFiniteNumber(args[i + 1]!, "port"));
      i += 1;
    } else {
      process.stderr.write(`perennial-fault-ts web-mount unknown arg: ${JSON.stringify(args[i])}\n`);
      return 2;
    }
  }
  const webUi = app.ops.webUi({ allowCommands: true });
  const server = createServer((incoming: IncomingMessage, outgoing: ServerResponse) => {
    void (async () => {
      try {
        const method = incoming.method ?? "GET";
        const rawUrl = incoming.url ?? "/";
        const inner = rawUrl.startsWith("/monitoring")
          ? rawUrl.slice("/monitoring".length) || "/"
          : rawUrl;
        const headers = new Map<string, string>();
        for (const [key, value] of Object.entries(incoming.headers)) {
          if (value === undefined) {
            continue;
          }
          if (Array.isArray(value)) {
            headers.set(key, value.join(", "));
          } else {
            headers.set(key, value);
          }
        }
        const hasBody = method !== "GET" && method !== "HEAD";
        const body = hasBody ? await readNodeRequestBody(incoming) : new Uint8Array(0);
        const response = await webUi.handle({
          method,
          path: inner,
          headers,
          body: new Uint8Array(body),
        });
        outgoing.writeHead(response.status, forwardHeaders(response.headers));
        outgoing.end(Buffer.from(response.body));
      } catch (cause) {
        const msg = cause instanceof Error ? cause.message : String(cause);
        process.stderr.write(`perennial-fault-ts web-mount request error: ${msg}\n`);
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
      void app.close().catch(() => undefined);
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

async function runMetricsServer(app: PerennialApp, args: readonly string[]): Promise<number> {
  let listen = "0.0.0.0:9103";
  for (let i = 0; i < args.length; i += 1) {
    if (args[i] === "--metrics-listen" && i + 1 < args.length) {
      listen = args[i + 1]!;
      i += 1;
    } else {
      process.stderr.write(`perennial-fault-ts metrics unknown arg: ${JSON.stringify(args[i])}\n`);
      return 2;
    }
  }
  const { host, port } = parseHostPort(listen, "metrics-listen");
  const webUi = app.ops.webUi({ allowCommands: false });
  const server = createServer((incoming: IncomingMessage, outgoing: ServerResponse) => {
    void (async () => {
      try {
        const response = await webUi.handle({
          method: incoming.method ?? "GET",
          path: incoming.url ?? "/",
          headers: new Map(),
          body: new Uint8Array(0),
        });
        outgoing.writeHead(response.status, forwardHeaders(response.headers));
        outgoing.end(Buffer.from(response.body));
      } catch (cause) {
        const msg = cause instanceof Error ? cause.message : String(cause);
        process.stderr.write(`perennial-fault-ts metrics request error: ${msg}\n`);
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
      void app.close().catch(() => undefined);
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
    const built = buildApp();
    if (!built.ok) {
      process.stderr.write(`perennial-fault-ts: buildApp refused: ${built.message}\n`);
      process.exitCode = 1;
      return;
    }
    process.exitCode = await runWebMount(built.app, argv.slice(1));
    return;
  }
  if (argv[0] === "metrics") {
    const built = buildApp();
    if (!built.ok) {
      process.stderr.write(`perennial-fault-ts: buildApp refused: ${built.message}\n`);
      process.exitCode = 1;
      return;
    }
    process.exitCode = await runMetricsServer(built.app, argv.slice(1));
    return;
  }
  if (argv[0] === "worker") {
    process.exitCode = await runWorker(argv.slice(1));
    return;
  }
  if (argv[0] === "ctl") {
    const directUrl = process.env["FAULT_DIRECT_DB_URL"] ?? "";
    const built = buildApp(directUrl.length > 0 ? directUrl : undefined);
    if (!built.ok) {
      process.stderr.write(`perennial-fault-ts: buildApp refused: ${built.message}\n`);
      process.exit(1);
    }
    try {
      const value = await runCtl(built.app, argv.slice(1));
      process.stdout.write(`${JSON.stringify(value)}\n`, () => process.exit(0));
      return;
    } catch (cause) {
      const msg = cause instanceof Error ? cause.message : String(cause);
      process.stderr.write(`perennial-fault-ts ctl error: ${msg}\n`, () => process.exit(1));
      return;
    }
  }

  const built = buildApp();
  if (!built.ok) {
    process.stderr.write(`perennial-fault-ts: buildApp refused: ${built.message}\n`);
    process.exitCode = 1;
    return;
  }
  process.exitCode = await runWorker([]);
}

await main();
