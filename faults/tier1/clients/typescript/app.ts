// TypeScript worker app and black-box control logic for Fault Row L37.
//
// Mirrors the Python Tier 1 fault harness profiles (`fast`, `default-bounds`),
// external fenced-store SQL protocol, and marker/gate protocol for L2
// (SIGKILL during finalize), L3 (downstream `reset_peer` on claim/start
// replies), and L5 (parent `SIGSTOP` with live children across `ISOLATED`,
// `SHARED_ASYNC`, and `SHARED_THREAD`).

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { isMainThread, threadId } from "node:worker_threads";

import pg from "pg";

import {
  AppDatabase,
  ByteSize,
  defineTask,
  h,
  Horsies,
  type HorsiesConfig,
  OutageTolerance,
  type SessionDatabase,
  type TaskDetail,
  type WorkerProfileInput,
} from "../../../../clients/typescript/horsies/src/index.ts";
import { err, ok, type Result } from "../../../../clients/typescript/horsies/src/wire/result.ts";

const DEFAULT_DB_URL =
  "postgresql://horsies:horsies@postgres:5432/horsies_faults_ts?application_name=fault_ts_default";
const DEFAULT_SHARED_DIR = "/fault-shared";
const GATE_POLL_MS = 20;
const WEB_POOL_TIMEOUT_FAST_S = 5;
const WEB_POOL_TIMEOUT_DEFAULT_S = 30;
// Matches Python faults/tier1/app/instance.py::L5_SHARED_TIMEOUT_MS (600 s),
// strictly exceeding the default-bounds L5 hold window (420 s).
const L5_SHARED_TIMEOUT_MS = 600_000;

function resolvePoolTimeoutOverride(isDefaultBounds: boolean): number | undefined {
  const raw = process.env["FAULT_POOL_TIMEOUT_S"]?.trim();
  if (raw && raw.length > 0) {
    const parsed = Number(raw);
    if (!Number.isInteger(parsed) || parsed < 0) {
      throw new Error(`bad FAULT_POOL_TIMEOUT_S: ${JSON.stringify(raw)}`);
    }
    return parsed;
  }
  if (process.env["FAULT_WEB_MODE"]?.trim() === "1") {
    return isDefaultBounds ? WEB_POOL_TIMEOUT_DEFAULT_S : WEB_POOL_TIMEOUT_FAST_S;
  }
  return undefined;
}

export interface NormalizedAttempt {
  readonly attempt: number;
  readonly outcome: string;
  readonly error_code: string | null;
  readonly claims_count: number;
  readonly reclaim_delay_s: number | null;
  readonly finalizing_marked: boolean;
  readonly recorded_by_recovery: boolean;
}

export interface NormalizedTaskDetail {
  readonly task_id: string;
  readonly status: string;
  readonly error_code: string | null;
  readonly max_retries: number;
  readonly execution: string | null;
  readonly started_at: string | null;
  readonly completed_at: string | null;
  readonly attempts: readonly NormalizedAttempt[];
}

function sharedDir(): string {
  const raw = process.env["FAULT_SHARED_DIR"];
  return raw && raw.length > 0 ? raw : DEFAULT_SHARED_DIR;
}

function directDbUrl(): string {
  const direct = process.env["FAULT_DIRECT_DB_URL"];
  if (direct && direct.length > 0) {
    return direct;
  }
  const fallback = process.env["FAULT_DB_URL"];
  if (fallback && fallback.length > 0) {
    return fallback;
  }
  return DEFAULT_DB_URL;
}

function withConnectTimeout(url: string, seconds: number | null): string {
  if (seconds === null || url.includes("connect_timeout=")) {
    return url;
  }
  const sep = url.includes("?") ? "&" : "?";
  return `${url}${sep}connect_timeout=${seconds}`;
}

export function writeMarker(
  runId: string,
  filename: string,
  payload: Record<string, unknown>,
): void {
  const dir = path.join(sharedDir(), runId);
  fs.mkdirSync(dir, { recursive: true });
  const target = path.join(dir, filename);
  const tmp = path.join(dir, `.${filename}.${process.pid}.${threadId}.tmp`);
  fs.writeFileSync(tmp, JSON.stringify(payload), "utf8");
  fs.renameSync(tmp, target);
}

export function appendMarkerJsonl(
  runId: string,
  filename: string,
  payload: Record<string, unknown>,
): void {
  const dir = path.join(sharedDir(), runId);
  fs.mkdirSync(dir, { recursive: true });
  const target = path.join(dir, filename);
  fs.appendFileSync(target, `${JSON.stringify(payload)}\n`, "utf8");
}

export async function waitForGate(
  runId: string,
  gateName: string,
  timeoutS: number,
): Promise<boolean> {
  const gate = path.join(sharedDir(), runId, gateName);
  const deadlineMs = Date.now() + Math.max(0, timeoutS) * 1000;
  while (Date.now() < deadlineMs) {
    if (fs.existsSync(gate)) {
      return true;
    }
    await new Promise((resolve) => setTimeout(resolve, GATE_POLL_MS));
  }
  return fs.existsSync(gate);
}

async function withDirectPg<T>(fn: (client: pg.Client) => Promise<T>): Promise<T> {
  const client = new pg.Client({ connectionString: directDbUrl() });
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.end().catch(() => undefined);
  }
}

async function acquireExternalFence(taskId: string, attempt: number, token: number): Promise<boolean> {
  return withDirectPg(async (client) => {
    const res = await client.query(
      `INSERT INTO fault_fenced_state (
         task_id, fencing_token, owner_attempt, owner_host,
         committed, committed_attempt, updated_at
       )
       VALUES ($1, $2, $3, $4, FALSE, NULL, NOW())
       ON CONFLICT (task_id) DO UPDATE SET
         fencing_token = EXCLUDED.fencing_token,
         owner_attempt = EXCLUDED.owner_attempt,
         owner_host = EXCLUDED.owner_host,
         updated_at = NOW()
       WHERE fault_fenced_state.fencing_token < EXCLUDED.fencing_token`,
      [taskId, token, attempt, os.hostname()],
    );
    return res.rowCount === 1;
  });
}

async function commitExternalFenced(
  taskId: string,
  attempt: number,
  token: number,
  caseId: string,
): Promise<boolean> {
  return withDirectPg(async (client) => {
    const host = os.hostname();
    await client.query("BEGIN");
    try {
      const updated = await client.query(
        `UPDATE fault_fenced_state
         SET committed = TRUE,
             committed_attempt = $1,
             updated_at = NOW()
         WHERE task_id = $2
           AND fencing_token = $3
           AND committed = FALSE`,
        [attempt, taskId, token],
      );
      let committed = false;
      if (updated.rowCount === 1) {
        await client.query(
          `INSERT INTO fault_fenced_committed (
             task_id, attempt, fencing_token, case_id, worker_host, written_at
           )
           VALUES ($1, $2, $3, $4, $5, NOW())`,
          [taskId, attempt, token, caseId, host],
        );
        committed = true;
      } else {
        await client.query(
          `INSERT INTO fault_fenced_refusals (
             task_id, attempt, fencing_token, case_id, worker_host, refused_at
           )
           VALUES ($1, $2, $3, $4, $5, NOW())`,
          [taskId, attempt, token, caseId, host],
        );
      }
      await client.query("COMMIT");
      return committed;
    } catch (cause) {
      await client.query("ROLLBACK").catch(() => undefined);
      throw cause;
    }
  });
}

async function recordUnfencedWrite(
  taskId: string,
  attempt: number,
  caseId: string,
  note: string,
): Promise<void> {
  await withDirectPg(async (client) => {
    await client.query(
      `INSERT INTO fault_unfenced_writes (
         task_id, attempt, case_id, note, worker_host, written_at
       )
       VALUES ($1, $2, $3, $4, $5, NOW())`,
      [taskId, attempt, caseId, note, os.hostname()],
    );
  });
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

// ---------------------------------------------------------------------------
// Task contracts
// ---------------------------------------------------------------------------

const attemptOutcomeSchema = h.object({
  task_id: h.string(),
  attempt: h.int(),
  fencing_token: h.int(),
  fenced_committed: h.boolean(),
  case_id: h.string(),
});

const l2l5Input = {
  run_id: h.string(),
  case_id: h.string(),
  hold_timeout_s: h.float(),
} as const;

const l2l5RetryPolicy = {
  kind: "fixed",
  intervalsSeconds: [1],
  jitter: false,
  retryFor: ["WORKER_CRASHED"],
} as const;

export const faultHealthcheck = defineTask({
  name: "fault_healthcheck",
  input: {},
  output: h.string(),
});

export const faultEcho = defineTask({
  name: "fault_echo",
  input: { label: h.string() },
  output: h.string(),
});

export const faultL3StartProbe = defineTask({
  name: "fault_l3_start_probe",
  input: {
    run_id: h.string(),
    label: h.string(),
    sleep_ms: h.int(),
  },
  output: h.string(),
  errorCodes: ["EXTERNAL_STORE_ERROR"],
});

export const faultL2FinalizeOnce = defineTask({
  name: "fault_l2_finalize_once",
  input: l2l5Input,
  output: attemptOutcomeSchema,
  errorCodes: ["EXTERNAL_STORE_ERROR"],
});

export const faultL2FinalizeRetryable = defineTask({
  name: "fault_l2_finalize_retryable",
  input: l2l5Input,
  output: attemptOutcomeSchema,
  errorCodes: ["EXTERNAL_STORE_ERROR"],
  retryPolicy: l2l5RetryPolicy,
});

export const faultL5Zombie = defineTask({
  name: "fault_l5_zombie",
  input: l2l5Input,
  output: attemptOutcomeSchema,
  errorCodes: ["EXTERNAL_STORE_ERROR"],
  retryPolicy: l2l5RetryPolicy,
});

export const faultL5ZombieDefaultPolicy = defineTask({
  name: "fault_l5_zombie_default_policy",
  input: l2l5Input,
  output: attemptOutcomeSchema,
  errorCodes: ["EXTERNAL_STORE_ERROR"],
});

export const faultL5ZombieSharedAsync = defineTask({
  name: "fault_l5_zombie_shared_async",
  execution: "SHARED_ASYNC",
  timeoutMs: L5_SHARED_TIMEOUT_MS,
  input: l2l5Input,
  output: attemptOutcomeSchema,
  errorCodes: ["EXTERNAL_STORE_ERROR"],
  retryPolicy: l2l5RetryPolicy,
});

export const faultL5ZombieSharedThread = defineTask({
  name: "fault_l5_zombie_shared_thread",
  execution: "SHARED_THREAD",
  timeoutMs: L5_SHARED_TIMEOUT_MS,
  input: l2l5Input,
  output: attemptOutcomeSchema,
  errorCodes: ["EXTERNAL_STORE_ERROR"],
  retryPolicy: l2l5RetryPolicy,
});

export const faultL47SendInEcho = defineTask({
  name: "fault_l47_send_in_echo",
  input: { label: h.string() },
  output: h.string(),
});

export const faultL48SendInEcho = defineTask({
  name: "fault_l48_send_in_echo",
  input: { label: h.string() },
  output: h.string(),
});

export const faultL48RerunSource = defineTask({
  name: "fault_l48_rerun_source",
  input: {
    run_id: h.string(),
    case_id: h.string(),
    label: h.string(),
  },
  output: h.string(),
  errorCodes: ["L48_SEED_FAILURE", "EXTERNAL_STORE_ERROR"],
});

const ALL_TASKS = [
  faultHealthcheck,
  faultEcho,
  faultL3StartProbe,
  faultL2FinalizeOnce,
  faultL2FinalizeRetryable,
  faultL5Zombie,
  faultL5ZombieDefaultPolicy,
  faultL5ZombieSharedAsync,
  faultL5ZombieSharedThread,
  faultL47SendInEcho,
  faultL48SendInEcho,
  faultL48RerunSource,
] as const;

// ---------------------------------------------------------------------------
// App builder matching faults/tier1/app/config.py profiles
// ---------------------------------------------------------------------------

export function buildApp(
  dbUrlOverride?: string,
  options?: { readonly observeOnly?: boolean },
): Result<Horsies, string> {
  const profileRaw = (process.env["FAULT_PROFILE"] ?? "fast").trim().toLowerCase();
  const isDefaultBounds = profileRaw === "default-bounds";
  const connectTimeoutS = isDefaultBounds ? null : 1;

  const rawDbUrl =
    dbUrlOverride && dbUrlOverride.length > 0
      ? dbUrlOverride
      : process.env["FAULT_DB_URL"] && process.env["FAULT_DB_URL"].length > 0
        ? process.env["FAULT_DB_URL"]
        : DEFAULT_DB_URL;
  const resolvedDbUrl = withConnectTimeout(rawDbUrl, connectTimeoutS);

  const rawSessionUrl =
    dbUrlOverride && dbUrlOverride.length > 0 ? "" : (process.env["FAULT_SESSION_DB_URL"] ?? "");
  const resolvedSessionUrl =
    rawSessionUrl.length > 0 ? withConnectTimeout(rawSessionUrl, connectTimeoutS) : "";

  const sessionDatabase: SessionDatabase =
    resolvedSessionUrl.length > 0 && resolvedSessionUrl !== resolvedDbUrl
      ? { kind: "separate", url: { kind: "value", value: resolvedSessionUrl } }
      : { kind: "sameAsDatabaseUrl" };

  const tolerance = isDefaultBounds
    ? OutageTolerance.tolerate({
        durationMs: 60_000,
        heldResultsBudget: ByteSize.mebibytes(256),
      })
    : OutageTolerance.tolerate({
        durationMs: 8_000,
        heldResultsBudget: ByteSize.mebibytes(32),
      });

  const drainTimeoutMs = isDefaultBounds ? 300_000 : 10_000;
  const workerProfiles: Record<string, WorkerProfileInput> = {
    "fault-worker": {
      isolated: {
        kind: "isolatedChildren",
        count: 4,
        recycle: { after: { kind: "noTaskLimit" } },
      },
      sharedAsync: {
        kind: "sharedAsyncChildren",
        count: 1,
        seats: 4,
        recycle: { afterPerSeat: { kind: "noTaskLimit" } },
      },
      sharedThread: {
        kind: "sharedThreadChildren",
        count: 1,
        seats: 4,
        recycle: { afterPerSeat: { kind: "noTaskLimit" } },
      },
      drainTimeoutMs,
    },
    "fault-reaper": {
      isolated: {
        kind: "isolatedChildren",
        count: 2,
        recycle: { after: { kind: "noTaskLimit" } },
      },
      sharedAsync: {
        kind: "sharedAsyncChildren",
        count: 1,
        seats: 4,
        recycle: { afterPerSeat: { kind: "noTaskLimit" } },
      },
      sharedThread: {
        kind: "sharedThreadChildren",
        count: 1,
        seats: 4,
        recycle: { afterPerSeat: { kind: "noTaskLimit" } },
      },
      drainTimeoutMs,
    },
  };

  const poolTimeoutSeconds = resolvePoolTimeoutOverride(isDefaultBounds);
  const retainRerunInputDefault = process.env["FAULT_RETAIN_RERUN_INPUT"]?.trim() === "1";
  const baseConfig: HorsiesConfig = {
    databaseOutageTolerance: tolerance,
    // A keyed send of a fault row and its resend fit in one day.
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
    appDatabases: { core: AppDatabase.sameAsHorsiesDatabase() },
    ...(options?.observeOnly ? { schemaMode: "OBSERVE_ONLY" as const } : {}),
    database: {
      databaseUrl: { kind: "value", value: resolvedDbUrl },
      connection: { kind: "direct", sessionDatabase },
      poolPrePing: true,
      poolSize: 5,
      maxOverflow: 5,
      ...(retainRerunInputDefault ? { retainRerunInputDefault: "keep" as const } : {}),
      ...(poolTimeoutSeconds !== undefined ? { poolTimeoutSeconds } : {}),
    },
    workerProfiles,
    tasks: ALL_TASKS,
  };

  const config: HorsiesConfig = isDefaultBounds
    ? baseConfig
    : {
        ...baseConfig,
        claim: { kind: "hardCap", leaseMs: 4_000 },
        maxClaimRenewAgeMs: 6_000,
        recovery: {
          runnerHeartbeatIntervalMs: 1_000,
          claimerHeartbeatIntervalMs: 1_000,
          runningStaleThresholdMs: 50_000,
          finalizingStaleThresholdMs: 30_000,
          claimedStaleThresholdMs: 4_000,
          checkIntervalMs: 1_000,
          crashedWorkerRecoveryGraceMs: 1_000,
          workerStateSnapshotIntervalMs: 1_000,
        },
        resilience: {
          notifyPollIntervalMs: 1_000,
        },
      };

  const created = Horsies.create(config);
  if (!created.ok) {
    return err(
      created.error.refusals.map((r) => `${r.code} ${r.path}: ${r.message}`).join("; "),
    );
  }

  implementTasks(created.value);
  return ok(created.value);
}

async function runL2Body(
  input: { readonly run_id: string; readonly case_id: string; readonly hold_timeout_s: number },
  taskId: string,
  attempt: number,
  token: number,
) {
  await acquireExternalFence(taskId, attempt, token);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attempt}_ready.json`, {
    task_id: taskId,
    attempt,
    fencing_token: token,
    pid: process.pid,
    ppid: process.ppid,
    ts_wall: Date.now() / 1000,
  });

  if (attempt === 1) {
    await waitForGate(input.run_id, `${input.case_id}_go_1`, input.hold_timeout_s);
  }

  const committed = await commitExternalFenced(taskId, attempt, token, input.case_id);
  await recordUnfencedWrite(taskId, attempt, input.case_id, `l2_attempt_${attempt}`);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attempt}_returning.json`, {
    task_id: taskId,
    attempt,
    fencing_token: token,
    fenced_committed: committed,
    pid: process.pid,
    ts_wall: Date.now() / 1000,
  });

  return {
    task_id: taskId,
    attempt,
    fencing_token: token,
    fenced_committed: committed,
    case_id: input.case_id,
  };
}

async function runL5Body(
  input: { readonly run_id: string; readonly case_id: string; readonly hold_timeout_s: number },
  taskId: string,
  attempt: number,
  token: number,
  modeTag: "ISOLATED" | "SHARED_ASYNC" | "SHARED_THREAD",
) {
  await acquireExternalFence(taskId, attempt, token);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attempt}_entered.json`, {
    task_id: taskId,
    case_id: input.case_id,
    attempt,
    fencing_token: token,
    pid: process.pid,
    ppid: process.ppid,
    is_main_thread: isMainThread,
    thread_id: threadId,
    mode_tag: modeTag,
    host: os.hostname(),
    ts_wall: Date.now() / 1000,
  });

  await waitForGate(input.run_id, `${input.case_id}_go_attempt_${attempt}`, input.hold_timeout_s);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attempt}_resumed.json`, {
    task_id: taskId,
    case_id: input.case_id,
    attempt,
    fencing_token: token,
    pid: process.pid,
    ts_wall: Date.now() / 1000,
  });

  const l5Case = `l5:${input.case_id}`;
  const committed = await commitExternalFenced(taskId, attempt, token, l5Case);
  await recordUnfencedWrite(taskId, attempt, l5Case, `zombie_attempt_${attempt}`);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attempt}_finished.json`, {
    task_id: taskId,
    case_id: input.case_id,
    attempt,
    fencing_token: token,
    fenced_committed: committed,
    pid: process.pid,
    ts_wall: Date.now() / 1000,
  });

  return {
    task_id: taskId,
    attempt,
    fencing_token: token,
    fenced_committed: committed,
    case_id: input.case_id,
  };
}

function implementTasks(app: Horsies): void {
  app.implement(faultHealthcheck, (_input, runtime) => runtime.ok("ok"));
  app.implement(faultEcho, ({ label }, runtime) => runtime.ok(label));
  app.implement(faultL3StartProbe, async ({ run_id, label, sleep_ms }, runtime) => {
    try {
      appendMarkerJsonl(run_id, `body_${runtime.taskId}.jsonl`, {
        task_id: runtime.taskId,
        label,
        attempt: runtime.attempt,
        fencing_token: runtime.fencingToken.value,
        pid: process.pid,
        ppid: process.ppid,
        ts_wall: Date.now() / 1000,
      });
      if (sleep_ms > 0) {
        await new Promise((resolve) => setTimeout(resolve, sleep_ms));
      }
      return runtime.ok(label);
    } catch (cause) {
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });

  app.implement(faultL2FinalizeOnce, async (input, runtime) => {
    try {
      const payload = await runL2Body(
        input,
        runtime.taskId,
        runtime.attempt,
        runtime.fencingToken.value,
      );
      return runtime.ok(payload);
    } catch (cause) {
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });

  app.implement(faultL2FinalizeRetryable, async (input, runtime) => {
    try {
      const payload = await runL2Body(
        input,
        runtime.taskId,
        runtime.attempt,
        runtime.fencingToken.value,
      );
      return runtime.ok(payload);
    } catch (cause) {
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });

  app.implement(faultL5Zombie, async (input, runtime) => {
    try {
      const payload = await runL5Body(
        input,
        runtime.taskId,
        runtime.attempt,
        runtime.fencingToken.value,
        "ISOLATED",
      );
      return runtime.ok(payload);
    } catch (cause) {
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });

  app.implement(faultL5ZombieDefaultPolicy, async (input, runtime) => {
    try {
      const payload = await runL5Body(
        input,
        runtime.taskId,
        runtime.attempt,
        runtime.fencingToken.value,
        "ISOLATED",
      );
      return runtime.ok(payload);
    } catch (cause) {
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });

  app.implement(faultL5ZombieSharedAsync, async (input, runtime) => {
    try {
      const payload = await runL5Body(
        input,
        runtime.taskId,
        runtime.attempt,
        runtime.fencingToken.value,
        "SHARED_ASYNC",
      );
      return runtime.ok(payload);
    } catch (cause) {
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });

  app.implement(faultL5ZombieSharedThread, async (input, runtime) => {
    try {
      const payload = await runL5Body(
        input,
        runtime.taskId,
        runtime.attempt,
        runtime.fencingToken.value,
        "SHARED_THREAD",
      );
      return runtime.ok(payload);
    } catch (cause) {
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });

  app.implement(faultL47SendInEcho, ({ label }, runtime) => runtime.ok(`l47_ok:${label}`));

  app.implement(faultL48SendInEcho, ({ label }, runtime) => runtime.ok(`l48_send_in_ok:${label}`));

  app.implement(faultL48RerunSource, ({ run_id, case_id, label }, runtime) => {
    const dir = path.join(sharedDir(), run_id);
    fs.mkdirSync(dir, { recursive: true });
    const marker = path.join(dir, `${case_id}_failed_once.marker`);
    try {
      const fd = fs.openSync(marker, "wx", 0o644);
      try {
        fs.writeSync(fd, label);
      } finally {
        fs.closeSync(fd);
      }
      return runtime.err({ code: "L48_SEED_FAILURE", message: `seed failure for ${label}` });
    } catch (cause) {
      const errCode = (cause as NodeJS.ErrnoException | null)?.code;
      if (errCode === "EEXIST") {
        return runtime.ok(`l48_rerun_ok:${label}`);
      }
      return runtime.err({ code: "EXTERNAL_STORE_ERROR", message: errorMessage(cause) });
    }
  });
}

// ---------------------------------------------------------------------------
// Public monitoring normalization
// ---------------------------------------------------------------------------

export function normalizeDetail(detail: TaskDetail): NormalizedTaskDetail {
  const attempts: NormalizedAttempt[] = detail.attempts.map((a) => {
    let claimsCount = 0;
    let reclaimDelayS: number | null = null;
    let finalizingMarked = false;
    let recordedByRecovery = false;

    if (a.phases.kind === "captured") {
      if (a.phases.claims.kind === "counted") {
        claimsCount = a.phases.claims.count;
        const deltaNs =
          a.phases.claimedAt.epochNanoseconds - a.phases.claims.firstClaimedAt.epochNanoseconds;
        reclaimDelayS = Math.round((Number(deltaNs) / 1e9) * 1000) / 1000;
      }
      finalizingMarked = a.phases.finalizing.kind === "marked";
      recordedByRecovery = a.phases.recordedBy.kind === "recovery";
    }

    return {
      attempt: a.attempt,
      outcome: a.outcome,
      error_code: a.errorCode,
      claims_count: claimsCount,
      reclaim_delay_s: reclaimDelayS,
      finalizing_marked: finalizingMarked,
      recorded_by_recovery: recordedByRecovery,
    };
  });

  return {
    task_id: detail.taskRow.taskId,
    status: detail.taskRow.status,
    error_code: detail.taskRow.errorCode,
    max_retries: detail.taskRow.maxRetries,
    execution: detail.taskRow.execution,
    started_at: detail.taskRow.startedAt ? detail.taskRow.startedAt.toString() : null,
    completed_at: detail.taskRow.completedAt ? detail.taskRow.completedAt.toString() : null,
    attempts,
  };
}
