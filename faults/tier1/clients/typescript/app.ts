// TypeScript worker app for the Tier 1 fault harness (L15, L37, L47, L48).
//
// Mirrors the Python Tier 1 fault profiles (`fast`, `default-bounds`), external fenced-store SQL
// protocol, and marker/gate protocol on the redesigned v10 public API.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { threadId } from "node:worker_threads";

import pg from "pg";

import {
  Definitions,
  Duration,
  Perennial,
  Retry,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  PROCESS_LOSS_CODES,
} from "../../../../clients/typescript/perennial/src/index.ts";
import type { Attempt, Perennial as PerennialApp, TaskResult } from "../../../../clients/typescript/perennial/src/index.ts";
import { taskRunIdToUuid } from "../../../../clients/typescript/perennial/src/engine/ids.ts";

const DEFAULT_DB_URL =
  "postgresql://perennial:perennial@postgres:5432/perennial_faults_ts?application_name=fault_ts_default";
const DEFAULT_SHARED_DIR = "/fault-shared";
const GATE_POLL_MS = 20;
const WEB_POOL_TIMEOUT_FAST_S = 5;
const WEB_POOL_TIMEOUT_DEFAULT_S = 30;
// Matches Python faults/tier1/app/instance.py::L5_TASK_TIMEOUT_MS (600 s),
// strictly exceeding the default-bounds L5 hold window (420 s).
const L5_SHARED_TIMEOUT_MS = 600_000;

export type BuiltApp =
  | { readonly ok: true; readonly app: PerennialApp }
  | { readonly ok: false; readonly message: string };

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

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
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

// ---------------------------------------------------------------------------
// Schemas, errors and task definitions
// ---------------------------------------------------------------------------

const EmptyInput = h.object({});
const EchoInput = h.object({ label: h.string() });
const L2L5Input = h.object({
  run_id: h.string(),
  case_id: h.string(),
  hold_timeout_s: h.float(),
});
const L3StartProbeInput = h.object({
  run_id: h.string(),
  label: h.string(),
  sleep_ms: h.int(),
});
const L48RerunSourceInput = h.object({
  run_id: h.string(),
  case_id: h.string(),
  label: h.string(),
});
const AttemptOutcome = h.object({
  task_id: h.string(),
  attempt: h.int(),
  fencing_token: h.int(),
  fenced_committed: h.bool(),
  case_id: h.string(),
});

const ExternalStoreError = defineError(
  "EXTERNAL_STORE_ERROR",
  h.object({ message: h.string() }),
);
type ExternalStoreError = h.infer<typeof ExternalStoreError>;
const L48SeedFailure = defineError("L48_SEED_FAILURE", h.object({ message: h.string() }));
type L48SeedFailure = h.infer<typeof L48SeedFailure>;

const L2L5_RETRY = Retry.fixed({
  maxAttempts: 2,
  delay: Duration.seconds(1),
  on: PROCESS_LOSS_CODES,
});

export const faultHealthcheck = defineTask({
  name: "fault_healthcheck",
  input: EmptyInput,
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
});

export const faultEcho = defineTask({
  name: "fault_echo",
  input: EchoInput,
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
});

export const faultL3StartProbe = defineTask({
  name: "fault_l3_start_probe",
  input: L3StartProbeInput,
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  errors: [ExternalStoreError],
});

export const faultL2FinalizeOnce = defineTask({
  name: "fault_l2_finalize_once",
  input: L2L5Input,
  output: AttemptOutcome,
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  errors: [ExternalStoreError],
});

export const faultL2FinalizeRetryable = defineTask({
  name: "fault_l2_finalize_retryable",
  input: L2L5Input,
  output: AttemptOutcome,
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  errors: [ExternalStoreError],
  retry: L2L5_RETRY,
});

export const faultL5Zombie = defineTask({
  name: "fault_l5_zombie",
  input: L2L5Input,
  output: AttemptOutcome,
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  errors: [ExternalStoreError],
  retry: L2L5_RETRY,
});

export const faultL5ZombieDefaultPolicy = defineTask({
  name: "fault_l5_zombie_default_policy",
  input: L2L5Input,
  output: AttemptOutcome,
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  errors: [ExternalStoreError],
});

export const faultL5ZombieSharedAsync = defineTask({
  name: "fault_l5_zombie_shared_async",
  input: L2L5Input,
  output: AttemptOutcome,
  execution: "SHARED_ASYNC",
  timeout: Duration.milliseconds(L5_SHARED_TIMEOUT_MS),
  errors: [ExternalStoreError],
  retry: L2L5_RETRY,
});

export const faultL47SendInEcho = defineTask({
  name: "fault_l47_send_in_echo",
  input: EchoInput,
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
});

export const faultL48SendInEcho = defineTask({
  name: "fault_l48_send_in_echo",
  input: EchoInput,
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
});

export const faultL48RerunSource = defineTask({
  name: "fault_l48_rerun_source",
  input: L48RerunSourceInput,
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  errors: [L48SeedFailure, ExternalStoreError],
});

// ---------------------------------------------------------------------------
// Task bodies
// ---------------------------------------------------------------------------

const healthcheckBody = implement(faultHealthcheck, async (): Promise<TaskResult<string>> => ok("ok"));

const echoBody = implement(faultEcho, async (_attempt, input): Promise<TaskResult<string>> => ok(input.label));

type AttemptOutcomeValue = h.infer<typeof AttemptOutcome>;

async function runL2Body(
  attempt: Attempt,
  input: h.infer<typeof L2L5Input>,
): Promise<AttemptOutcomeValue> {
  const taskId = taskRunIdToUuid(attempt.runId);
  const token = attempt.fencingToken;
  const attemptNumber = attempt.number;

  await acquireExternalFence(taskId, attemptNumber, token);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attemptNumber}_ready.json`, {
    task_id: taskId,
    attempt: attemptNumber,
    fencing_token: token,
    pid: process.pid,
    ppid: process.ppid,
    ts_wall: Date.now() / 1000,
  });

  if (attemptNumber === 1) {
    await waitForGate(input.run_id, `${input.case_id}_go_1`, input.hold_timeout_s);
  }

  const committed = await commitExternalFenced(taskId, attemptNumber, token, input.case_id);
  await recordUnfencedWrite(taskId, attemptNumber, input.case_id, `l2_attempt_${attemptNumber}`);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attemptNumber}_returning.json`, {
    task_id: taskId,
    attempt: attemptNumber,
    fencing_token: token,
    fenced_committed: committed,
    pid: process.pid,
    ts_wall: Date.now() / 1000,
  });

  return {
    task_id: taskId,
    attempt: attemptNumber,
    fencing_token: token,
    fenced_committed: committed,
    case_id: input.case_id,
  };
}

async function runL5Body(
  attempt: Attempt,
  input: h.infer<typeof L2L5Input>,
  modeTag: "ISOLATED" | "SHARED_ASYNC",
): Promise<AttemptOutcomeValue> {
  const taskId = taskRunIdToUuid(attempt.runId);
  const token = attempt.fencingToken;
  const attemptNumber = attempt.number;

  await acquireExternalFence(taskId, attemptNumber, token);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attemptNumber}_entered.json`, {
    task_id: taskId,
    case_id: input.case_id,
    attempt: attemptNumber,
    fencing_token: token,
    pid: process.pid,
    ppid: process.ppid,
    is_main_thread: true,
    thread_id: threadId,
    mode_tag: modeTag,
    host: os.hostname(),
    ts_wall: Date.now() / 1000,
  });

  await waitForGate(input.run_id, `${input.case_id}_go_attempt_${attemptNumber}`, input.hold_timeout_s);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attemptNumber}_resumed.json`, {
    task_id: taskId,
    case_id: input.case_id,
    attempt: attemptNumber,
    fencing_token: token,
    pid: process.pid,
    ts_wall: Date.now() / 1000,
  });

  const l5Case = `l5:${input.case_id}`;
  const committed = await commitExternalFenced(taskId, attemptNumber, token, l5Case);
  await recordUnfencedWrite(taskId, attemptNumber, l5Case, `zombie_attempt_${attemptNumber}`);

  writeMarker(input.run_id, `${input.case_id}_attempt_${attemptNumber}_finished.json`, {
    task_id: taskId,
    case_id: input.case_id,
    attempt: attemptNumber,
    fencing_token: token,
    fenced_committed: committed,
    pid: process.pid,
    ts_wall: Date.now() / 1000,
  });

  return {
    task_id: taskId,
    attempt: attemptNumber,
    fencing_token: token,
    fenced_committed: committed,
    case_id: input.case_id,
  };
}

function l48Errors(error: unknown): ExternalStoreError | L48SeedFailure | null {
  return error instanceof Error ? null : null;
}

const l3StartProbeBody = implement(
  faultL3StartProbe,
  async (attempt, input): Promise<TaskResult<string, ExternalStoreError>> => {
    try {
      const taskId = taskRunIdToUuid(attempt.runId);
      appendMarkerJsonl(input.run_id, `body_${taskId}.jsonl`, {
        task_id: taskId,
        label: input.label,
        attempt: attempt.number,
        fencing_token: attempt.fencingToken,
        pid: process.pid,
        ppid: process.ppid,
        ts_wall: Date.now() / 1000,
      });
      if (input.sleep_ms > 0) {
        await new Promise((resolve) => setTimeout(resolve, input.sleep_ms));
      }
      return ok(input.label);
    } catch (cause) {
      return err(ExternalStoreError({ message: errorMessage(cause) }));
    }
  },
);

function isolatedBody(definition: typeof faultL2FinalizeOnce) {
  return implement(definition, async (attempt, input): Promise<TaskResult<AttemptOutcomeValue, ExternalStoreError>> => {
    try {
      return ok(await runL2Body(attempt, input));
    } catch (cause) {
      return err(ExternalStoreError({ message: errorMessage(cause) }));
    }
  });
}

const l2FinalizeOnceBody = isolatedBody(faultL2FinalizeOnce);
const l2FinalizeRetryableBody = isolatedBody(faultL2FinalizeRetryable);

function l5IsolatedBody(definition: typeof faultL5Zombie) {
  return implement(definition, async (attempt, input): Promise<TaskResult<AttemptOutcomeValue, ExternalStoreError>> => {
    try {
      return ok(await runL5Body(attempt, input, "ISOLATED"));
    } catch (cause) {
      return err(ExternalStoreError({ message: errorMessage(cause) }));
    }
  });
}

const l5ZombieBody = l5IsolatedBody(faultL5Zombie);
const l5ZombieDefaultPolicyBody = l5IsolatedBody(faultL5ZombieDefaultPolicy);

const l5ZombieSharedAsyncBody = implement(
  faultL5ZombieSharedAsync,
  async (attempt, input): Promise<TaskResult<AttemptOutcomeValue, ExternalStoreError>> => {
    try {
      return ok(await runL5Body(attempt, input, "SHARED_ASYNC"));
    } catch (cause) {
      return err(ExternalStoreError({ message: errorMessage(cause) }));
    }
  },
);

const l47SendInEchoBody = implement(
  faultL47SendInEcho,
  async (_attempt, input): Promise<TaskResult<string>> => ok(`l47_ok:${input.label}`),
);

const l48SendInEchoBody = implement(
  faultL48SendInEcho,
  async (_attempt, input): Promise<TaskResult<string>> => ok(`l48_send_in_ok:${input.label}`),
);

const l48RerunSourceBody = implement(
  faultL48RerunSource,
  async (_attempt, input): Promise<TaskResult<string, L48SeedFailure | ExternalStoreError>> => {
    const dir = path.join(sharedDir(), input.run_id);
    try {
      fs.mkdirSync(dir, { recursive: true });
    } catch (cause) {
      return err(ExternalStoreError({ message: errorMessage(cause) }));
    }
    const marker = path.join(dir, `${input.case_id}_failed_once.marker`);
    try {
      const fd = fs.openSync(marker, "wx", 0o644);
      try {
        fs.writeSync(fd, input.label);
      } finally {
        fs.closeSync(fd);
      }
      return err(L48SeedFailure({ message: `seed failure for ${input.label}` }));
    } catch (cause) {
      const errCode = (cause as NodeJS.ErrnoException | null)?.code;
      if (errCode === "EEXIST") {
        return ok(`l48_rerun_ok:${input.label}`);
      }
      return err(ExternalStoreError({ message: errorMessage(cause) }));
    }
  },
);

export const DEFINITIONS = Definitions({
  tasks: [
    healthcheckBody,
    echoBody,
    l3StartProbeBody,
    l2FinalizeOnceBody,
    l2FinalizeRetryableBody,
    l5ZombieBody,
    l5ZombieDefaultPolicyBody,
    l5ZombieSharedAsyncBody,
    l47SendInEchoBody,
    l48SendInEchoBody,
    l48RerunSourceBody,
  ],
});

export type FaultWorkerProfile = "fault-worker" | "fault-reaper";

export function buildApp(
  dbUrlOverride?: string,
  workerProfile?: FaultWorkerProfile,
): BuiltApp {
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
  const poolerSessionUrl =
    resolvedSessionUrl.length > 0 && resolvedSessionUrl !== resolvedDbUrl ? resolvedSessionUrl : undefined;

  const poolTimeoutSeconds = resolvePoolTimeoutOverride(isDefaultBounds);
  const metricsRaw = process.env["FAULT_METRICS_PORT"]?.trim();
  const metricsPort = metricsRaw && metricsRaw.length > 0 ? Number(metricsRaw) : undefined;

  let worker: {
    readonly name: string;
    readonly isolated: { readonly count: number };
    readonly sharedAsync: {
      readonly count: number;
      readonly seatsPerProcess: number;
      readonly maxDrainTime: Duration;
    };
    readonly claimLease?: Duration | undefined;
    readonly beatInterval: Duration;
    readonly selfStopAfter: Duration;
    readonly livenessMargin: Duration;
    readonly shutdownWaitLimit: Duration;
  } | undefined;

  if (workerProfile !== undefined) {
    const reaper = workerProfile === "fault-reaper";
    const drainTimeout = isDefaultBounds ? Duration.seconds(300) : Duration.seconds(10);
    worker = {
      name: workerProfile,
      isolated: { count: reaper ? 2 : 4 },
      sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: drainTimeout },
      ...(isDefaultBounds ? {} : { claimLease: Duration.milliseconds(4_000) }),
      beatInterval: isDefaultBounds ? Duration.milliseconds(30_000) : Duration.milliseconds(1_000),
      selfStopAfter: isDefaultBounds ? Duration.milliseconds(150_000) : Duration.milliseconds(25_000),
      livenessMargin: isDefaultBounds ? Duration.milliseconds(10_000) : Duration.milliseconds(1_000),
      shutdownWaitLimit: drainTimeout,
    };
  }

  const created = Perennial.create(DEFINITIONS, {
    database: {
      url: resolvedDbUrl,
      poolSize: 5,
      ...(poolTimeoutSeconds !== undefined
        ? { acquireTimeout: Duration.seconds(poolTimeoutSeconds) }
        : {}),
      ...(poolerSessionUrl !== undefined ? { poolerSessionUrl } : {}),
    },
    ...(worker !== undefined ? { worker } : {}),
    ...(metricsPort !== undefined && Number.isInteger(metricsPort)
      ? { telemetry: { metrics: { port: metricsPort } } }
      : {}),
  });

  if (created.kind !== "OK") {
    return {
      ok: false,
      message: created.error.problems
        .map((problem) => `${problem.code} ${problem.subject.text}: ${problem.detail}`)
        .join("; "),
    };
  }
  return { ok: true, app: created.value };
}

// Type-only helper kept out of the runtime path: the compiler checks the task error union.
export type FaultRerunSourceResult = TaskResult<string, L48SeedFailure | ExternalStoreError>;
void l48Errors;
