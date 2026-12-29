// Captures one TypeScript scenario's ledger and engine reads for the history checker.
//
// The capture runs only when PERENNIAL_HISTORY_CAPTURE names an output file. It writes one JSON line per scenario with the
// ledger rows in the TypeScript ledger's camelCase shape and the engine's own history, steps, attempts, wait and state
// reads. adapter_ts.py turns that line into the shared history form.

import { appendFileSync, mkdirSync } from "node:fs";
import path from "node:path";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";

import { makeTaskRunIdFromWire, makeWorkflowRunIdFromWire } from "../../../perennial/src/engine/ids.ts";
import * as invariants from "./invariants.ts";

export const CAPTURE_ENV = "PERENNIAL_HISTORY_CAPTURE";

const ZERO_WAIT = H.Duration.microseconds(0);
let captureSequence = 0;

function jsonSafe(_key: string, value: unknown): unknown {
  if (value instanceof Date) {
    return value.toISOString();
  }

  if (typeof value === "bigint") {
    return value.toString();
  }

  if (value !== null && typeof value === "object" && typeof (value as { readonly toText?: unknown }).toText === "function") {
    return (value as { toText(): string }).toText();
  }

  if (typeof value === "function") {
    return undefined;
  }

  return value;
}

function reasonCodeOf(outcome: unknown): string | null {
  if (typeof outcome !== "object" || outcome === null) {
    return null;
  }

  const record = outcome as { readonly reason?: unknown; readonly code?: unknown; readonly kind?: unknown };
  const reason = record.reason;

  if (typeof reason === "object" && reason !== null) {
    const inner = reason as { readonly code?: unknown; readonly kind?: unknown };

    if (typeof inner.code === "string") {
      return inner.code;
    }

    if (typeof inner.kind === "string") {
      return inner.kind;
    }
  }

  if (typeof record.code === "string") {
    return record.code;
  }

  if (typeof record.kind === "string") {
    return record.kind;
  }

  return null;
}

function waitJson(outcome: unknown): Record<string, unknown> {
  const kind = typeof outcome === "object" && outcome !== null ? (outcome as { readonly kind?: unknown }).kind : undefined;

  if (kind === "STILL_OPEN") {
    return { ended: false, end: null, outcome_class: "StillOpen", reason_code: null };
  }

  if (kind === "NOT_READ") {
    return { ended: false, end: null, outcome_class: "NotRead", reason_code: reasonCodeOf(outcome) };
  }

  if (kind === "COMPLETED") {
    return { ended: true, end: "COMPLETED", outcome_class: "Completed", reason_code: null };
  }

  if (kind === "NOT_COMPLETED") {
    const reason = (outcome as { readonly reason?: { readonly kind?: unknown } }).reason;
    const reasonKind = typeof reason?.kind === "string" ? reason.kind : "";

    const end = reasonKind === "CANCELLED"
      ? "CANCELLED"
      : reasonKind === "DEADLINE_PASSED"
        ? "DEADLINE_PASSED"
        : "FAILED";

    return { ended: true, end, outcome_class: "NotCompleted", reason_code: reasonCodeOf(outcome) };
  }

  return {
    ended: true,
    end: "FAILED",
    outcome_class: typeof kind === "string" ? kind : "Failed",
    reason_code: reasonCodeOf(outcome),
  };
}

function stateJson(outcome: unknown): Record<string, unknown> | null {
  if (typeof outcome !== "object" || outcome === null) {
    return null;
  }

  const wrapper = outcome as {
    readonly kind?: unknown;
    readonly value?: { readonly state?: { readonly kind?: unknown; readonly end?: unknown; readonly code?: unknown } };
  };

  if (wrapper.kind !== "FOUND" || wrapper.value?.state === undefined) {
    return null;
  }

  const state = wrapper.value.state;

  if (state.kind === "ENDED") {
    return { ended: true, end: state.end, state: "ENDED" };
  }

  const code = typeof state.code === "string" ? state.code : state.kind;

  return { ended: false, end: null, state: typeof code === "string" ? code : "UNKNOWN" };
}

interface LedgerCapture {
  readonly starts: readonly Record<string, unknown>[];
  readonly effects: readonly Record<string, unknown>[];
  readonly repeats: readonly Record<string, unknown>[];
  readonly refusals: readonly Record<string, unknown>[];
  readonly fences: readonly Record<string, unknown>[];
}

async function readLedger(url: string): Promise<LedgerCapture> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const starts = await client.query(
      "SELECT id, body, key, operation_key, attempt, fencing_token, pid, task_run_id FROM e2e_body_starts ORDER BY id",
    );

    const effects = await client.query(
      "SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effects ORDER BY effect, key",
    );

    const repeats = await client.query(
      "SELECT id, effect, key, operation_key, attempt, fencing_token FROM e2e_effect_repeats ORDER BY id",
    );

    const refusals = await client.query(
      "SELECT id, effect, key, operation_key, attempt, fencing_token FROM e2e_effect_refusals ORDER BY id",
    );

    const fences = await client.query("SELECT operation_key, fence FROM e2e_effect_fences ORDER BY operation_key");

    return {
      starts: starts.rows.map((row) => ({
        id: Number(row.id),
        body: String(row.body),
        key: String(row.key),
        operationKey: String(row.operation_key),
        attempt: Number(row.attempt),
        fencingToken: Number(row.fencing_token),
        pid: Number(row.pid),
        taskRunId: row.task_run_id === null || row.task_run_id === undefined ? null : String(row.task_run_id),
      })),
      effects: effects.rows.map((row) => ({
        effect: String(row.effect),
        key: String(row.key),
        operationKey: String(row.operation_key),
        attempt: Number(row.attempt),
        fencingToken: Number(row.fencing_token),
      })),
      repeats: repeats.rows.map((row) => ({
        id: Number(row.id),
        effect: String(row.effect),
        key: String(row.key),
        operationKey: String(row.operation_key),
        attempt: Number(row.attempt),
        fencingToken: Number(row.fencing_token),
      })),
      refusals: refusals.rows.map((row) => ({
        id: Number(row.id),
        effect: String(row.effect),
        key: String(row.key),
        operationKey: String(row.operation_key),
        attempt: Number(row.attempt),
        fencingToken: Number(row.fencing_token),
      })),
      fences: fences.rows.map((row) => ({
        operationKey: String(row.operation_key),
        fence: Number(row.fence),
      })),
    };
  } finally {
    await client.end();
  }
}

async function readRuns(url: string): Promise<{
  readonly workflowRuns: Record<string, unknown>;
  readonly taskRuns: Record<string, unknown>;
}> {
  const admin = new Client({ connectionString: url });

  await admin.connect();

  let workflowIds: readonly string[] = [];
  let taskIds: readonly string[] = [];

  try {
    const schema = await admin.query("SELECT to_regclass('perennial.perennial_workflow_runs') IS NOT NULL AS stands");

    // A test that deploys nothing leaves a database with no Perennial tables, so there are no runs to read.
    if (schema.rows[0]?.stands !== true) {
      return { workflowRuns: {}, taskRuns: {} };
    }

    const workflowRows = await admin.query("SELECT id::text AS id, form FROM perennial.perennial_workflow_runs ORDER BY id");
    const taskRows = await admin.query("SELECT id::text AS id FROM perennial.perennial_task_runs ORDER BY id");

    workflowIds = workflowRows.rows.map((row) => String(row.id));
    taskIds = taskRows.rows.map((row) => String(row.id));
  } finally {
    await admin.end();
  }

  const definitions = H.Definitions({});
  const created = H.Perennial.create(definitions, { database: { url } });

  if (created.kind !== "OK") {
    throw new Error(`history capture: Perennial.create refused: ${JSON.stringify(created)}`);
  }

  const app = created.value;
  const workflowRuns: Record<string, unknown> = {};
  const taskRuns: Record<string, unknown> = {};

  try {
    for (const idText of workflowIds) {
      const workflowId = makeWorkflowRunIdFromWire(idText);
      const found = await app.workflowRun(workflowId);

      if (found.kind !== "FOUND") {
        continue;
      }

      const ref = found.value;
      const form = ref.form === "GRAPH" ? "graph" : "durable";
      const history = await invariants.history(app, ref);
      const steps = await invariants.steps(app, ref);
      const waited = await invariants.waitWorkflow(app, ref, ZERO_WAIT);
      const state = await app.state(ref);

      workflowRuns[workflowId.toText()] = {
        form,
        history: history.map((entry) => entry.event),
        steps,
        wait: waitJson(waited),
        state: stateJson(state),
      };
    }

    for (const idText of taskIds) {
      const taskId = makeTaskRunIdFromWire(idText);
      const ref = H.TaskRunRef.ofId(taskId);
      const attempts = await app.attempts(ref);

      if (attempts.kind !== "FOUND") {
        continue;
      }

      const waited = await invariants.waitWorkflow(app, ref, ZERO_WAIT);
      const state = await app.state(ref);

      taskRuns[taskId.toText()] = {
        attempts: attempts.value,
        wait: waitJson(waited),
        state: stateJson(state),
      };
    }
  } finally {
    await app.close();
  }

  return { workflowRuns, taskRuns };
}

export async function captureHistory(url: string, label: string): Promise<void> {
  const target = process.env[CAPTURE_ENV];

  if (target === undefined || target.length === 0) {
    return;
  }

  const ledger = await readLedger(url);
  const { workflowRuns, taskRuns } = await readRuns(url);
  captureSequence += 1;

  const capture = {
    schema: 1,
    client: "typescript",
    scenario: `${label}#${String(captureSequence)}`,
    ledger,
    workflow_runs: workflowRuns,
    task_runs: taskRuns,
  };

  const targetPath = path.resolve(target);

  mkdirSync(path.dirname(targetPath), { recursive: true });
  appendFileSync(targetPath, `${JSON.stringify(capture, jsonSafe)}\n`, "utf8");
}
