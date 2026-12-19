// The ledger of a scenario: what task bodies did, written by the bodies into the scenario database.
//
// Bodies run in worker child processes. They record each start (with the attempt, the fencing token and the pid of
// their process), apply effects under a business key, and wait at named gates that the harness opens. The harness reads
// the ledger to check the invariants and to place faults: a body that waits at a gate is inside a known step, and its
// pid is known.
//
// Tables (in the scenario database, beside the horsies schema):
// - `e2e_body_starts`: one row per body start.
// - `e2e_effects`: one row per business key; the first apply wins.
// - `e2e_effect_repeats`: every later apply of a key that already exists, with the operation key that made it.
// - `e2e_gates`: one row per opened gate.

import { performance } from "node:perf_hooks";

import { Client } from "pg";

export const DATABASE_URL_VARIABLE = "DATABASE_URL";
/** The variable that names the scenario database in a worker process (set by the harness). */

export const GATE_POLL_MS = 100;
/** Time between two reads of a gate. Short against every step time of the scenarios (seconds). */

export const GATE_BOUND_MS = 300_000;
/** The longest wait of a body at a gate. It is longer than any scenario; a body that reaches it reports an error, so a
 * harness that forgot a gate fails visibly instead of hanging. */

export const SCHEMA = `
CREATE TABLE IF NOT EXISTS e2e_body_starts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    pid integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    task_run_id text
);
CREATE TABLE IF NOT EXISTS e2e_effects (
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (effect, key)
);
CREATE TABLE IF NOT EXISTS e2e_effect_repeats (
    id bigserial PRIMARY KEY,
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS e2e_gates (
    gate text PRIMARY KEY,
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
`;

export interface BodyStart {
  readonly body: string;
  readonly key: string;
  readonly operationKey: string;
  readonly attempt: number;
  readonly fencingToken: number;
  readonly pid: number;
  readonly startedAt: Date;
  readonly taskRunId: string | null;
}

export interface Effect {
  readonly effect: string;
  readonly key: string;
  readonly operationKey: string;
  readonly attempt: number;
  readonly fencingToken: number;
}

export interface Repeat {
  readonly effect: string;
  readonly key: string;
  readonly operationKey: string;
  readonly attempt: number;
}

export interface GateTimedOut {
  readonly kind: "GATE_TIMED_OUT";
  readonly gate: string;
}

export interface GateStopped {
  readonly kind: "GATE_STOPPED";
  readonly gate: string;
}

export interface AttemptFacts {
  readonly operationKey: string;
  readonly attempt: number;
  readonly fencingToken: number;
}

function databaseUrl(): string {
  const url = process.env[DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    throw new Error(`ledger: ${DATABASE_URL_VARIABLE} is not set in this process (the harness sets it)`);
  }

  return url;
}

async function withClient<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

// --- Harness side

export async function install(url: string): Promise<void> {
  await withClient(url, async (client) => {
    await client.query(SCHEMA);
  });
}

export async function openGate(url: string, gate: string): Promise<void> {
  await withClient(url, async (client) => {
    await client.query("INSERT INTO e2e_gates (gate) VALUES ($1) ON CONFLICT DO NOTHING", [gate]);
  });
}

export async function bodyStarts(url: string, body?: string): Promise<BodyStart[]> {
  return await withClient(url, async (client) => {
    const picked = await client.query(
      "SELECT body, key, operation_key, attempt, fencing_token, pid, started_at, task_run_id FROM e2e_body_starts"
      + " WHERE $1::text IS NULL OR body = $1 ORDER BY id",
      [body ?? null],
    );

    return picked.rows.map((row) => ({
      body: String(row.body),
      key: String(row.key),
      operationKey: String(row.operation_key),
      attempt: Number(row.attempt),
      fencingToken: Number(row.fencing_token),
      pid: Number(row.pid),
      startedAt: row.started_at instanceof Date ? row.started_at : new Date(String(row.started_at)),
      taskRunId: row.task_run_id === null || row.task_run_id === undefined ? null : String(row.task_run_id),
    }));
  });
}

export async function effects(url: string): Promise<Effect[]> {
  return await withClient(url, async (client) => {
    const picked = await client.query(
      "SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effects ORDER BY effect, key",
    );

    return picked.rows.map((row) => ({
      effect: String(row.effect),
      key: String(row.key),
      operationKey: String(row.operation_key),
      attempt: Number(row.attempt),
      fencingToken: Number(row.fencing_token),
    }));
  });
}

export async function repeats(url: string): Promise<Repeat[]> {
  return await withClient(url, async (client) => {
    const picked = await client.query(
      "SELECT effect, key, operation_key, attempt FROM e2e_effect_repeats ORDER BY id",
    );

    return picked.rows.map((row) => ({
      effect: String(row.effect),
      key: String(row.key),
      operationKey: String(row.operation_key),
      attempt: Number(row.attempt),
    }));
  });
}

export async function startTimes(url: string, body: string): Promise<Map<string, Date[]>> {
  return await withClient(url, async (client) => {
    const picked = await client.query(
      "SELECT key, started_at FROM e2e_body_starts WHERE body = $1 ORDER BY id",
      [body],
    );

    const times = new Map<string, Date[]>();

    for (const row of picked.rows) {
      const key = String(row.key);
      const at = row.started_at instanceof Date ? row.started_at : new Date(String(row.started_at));
      const list = times.get(key) ?? [];

      list.push(at);
      times.set(key, list);
    }

    return times;
  });
}

export async function effectTimes(url: string, effect: string): Promise<Map<string, Date>> {
  return await withClient(url, async (client) => {
    const picked = await client.query(
      "SELECT key, applied_at FROM e2e_effects WHERE effect = $1",
      [effect],
    );

    const times = new Map<string, Date>();

    for (const row of picked.rows) {
      times.set(
        String(row.key),
        row.applied_at instanceof Date ? row.applied_at : new Date(String(row.applied_at)),
      );
    }

    return times;
  });
}

// --- Body side

const START_SQL = "INSERT INTO e2e_body_starts (body, key, operation_key, attempt, fencing_token, pid, task_run_id) VALUES ($1, $2, $3, $4, $5, $6, $7)";
const EFFECT_SQL = "INSERT INTO e2e_effects (effect, key, operation_key, attempt, fencing_token) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (effect, key) DO NOTHING RETURNING effect";
const REPEAT_SQL = "INSERT INTO e2e_effect_repeats (effect, key, operation_key, attempt, fencing_token) VALUES ($1, $2, $3, $4, $5)";

export async function recordStart(
  body: string,
  key: string,
  facts: AttemptFacts,
  options: { readonly taskRunId?: string | undefined } = {},
): Promise<void> {
  await withClient(databaseUrl(), async (client) => {
    await client.query(START_SQL, [
      body,
      key,
      facts.operationKey,
      facts.attempt,
      facts.fencingToken,
      process.pid,
      options.taskRunId ?? null,
    ]);
  });
}

export async function applyEffect(effect: string, key: string, facts: AttemptFacts): Promise<void> {
  await withClient(databaseUrl(), async (client) => {
    const first = await client.query(EFFECT_SQL, [
      effect,
      key,
      facts.operationKey,
      facts.attempt,
      facts.fencingToken,
    ]);

    if (first.rows.length === 0) {
      await client.query(REPEAT_SQL, [
        effect,
        key,
        facts.operationKey,
        facts.attempt,
        facts.fencingToken,
      ]);
    }
  });
}

export async function waitGate(gate: string): Promise<GateTimedOut | undefined> {
  const deadline = performance.now() + GATE_BOUND_MS;

  return await withClient(databaseUrl(), async (client) => {
    while (performance.now() < deadline) {
      const found = await client.query("SELECT 1 FROM e2e_gates WHERE gate = $1", [gate]);

      if (found.rows.length > 0) {
        return undefined;
      }

      await new Promise<void>((resolve) => setTimeout(resolve, GATE_POLL_MS));
    }

    return { kind: "GATE_TIMED_OUT", gate };
  });
}

export async function waitGateOrStop(
  gate: string,
  stopRequested: () => boolean,
): Promise<GateTimedOut | GateStopped | undefined> {
  const deadline = performance.now() + GATE_BOUND_MS;

  return await withClient(databaseUrl(), async (client) => {
    while (performance.now() < deadline) {
      const found = await client.query("SELECT 1 FROM e2e_gates WHERE gate = $1", [gate]);

      if (found.rows.length > 0) {
        return undefined;
      }

      if (stopRequested()) {
        return { kind: "GATE_STOPPED", gate };
      }

      await new Promise<void>((resolve) => setTimeout(resolve, GATE_POLL_MS));
    }

    return { kind: "GATE_TIMED_OUT", gate };
  });
}

function isConnectionFailure(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }

  const code = (error as { readonly code?: unknown }).code;

  const codeSaysConnection =
    typeof code === "string"
    && (
      code.startsWith("08")
      || code === "57P01"
      || code === "57P02"
      || code === "57P03"
      || code === "55000"
      || code.startsWith("ECONN")
      || code === "EPIPE"
      || code === "ETIMEDOUT"
      || code === "ENOTFOUND"
    );

  const message = error.message;

  return (
    codeSaysConnection
    || message.includes("Connection terminated")
    || message.includes("not queryable")
    || message.includes("timeout expired")
  );
}

export async function waitGateThroughOutages(gate: string): Promise<GateTimedOut | undefined> {
  const started = process.hrtime.bigint();
  const deadlineMs = GATE_BOUND_MS;
  let client: Client | undefined;

  try {
    for (;;) {
      const elapsedMs = Number(process.hrtime.bigint() - started) / 1_000_000;

      if (elapsedMs >= deadlineMs) {
        return { kind: "GATE_TIMED_OUT", gate };
      }

      try {
        if (client === undefined) {
          const next = new Client({ connectionString: databaseUrl() });

          await next.connect();
          client = next;
        }

        const found = await client.query("SELECT 1 FROM e2e_gates WHERE gate = $1", [gate]);

        if (found.rows.length > 0) {
          return undefined;
        }
      } catch (error) {
        if (!isConnectionFailure(error)) {
          throw error;
        }

        if (client !== undefined) {
          try {
            await client.end();
          } catch {
            // The connection failed already.
          }

          client = undefined;
        }
      }

      await new Promise<void>((resolve) => setTimeout(resolve, GATE_POLL_MS));
    }
  } finally {
    if (client !== undefined) {
      try {
        await client.end();
      } catch {
        // The connection failed already.
      }
    }
  }
}
