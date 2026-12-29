// The ledger of generated programs: the bodies write starts, effects and repeats; the observer reads them.

import { Client } from "pg";

export const DATABASE_URL_VARIABLE = "DATABASE_URL";
export const GATE_POLL_MS = 100;
export const GATE_BOUND_MS = 300_000;
export const DB_ROWS_TABLE = "public.e2e_db_rows";
export const DB_ROWS_SCHEMA = "CREATE TABLE IF NOT EXISTS public.e2e_db_rows (id bigserial PRIMARY KEY, key text NOT NULL)";
export const DB_ROW_INSERT = `INSERT INTO ${DB_ROWS_TABLE} (key) VALUES ($1)`;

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
    task_run_id text,
    input_digest text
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

export interface AttemptFacts {
  readonly operationKey: string;
  readonly attempt: number;
  readonly fencingToken: number;
}

export interface DetailedBodyStart {
  readonly body: string;
  readonly key: string;
  readonly operationKey: string;
  readonly attempt: number;
  readonly fencingToken: number;
  readonly pid: number;
  readonly taskRunId: string | null;
  readonly inputDigest: string | null;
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

function databaseUrl(): string {
  const url = process.env[DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    throw new Error(`ledger: ${DATABASE_URL_VARIABLE} is not set in this process`);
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

export async function waitGate(gate: string): Promise<{ readonly gate: string } | undefined> {
  const started = performance.now();

  for (;;) {
    const found = await withClient(databaseUrl(), async (client) => {
      const rows = await client.query("SELECT 1 FROM e2e_gates WHERE gate = $1", [gate]);

      return rows.rows.length > 0;
    });

    if (found) {
      return undefined;
    }

    if (performance.now() - started >= GATE_BOUND_MS) {
      return { gate };
    }

    await new Promise<void>((resolve) => setTimeout(resolve, GATE_POLL_MS));
  }
}

const START_SQL =
  "INSERT INTO e2e_body_starts (body, key, operation_key, attempt, fencing_token, pid, task_run_id, input_digest)"
  + " VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";

const START_NUMBER_SQL = "SELECT count(*) FROM e2e_body_starts WHERE body = $1 AND key = $2";

const EFFECT_SQL =
  "INSERT INTO e2e_effects (effect, key, operation_key, attempt, fencing_token) VALUES ($1, $2, $3, $4, $5)"
  + " ON CONFLICT (effect, key) DO NOTHING RETURNING effect";

const REPEAT_SQL =
  "INSERT INTO e2e_effect_repeats (effect, key, operation_key, attempt, fencing_token) VALUES ($1, $2, $3, $4, $5)";

export async function recordStart(
  body: string,
  key: string,
  facts: AttemptFacts,
  taskRunId: string | null = null,
  inputDigest: string | null = null,
): Promise<void> {
  await withClient(databaseUrl(), async (client) => {
    await client.query(START_SQL, [
      body,
      key,
      facts.operationKey,
      facts.attempt,
      facts.fencingToken,
      process.pid,
      taskRunId,
      inputDigest,
    ]);
  });
}

export async function recordCountedStart(body: string, key: string, facts: AttemptFacts): Promise<number> {
  return await withClient(databaseUrl(), async (client) => {
    await client.query(START_SQL, [
      body,
      key,
      facts.operationKey,
      facts.attempt,
      facts.fencingToken,
      process.pid,
      null,
      null,
    ]);
    const counted = await client.query(START_NUMBER_SQL, [body, key]);
    const row = counted.rows[0] as { readonly count?: unknown } | undefined;

    if (row === undefined) {
      throw new Error(`ledger: count(*) gave no row for ${body} ${key}`);
    }

    return Number(row.count);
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

export async function detailedBodyStarts(url: string): Promise<DetailedBodyStart[]> {
  return await withClient(url, async (client) => {
    const rows = await client.query(
      "SELECT body, key, operation_key, attempt, fencing_token, pid, task_run_id, input_digest"
      + " FROM e2e_body_starts ORDER BY id",
    );

    return rows.rows.map((row) => ({
      body: String(row.body),
      key: String(row.key),
      operationKey: String(row.operation_key),
      attempt: Number(row.attempt),
      fencingToken: Number(row.fencing_token),
      pid: Number(row.pid),
      taskRunId: row.task_run_id === null || row.task_run_id === undefined ? null : String(row.task_run_id),
      inputDigest: row.input_digest === null || row.input_digest === undefined ? null : String(row.input_digest),
    }));
  });
}

export async function effects(url: string): Promise<Effect[]> {
  return await withClient(url, async (client) => {
    const rows = await client.query(
      "SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effects ORDER BY effect, key",
    );

    return rows.rows.map((row) => ({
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
    const rows = await client.query("SELECT effect, key, operation_key, attempt FROM e2e_effect_repeats ORDER BY id");

    return rows.rows.map((row) => ({
      effect: String(row.effect),
      key: String(row.key),
      operationKey: String(row.operation_key),
      attempt: Number(row.attempt),
    }));
  });
}

export async function dbRowCounts(url: string): Promise<Record<string, number>> {
  return await withClient(url, async (client) => {
    const rows = await client.query(`SELECT key, count(*) FROM ${DB_ROWS_TABLE} GROUP BY key ORDER BY key`);
    const found: Record<string, number> = {};

    for (const row of rows.rows) {
      found[String(row.key)] = Number(row.count);
    }

    return found;
  });
}
