import { Client } from "pg";

const DEFAULT_ADMIN_URL = "postgresql://postgres@127.0.0.1:55433/postgres";
const DEFAULT_DB_PREFIX = "perennial_ts_";

/**
 * The `idle_in_transaction_session_timeout` of every test database, in seconds.
 *
 * The source is the smallest scenario `wakeUpTimeLimit`, 3 s in
 * `tests/e2e/scenarios/programs/long_inline.ts` (`WAKE_UP_TIME_LIMIT`); `check_live` requires the timeout strictly
 * below that limit (`IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). The server setting stays untouched;
 * each database this harness creates gets the value with `ALTER DATABASE ... SET`.
 */
export const IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS = 2;

export const IDLE_IN_TRANSACTION_SESSION_TIMEOUT = `${String(IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS)}s`;

/** The longest name of a PostgreSQL database, in bytes (NAMEDATALEN - 1). */
const LONGEST_DATABASE_NAME = 63;

/**
 * Creates `name` with the harness idle-in-transaction timeout: the ALTER DATABASE setting of that database only.
 *
 * PostgreSQL cuts a name that is too long and connects to the cut name. PgBouncer refuses such a name, so a worker behind the
 * pool never starts. A name that is too long fails here.
 */
export async function createTestDatabase(admin: Client, name: string): Promise<void> {
  if (Buffer.byteLength(name) > LONGEST_DATABASE_NAME) {
    throw new Error(
      `the test database name ${name} has more than ${String(LONGEST_DATABASE_NAME)} bytes: set a shorter PERENNIAL_TEST_DATABASE_PREFIX`,
    );
  }

  await admin.query(`CREATE DATABASE "${name}"`);
  await admin.query(
    `ALTER DATABASE "${name}" SET idle_in_transaction_session_timeout = '${IDLE_IN_TRANSACTION_SESSION_TIMEOUT}'`,
  );
}

export function adminDatabaseUrl(): string {
  return process.env["PERENNIAL_TEST_DATABASE_URL"] ?? DEFAULT_ADMIN_URL;
}

export function testDatabasePrefix(): string {
  return process.env["PERENNIAL_TEST_DATABASE_PREFIX"] ?? DEFAULT_DB_PREFIX;
}

/**
 * Create an isolated temporary PostgreSQL database with prefix `PERENNIAL_TEST_DATABASE_PREFIX`
 * (default `perennial_ts_`), run `fn(dbUrl)`, and unconditionally drop the database in `finally`.
 */
export async function withTempDatabase<T>(label: string, fn: (dbUrl: string, dbName: string) => Promise<T>): Promise<T> {
  const adminUrl = adminDatabaseUrl();
  const prefix = testDatabasePrefix();
  const safeLabel = label.replace(/[^a-z0-9_]/gi, "_").toLowerCase().slice(0, 24);
  const rand = Math.floor(Math.random() * 1_000_000);
  const dbName = `${prefix}${safeLabel}_${Date.now()}_${rand}`;

  const admin = new Client({ connectionString: adminUrl });

  await admin.connect();
  await createTestDatabase(admin, dbName);

  const parsed = new URL(adminUrl);

  parsed.pathname = `/${dbName}`;

  const dbUrl = parsed.toString();

  try {
    return await fn(dbUrl, dbName);
  } finally {
    try {
      await admin.query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
        [dbName],
      );
      await admin.query(`DROP DATABASE IF EXISTS "${dbName}"`);
    } finally {
      await admin.end();
    }
  }
}
