import { Client } from "pg";

const DEFAULT_ADMIN_URL = "postgresql://postgres@127.0.0.1:55433/postgres";
const DEFAULT_DB_PREFIX = "horsies_ts_";

export function adminDatabaseUrl(): string {
  return process.env["HORSIES_TEST_DATABASE_URL"] ?? DEFAULT_ADMIN_URL;
}

export function testDatabasePrefix(): string {
  return process.env["HORSIES_TEST_DATABASE_PREFIX"] ?? DEFAULT_DB_PREFIX;
}

/**
 * Create an isolated temporary PostgreSQL database with prefix `HORSIES_TEST_DATABASE_PREFIX`
 * (default `horsies_ts_`), run `fn(dbUrl)`, and unconditionally drop the database in `finally`.
 */
export async function withTempDatabase<T>(label: string, fn: (dbUrl: string, dbName: string) => Promise<T>): Promise<T> {
  const adminUrl = adminDatabaseUrl();
  const prefix = testDatabasePrefix();
  const safeLabel = label.replace(/[^a-z0-9_]/gi, "_").toLowerCase().slice(0, 24);
  const rand = Math.floor(Math.random() * 1_000_000);
  const dbName = `${prefix}${safeLabel}_${Date.now()}_${rand}`;

  const admin = new Client({ connectionString: adminUrl });

  await admin.connect();
  await admin.query(`CREATE DATABASE "${dbName}"`);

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
