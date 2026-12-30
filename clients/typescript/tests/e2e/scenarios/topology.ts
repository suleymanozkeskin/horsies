// How the apps of a scenario reach the scenario database: directly, or through a transaction pooler.
//
// `PERENNIAL_TEST_DATABASE_URL_TRANSACTION` names a PgBouncer in transaction mode in front of the test server. When it is set,
// every app that a scenario makes with `scenarioDatabase` sends its statements through the pool and has the direct URL as its
// session URL. So a scenario proves the same behaviour behind a pooler, with no change of its own. The harness reads and
// writes the scenario database directly in both cases.
//
// `withScenario` asks the pool at the end how many transactions it carried for the scenario database: a run that went around
// the pool fails.

import { Client } from "pg";

export const TRANSACTION_POOL_VARIABLE = "PERENNIAL_TEST_DATABASE_URL_TRANSACTION";

/** The database name of the admin console of PgBouncer. */
const ADMIN_CONSOLE = "pgbouncer";

function transactionPool(): string | undefined {
  const pool = process.env[TRANSACTION_POOL_VARIABLE];

  return pool === undefined || pool === "" ? undefined : pool;
}

function withDatabase(url: string, name: string): string {
  const changed = new URL(url);

  changed.pathname = `/${name}`;

  return changed.toString();
}

function databaseName(url: string): string {
  return new URL(url).pathname.replace(/^\//, "");
}

/** The database settings of a scenario app. */
export function scenarioDatabase(directUrl: string): { readonly url: string; readonly poolerSessionUrl?: string } {
  const pool = transactionPool();

  return pool === undefined
    ? { url: directUrl }
    : { url: withDatabase(pool, databaseName(directUrl)), poolerSessionUrl: directUrl };
}

/** The URL for a connection of the application itself, which has a transaction of its own. */
export function applicationUrl(directUrl: string): string {
  return scenarioDatabase(directUrl).url;
}

/** Fails when the run has a pool and the pool carried no transaction for the scenario database. */
export async function checkThePoolWasUsed(directUrl: string): Promise<void> {
  const pool = transactionPool();

  if (pool === undefined) {
    return;
  }

  // The admin console takes the simple query protocol only, which `query` with a text and no values uses.
  const admin = new Client({ connectionString: withDatabase(pool, ADMIN_CONSOLE) });

  await admin.connect();

  try {
    const stats = await admin.query<{ readonly database: string; readonly total_xact_count: string }>("SHOW STATS");

    const carried = stats.rows
      .filter((row) => row.database === databaseName(directUrl))
      .reduce((sum, row) => sum + Number(row.total_xact_count), 0);

    if (carried === 0) {
      throw new Error("the pool carried no transaction of this scenario: its apps went around the pool");
    }
  } finally {
    await admin.end();
  }
}
