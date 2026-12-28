// How often the sessions of a scenario database called an SQL function of Perennial.
//
// A write that Perennial refuses changes no row, so no read of the API shows that a worker sent it. PostgreSQL counts the
// calls of functions (`track_functions`), so a scenario can wait until the write ran before it asserts that nothing changed.

import { Client } from "pg";

async function withClient<T>(url: string, use: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await use(client);
  } finally {
    await client.end();
  }
}

/** From now on each new session of the scenario database counts its calls. A session that is open already does not. */
export async function countCallsOfNewSessions(url: string): Promise<void> {
  await withClient(url, async (client) => {
    await client.query(
      "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET track_functions = %L', current_database(), 'pl'); END $$",
    );
  });
}

/** The counted calls of the function `name`. A session adds its calls at its end, or after some seconds idle. */
export async function countedCalls(url: string, name: string): Promise<number> {
  return await withClient(url, async (client) => {
    const read = await client.query<{ readonly calls: string }>(
      "SELECT coalesce(sum(calls), 0)::text AS calls FROM pg_stat_user_functions WHERE schemaname = 'perennial' AND funcname = $1",
      [name],
    );

    const calls = Number(read.rows[0]?.calls);

    if (!Number.isSafeInteger(calls)) {
      throw new Error(`the count of the calls of ${name}: ${JSON.stringify(read.rows)}`);
    }

    return calls;
  });
}
