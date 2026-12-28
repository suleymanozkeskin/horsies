// A database session of a live worker that the server ends inside one statement.
//
// `whileWritesWait` holds the writes of one table, so the statement of the worker that writes it waits.
// `endWaitingSession` finds the session of that statement by its text and ends it at the server. The loss lands inside
// that statement: PostgreSQL rolls its transaction back, and the worker sees a lost connection.

import assert from "node:assert/strict";

import { Client } from "pg";

import * as harness from "./harness.ts";

async function withClient<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

/** Run `body` while each write of `perennial.<table>` waits. `body` gets the backend pid that the writers wait for; the
 * lock goes when `body` ends. */
export async function whileWritesWait(
  url: string,
  table: string,
  body: (holderPid: number) => Promise<void>,
): Promise<void> {
  await withClient(url, async (client) => {
    await client.query("BEGIN");
    // The scenario database ends a session that idles in a transaction; this session does so on purpose.
    await client.query("SET LOCAL idle_in_transaction_session_timeout = '0'");
    await client.query(`LOCK TABLE perennial.${client.escapeIdentifier(table)} IN SHARE MODE`);
    const picked = await client.query("SELECT pg_backend_pid() AS pid");

    await body(Number((picked.rows[0] as { readonly pid: number }).pid));
    await client.query("COMMIT");
  });
}

/** Wait until a session waits for a lock of the backend `behind` in a statement whose text holds `statement`. End that
 * session. */
export async function endWaitingSession(
  url: string,
  options: { readonly statement: string; readonly behind: number },
): Promise<void> {
  const waiting = await harness.waitUntil(
    async () =>
      await withClient(url, async (client) => {
        const picked = await client.query(
          "SELECT pid FROM pg_stat_activity WHERE position($1 IN query) > 0 AND $2 = ANY(pg_blocking_pids(pid))",
          [options.statement, options.behind],
        );

        const row = picked.rows[0] as { readonly pid: number } | undefined;

        return row === undefined ? undefined : Number(row.pid);
      }),
    { bound: harness.STEP_BOUND, what: `a session that waits in a statement with ${options.statement}` },
  );

  await endSession(url, waiting);
}

/** End the session `backendPid` at the server, and wait until it is gone. */
export async function endSession(url: string, backendPid: number): Promise<void> {
  await withClient(url, async (client) => {
    const picked = await client.query("SELECT pg_terminate_backend($1) AS ended", [backendPid]);
    const answer = picked.rows[0] as { readonly ended: boolean } | undefined;

    assert.equal(answer?.ended, true, `the session ${String(backendPid)} had ended before`);
  });
  await harness.waitUntil(
    async () =>
      await withClient(url, async (client) => {
        const picked = await client.query("SELECT 1 FROM pg_stat_activity WHERE pid = $1", [backendPid]);

        return picked.rows.length === 0 ? true : undefined;
      }),
    { bound: harness.STEP_BOUND, what: `the end of the session ${String(backendPid)}` },
  );
}
