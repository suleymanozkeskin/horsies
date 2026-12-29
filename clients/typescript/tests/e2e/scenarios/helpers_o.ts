// Shared pieces of the caller transaction, app database and composition tests: the narrowing of an answer by its kind,
// one statement on a fresh connection, and how the start of a worker was decided.

import assert from "node:assert/strict";

import { Client, type QueryResultRow } from "pg";

import * as harness from "./harness.ts";

/** `outcome` narrowed to the kind `kind`; another kind fails with `subject` and the outcome. */
export function ofKind<O extends { readonly kind: string }, K extends O["kind"]>(
  outcome: O,
  kind: K,
  subject: string,
): Extract<O, { readonly kind: K }> {
  if (outcome.kind !== kind) {
    assert.fail(`${subject}: ${JSON.stringify(outcome)}`);
  }

  return outcome as Extract<O, { readonly kind: K }>;
}

/** The rows of one statement on a connection of its own. `R` states the columns that the statement selects. */
export async function rowsOf<R extends QueryResultRow>(
  url: string,
  sql: string,
  values: readonly unknown[] = [],
): Promise<R[]> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const found = await client.query<R>(sql, [...values]);

    return found.rows;
  } finally {
    await client.end();
  }
}

/** How the start of a worker that must refuse was decided: its exit code, or `STILL_RUNS` when the process runs after
 * `WORKER_BOOT_BOUND`. `ops.health()` does not decide it: a worker is listed live for a moment before it refuses. */
export async function exitCodeOfStart(worker: harness.WorkerProcess): Promise<number | "STILL_RUNS"> {
  const deadline = harness.monotonicMs() + harness.WORKER_BOOT_BOUND_MS;

  while (worker.alive()) {
    if (harness.monotonicMs() >= deadline) {
      return "STILL_RUNS";
    }

    await harness.sleepMs(harness.POLL_MS);
  }

  return await worker.waitForExit();
}
