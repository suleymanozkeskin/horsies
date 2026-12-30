// The queue entry of a task run that waits for a claim, read from the Perennial tables of the scenario database.

import assert from "node:assert/strict";

import { Client } from "pg";

import { taskRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import type { AnyTaskRunRef } from "./invariants.ts";
import type { Micros } from "./time.ts";

/** The state of a queue entry that waits for a claim (`perennial_attempt_queue.state` in core/store/baseline/0001_schema.sql). */
const WAITING = 1;

/** The due time of the queue entry of `run` while its attempt `attempt` waits for a claim; `undefined` while it does not
 * wait. */
export async function waitingSince(url: string, run: AnyTaskRunRef, attempt: number): Promise<Micros | undefined> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const found = await client.query(
      "SELECT ((EXTRACT(EPOCH FROM due_at) * 1000000)::bigint)::text AS due_micros FROM perennial.perennial_attempt_queue"
      + " WHERE task_run_id = $1 AND attempt = $2 AND state = $3",
      [taskRunIdToUuid(run.id), attempt, WAITING],
    );

    return found.rows.length === 0 ? undefined : Number(found.rows[0].due_micros);
  } finally {
    await client.end();
  }
}

/** The due time of the queue entry of `run`, whose attempt `attempt` waits for a claim. A run that does not wait fails. */
export async function waitingDueAt(url: string, run: AnyTaskRunRef, attempt = 1): Promise<Micros> {
  const dueAt = await waitingSince(url, run, attempt);

  if (dueAt === undefined) {
    assert.fail(`attempt ${String(attempt)} of ${run.id.toText()} does not wait for a claim`);
  }

  return dueAt;
}
