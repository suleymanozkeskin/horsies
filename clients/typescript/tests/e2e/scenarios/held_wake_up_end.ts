// A hold on the end of a wake-up: a test transaction locks a row that the end needs, so the end stands still before it
// writes.
//
// `perennial_release_wake_up` (core/store/baseline/0005_workflow_functions.sql) ends a wake-up that did not end its run. It locks
// the row of the run, then takes the lock of the run, then locks the queue entry of the wake-up. The end of a task run
// that is a step takes the lock of the run as a shared lock before it writes. So the row that a test holds decides the
// order of a step end and the end of the wake-up:
//
// - `WAKE_UP_ENTRY`: the end of the wake-up has the lock of the run, and a step end waits for it.
// - `RUN`: the end of the wake-up waits before the lock of the run, and a step end commits.
//
// `waitingStatement` names the end of the wake-up by the function that its statement calls. `waitingStepEnd` names the end
// of a step by the lock that it asks for: the statement that takes this lock has no text of its own, because the pass over
// passed deadlines sends the same one (core/store/src/broker/terminalization.rs and expiry_and_orphans.rs). Nothing here changes
// a row.

import assert from "node:assert/strict";

import { Client } from "pg";

import type * as H from "../../../perennial/src/index.ts";
import { workflowRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as harness from "./harness.ts";
import type { AnyWorkflowRunRef } from "./invariants.ts";

/** The SQL function that ends a wake-up whose run goes on. */
export const WAKE_UP_END = "perennial_release_wake_up";

/** The state of a queue entry that a worker holds (`perennial_wake_up_queue.state` in core/store/baseline/0001_schema.sql). */
const ENTRY_CLAIMED = 2;

/** The row that the test transaction locks. */
export type HeldRow = "WAKE_UP_ENTRY" | "RUN";

/** An open test transaction that holds one row of a run. */
export interface Hold {
  readonly row: HeldRow;
  readonly backendPid: number;
  /** The claim generation of the wake-up that has the queue entry during the hold. */
  readonly generation: number;
}

function lockStatement(row: HeldRow): string {
  switch (row) {
    case "WAKE_UP_ENTRY":
      return "SELECT 1 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE";
    case "RUN":
      // The weakest row lock that a `FOR UPDATE` waits for: a plain read and an update of the row go on.
      return "SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = $1 FOR KEY SHARE";
  }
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

/** Runs `body` while a test transaction holds `row` of `run`; gives the hold. A run whose queue entry no wake-up has
 * fails: the end that the test wants to hold has committed already. */
export async function holding(
  url: string,
  run: AnyWorkflowRunRef,
  row: HeldRow,
  body: (hold: Hold) => Promise<void>,
): Promise<Hold> {
  const runUuid = workflowRunIdToUuid(run.id);

  return await withClient(url, async (client) => {
    await client.query("BEGIN");
    // The scenario database ends a session that idles in a transaction (tests/support/pg.ts); this one does so on purpose.
    await client.query("SET LOCAL idle_in_transaction_session_timeout = '0'");
    await client.query(lockStatement(row), [runUuid]);

    const entry = await client.query(
      "SELECT claim_generation::text AS generation, pg_backend_pid() AS pid FROM perennial.perennial_wake_up_queue"
      + " WHERE workflow_run_id = $1 AND state = $2",
      [runUuid, ENTRY_CLAIMED],
    );

    assert.equal(
      entry.rows.length,
      1,
      `${run.id.toText()}: no wake-up has the queue entry, so there is no end of a wake-up to hold`,
    );
    const hold: Hold = { row, backendPid: Number(entry.rows[0].pid), generation: Number(entry.rows[0].generation) };

    await body(hold);
    await client.query("COMMIT");

    return hold;
  });
}

/** The backends whose statement calls the SQL function `sqlFunction` and waits for the backend `behind` alone. */
export async function statementsWaiting(url: string, sqlFunction: string, behind: number): Promise<number[]> {
  return await withClient(url, async (client) => {
    const found = await client.query(
      "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND state = 'active'"
      + " AND wait_event_type = 'Lock' AND position($1 IN query) > 0 AND pg_blocking_pids(pid) = ARRAY[$2::integer]"
      + " ORDER BY pid",
      [sqlFunction, behind],
    );

    return found.rows.map((row) => Number(row.pid));
  });
}

/** Waits until one statement that calls `sqlFunction` waits for the backend `behind`; gives its backend. */
export async function waitingStatement(
  url: string,
  sqlFunction: string,
  options: { readonly behind: number; readonly bound: H.Duration },
): Promise<number> {
  return await harness.waitUntil(
    async () => {
      const waiting = await statementsWaiting(url, sqlFunction, options.behind);

      assert.ok(
        waiting.length <= 1,
        `${String(waiting.length)} statements of ${sqlFunction} wait for backend ${String(options.behind)}`,
      );

      return waiting[0];
    },
    { bound: options.bound, what: `a statement of ${sqlFunction} that waits for backend ${String(options.behind)}` },
  );
}

/** The backends that ask, as a shared lock, for the advisory lock of the backend `behind`, and wait for that backend
 * alone. */
export async function stepEndsWaiting(url: string, behind: number): Promise<number[]> {
  return await withClient(url, async (client) => {
    const found = await client.query(
      "SELECT asked.pid FROM pg_locks had JOIN pg_locks asked USING (locktype, database, classid, objid, objsubid)"
      + " WHERE had.pid = $1::integer AND had.locktype = 'advisory' AND had.mode = 'ExclusiveLock' AND had.granted"
      + " AND asked.mode = 'ShareLock' AND NOT asked.granted"
      + " AND pg_blocking_pids(asked.pid) = ARRAY[$1::integer] ORDER BY asked.pid",
      [behind],
    );

    return found.rows.map((row) => Number(row.pid));
  });
}

/** Waits until the end of a step stands at the lock of its run, which the wake-up end of the backend `behind` has; gives
 * its backend.
 *
 * The end of a wake-up takes one advisory lock, the lock of its run. Signals, and the pass over passed deadlines, ask for
 * it as a shared lock too; so the caller sends no signal meanwhile, and no task run of the run has a deadline. */
export async function waitingStepEnd(
  url: string,
  options: { readonly behind: number; readonly bound: H.Duration },
): Promise<number> {
  return await harness.waitUntil(
    async () => {
      const waiting = await stepEndsWaiting(url, options.behind);

      assert.ok(
        waiting.length <= 1,
        `${String(waiting.length)} backends ask for the lock of backend ${String(options.behind)}`,
      );

      return waiting[0];
    },
    { bound: options.bound, what: `a step end at the lock of the run that backend ${String(options.behind)} has` },
  );
}
