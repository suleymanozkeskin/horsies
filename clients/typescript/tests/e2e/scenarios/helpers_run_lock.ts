// The lock of a workflow run, held by the test.
//
// Every change of a run takes one lock of the run. While the test holds it, a call or a wake-up that needs it stands at
// the lock, and the test sees it wait in `pg_stat_activity`. PostgreSQL gives the lock in the order in which the
// waiters asked.

import assert from "node:assert/strict";

import { Client } from "pg";

import type * as H from "../../../perennial/src/index.ts";

import { workflowRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";

/** The setting of a transaction of the test: it may stand idle while the test waits for a timer. A scenario database ends
 * a session that is idle in its transaction for 2 s (`IDLE_IN_TRANSACTION_SESSION_TIMEOUT` of `tests/support/pg.ts`). */
const STAND_IDLE = "SET LOCAL idle_in_transaction_session_timeout = '0'";

/** Lock X of a workflow run until the end of the transaction, as a command, a signal and a wake-up take it
 * (`LOCK_NS_WORKFLOW_RUN` of the core). */
const TAKE_THE_LOCK = "SELECT pg_advisory_xact_lock(1213354823, perennial.perennial_workflow_run_lock_key($1::uuid))";

/** Whether one session of the test holds the lock. It takes no other advisory lock. */
const HOLDS_THE_LOCK = "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1::integer AND locktype = 'advisory' AND granted)"
  + " AS held";

/** The sessions that wait at the lock for one backend, or behind it. */
const WAITERS_BEHIND = "SELECT count(*)::integer AS sessions FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
  + "AND wait_event = 'advisory' AND $1::integer = ANY(pg_blocking_pids(pid))";

/** The sessions that one waiting backend waits for: the holder of the lock, and each waiter that asked before it. */
const STANDING_BEFORE = "SELECT cardinality(pg_blocking_pids($1::integer)) AS sessions";

/** One session of the test whose open transaction has the lock, or waits for it. */
interface Holder {
  readonly client: Client;
  readonly pid: number;
}

/** The rows of one read in a session of its own. */
export async function readRows(url: string, sql: string, values: readonly unknown[]): Promise<Record<string, unknown>[]> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return (await client.query(sql, [...values])).rows as Record<string, unknown>[];
  } finally {
    await client.end();
  }
}

/** The id of `run` as its rows hold it. */
export function runUuid(run: invariants.AnyWorkflowRunRef): string {
  return workflowRunIdToUuid(run.id);
}

async function beginHolder(url: string): Promise<Holder> {
  const client = new Client({ connectionString: url });

  await client.connect();
  await client.query("BEGIN");
  await client.query(STAND_IDLE);
  const read = await client.query<{ readonly pid: number }>("SELECT pg_backend_pid() AS pid");
  const pid = read.rows[0]?.pid;

  if (pid === undefined) {
    throw new Error("a session of the test has no backend pid");
  }

  return { client, pid };
}

/** Wait until the last step of `kind` in `run` is open, and the wake-up that opened it has ended: no transaction of the
 * run is on its way to the lock. The history shows both; the counts of `ops.health` can be 30 s old. */
export async function waitForStepAtRest(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
  what: string,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const events = (await invariants.history(app, run)).map((entry) => entry.event);
      const recordedAt = events.findLastIndex((event) => event.kind === "STEP_RECORDED_EVENT" && event.stepKind === kind);
      const recorded = events[recordedAt];
      const isOpen = recorded?.kind === "STEP_RECORDED_EVENT" && recorded.state === "STARTED";
      const wakeUpEndedAt = events.findLastIndex((event) => event.kind === "WAKE_UP_ENDED_EVENT");

      return isOpen && wakeUpEndedAt > recordedAt ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

/** A call that the test queued at the lock: its answer comes once the lock is free. */
export interface QueuedCall<T> {
  readonly answer: Promise<T>;
}

/** The lock of one run while the test holds it. Only `withRunLockHeld` makes one. */
export class HeldRunLock {
  readonly #url: string;
  readonly #run: string;
  #holder: Holder;

  constructor(url: string, run: string, holder: Holder) {
    this.#url = url;
    this.#run = run;
    this.#holder = holder;
  }

  /** Count sessions at the lock. The count has a meaning only while the test holds the lock: a lost lock fails. */
  async #count(sql: string, backendPid: number): Promise<number> {
    const holder = this.#holder.pid;
    const [holding] = await readRows(this.#url, HOLDS_THE_LOCK, [holder]);

    assert.equal(
      holding?.["held"],
      true,
      `the test lost the lock of run ${this.#run}: its session ${String(holder)} holds it no more`,
    );
    const rows = await readRows(this.#url, sql, [backendPid]);

    return Number(rows[0]?.["sessions"]);
  }

  /** Wait until `count` transactions or more stand at the lock. */
  async waitForWaiters(count: number, what: string): Promise<void> {
    await harness.waitUntil(
      async () => ((await this.#count(WAITERS_BEHIND, this.#holder.pid)) >= count ? true : undefined),
      { bound: harness.STEP_BOUND, what: `${what} at the lock of the run` },
    );
  }

  /** Make `call`, which needs the lock, and wait until it stands at the lock behind the others. */
  async queue<T>(call: () => Promise<T>, what: string): Promise<QueuedCall<T>> {
    const standing = await this.#count(WAITERS_BEHIND, this.#holder.pid);
    const answer = call();

    await this.waitForWaiters(standing + 1, what);

    return { answer };
  }

  /** Let the one transaction that waits have the lock, and hold the lock again as soon as it ends. */
  async letOnePass(what: string): Promise<void> {
    await this.waitForWaiters(1, what);
    const behind = await beginHolder(this.#url);
    const taken = behind.client.query(TAKE_THE_LOCK, [this.#run]);

    const before = await harness.waitUntil(
      async () => {
        const standing = await this.#count(STANDING_BEFORE, behind.pid);

        return standing > 0 ? standing : undefined;
      },
      { bound: harness.STEP_BOUND, what: `${what}: the test behind it at the lock of the run` },
    );

    await this.#holder.client.end();
    await taken;
    this.#holder = behind;
    assert.equal(before, 2, `${what}: the holder and one transaction stood before the test, not ${String(before)} sessions`);
  }

  /** Release the lock; the waiters go on. */
  async release(): Promise<void> {
    await this.#holder.client.end();
  }
}

/** Hold the lock of `run` while `body` runs. */
export async function withRunLockHeld<T>(
  url: string,
  run: invariants.AnyWorkflowRunRef,
  body: (lock: HeldRunLock) => Promise<T>,
): Promise<T> {
  const held = runUuid(run);
  const holder = await beginHolder(url);
  const lock = new HeldRunLock(url, held, holder);

  try {
    await holder.client.query(TAKE_THE_LOCK, [held]);

    return await body(lock);
  } finally {
    await lock.release();
  }
}
