// Live test of concurrent wake-up begins in a single claim turn.
//
// Three runs are due together on a paused queue while another session locks one
// run. The two free runs must complete while the locked run's begin still waits
// for the lock (before the lock is released and before the locked entry's
// due_at moves).

import assert from "node:assert/strict";
import { test } from "bun:test";

import { Client } from "pg";

import type * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import { runUuid } from "./helpers_run_lock.ts";
import { QUEUE, program, type Done, type RunIn } from "./programs/begins_at_once.ts";

const COMPLETED_STATE = 7;
const WAITING_QUEUE_STATE = 1;
const POLL_MS = 5;
const LOCK_OBSERVE_BOUND_MS = 15_000;
const STAND_IDLE = "SET LOCAL idle_in_transaction_session_timeout = '0'";
const TAKE_THE_LOCK = "SELECT pg_advisory_xact_lock(1213354823, perennial.perennial_workflow_run_lock_key($1::uuid))";

const HOLDS_THE_LOCK =
  "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1::integer AND locktype = 'advisory' AND granted) AS held";

const SNAPSHOT_SQL = `
SELECT
  EXISTS (
    SELECT 1 FROM pg_locks
    WHERE pid = $1::integer AND locktype = 'advisory' AND granted
  ) AS holder_holds,
  b.pid AS blocked_pid,
  b.query_start::text AS blocked_start,
  (SELECT due_at::text FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $2::uuid) AS locked_due_at,
  (SELECT state::integer FROM perennial.perennial_workflow_runs WHERE id = $2::uuid) AS locked_state,
  (SELECT state::integer FROM perennial.perennial_workflow_runs WHERE id = $3::uuid) AS free1_state,
  (SELECT state::integer FROM perennial.perennial_workflow_runs WHERE id = $4::uuid) AS free2_state
FROM (SELECT 1) AS _
LEFT JOIN LATERAL (
  SELECT a.pid, a.query_start
  FROM pg_stat_activity a
  WHERE a.wait_event_type = 'Lock'
    AND a.wait_event = 'advisory'
    AND $1::integer = ANY(pg_blocking_pids(a.pid))
  ORDER BY a.query_start, a.pid
  LIMIT 1
) AS b ON true
`;

interface SnapshotRow {
  readonly holder_holds: boolean;
  readonly blocked_pid: number | null;
  readonly blocked_start: string | null;
  readonly locked_due_at: string | null;
  readonly locked_state: number | null;
  readonly free1_state: number | null;
  readonly free2_state: number | null;
}

type RunRef = H.DurableRunRef<RunIn, Done, never>;

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

async function waitCompleted(app: H.Perennial, run: RunRef, key: string): Promise<void> {
  const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

  assert.deepEqual(end, { kind: "COMPLETED", value: { key } }, `${key}: ${JSON.stringify(end)}`);
}

async function startBatchRuns(
  app: H.Perennial,
  workflow: H.DurableFunctionDefinition<RunIn, Done, never>,
  keys: readonly [string, string, string],
): Promise<readonly [RunRef, RunRef, RunRef]> {
  const startedBatch = await harness.whenRangeOpen(() =>
    app.startBatch(
      workflow,
      keys.map((key) => ({ input: { key } })),
    )
  );

  assert.equal(startedBatch.kind, "BATCH_STARTED", JSON.stringify(startedBatch));

  if (startedBatch.kind !== "BATCH_STARTED") {
    assert.fail("startBatch did not return BATCH_STARTED");
  }

  return [
    helpersH.must(startedBatch.answers[0]?.run, "missing run 0"),
    helpersH.must(startedBatch.answers[1]?.run, "missing run 1"),
    helpersH.must(startedBatch.answers[2]?.run, "missing run 2"),
  ];
}

async function warmThreeRuns(
  app: H.Perennial,
  workflow: H.DurableFunctionDefinition<RunIn, Done, never>,
): Promise<void> {
  const keys = ["warmup1", "warmup2", "warmup3"] as const;
  const runs = await startBatchRuns(app, workflow, keys);

  await waitCompleted(app, runs[0], keys[0]);
  await waitCompleted(app, runs[1], keys[1]);
  await waitCompleted(app, runs[2], keys[2]);
}

async function waitAllQueued(probe: Client, runIds: readonly string[]): Promise<void> {
  await harness.waitUntil(
    async () => {
      const read = await probe.query<{ readonly count: number }>(
        "SELECT count(*)::integer AS count FROM perennial.perennial_wake_up_queue "
          + "WHERE workflow_run_id = ANY($1::uuid[]) AND state = $2::integer",
        [runIds, WAITING_QUEUE_STATE],
      );

      return Number(read.rows[0]?.count) === runIds.length ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: "all three wake-ups waiting on the paused queue" },
  );
}

async function readDueAt(probe: Client, runId: string): Promise<string> {
  const read = await probe.query<{ readonly due_at: string }>(
    "SELECT due_at::text AS due_at FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1::uuid",
    [runId],
  );

  return helpersH.must(read.rows[0]?.due_at, `missing due_at for locked run ${runId}`);
}

async function takeRunLock(url: string, lockedId: string): Promise<{ readonly client: Client; readonly pid: number }> {
  const holder = new Client({ connectionString: url });

  await holder.connect();
  await holder.query("BEGIN");
  await holder.query(STAND_IDLE);
  await holder.query(TAKE_THE_LOCK, [lockedId]);
  const pidRead = await holder.query<{ readonly pid: number }>("SELECT pg_backend_pid() AS pid");
  const pid = helpersH.must(pidRead.rows[0]?.pid, "holder has no backend pid");
  const heldRead = await holder.query<{ readonly held: boolean }>(HOLDS_THE_LOCK, [pid]);

  assert.equal(heldRead.rows[0]?.held, true, `holder ${String(pid)} did not take the lock`);

  return { client: holder, pid };
}

async function awaitFreeRunsWhileLocked(
  probe: Client,
  holderPid: number,
  initialDueAt: string,
  runIds: readonly [string, string, string],
): Promise<void> {
  const [lockedId, free1Id, free2Id] = runIds;
  const deadline = Date.now() + LOCK_OBSERVE_BOUND_MS;
  let firstBlocked: string | undefined;
  let lastStates = "none";

  while (Date.now() < deadline) {
    const read = await probe.query<SnapshotRow>(SNAPSHOT_SQL, [holderPid, lockedId, free1Id, free2Id]);
    const row = helpersH.must(read.rows[0], "snapshot query returned no row");

    assert.equal(row.holder_holds, true, `the test lost the advisory lock on pid ${String(holderPid)}`);
    lastStates = `(${String(row.locked_state)}, ${String(row.free1_state)}, ${String(row.free2_state)})`;
    assert.equal(
      row.locked_due_at,
      initialDueAt,
      `locked run was already given back and re-scheduled (${initialDueAt} -> ${String(row.locked_due_at)}); `
        + `states = ${lastStates}`,
    );

    if (row.blocked_pid !== null && row.blocked_start !== null) {
      const current = `${String(row.blocked_pid)}@${row.blocked_start}`;

      firstBlocked ??= current;

      if (row.free1_state === COMPLETED_STATE && row.free2_state === COMPLETED_STATE) {
        assert.notEqual(row.locked_state, COMPLETED_STATE, "locked run completed while lock was held");
        assert.equal(current, firstBlocked, `first blocked begin ${firstBlocked} ended; now ${current}`);

        return;
      }

      if (current !== firstBlocked) {
        assert.fail(`locked begin ${firstBlocked} ended before both free runs completed; states = ${lastStates}`);
      }
    } else if (firstBlocked !== undefined) {
      assert.fail(
        `locked begin ${firstBlocked} left pg_stat_activity before both free runs completed; `
          + `states (locked, free1, free2) = ${lastStates}`,
      );
    }

    await sleep(POLL_MS);
  }

  assert.fail(
    `did not observe both free runs complete while the locked begin waited; `
      + `firstBlocked=${String(firstBlocked)}, states (locked, free1, free2) = ${lastStates}`,
  );
}

test("two_free_runs_complete_while_a_locked_run_waits_in_its_begin", async () => {
  await harness.withScenario("begins_at_once_locked", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start("begins_at_once:shared_async", { name: "w1" });
    const probe = new Client({ connectionString: url });
    let holder: Client | undefined;
    let probeOpen = false;

    try {
      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        await warmThreeRuns(app, prog.quick);
        await probe.connect();
        probeOpen = true;
        const pause = await app.queues.pause(QUEUE.name, { reason: "hold three runs together" });

        assert.equal(pause.kind, "APPLIED", JSON.stringify(pause));
        const [lockedRun, free1Run, free2Run] = await startBatchRuns(app, prog.quick, ["locked", "free1", "free2"]);
        const runIds = [runUuid(lockedRun), runUuid(free1Run), runUuid(free2Run)] as const;

        await waitAllQueued(probe, runIds);
        const initialDueAt = await readDueAt(probe, runIds[0]);
        const locked = await takeRunLock(url, runIds[0]);

        holder = locked.client;
        const resume = await app.queues.resume(QUEUE.name, { reason: "release three runs together" });

        assert.equal(resume.kind, "APPLIED", JSON.stringify(resume));
        await awaitFreeRunsWhileLocked(probe, locked.pid, initialDueAt, runIds);
        await holder.query("ROLLBACK");
        await holder.end();
        holder = undefined;
        await waitCompleted(app, lockedRun, "locked");
      });

      assert.equal(await worker.terminate(), 0, worker.logTail());
    } finally {
      if (holder !== undefined) {
        await holder.end();
      }

      if (probeOpen) {
        await probe.end();
      }
    }
  });
}, 180_000);
