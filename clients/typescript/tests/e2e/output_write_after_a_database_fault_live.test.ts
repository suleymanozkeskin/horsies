// A write of the live output that fails because of a database fault is recorded by Perennial, and the attempt goes on: the
// next write of the body is no defect, and the body ends with its own value. Real worker process, real Postgres.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";
import { Client } from "pg";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const STREAMS = defineTask({ name: "streams_output", input: h.none(), output: h.string(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });

const SCRIPT = [
  `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
  `const streams = defineTask({ name: "streams_output", input: h.none(), output: h.string(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });`,
  `const definitions = Definitions({ tasks: [implement(streams, async (attempt) => {`,
  `  const encoder = new TextEncoder();`,
  `  await attempt.output.write(encoder.encode("the connection of this write is lost"));`,
  `  await attempt.output.write(encoder.encode("the next write"));`,
  `  return ok("finished");`,
  `})] });`,
  `const created = Perennial.create(definitions, {`,
  `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
  `  worker: { name: "streaming-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) } },`,
  `});`,
  `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
  `const stopped = await created.value.serve();`,
  `process.exit(stopped.kind === "OK" ? 0 : 3);`,
  "",
].join("\n");

/** The sessions that wait in a write of the output table behind the lock of the session `lockerPid`. */
async function waitingWriters(observer: Client, lockerPid: number): Promise<readonly number[]> {
  const waiting = await observer.query<{ pid: number }>(
    "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)) AND query LIKE '%INSERT INTO perennial.perennial_task_run_output%'",
    [lockerPid],
  );

  return waiting.rows.map((row) => row.pid);
}

/** The other sessions of the database that run a statement or wait: what each waits for, and its statement. */
async function activeSessions(observer: Client): Promise<string> {
  const active = await observer.query(
    "SELECT pid, state, wait_event_type, wait_event, pg_blocking_pids(pid) AS blocked_by, left(query, 200) AS query FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'",
  );

  return JSON.stringify(active.rows);
}

/** Holds every write of the output table, runs `during`, ends the sessions that then wait in such a write, and lets the
 * later writes go on. Gives what `during` gives. */
async function endSessionsInAnOutputWrite<T>(databaseUrl: string, during: () => Promise<T>): Promise<T> {
  const locker = new Client({ connectionString: databaseUrl });
  const observer = new Client({ connectionString: databaseUrl });

  await locker.connect();
  await observer.connect();

  try {
    await locker.query("BEGIN");
    await locker.query("SET LOCAL idle_in_transaction_session_timeout = 0");
    await locker.query("LOCK TABLE perennial.perennial_task_run_output IN ACCESS EXCLUSIVE MODE");
    const lockerPid = (await locker.query<{ pid: number }>("SELECT pg_backend_pid() AS pid")).rows[0]?.pid ?? 0;

    const given = await during();
    const deadline = Date.now() + WAIT_BOUND_MS;
    let writers = await waitingWriters(observer, lockerPid);

    while (writers.length === 0) {
      if (Date.now() >= deadline) {
        assert.fail(`no session came to a write of the output table; the sessions: ${await activeSessions(observer)}`);
      }

      await new Promise((resolve) => setTimeout(resolve, 50));
      writers = await waitingWriters(observer, lockerPid);
    }

    for (const pid of writers) {
      const ended = await observer.query<{ ended: boolean }>("SELECT pg_terminate_backend($1) AS ended", [pid]);

      assert.deepEqual(ended.rows, [{ ended: true }], `the server did not end the session ${pid}`);
    }

    await locker.query("ROLLBACK");

    return given;
  } finally {
    await locker.end();
    await observer.end();
  }
}

describe("attempt.output.write", () => {
  test("goes on after a write that a database fault made fail", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-output-fault-"));

    try {
      await withTempDatabase("output_fault", async (databaseUrl) => {
        const scriptPath = path.join(directory, "worker_script.ts");

        writeFileSync(scriptPath, SCRIPT, "utf8");

        const worker = spawnWorker([scriptPath], databaseUrl);
        const created = Perennial.create(Definitions({ tasks: [implement(STREAMS, async () => ok(""))] }), { database: { url: databaseUrl } });

        assert.ok(created.kind === "OK", JSON.stringify(created));

        const app = created.value;

        try {
          await untilLive(app, worker.stderr);

          // The start of a worker needs the output table too. A completed run shows that the start is over before the lock.
          const first = await app.send(STREAMS, null);

          assert.ok(first.kind === "SENT", JSON.stringify(first));
          const firstEnd = await app.wait(first.run, { maxWait: Duration.seconds(60) });

          assert.equal(firstEnd.kind, "COMPLETED", JSON.stringify(firstEnd));

          const run = await endSessionsInAnOutputWrite(databaseUrl, async () => {
            const sent = await app.send(STREAMS, null);

            assert.ok(sent.kind === "SENT", JSON.stringify(sent));

            return sent.run;
          });

          const end = await app.wait(run, { maxWait: Duration.seconds(60) });

          console.log(`the end of the run whose first write was lost: ${JSON.stringify(end)}`);

          assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), "finished", worker.stderr().slice(-1_500));
        } finally {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended);
          await app.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TIMEOUT_MS);
});
