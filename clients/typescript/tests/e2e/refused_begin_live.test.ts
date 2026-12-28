// A begin that the database refuses, in each execution mode. For a missing permission (42501) it charges no attempt and
// holds back no other task. For a value of the row of its run (23514) it counts beside a run that begins, and it ends the run.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { Client } from "pg";
import { describe, test } from "bun:test";

import { Definitions, Duration, Perennial, Retention, defineTask, h, implement, ok } from "../../perennial/src/index.ts";
import { endedWithin, spawnWorker, untilLive, WAIT_BOUND_MS, workerScriptSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const POLL_MS = 100;
const MAX_WAIT = Duration.seconds(30);

const OPTIONS = { input: h.int(), output: h.int(), timeout: Duration.seconds(20), retention: Retention.days(1) } as const;

const TASKS = {
  ISOLATED: defineTask({ name: "refused_begin_isolated", execution: "ISOLATED", ...OPTIONS }),
  SHARED_ASYNC: defineTask({ name: "refused_begin_shared_async", execution: "SHARED_ASYNC", ...OPTIONS }),
  SHARED_THREAD: defineTask({ name: "refused_begin_shared_thread", execution: "SHARED_THREAD", ...OPTIONS }),
} as const;

type Mode = keyof typeof TASKS;

const MODES = ["ISOLATED", "SHARED_ASYNC", "SHARED_THREAD"] as const satisfies readonly Mode[];

const SENDER = Definitions({ tasks: MODES.map((mode) => implement(TASKS[mode], async () => ok(0))) });

const WORKER_TASKS_SOURCE = [
  `const options = { input: h.int(), output: h.int(), timeout: Duration.seconds(20), retention: Retention.days(1) };`,
  `const implementations = ${JSON.stringify(MODES.map((mode) => [TASKS[mode].name, mode]))}.map(([name, execution]) =>`,
  `  implement(defineTask({ name, execution, ...options }), async (_attempt, value) => ok(value * 2)));`,
].join("\n");

const OTHER_SEATS =
  "isolated: { count: 2 }, sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, ";

/** The database refuses each begin of the task `taskName` with an error that no resend clears (42501). */
async function refuseTheBeginsOf(connection: Client, taskName: string): Promise<void> {
  await connection.query(
    "CREATE FUNCTION public.refuse_the_begin() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
      "IF EXISTS (SELECT 1 FROM perennial.perennial_task_names n WHERE n.task_name_id = NEW.task_name_id AND n.name = TG_ARGV[0]) THEN " +
      "RAISE EXCEPTION 'the begin is refused' USING ERRCODE = '42501'; END IF; RETURN NEW; END $$",
  );
  await connection.query(
    "CREATE TRIGGER refuse_the_begins BEFORE UPDATE ON perennial.perennial_attempt_queue FOR EACH ROW " +
      `WHEN (OLD.state = 2 AND NEW.state = 3) EXECUTE FUNCTION public.refuse_the_begin(${connection.escapeLiteral(taskName)})`,
  );
}

/** The priority that marks the refused run: no other run of this file has it. */
const REFUSED_PRIORITY = 7;

/** The database refuses each begin of a run of `REFUSED_PRIORITY`, with a code that a value of its row gives (23514). */
async function refuseTheBeginsWithTheMarkedPriority(connection: Client): Promise<void> {
  await connection.query(
    "CREATE FUNCTION public.refuse_the_marked_run() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
      "RAISE EXCEPTION 'the row of the run is refused' USING ERRCODE = '23514'; END $$",
  );
  await connection.query(
    "CREATE TRIGGER refuse_the_marked_run BEFORE UPDATE ON perennial.perennial_attempt_queue FOR EACH ROW " +
      `WHEN (OLD.state = 2 AND NEW.state = 3 AND NEW.priority = ${REFUSED_PRIORITY}) EXECUTE FUNCTION public.refuse_the_marked_run()`,
  );
}

interface QueuedAttempt {
  readonly claims: number;
  readonly attempt: number;
  readonly failed_begins: number;
}

/** The queue row of the one run of the task `taskName`. */
async function queuedAttempt(connection: Client, taskName: string): Promise<QueuedAttempt> {
  const read = await connection.query<QueuedAttempt>(
    "SELECT q.claims::int4 AS claims, q.attempt::int4 AS attempt, q.failed_begins::int4 AS failed_begins " +
      "FROM perennial.perennial_attempt_queue q JOIN perennial.perennial_task_names n ON n.task_name_id = q.task_name_id WHERE n.name = $1",
    [taskName],
  );

  const [row, ...more] = read.rows;

  // guarantee: X1
  assert.ok(row !== undefined && more.length === 0, `the refused run left the queue, or has more rows: ${JSON.stringify(read.rows)}`);

  return row;
}

async function untilClaimedAgain(connection: Client, taskName: string): Promise<QueuedAttempt> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    const row = await queuedAttempt(connection, taskName);

    if (row.claims >= 2) return row;

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error("the refused run got no second claim");
}

async function sentRun(app: Perennial, mode: Mode) {
  const sent = await app.send(TASKS[mode], 21);

  assert.ok(sent.kind === "SENT", JSON.stringify(sent));

  return sent.run;
}

async function withWorker(label: string, body: (app: Perennial, connection: Client) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-refused-begin-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, workerScriptSource(WORKER_TASKS_SOURCE, OTHER_SEATS), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl);
      const created = Perennial.create(SENDER, { database: { url: databaseUrl } });
      const connection = new Client({ connectionString: databaseUrl });

      try {
        assert.ok(created.kind === "OK", JSON.stringify(created));
        await untilLive(created.value, worker.stderr);
        await connection.connect();
        await body(created.value, connection);
      } catch (cause) {
        console.log("WORKER STDERR", worker.stderr().slice(-2000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended, 10_000, "the kill of the worker");
        await connection.end();

        if (created.kind === "OK") await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** The refused task waits and is claimed again after the release delay, with no attempt charged. The tasks beside it, one
 * of each other mode, complete. When the refusal ends, the task completes in its first attempt.
 *
 * The worker can claim the tasks one by one here. That a refused begin holds back no attempt of the same claim is proved in
 * the core: `an_attempt_whose_begin_is_refused_does_not_hold_back_the_tasks_claimed_with_it`. */
async function aRefusedBeginChargesNothing(refused: Mode): Promise<void> {
  await withWorker(`refused_begin_${refused}`, async (app, connection) => {
    const refusedName = TASKS[refused].name;

    await refuseTheBeginsOf(connection, refusedName);

    const run = await sentRun(app, refused);
    const beside = await Promise.all(MODES.filter((mode) => mode !== refused).map((mode) => sentRun(app, mode)));

    for (const other of beside) {
      const end = await app.wait(other, { maxWait: MAX_WAIT });

      // guarantee: X1
      assert.ok(end.kind === "COMPLETED" && end.value === 42, JSON.stringify(end));
    }

    const { attempt, failed_begins } = await untilClaimedAgain(connection, refusedName);

    // guarantee: R15
    assert.deepEqual({ attempt, failed_begins }, { attempt: 1, failed_begins: 0 }, "a refused begin charges nothing");
    await connection.query("DROP TRIGGER refuse_the_begins ON perennial.perennial_attempt_queue");

    const end = await app.wait(run, { maxWait: MAX_WAIT });

    // guarantee: X1
    assert.ok(end.kind === "COMPLETED" && end.value === 42, JSON.stringify(end));

    const attempts = await app.attempts(run);

    // guarantee: R15
    assert.ok(attempts.kind === "FOUND" && attempts.value.length === 1, JSON.stringify(attempts));
  });
}

/** A batch commits as one, so one claim pass takes both runs. The begin of the other run shows that the cause belongs to the
 * refused run: the refusal counts, and the run ends at its maximum of one attempt with no attempt made. */
async function aCountedRefusalEndsTheRun(mode: Mode): Promise<void> {
  await withWorker(`counted_refusal_${mode}`, async (app, connection) => {
    const first = await app.wait(await sentRun(app, mode), { maxWait: MAX_WAIT });

    // guarantee: X1
    assert.ok(first.kind === "COMPLETED", `the worker is ready for the task: ${JSON.stringify(first)}`);
    await refuseTheBeginsWithTheMarkedPriority(connection);

    const batch = await app.sendBatch(TASKS[mode], [{ input: 21, priority: REFUSED_PRIORITY }, { input: 21 }]);

    // guarantee: X1
    assert.ok(batch.kind === "BATCH_SENT", JSON.stringify(batch));

    const [refused, beside] = batch.answers.map((answer) => answer.run);

    assert.ok(refused !== undefined && beside !== undefined, "one answer for each item");

    const completed = await app.wait(beside, { maxWait: MAX_WAIT });

    // guarantee: X1
    assert.ok(completed.kind === "COMPLETED" && completed.value === 42, JSON.stringify(completed));

    const end = await app.wait(refused, { maxWait: MAX_WAIT });

    assert.ok(end.kind === "NOT_COMPLETED" && end.reason.kind === "BUILT_IN_FAILURE", JSON.stringify(end));
    assert.equal(end.reason.code, "TASK_RUN_BEGIN_REFUSED");
    assert.ok(end.reason.detail?.includes("SQLSTATE 23514: the row of the run is refused"), JSON.stringify(end));

    const attempts = await app.attempts(refused);

    // guarantee: R15
    assert.ok(attempts.kind === "FOUND" && attempts.value.length === 0, JSON.stringify(attempts));
  });
}

describe("a begin that the row of its run refuses", () => {
  test("a begin that the row of its run refuses ends the run and the run beside it completes [ISOLATED]", async () => {
    await aCountedRefusalEndsTheRun("ISOLATED");
  }, TEST_TIMEOUT_MS);

  test("a begin that the row of its run refuses ends the run and the run beside it completes [SHARED_ASYNC]", async () => {
    await aCountedRefusalEndsTheRun("SHARED_ASYNC");
  }, TEST_TIMEOUT_MS);

  test("a begin that the row of its run refuses ends the run and the run beside it completes [SHARED_THREAD]", async () => {
    await aCountedRefusalEndsTheRun("SHARED_THREAD");
  }, TEST_TIMEOUT_MS);
});

describe("a begin that the database refuses for good", () => {
  test("a begin that the database refuses is not charged and holds back no other task [ISOLATED]", async () => {
    await aRefusedBeginChargesNothing("ISOLATED");
  }, TEST_TIMEOUT_MS);

  test("a begin that the database refuses is not charged and holds back no other task [SHARED_ASYNC]", async () => {
    await aRefusedBeginChargesNothing("SHARED_ASYNC");
  }, TEST_TIMEOUT_MS);

  test("a begin that the database refuses is not charged and holds back no other task [SHARED_THREAD]", async () => {
    await aRefusedBeginChargesNothing("SHARED_THREAD");
  }, TEST_TIMEOUT_MS);
});
