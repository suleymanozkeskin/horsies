// A shared async child may have up to 1,000 seats. While its event loop is busy, the runs that the core starts wait for
// the loop: each of them runs its body, and the time of all bodies together does not count as one block of the loop. Real worker process, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";
import { Client } from "pg";

import { defineDatabaseStepTask, defineDurableFunction, Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, type DurableRunRef, RunDeadline, type TaskRunRef } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 180_000;
const RUNS = 1_000;
const DURABLE_RUNS = 600;
const SHORT_RUNS = 5;
const BATCH = 500;
const WAITS_AT_ONCE = 25;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;

const SPIN = defineTask({ name: "spin", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });
const CALL = defineTask({ name: "call_and_spin", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(100), retry: Retry.none(), retention: Retention.days(1) });
const HOLD = defineTask({ name: "hold_the_loop", input: h.string(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });
const SHORT = defineTask({ name: "short", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(1), cancelGrace: Duration.milliseconds(500), retry: Retry.none(), retention: Retention.days(1) });
const FLOW = defineDurableFunction({ name: "short_flow", version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1) });
const BUSY = defineTask({ name: "busy_beside_a_step", input: h.string(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(3), retry: Retry.none(), retention: Retention.days(1) });
const STEP = defineDatabaseStepTask({ name: "step_beside_a_busy_body", input: h.string(), output: h.int(), timeout: Duration.seconds(1) });
const STEP_FLOW = defineDurableFunction({ name: "flow_beside_a_busy_body", version: 1, input: h.string(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(2)), retention: Retention.days(1) });

const SCRIPT = [
  `import { existsSync, statSync, writeFileSync } from "node:fs";`,
  `import { defineDatabaseStepTask, defineDurableFunction, Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, RunDeadline } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
  `const spin = defineTask({ name: "spin", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });`,
  `const call = defineTask({ name: "call_and_spin", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(100), retry: Retry.none(), retention: Retention.days(1) });`,
  `const hold = defineTask({ name: "hold_the_loop", input: h.string(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });`,
  `const short = defineTask({ name: "short", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(1), cancelGrace: Duration.milliseconds(500), retry: Retry.none(), retention: Retention.days(1) });`,
  `const flow = defineDurableFunction({ name: "short_flow", version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1) });`,
  `const busy = defineTask({ name: "busy_beside_a_step", input: h.string(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(3), retry: Retry.none(), retention: Retention.days(1) });`,
  `const step = defineDatabaseStepTask({ name: "step_beside_a_busy_body", input: h.string(), output: h.int(), timeout: Duration.seconds(1) });`,
  `const stepFlow = defineDurableFunction({ name: "flow_beside_a_busy_body", version: 1, input: h.string(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(2)), retention: Retention.days(1) });`,
  `const spinFor = (milliseconds) => { const until = performance.now() + milliseconds; while (performance.now() < until) { /* hold the loop */ } };`,
  // A spin holds the event loop for 6 ms and a hold for 3.5 s: both are below the block limit of 5 s. All spins together take
  // more than the limit.
  // The bodies call at the same moment: the input without its last digit, in ms. The body with the last digit 1 then holds the
  // loop while the answers collect. Each body spins only after its answer, and longer than a spin: the answers need the database,
  // so fewer of them collect.
  `const callAndSpin = async (attempt, input) => {`,
  `  await new Promise((resolve) => setTimeout(resolve, Math.max(0, Math.floor(input / 10) - Date.now())));`,
  `  const answer = attempt.output.write(new Uint8Array([120]));`,
  `  if (input % 10 === 1) { await new Promise((resolve) => setTimeout(resolve, 50)); spinFor(3_500); }`,
  `  await answer;`,
  `  spinFor(15);`,
  `  return ok(0);`,
  `};`,
  // The flow writes its marker and calls the step. The busy body holds the loop from that moment, for longer than its timeout and
  // the timeout of the step, so the transaction of the step is open before the step can begin.
  `const busyBody = async (_attempt, marker) => {`,
  `  writeFileSync(marker + ".ready", "");`,
  `  while (!existsSync(marker)) { await new Promise((resolve) => setImmediate(resolve)); }`,
  `  spinFor(3_500);`,
  `  return ok(null);`,
  `};`,
  `const stepBody = async (tx, marker) => {`,
  `  const began = Date.now();`,
  `  await tx.connection.query("SELECT 1", []);`,
  `  return ok(Math.round(began - statSync(marker).mtimeMs));`,
  `};`,
  `const stepFlowBody = async (ctx, marker) => {`,
  `  writeFileSync(marker, "");`,
  `  const end = await ctx.runDatabaseStep(step, marker);`,
  `  return end.kind === "COMPLETED" ? ok(end.value) : end;`,
  `};`,
  `const definitions = Definitions({`,
  `  tasks: [implement(busy, busyBody), implement(step, stepBody), implement(spin, async (_attempt, input) => { spinFor(6); return ok(input); }), implement(call, callAndSpin), implement(hold, async (_attempt, marker) => { writeFileSync(marker, "held"); spinFor(3_500); return ok(null); }), implement(short, async (_attempt, input) => ok(input))],`,
  `  workflows: [implement(flow, async (_ctx, input) => ok(input)), implement(stepFlow, stepFlowBody)],`,
  `});`,
  `const created = Perennial.create(definitions, {`,
  `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
  `  worker: { name: "many-seats-worker", sharedAsync: { count: 1, seatsPerProcess: 1000, maxDrainTime: Duration.seconds(30) }, workflows: { wakeUpCrashLimit: 3 } },`,
  `});`,
  `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
  `const stopped = await created.value.serve();`,
  `process.exit(stopped.kind === "OK" ? 0 : 3);`,
  "",
].join("\n");

/** What became of a task run: `COMPLETED`, or the code and the detail of its failure. */
async function endOfTask(app: Perennial, run: TaskRunRef<number, number, never>): Promise<string> {
  const end = await app.wait(run, { maxWait: Duration.seconds(60) });

  return end.kind === "NOT_COMPLETED" ? `${end.reason.code}: ${end.reason.detail}` : end.kind;
}

/** What became of a durable run: `COMPLETED`, the code and the detail of its failure, or the reason of its quarantine. A
 * quarantined run has no end, so the state of a run that is still open is read after each short wait. */
async function endOfDurable(app: Perennial, run: DurableRunRef<number, number, never>): Promise<string> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    const end = await app.wait(run, { maxWait: Duration.seconds(2) });

    if (end.kind !== "STILL_OPEN") {
      return end.kind === "NOT_COMPLETED" ? `${end.reason.code}: ${end.reason.detail}` : end.kind;
    }

    const { state } = assertOk(await app.state(run));

    if (state.kind === "QUARANTINED") {
      return `QUARANTINED ${state.quarantine.reason}: ${state.quarantine.detail}`;
    }
  }

  return "STILL_OPEN";
}

/** The count of `runs` by what `endOf` gives for each. */
async function countByEnd<Run>(runs: readonly Run[], endOf: (run: Run) => Promise<string>): Promise<Record<string, number>> {
  const counts: Record<string, number> = {};

  for (let start = 0; start < runs.length; start += WAITS_AT_ONCE) {
    for (const end of await Promise.all(runs.slice(start, start + WAITS_AT_ONCE).map(endOf))) {
      counts[end] = (counts[end] ?? 0) + 1;
    }
  }

  return counts;
}

/** A database step waits for the held loop with its transaction open. The idle limit of a test database is 2 s, shorter than that
 * wait: the server would end the transaction, and the step would run again. */
async function allowIdleTransactions(databaseUrl: string, databaseName: string): Promise<void> {
  const client = new Client({ connectionString: databaseUrl });

  await client.connect();

  try {
    await client.query(`ALTER DATABASE "${databaseName}" SET idle_in_transaction_session_timeout = '30s'`);
  } finally {
    await client.end();
  }
}

async function withManySeats(runtime: string, runtimePath: string, body: (app: Perennial, directory: string, stderr: () => string) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-many-seats-"));

  try {
    await withTempDatabase(`many_seats_${runtime}`, async (databaseUrl, databaseName) => {
      await allowIdleTransactions(databaseUrl, databaseName);

      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, SCRIPT, "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, {}, runtimePath);

      const created = Perennial.create(
        Definitions({ tasks: [implement(BUSY, async () => ok(null)), implement(STEP, async () => ok(0)), implement(SPIN, async () => ok(0)), implement(CALL, async () => ok(0)), implement(HOLD, async () => ok(null)), implement(SHORT, async () => ok(0))], workflows: [implement(FLOW, async () => ok(0)), implement(STEP_FLOW, async () => ok(0))] }),
        { database: { url: databaseUrl } },
      );

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value, directory, worker.stderr);
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** Waits until the file `marker` is there. */
async function untilWritten(marker: string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (!existsSync(marker)) {
    assert.ok(Date.now() < deadline, `${marker} was not written within ${String(WAIT_BOUND_MS)} ms`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe("a shared async child with many seats", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`runs the body of every task run that starts while its event loop is busy [${runtime}]`, async () => {
      await withManySeats(runtime, runtimePath, async (app, _directory, stderr) => {
        const runs: TaskRunRef<number, number, never>[] = [];

        for (let start = 0; start < RUNS; start += BATCH) {
          const sent = await app.sendBatch(SPIN, Array.from({ length: BATCH }, (_unused, index) => ({ input: start + index })));

          assert.ok(sent.kind === "BATCH_SENT", JSON.stringify(sent).slice(0, 500));
          runs.push(...sent.answers.map((answer) => answer.run));
        }

        assert.deepEqual(await countByEnd(runs, (run) => endOfTask(app, run)), { COMPLETED: RUNS }, stderr().slice(-2_000));
      });
    }, TIMEOUT_MS);

    test(`keeps its runs when the answers of their calls come together [${runtime}]`, async () => {
      await withManySeats(runtime, runtimePath, async (app, _directory, stderr) => {
        // Every body runs before this moment.
        const moment = Date.now() + 15_000;
        const runs: TaskRunRef<number, number, never>[] = [];

        for (let start = 0; start < RUNS; start += BATCH) {
          const sent = await app.sendBatch(CALL, Array.from({ length: BATCH }, (_unused, index) => ({ input: moment * 10 + (start + index === 0 ? 1 : 0) })));

          assert.ok(sent.kind === "BATCH_SENT", JSON.stringify(sent).slice(0, 500));
          runs.push(...sent.answers.map((answer) => answer.run));
        }

        assert.deepEqual(await countByEnd(runs, (run) => endOfTask(app, run)), { COMPLETED: RUNS }, stderr().slice(-2_000));
      });
    }, TIMEOUT_MS);

    test(`runs the body of every durable function that wakes up while its event loop is held [${runtime}]`, async () => {
      await withManySeats(runtime, runtimePath, async (app, directory, stderr) => {
        const marker = path.join(directory, "held");
        const held = await app.send(HOLD, marker);

        assert.ok(held.kind === "SENT", JSON.stringify(held));
        await untilWritten(marker);

        const started = await app.startBatch(FLOW, Array.from({ length: DURABLE_RUNS }, (_unused, input) => ({ input })));

        assert.ok(started.kind === "BATCH_STARTED", JSON.stringify(started).slice(0, 500));

        const runs = started.answers.map((answer) => answer.run);

        assert.deepEqual(await countByEnd(runs, (run) => endOfDurable(app, run)), { COMPLETED: DURABLE_RUNS }, stderr().slice(-2_000));
      });
    }, TIMEOUT_MS);

    test(`does not end a body at its timeout before the body begins [${runtime}]`, async () => {
      await withManySeats(runtime, runtimePath, async (app, directory, stderr) => {
        const marker = path.join(directory, "held");
        const held = await app.send(HOLD, marker);

        assert.ok(held.kind === "SENT", JSON.stringify(held));
        await untilWritten(marker);

        // The loop is held for longer than the timeout and the cancel grace of these runs.
        const sent = await app.sendBatch(SHORT, Array.from({ length: SHORT_RUNS }, (_unused, input) => ({ input })));

        assert.ok(sent.kind === "BATCH_SENT", JSON.stringify(sent).slice(0, 500));

        const runs = sent.answers.map((answer) => answer.run);

        assert.deepEqual(await countByEnd(runs, (run) => endOfTask(app, run)), { COMPLETED: SHORT_RUNS }, stderr().slice(-2_000));
      });
    }, TIMEOUT_MS);

    test(`gives a database step and a busy body beside it their own timeouts [${runtime}]`, async () => {
      await withManySeats(runtime, runtimePath, async (app, directory, stderr) => {
        const marker = path.join(directory, "step");
        const busy = await app.send(BUSY, marker);

        assert.ok(busy.kind === "SENT", JSON.stringify(busy));
        await untilWritten(`${marker}.ready`);

        const started = await app.start(STEP_FLOW, marker);

        assert.ok(started.kind === "STARTED", JSON.stringify(started));

        const flowEnd = await app.wait(started.run, { maxWait: Duration.seconds(30) });
        const busyEnd = await app.wait(busy.run, { maxWait: Duration.seconds(30) });

        // The step completes, although its body began later than its timeout after the core handed it over.
        assert.ok(flowEnd.kind === "COMPLETED", `${JSON.stringify(flowEnd)}; ${stderr().slice(-2_000)}`);
        assert.ok(flowEnd.value > 1_000, `the step began after ${String(flowEnd.value)} ms`);
        // The wait of the step gives no time to the busy body.
        assert.equal(busyEnd.kind === "NOT_COMPLETED" ? busyEnd.reason.code : busyEnd.kind, "TASK_TIMEOUT");
      });
    }, TIMEOUT_MS);
  }
});
