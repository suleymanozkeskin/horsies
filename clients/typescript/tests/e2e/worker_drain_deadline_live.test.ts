// A stop of a worker while a task runs: the task finishes in the drain, or the worker records its end at the drain deadline.

import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Perennial,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const POLL_MS = 100;

const HOLD_INPUT = h.object({ path: h.string(), holdMs: h.int() });

const HOLD_DRAIN_TASK = defineTask({
  name: "ts_drain_deadline_hold",
  input: HOLD_INPUT,
  output: h.none(),
  execution: "ISOLATED",
  timeout: Duration.seconds(300),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const SENDER_DEFS = Definitions({
  tasks: [implement(HOLD_DRAIN_TASK, async () => ok(null))],
});

function drainWorkerScript(maxDrainSeconds: number): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Perennial, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));`,
    `const append = (file, line) => appendFileSync(file, line + "\\n");`,
    `const holdInput = h.object({ path: h.string(), holdMs: h.int() });`,
    `const holdDrain = defineTask({ name: "ts_drain_deadline_hold", input: holdInput, output: h.none(), execution: "ISOLATED", timeout: Duration.seconds(300), retry: Retry.none(), retention: Retention.days(1) });`,
    `const definitions = Definitions({`,
    `  tasks: [`,
    `    implement(holdDrain, async (_a, input) => { append(input.path, String(process.pid)); await sleep(input.holdMs); return ok(null); }),`,
    `  ],`,
    `});`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-drain-deadline-worker",`,
    `    isolated: { count: 1 },`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(${maxDrainSeconds}) },`,
    `    sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(${maxDrainSeconds}) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `    shutdownWaitLimit: Duration.seconds(${maxDrainSeconds}),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

function readLines(file: string): string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

/** The processes under `pid`, by the parent of each process. */
function descendantsOf(pid: number): number[] {
  const listing = spawnSync("ps", ["-ax", "-o", "pid=,ppid="], { encoding: "utf8" });

  assert.equal(listing.status, 0, listing.stderr);

  const rows = listing.stdout.trim().split("\n").map((line) => line.trim().split(/\s+/u).map(Number));
  const childrenOf = (parent: number): number[] => rows.filter((row) => row[1] === parent).map((row) => row[0] ?? 0);
  const found = childrenOf(pid);

  for (const child of found) {
    found.push(...childrenOf(child));
  }

  return found;
}

async function until(holds: () => boolean, label: string, timeoutMs = WAIT_BOUND_MS): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`timed out waiting for ${label}`);
}

async function withDrainWorker(
  label: string,
  maxDrainSeconds: number,
  body: (client: Perennial, directory: string, worker: ReturnType<typeof spawnWorker>) => Promise<void>,
  runtimePath: string = process.execPath,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-drain-deadline-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "drain_worker.ts");

      writeFileSync(scriptPath, drainWorkerScript(maxDrainSeconds), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, {}, runtimePath);
      const created = Perennial.create(SENDER_DEFS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value, directory, worker);
      } catch (cause) {
        console.log("DRAIN WORKER STDERR", worker.stderr().slice(-2000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended, 10_000, "drain worker kill");
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** A supervisor can send its stop signal to every process of the worker: the task that runs finishes in the drain. */
async function finishesAfterSigtermToEveryProcess(label: string, runtimePath: string): Promise<void> {
  await withDrainWorker(label, 20, async (client, directory, worker) => {
    const pidFile = path.join(directory, "drain.pids");
    const sent = await client.send(HOLD_DRAIN_TASK, { path: pidFile, holdMs: 3_000 });

    assert.equal(sent.kind, "SENT", JSON.stringify(sent));

    if (sent.kind !== "SENT") {
      return;
    }

    await until(() => readLines(pidFile).length > 0, "the isolated task to start");

    const workerPid = worker.child.pid;

    assert.ok(workerPid !== undefined, "the worker has a process");

    const children = descendantsOf(workerPid);

    assert.ok(children.includes(Number(readLines(pidFile)[0])), "the task runs in a child of the worker");

    // The children first: a worker that drains could give them another end.
    for (const pid of [...children, workerPid]) {
      process.kill(pid, "SIGTERM");
    }

    const ended = await client.wait(sent.run, { maxWait: Duration.seconds(30) });

    assert.equal(ended.kind, "COMPLETED", JSON.stringify(ended));

    const exit = await endedWithin(worker.ended, 30_000, "the drained worker");

    assert.deepEqual(exit, { code: 0, signal: null }, worker.stderr().slice(-2_000));
  }, runtimePath);
}

describe("worker drain deadline", () => {
  test("a running task finishes after SIGTERM to every process of its worker", async () => {
    await finishesAfterSigtermToEveryProcess("drain_whole_tree", process.execPath);
  }, TEST_TIMEOUT_MS);

  test("a running task finishes after SIGTERM to every process of its worker under Node", async () => {
    const nodePath = execFileSync("which", ["node"], { encoding: "utf8" }).trim();

    await finishesAfterSigtermToEveryProcess("drain_whole_tree_node", nodePath);
  }, TEST_TIMEOUT_MS);

  test("a task still running at the drain deadline fails as a crash that the worker records at once", async () => {
    await withDrainWorker("drain_deadline", 2, async (client, directory, worker) => {
      const pidFile = path.join(directory, "drain.pids");
      const sent = await client.send(HOLD_DRAIN_TASK, { path: pidFile, holdMs: 300_000 });

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        return;
      }

      await until(() => readLines(pidFile).length > 0, "the isolated task to start");

      const stoppedAt = Date.now();

      worker.child.kill("SIGTERM");

      const ended = await client.wait(sent.run, { maxWait: Duration.seconds(10) });
      const waitedMs = Date.now() - stoppedAt;

      await endedWithin(worker.ended, 20_000, "draining worker exit");

      assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));

      if (ended.kind === "NOT_COMPLETED") {
        assert.equal(ended.reason.code, "ATTEMPT_LOST_AT_WORKER_SHUTDOWN", JSON.stringify(ended));
      }

      assert.ok(waitedMs <= 8_000, `the end was recorded ${waitedMs}ms after SIGTERM`);
    });
  }, TEST_TIMEOUT_MS);
});
