// A timed-out shared thread task does not overlap its retry, and the next run takes a new child.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Horsies,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const TEST_TIMEOUT_MS = 120_000;
const POLL_MS = 100;

const PATH_INPUT = h.object({ path: h.string() });

const THREAD_TIMEOUT_RETRY = defineTask({
  name: "ts_thread_timeout_retry",
  input: PATH_INPUT,
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(1),
  retry: Retry.fixed({
    maxAttempts: 2,
    delay: Duration.seconds(1),
    on: ["TASK_TIMEOUT"],
  }),
  retention: Retention.days(1),
});

const THREAD_NEIGHBOUR = defineTask({
  name: "ts_thread_timeout_neighbour",
  input: PATH_INPUT,
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

const THREAD_PID = defineTask({
  name: "ts_thread_timeout_pid",
  input: h.none(),
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(20),
  retention: Retention.days(1),
});

const SENDER_DEFS = Definitions({
  tasks: [
    implement(THREAD_TIMEOUT_RETRY, async () => ok(0)),
    implement(THREAD_NEIGHBOUR, async () => ok(0)),
    implement(THREAD_PID, async () => ok(0)),
  ],
});

function threadTimeoutWorkerScript(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const waitCell = new Int32Array(new SharedArrayBuffer(4));`,
    `const append = (file, line) => appendFileSync(file, line + "\\n");`,
    `const pathInput = h.object({ path: h.string() });`,
    `const threadTimeoutRetry = defineTask({ name: "ts_thread_timeout_retry", input: pathInput, output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(1), retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: ["TASK_TIMEOUT"] }), retention: Retention.days(1) });`,
    `const threadNeighbour = defineTask({ name: "ts_thread_timeout_neighbour", input: pathInput, output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(30), retention: Retention.days(1) });`,
    `const threadPid = defineTask({ name: "ts_thread_timeout_pid", input: h.none(), output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(20), retention: Retention.days(1) });`,
    `const definitions = Definitions({`,
    `  tasks: [`,
    `    implement(threadTimeoutRetry, async (attempt, input) => {`,
    `      append(input.path, attempt.number + ":start:" + Date.now() + ":" + process.pid);`,
    `      if (attempt.number === 1) { Atomics.wait(waitCell, 0, 0, 2500); }`,
    `      append(input.path, attempt.number + ":end:" + Date.now() + ":" + process.pid);`,
    `      return ok(process.pid);`,
    `    }),`,
    `    implement(threadNeighbour, async (_a, input) => { append(input.path, String(process.pid)); Atomics.wait(waitCell, 0, 0, 5000); return ok(process.pid); }),`,
    `    implement(threadPid, async () => ok(process.pid)),`,
    `  ],`,
    `});`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });`,
    `  process.exit(code);`,
    `}`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-thread-timeout-non-overlap-worker",`,
    `    isolated: { count: 1 },`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(10) },`,
    `    sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(10) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `    shutdownWaitLimit: Duration.seconds(10),`,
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

async function withThreadTimeoutWorker(
  label: string,
  body: (client: Horsies, directory: string, worker: ReturnType<typeof spawnWorker>) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-thread-timeout-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "thread_timeout_worker.ts");

      writeFileSync(scriptPath, threadTimeoutWorkerScript(), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl);
      const created = Horsies.create(SENDER_DEFS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value, directory, worker);
      } catch (cause) {
        console.log("THREAD TIMEOUT WORKER STDERR", worker.stderr().slice(-2000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended, 10_000, "thread timeout worker kill");
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("thread timeout non-overlap", () => {
  test("a timed-out shared thread task does not overlap its retry and the next run takes a new child", async () => {
    await withThreadTimeoutWorker("thread_no_overlap", async (client, directory) => {
      const logFile = path.join(directory, "thread_retry.log");
      const neighbourMarker = path.join(directory, "thread_neighbour.pid");
      // Keep a healthy neighbour in the same child so the timed-out body returns cleanly (TASK_TIMEOUT)
      // instead of triggering immediate SIGKILL when no other task has time left.
      const neighbourSent = await client.send(THREAD_NEIGHBOUR, { path: neighbourMarker });

      assert.equal(neighbourSent.kind, "SENT", JSON.stringify(neighbourSent));

      if (neighbourSent.kind !== "SENT") {
        return;
      }

      await until(() => readLines(neighbourMarker).length > 0, "neighbour thread task to start");

      const sent = await client.send(THREAD_TIMEOUT_RETRY, { path: logFile });

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        return;
      }

      const [ended, neighbourEnd] = await Promise.all([
        client.wait(sent.run, { maxWait: Duration.seconds(40) }),
        client.wait(neighbourSent.run, { maxWait: Duration.seconds(40) }),
      ]);

      assert.equal(ended.kind, "COMPLETED", JSON.stringify(ended));
      assert.equal(neighbourEnd.kind, "COMPLETED", JSON.stringify(neighbourEnd));

      const entries = readLines(logFile).map((line) => {
        const [attempt, phase, ts, pid] = line.split(":");

        return {
          attempt: Number(attempt),
          phase,
          ts: Number(ts),
          pid: Number(pid),
        };
      });

      const a1Start = entries.find((e) => e.attempt === 1 && e.phase === "start");
      const a1End = entries.find((e) => e.attempt === 1 && e.phase === "end");
      const a2Start = entries.find((e) => e.attempt === 2 && e.phase === "start");
      const a2End = entries.find((e) => e.attempt === 2 && e.phase === "end");

      assert.ok(a1Start && a1End && a2Start && a2End, `missing attempt marks: ${JSON.stringify(entries)}`);
      assert.ok(
        a2Start.ts >= a1End.ts,
        `attempt 2 overlapped attempt 1: a1End=${a1End.ts}, a2Start=${a2Start.ts}`,
      );

      const attempts = await client.attempts(sent.run);

      assert.equal(attempts.kind, "FOUND", JSON.stringify(attempts));

      if (attempts.kind === "FOUND") {
        assert.equal(attempts.value.length, 2, JSON.stringify(attempts.value));
      }

      await new Promise<void>((resolve) => setTimeout(resolve, 500));

      const nextSent = await client.send(THREAD_PID, null);

      assert.equal(nextSent.kind, "SENT", JSON.stringify(nextSent));

      if (nextSent.kind !== "SENT") {
        return;
      }

      const nextEnd = await client.wait(nextSent.run, { maxWait: Duration.seconds(25) });

      assert.equal(nextEnd.kind, "COMPLETED", JSON.stringify(nextEnd));

      if (nextEnd.kind === "COMPLETED") {
        assert.notEqual(nextEnd.value, a1Start.pid, "next thread task ran in the retired child");
      }
    });
  }, TEST_TIMEOUT_MS);
});
