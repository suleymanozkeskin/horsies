// A task that crashes in every attempt under a bounded retry on a crash ends after its last attempt, and the
// worker serves on.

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
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const TEST_TIMEOUT_MS = 120_000;
const CRASH_RETRY_ATTEMPTS = 3;

const CRASH_RETRY_CODES = [
  "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
  "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS",
  "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED",
  "ATTEMPT_LOST_WITH_WORKER",
  "ATTEMPT_LOST_AT_WORKER_SHUTDOWN",
  "ATTEMPT_LOST_SEAT_LEASE_EXPIRED",
  "ATTEMPT_LOST_SEAT_DEFECT",
  "NEIGHBOUR_BLOCKED_LOOP",
  "NEIGHBOUR_STUCK",
] as const;

const PATH_INPUT = h.object({ path: h.string() });

const CRASH_EVERY_TASK = defineTask({
  name: "ts_crash_retry_every_attempt",
  input: PATH_INPUT,
  output: h.none(),
  execution: "ISOLATED",
  timeout: Duration.seconds(30),
  retry: Retry.fixed({
    maxAttempts: CRASH_RETRY_ATTEMPTS,
    delay: Duration.seconds(1),
    on: CRASH_RETRY_CODES,
  }),
  retention: Retention.days(1),
});

const ECHO_TASK = defineTask({
  name: "ts_crash_retry_echo",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(20),
  retention: Retention.days(1),
});

const SENDER_DEFS = Definitions({
  tasks: [
    implement(CRASH_EVERY_TASK, async () => ok(null)),
    implement(ECHO_TASK, async (_a, n) => ok(n)),
  ],
});

function crashRetryWorkerScript(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const append = (file, line) => appendFileSync(file, line + "\\n");`,
    `const pathInput = h.object({ path: h.string() });`,
    `const crashEvery = defineTask({ name: "ts_crash_retry_every_attempt", input: pathInput, output: h.none(), execution: "ISOLATED", timeout: Duration.seconds(30), retry: Retry.fixed({ maxAttempts: ${CRASH_RETRY_ATTEMPTS}, delay: Duration.seconds(1), on: ${JSON.stringify(CRASH_RETRY_CODES)} }), retention: Retention.days(1) });`,
    `const echoTask = defineTask({ name: "ts_crash_retry_echo", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });`,
    `const definitions = Definitions({`,
    `  tasks: [`,
    `    implement(crashEvery, async (attempt, input) => { append(input.path, attempt.number + ":" + process.pid); process.kill(process.pid, "SIGKILL"); return ok(null); }),`,
    `    implement(echoTask, async (_a, n) => ok(n * 2)),`,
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
    `    name: "ts-crash-retry-worker",`,
    `    isolated: { count: 1 },`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `    shutdownWaitLimit: Duration.seconds(5),`,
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

async function withCrashRetryWorker(
  label: string,
  body: (client: Horsies, directory: string, worker: ReturnType<typeof spawnWorker>) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-crash-retry-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "crash_retry_worker.ts");

      writeFileSync(scriptPath, crashRetryWorkerScript(), "utf8");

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
        console.log("CRASH RETRY WORKER STDERR", worker.stderr().slice(-2000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended, 10_000, "crash retry worker kill");
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("crash retry bounded", () => {
  test("a task that crashes in every attempt under a retry on a crash ends after its last attempt and the worker serves on", async () => {
    await withCrashRetryWorker("crash_retry", async (client, directory) => {
      const startFile = path.join(directory, "crash.starts");
      const sent = await client.send(CRASH_EVERY_TASK, { path: startFile });

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        return;
      }

      const ended = await client.wait(sent.run, { maxWait: Duration.seconds(60) });

      await new Promise<void>((resolve) => setTimeout(resolve, CRASH_RETRY_ATTEMPTS * 1_000));

      const attempts = await client.attempts(sent.run);
      const laterSent = await client.send(ECHO_TASK, 4);

      assert.equal(laterSent.kind, "SENT", JSON.stringify(laterSent));

      if (laterSent.kind !== "SENT") {
        return;
      }

      const laterEnd = await client.wait(laterSent.run, { maxWait: Duration.seconds(25) });

      assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));

      if (ended.kind === "NOT_COMPLETED") {
        assert.equal(ended.reason.code, "ATTEMPT_CRASHED_ITS_CHILD_PROCESS", JSON.stringify(ended));
      }

      assert.equal(attempts.kind, "FOUND", JSON.stringify(attempts));

      if (attempts.kind === "FOUND") {
        assert.equal(attempts.value.length, CRASH_RETRY_ATTEMPTS, JSON.stringify(attempts.value));
      }

      assert.deepEqual(
        readLines(startFile).map((line) => line.split(":")[0]),
        ["1", "2", "3"],
      );
      assert.equal(laterEnd.kind, "COMPLETED", JSON.stringify(laterEnd));

      if (laterEnd.kind === "COMPLETED") {
        assert.equal(laterEnd.value, 8);
      }
    });
  }, TEST_TIMEOUT_MS);
});
