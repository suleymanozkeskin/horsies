// A task still running at the worker drain deadline fails as a crash that the worker records at once.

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

const HOLD_DRAIN_TASK = defineTask({
  name: "ts_drain_deadline_hold",
  input: PATH_INPUT,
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
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));`,
    `const append = (file, line) => appendFileSync(file, line + "\\n");`,
    `const pathInput = h.object({ path: h.string() });`,
    `const holdDrain = defineTask({ name: "ts_drain_deadline_hold", input: pathInput, output: h.none(), execution: "ISOLATED", timeout: Duration.seconds(300), retry: Retry.none(), retention: Retention.days(1) });`,
    `const definitions = Definitions({`,
    `  tasks: [`,
    `    implement(holdDrain, async (_a, input) => { append(input.path, String(process.pid)); await sleep(300_000); return ok(null); }),`,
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
  body: (client: Horsies, directory: string, worker: ReturnType<typeof spawnWorker>) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-drain-deadline-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "drain_worker.ts");

      writeFileSync(scriptPath, drainWorkerScript(maxDrainSeconds), "utf8");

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

describe("worker drain deadline", () => {
  test("a task still running at the drain deadline fails as a crash that the worker records at once", async () => {
    await withDrainWorker("drain_deadline", 2, async (client, directory, worker) => {
      const pidFile = path.join(directory, "drain.pids");
      const sent = await client.send(HOLD_DRAIN_TASK, { path: pidFile });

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
        assert.ok(
          ended.reason.code === "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" ||
            ended.reason.code === "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
          `unexpected end code: ${JSON.stringify(ended)}`,
        );
      }

      assert.ok(waitedMs <= 8_000, `the crash was recorded ${waitedMs}ms after SIGTERM`);
    });
  }, TEST_TIMEOUT_MS);
});
