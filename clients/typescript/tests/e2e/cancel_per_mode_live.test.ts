// An operator cancel refuses a running body with ONLY_IF_NOT_RUNNING and stops it with STOP_IF_RUNNING in each
// execution mode.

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
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { stateCodeText } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const TEST_TIMEOUT_MS = 120_000;
const POLL_MS = 100;

const PATH_INPUT = h.object({ path: h.string() });

const CANCEL_ISOLATED = defineTask({
  name: "ts_cancel_per_mode_isolated",
  input: PATH_INPUT,
  output: h.none(),
  execution: "ISOLATED",
  cancelGrace: Duration.seconds(2),
  timeout: Duration.seconds(100),
  retention: Retention.days(1),
});

const CANCEL_SHARED_ASYNC = defineTask({
  name: "ts_cancel_per_mode_shared_async",
  input: PATH_INPUT,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: Duration.seconds(100),
  retention: Retention.days(1),
});

const CANCEL_SHARED_THREAD = defineTask({
  name: "ts_cancel_per_mode_shared_thread",
  input: PATH_INPUT,
  output: h.none(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(100),
  retention: Retention.days(1),
});

const SENDER_DEFS = Definitions({
  tasks: [
    implement(CANCEL_ISOLATED, async () => ok(null)),
    implement(CANCEL_SHARED_ASYNC, async () => ok(null)),
    implement(CANCEL_SHARED_THREAD, async () => ok(null)),
  ],
});

function cancelWorkerScript(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Horsies, Retention, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const waitCell = new Int32Array(new SharedArrayBuffer(4));`,
    `const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));`,
    `const append = (file, line) => appendFileSync(file, line + "\\n");`,
    `const pathInput = h.object({ path: h.string() });`,
    `const cancelIso = defineTask({ name: "ts_cancel_per_mode_isolated", input: pathInput, output: h.none(), execution: "ISOLATED", cancelGrace: Duration.seconds(2), timeout: Duration.seconds(100), retention: Retention.days(1) });`,
    `const cancelAsync = defineTask({ name: "ts_cancel_per_mode_shared_async", input: pathInput, output: h.none(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(2), timeout: Duration.seconds(100), retention: Retention.days(1) });`,
    `const cancelThread = defineTask({ name: "ts_cancel_per_mode_shared_thread", input: pathInput, output: h.none(), execution: "SHARED_THREAD", timeout: Duration.seconds(100), retention: Retention.days(1) });`,
    `const asyncStopBody = async (attempt, input) => {`,
    `  append(input.path, String(process.pid));`,
    `  for (let i = 0; i < 2000; i += 1) {`,
    `    if (attempt.stopRequest().kind === "STOP_REQUESTED") return ok(null);`,
    `    await sleep(50);`,
    `  }`,
    `  return ok(null);`,
    `};`,
    `const definitions = Definitions({`,
    `  tasks: [`,
    `    implement(cancelIso, asyncStopBody),`,
    `    implement(cancelAsync, asyncStopBody),`,
    `    implement(cancelThread, async (attempt, input) => {`,
    `      append(input.path, String(process.pid));`,
    `      for (let i = 0; i < 2000; i += 1) {`,
    `        if (attempt.stopRequest().kind === "STOP_REQUESTED") return ok(null);`,
    `        Atomics.wait(waitCell, 0, 0, 50);`,
    `      }`,
    `      return ok(null);`,
    `    }),`,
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
    `    name: "ts-cancel-per-mode-worker",`,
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

async function withCancelWorker(
  label: string,
  body: (client: Horsies, directory: string, worker: ReturnType<typeof spawnWorker>) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-cancel-per-mode-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "cancel_worker.ts");

      writeFileSync(scriptPath, cancelWorkerScript(), "utf8");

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
        console.log("CANCEL WORKER STDERR", worker.stderr().slice(-2000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended, 10_000, "cancel worker kill");
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("operator cancel per execution mode", () => {
  const runCancelPerMode = async (
    mode: "ISOLATED" | "SHARED_ASYNC" | "SHARED_THREAD",
    taskDef: typeof CANCEL_ISOLATED | typeof CANCEL_SHARED_ASYNC | typeof CANCEL_SHARED_THREAD,
  ): Promise<void> => {
    await withCancelWorker(`cancel_${mode.toLowerCase()}`, async (client, directory) => {
      const marker = path.join(directory, `cancel_${mode}.marker`);
      const sent = await client.send(taskDef, { path: marker });

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        return;
      }

      await until(() => readLines(marker).length > 0, `${mode} body to start`);

      const refused = await client.cancel(sent.run, {
        scope: "ONLY_IF_NOT_RUNNING",
        reason: "not while it runs",
      });

      assert.equal(refused.kind, "NOT_APPLIED", JSON.stringify(refused));

      if (refused.kind === "NOT_APPLIED") {
        assert.equal(refused.reason.code, "CANCEL_REFUSED_TASK_RUNNING", JSON.stringify(refused));
      }

      const still = await client.state(sent.run);

      assert.equal(still.kind, "FOUND", JSON.stringify(still));

      if (still.kind === "FOUND") {
        assert.equal(stateCodeText(still.value.state), "RUNNING", JSON.stringify(still.value));
      }

      const stopped = await client.cancel(sent.run, {
        scope: "STOP_IF_RUNNING",
        reason: "stop it",
      });

      assert.equal(stopped.kind, "APPLIED", JSON.stringify(stopped));

      const ended = await client.wait(sent.run, { maxWait: Duration.seconds(30) });

      assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));

      if (ended.kind === "NOT_COMPLETED") {
        assert.equal(ended.reason.kind, "CANCELLED", JSON.stringify(ended));
      }
    });
  };

  test("an operator cancel refuses a running body with ONLY_IF_NOT_RUNNING and stops it with STOP_IF_RUNNING [ISOLATED]", async () => {
    await runCancelPerMode("ISOLATED", CANCEL_ISOLATED);
  }, TEST_TIMEOUT_MS);

  test("an operator cancel refuses a running body with ONLY_IF_NOT_RUNNING and stops it with STOP_IF_RUNNING [SHARED_ASYNC]", async () => {
    await runCancelPerMode("SHARED_ASYNC", CANCEL_SHARED_ASYNC);
  }, TEST_TIMEOUT_MS);

  test("an operator cancel refuses a running body with ONLY_IF_NOT_RUNNING and stops it with STOP_IF_RUNNING [SHARED_THREAD]", async () => {
    await runCancelPerMode("SHARED_THREAD", CANCEL_SHARED_THREAD);
  }, TEST_TIMEOUT_MS);
});
