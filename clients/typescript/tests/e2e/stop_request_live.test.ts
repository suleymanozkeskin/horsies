// The stop request that reaches a running attempt (`attempt.stopRequest()`), on a real worker process: a passed timeout
// delivers TIMEOUT_PASSED, a draining worker delivers WORKER_DRAINING, no request reads NO_STOP_REQUEST, and the first
// cause stays. The body writes each distinct answer to a file. Needs the addon and the test database.

import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";

import { Definitions, defineTask, Duration, h, Horsies, implement, ok, Retention } from "../../horsies/src/index.ts";
import { endedWithin, spawnWorker, untilLive, workerScriptSource, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

const POLL_MS = 100;

/** The tasks of the worker module: each polls its stop request and writes each distinct answer, one per line. */
const TASKS_SOURCE = `
import { appendFileSync } from "node:fs";

const record = (name, text) => appendFileSync(process.env.HORSIES_STOP_FILE + "." + name, text + "\\n");
const make = (name, timeoutSeconds) => defineTask({ name, input: h.none(), output: h.none(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(timeoutSeconds), retention: Retention.days(1) });
const timesOut = make("stop_times_out", 2);
const draining = make("stop_draining", 120);
const body = (name) => async (attempt) => {
  let last = "";
  for (let i = 0; i < 400; i += 1) {
    const request = attempt.stopRequest();
    const text = request.kind === "STOP_REQUESTED" ? request.cause : request.kind;
    if (text !== last) { record(name, text); last = text; }
    if (request.kind === "STOP_REQUESTED") { await new Promise((resolve) => setTimeout(resolve, 300)); return ok(null); }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  return ok(null);
};
const implementations = [implement(timesOut, body("timesOut")), implement(draining, body("draining"))];
`;

const makeTask = (name: string, timeoutSeconds: number) =>
  defineTask({ name, input: h.none(), output: h.none(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(timeoutSeconds), retention: Retention.days(1) });

const TIMES_OUT = makeTask("stop_times_out", 2);
const DRAINING = makeTask("stop_draining", 120);

/** The sender knows the two tasks and runs none. */
const SENDER_DEFINITIONS = Definitions({
  tasks: [implement(TIMES_OUT, async () => ok(null)), implement(DRAINING, async () => ok(null))],
});

async function until(holds: () => boolean, label: string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`timed out waiting for ${label}`);
}

function lines(file: string): string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

async function withWorker(label: string, body: (client: Horsies, stopFile: string, worker: ReturnType<typeof spawnWorker>) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-stop-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");
      const stopFile = path.join(directory, "seen");

      writeFileSync(scriptPath, workerScriptSource(TASKS_SOURCE), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, { HORSIES_STOP_FILE: stopFile });
      const client = Horsies.create(SENDER_DEFINITIONS, { database: { url: databaseUrl } });

      assert.ok(client.kind === "OK");

      try {
        await untilLive(client.value, worker.stderr);
        await body(client.value, stopFile, worker);
      } catch (cause) {
        console.log("WORKER STDERR", worker.stderr().slice(-2000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await client.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("the stop request of a running attempt, on a worker process", () => {
  test("a passed timeout delivers TIMEOUT_PASSED after NO_STOP_REQUEST, and the first cause stays", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withWorker("stop_timeout", async (client, stopFile) => {
      const sent = await client.send(TIMES_OUT, null);

      assert.equal(sent.kind, "SENT");

      if (sent.kind !== "SENT") {
        return;
      }

      const ended = await client.wait(sent.run, { maxWait: Duration.seconds(25) });

      assert.equal(ended.kind, "NOT_COMPLETED");
      assert.equal(ended.kind === "NOT_COMPLETED" ? ended.reason.code : undefined, "TASK_TIMEOUT");
      await until(() => lines(`${stopFile}.timesOut`).includes("TIMEOUT_PASSED"), "the timeout cause");
      assert.deepEqual(lines(`${stopFile}.timesOut`), ["NO_STOP_REQUEST", "TIMEOUT_PASSED"]);
    });
  });

  test("a draining worker delivers WORKER_DRAINING to a running attempt, and the worker exits with 0", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withWorker("stop_drain", async (client, stopFile, worker) => {
      const sent = await client.send(DRAINING, null);

      assert.equal(sent.kind, "SENT");

      await until(() => lines(`${stopFile}.draining`).includes("NO_STOP_REQUEST"), "the start of the attempt");

      const health = await client.ops.health();

      assert.ok(health.kind === "FOUND");

      const live = health.value.workers.find((candidate) => candidate.state === "LIVE");

      assert.ok(live !== undefined);

      const drained = await client.ops.drainWorker(live.id, { reason: "stop request test" });

      assert.equal(drained.kind, "APPLIED");
      await until(() => lines(`${stopFile}.draining`).includes("WORKER_DRAINING"), "the drain cause");
      assert.deepEqual(lines(`${stopFile}.draining`), ["NO_STOP_REQUEST", "WORKER_DRAINING"]);
      assert.deepEqual(await endedWithin(worker.ended), { code: 0, signal: null });
    });
  });
});
