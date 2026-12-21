// Isolated child process recycling, on live workers: a child retires after the configured count of attempts and
// after an attempt whose process holds more memory than its limit. Later tasks run on new child processes.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 180_000;
const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const PROFILE_VAR = "HORSIES_RECYCLE_PROFILE";
const POLL_MS = 150;

const PID_TASK = defineTask({
  name: "ts_recycle_pid",
  input: h.int(),
  output: h.int(),
  execution: "ISOLATED",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const MEMORY_TASK = defineTask({
  name: "ts_recycle_memory",
  input: h.int(),
  output: h.int(),
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const SENDER_DEFINITIONS = Definitions({
  tasks: [implement(PID_TASK, async () => ok(0)), implement(MEMORY_TASK, async () => ok(0))],
});

function workerSource(): string {
  return [
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const pidTask = defineTask({ name: "ts_recycle_pid", input: h.int(), output: h.int(), execution: "ISOLATED", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) });`,
    `const memoryTask = defineTask({ name: "ts_recycle_memory", input: h.int(), output: h.int(), execution: "ISOLATED", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });`,
    `const definitions = Definitions({`,
    `  tasks: [`,
    `    implement(pidTask, async () => ok(process.pid)),`,
    `    implement(memoryTask, async (_a, megabytes) => {`,
    `      const held = globalThis.__horsiesRecycleHeld ?? [];`,
    `      held.push(Buffer.alloc(megabytes * 1024 * 1024, 1));`,
    `      globalThis.__horsiesRecycleHeld = held;`,
    `      throw new Error("failed after using memory on purpose");`,
    `    }),`,
    `  ],`,
    `});`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });`,
    `  process.exit(code);`,
    `}`,
    `const profile = process.env[${JSON.stringify(PROFILE_VAR)}] ?? "count";`,
    `const isolated = profile === "memory"`,
    `  ? { count: 1, recycleAboveMemoryBytes: 150 * 1024 * 1024 }`,
    `  : { count: 1, recycleAfterCount: 2 };`,
    `const created = Horsies.create(definitions, { database: { url: process.env.HORSIES_CLI_DB_URL ?? "" }, worker: { name: "ts-recycle-" + profile, isolated, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) } });`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

async function sendReady<O extends { readonly kind: string; readonly reason?: { readonly retry?: string } }>(
  call: () => Promise<O>,
): Promise<Extract<O, { readonly kind: "SENT" }>> {
  const deadline = Date.now() + 60_000;

  for (;;) {
    const outcome = await call();

    if (outcome.kind === "SENT") {
      return outcome as Extract<O, { readonly kind: "SENT" }>;
    }

    if (outcome.reason?.retry !== "LATER" || Date.now() > deadline) {
      assert.fail(`send did not commit: ${JSON.stringify(outcome)}`);
    }

    await new Promise<void>((resolve) => setTimeout(resolve, POLL_MS));
  }
}

type PidRun = ReturnType<typeof PID_TASK.ref>;

async function completedNumber(client: Horsies, run: PidRun, maxWait: Duration): Promise<number> {
  const outcome = await client.wait(run, { maxWait });

  assert.equal(outcome.kind, "COMPLETED", JSON.stringify(outcome));

  if (outcome.kind !== "COMPLETED") {
    throw new Error(`run did not complete with a number: ${JSON.stringify(outcome)}`);
  }

  return outcome.value;
}

async function withRecycleWorker(
  label: string,
  profile: "count" | "memory",
  body: (client: Horsies) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-recycle-live-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "recycle_worker.ts");

      writeFileSync(scriptPath, workerSource(), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, { [PROFILE_VAR]: profile });
      const created = Horsies.create(SENDER_DEFINITIONS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value);
      } catch (cause) {
        console.log("RECYCLE WORKER STDERR", worker.stderr().slice(-3000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended, 10_000, "recycle worker kill").catch(() => undefined);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("isolated child process recycling on live workers", () => {
  test("a child retires after the configured count of attempts and later tasks run on new children", async () => {
    await withRecycleWorker("recycle_count", "count", async (client) => {
      const pids: number[] = [];

      for (let index = 0; index < 6; index += 1) {
        const sent = await sendReady(() => client.send(PID_TASK, index));

        pids.push(await completedNumber(client, sent.run, Duration.seconds(WAIT_BOUND_MS)));
      }

      assert.equal(pids.length, 6, JSON.stringify(pids));
      assert.ok(new Set(pids).size >= 3, `expected fresh child PIDs, got ${JSON.stringify(pids)}`);
      assert.notEqual(pids[0], pids[2], `the child did not retire after its two attempts: ${JSON.stringify(pids)}`);
    });
  }, TEST_TIMEOUT_MS);

  test("a child above its memory limit is replaced and later tasks run on more children than the pool size", async () => {
    await withRecycleWorker("recycle_memory", "memory", async (client) => {
      const pids: number[] = [];

      for (let index = 0; index < 3; index += 1) {
        const failed = await sendReady(() => client.send(MEMORY_TASK, 200));
        const outcome = await client.wait(failed.run, { maxWait: Duration.seconds(90) });

        assert.equal(outcome.kind, "NOT_COMPLETED", JSON.stringify(outcome));

        if (outcome.kind === "NOT_COMPLETED") {
          assert.equal(outcome.reason.kind, "SYSTEM_FAILURE", JSON.stringify(outcome));
          assert.equal(outcome.reason.code, "UNHANDLED_EXCEPTION", JSON.stringify(outcome));
        }

        const later = await sendReady(() => client.send(PID_TASK, index));

        pids.push(await completedNumber(client, later.run, Duration.seconds(60)));
      }

      assert.ok(new Set(pids).size > 1, `every later task ran on one child (pool size 1): ${JSON.stringify(pids)}`);
    });
  }, TEST_TIMEOUT_MS);
});
