// The return of a task body fixes the end of its attempt, on a live worker: a body that returns before its timeout
// completes, also when the timeout passes while the package encodes its value. For each execution kind, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from "../../perennial/src/index.ts";
import { BIN_PATH, endedWithin, spawnWorker, untilLive, workerModuleSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const EXECUTIONS = ["SHARED_ASYNC", "SHARED_THREAD", "ISOLATED"] as const;

/** The value of each body needs 2 s to encode: longer than the timeout of 1 s, and below the 5 s of a blocked loop. */
const TASKS_SOURCE = [
  `const slowToEncode = () => {`,
  `  let isRead = false;`,
  `  return {`,
  `    get number() {`,
  `      const until = performance.now() + (isRead ? 0 : 2_000);`,
  `      isRead = true;`,
  `      while (performance.now() < until) { /* the encode of a large value */ }`,
  `      return 7;`,
  `    },`,
  `  };`,
  `};`,
  `const implementations = ${JSON.stringify(EXECUTIONS)}.map((execution) => implement(`,
  `  defineTask({ name: "returns_in_time_" + execution, input: h.none(), output: h.object({ number: h.int() }), execution, timeout: Duration.seconds(1), retention: Retention.days(1) }),`,
  `  async () => ok(slowToEncode()),`,
  `));`,
].join("\n");

const WORKER_OPTIONS = "isolated: { count: 1 }, sharedThread: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) }";

const TASKS = EXECUTIONS.map((execution) =>
  defineTask({ name: `returns_in_time_${execution}`, input: h.none(), output: h.object({ number: h.int() }), execution, timeout: Duration.seconds(1), retention: Retention.days(1) }),
);

const DEFINITIONS = Definitions({ tasks: TASKS.map((task) => implement(task, async () => ok({ number: 0 }))) });

/** Sends `task` and gives its end: the value of a completed run, or the whole outcome. */
async function endOf(app: Perennial, task: (typeof TASKS)[number]): Promise<unknown> {
  const sent = await app.send(task, null);

  assert.ok(sent.kind === "SENT", JSON.stringify(sent));

  const end = await app.wait(sent.run, { maxWait: Duration.seconds(40) });

  return end.kind === "COMPLETED" ? end.value : end;
}

describe("a body that returns before its timeout", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`completes when the encode of its value passes the timeout [${runtime}]`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-return-in-time-"));

      try {
        await withTempDatabase(`return_in_time_${runtime}`, async (databaseUrl) => {
          const modulePath = path.join(directory, "worker_module.ts");

          writeFileSync(modulePath, workerModuleSource(TASKS_SOURCE, WORKER_OPTIONS), "utf8");

          const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl, {}, runtimePath);
          const created = Perennial.create(DEFINITIONS, { database: { url: databaseUrl } });

          assert.ok(created.kind === "OK", JSON.stringify(created));

          try {
            await untilLive(created.value, worker.stderr);

            const ends = await Promise.all(TASKS.map((task) => endOf(created.value, task)));

            // guarantee: X8
            assert.deepEqual(ends, EXECUTIONS.map(() => ({ number: 7 })), worker.stderr());
          } finally {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended);
            await created.value.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }
});
