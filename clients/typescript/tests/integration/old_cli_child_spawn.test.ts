// The task children of `perennial worker <module>`: the worker starts its children with the arguments of the CLI plus the
// socket descriptor and its pid, so the command must start such a process as a child. A promise that 0.9.0 does not keep would be a
// `test.failing`; none is left. The test stops every process that it started, by pid.
// Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, Perennial } from "../../perennial/src/index.ts";
import { BIN_PATH, DEFAULT_TASKS_SOURCE, spawnWorker, untilLive, workerModuleSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

/** How long the worker runs after it is live before the processes are counted. */
const OBSERVE_MS = 2_000;

/** The most processes that one worker with one shared async process may have: itself, its child and a handler child. */
const MOST_PROCESSES = 3;

/** The most levels of processes below the worker that the count follows. A worker that starts its children as workers again
 * has one more level for each start; two levels are more than the worker of this test may have. */
const LEVELS = 8;

/** The children of `parents`, by their parent id. Throws when `pgrep` does not run. */
function childrenOf(parents: readonly number[]): number[] {
  const found = spawnSync("pgrep", ["-P", parents.join(",")], { encoding: "utf8" });

  // 0: some, 1: none.
  assert.ok(found.status === 0 || found.status === 1, `pgrep: ${String(found.error ?? found.stderr)}`);

  return found.stdout.split("\n").filter((line) => line !== "").map(Number);
}

/** The worker and every process below it, the worker first. */
function processesOf(worker: number): number[] {
  const all = [worker];
  let level = [worker];

  for (let depth = 0; depth < LEVELS && level.length > 0; depth += 1) {
    level = childrenOf(level);
    all.push(...level);
  }

  return all;
}

/** Kills the worker first, so that it starts no child again, then the processes that were below it. */
function stopAll(worker: number): void {
  for (const pid of processesOf(worker)) {
    try {
      process.kill(pid, "SIGKILL");
    } catch {
      // The process ended on its own.
    }
  }
}

describe("the worker command starts its children", () => {
  test("a worker with one shared async process has at most 3 processes, not one for each restart of a child", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-children-"));
    const modulePath = path.join(directory, "worker_module.ts");

    writeFileSync(modulePath, workerModuleSource(DEFAULT_TASKS_SOURCE), "utf8");

    try {
      await withTempDatabase("cli_children", async (databaseUrl) => {
        const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
        const workerPid = worker.child.pid;

        assert.ok(workerPid !== undefined, "the worker did not start");

        try {
          const client = Perennial.create(Definitions({}), { database: { url: databaseUrl } });

          assert.ok(client.kind === "OK");

          try {
            await untilLive(client.value, worker.stderr);
          } finally {
            await client.value.close();
          }

          await new Promise((resolve) => setTimeout(resolve, OBSERVE_MS));

          const counted = processesOf(workerPid).length;

          assert.ok(counted >= 2, "the worker has no child: the count sees nothing");
          assert.ok(counted <= MOST_PROCESSES, `${String(counted)} processes of the worker after ${String(OBSERVE_MS)} ms`);
        } finally {
          stopAll(workerPid);
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
