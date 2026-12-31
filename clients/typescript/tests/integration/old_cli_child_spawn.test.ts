// The task children of `perennial worker <module>`: the worker starts its children with the arguments of the CLI plus the
// socket descriptor and its pid, so the command must start such a process as a child. A promise that 0.9.0 does not keep would be a
// `test.failing`; none is left. The test stops every process that it started, by pid.
// Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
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

/** The most rounds that the stop of the processes takes. */
const STOP_ROUNDS = 20;

function pidsOf(modulePath: string): number[] {
  // The host sets the length of the listing: with many long command lines it is above the 1 MiB that is the default.
  const listing = execFileSync("ps", ["-eo", "pid,command"], { encoding: "utf8", maxBuffer: Number.POSITIVE_INFINITY });

  return listing
    .split("\n")
    .filter((line) => line.includes(`tools/bin.ts worker ${modulePath}`))
    .map((line) => Number.parseInt(line.trim().split(/\s+/u)[0] ?? "", 10))
    .filter((pid) => Number.isSafeInteger(pid));
}

function stopAll(modulePath: string): void {
  for (let round = 0; round < STOP_ROUNDS; round += 1) {
    const pids = pidsOf(modulePath);

    if (pids.length === 0) {
      return;
    }

    for (const pid of pids) {
      try {
        process.kill(pid, "SIGKILL");
      } catch {
        // The process ended on its own.
      }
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
        const client = Perennial.create(Definitions({}), { database: { url: databaseUrl } });

        assert.ok(client.kind === "OK");

        try {
          await untilLive(client.value, worker.stderr);
          await new Promise((resolve) => setTimeout(resolve, OBSERVE_MS));

          const counted = pidsOf(modulePath).length;

          stopAll(modulePath);
          assert.ok(counted <= MOST_PROCESSES, `${String(counted)} processes run the module after ${String(OBSERVE_MS)} ms`);
        } finally {
          stopAll(modulePath);
          await client.value.close();
        }
      });
    } finally {
      stopAll(modulePath);
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
