// The package in the worker threads of one process, one thread after the other, as a test runner with a thread pool uses
// it: the end of the thread that loaded the addon first does not stop the bodies of a later thread. On Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import path from "node:path";
import { describe, test } from "bun:test";

import { withTempDatabase } from "../support/pg.ts";

const CASE_BOUND_MS = 90_000;
const THREADS_CASE = path.resolve(import.meta.dirname, "../support/worker_threads_case.ts");
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;

/** The environment of a process whose main thread loads no addon: no preload of the dev addon. */
function withoutPreload(): NodeJS.ProcessEnv {
  const { BUN_OPTIONS: _bun, NODE_OPTIONS: _node, ...rest } = process.env;

  return rest;
}

describe("the package in worker threads of one process", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`a later thread runs a task body after the thread that loaded the addon first ended [${runtime}]`, async () => {
      await withTempDatabase(`threads_${runtime}`, async (databaseUrl) => {
        const ended = spawnSync(runtimePath, [THREADS_CASE, databaseUrl], { encoding: "utf8", env: withoutPreload(), timeout: CASE_BOUND_MS });

        assert.equal(ended.status, 0, `signal=${String(ended.signal)} stderr=${ended.stderr}`);
        assert.deepEqual(ended.stdout.trim().split("\n"), ["thread 1: COMPLETED", "thread 2: COMPLETED"]);
      });
    }, CASE_BOUND_MS + 30_000);
  }
});
