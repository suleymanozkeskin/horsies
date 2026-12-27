// A process that has the child marker of a worker, and whose worker is gone (the marker names another process than its
// parent), ends with the code of a child with no parent. It never serves as a worker of its own. On Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { BIN_PATH, DEFAULT_TASKS_SOURCE, endedWithin, spawnWorker, workerModuleSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 90_000;
const END_BOUND_MS = 20_000;

/** `PARENT_GONE` of the exit codes of a child. */
const PARENT_GONE_EXIT_CODE = 71;

/** The parent of this test process: alive, and not the parent of the process that the test starts. */
const ANOTHER_PROCESS = process.ppid;
const MARKER = ["--perennial-child", "7", String(ANOTHER_PROCESS)];
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;

const ENTRIES = {
  "app.serve() of a program script": (modulePath: string) => [modulePath, ...MARKER],
  "the worker command": (modulePath: string) => [BIN_PATH, "worker", modulePath, ...MARKER],
} as const;

const SERVES_AT_THE_END = `const stopped = await app.serve();\nprocess.exit(stopped.kind === "OK" ? 0 : 3);\n`;

describe("a process with the child marker of a worker that is gone", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    for (const [entry, argumentsOf] of Object.entries(ENTRIES)) {
      test(`ends with ${String(PARENT_GONE_EXIT_CODE)} and serves nothing: ${entry} [${runtime}]`, async () => {
        const directory = mkdtempSync(path.join(tmpdir(), "perennial-no-parent-"));

        try {
          await withTempDatabase(`no_parent_${runtime}`, async (databaseUrl) => {
            const modulePath = path.join(directory, "entry.ts");
            const source = workerModuleSource(DEFAULT_TASKS_SOURCE);

            writeFileSync(modulePath, entry === "the worker command" ? source : source + SERVES_AT_THE_END, "utf8");

            const started = spawnWorker(argumentsOf(modulePath), databaseUrl, {}, runtimePath);

            try {
              const end = await endedWithin(started.ended, END_BOUND_MS, `the process with the marker; stderr=${started.stderr()}`);

              assert.deepEqual(end, { code: PARENT_GONE_EXIT_CODE, signal: null }, started.stderr());
            } finally {
              started.child.kill("SIGKILL");
            }
          });
        } finally {
          rmSync(directory, { recursive: true, force: true });
        }
      }, TIMEOUT_MS);
    }
  }
});
