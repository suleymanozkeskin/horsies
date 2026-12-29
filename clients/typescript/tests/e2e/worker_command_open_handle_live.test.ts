// `perennial worker <module>` ends its process after the drain and `perennial check <module>` after its report, also when the
// module of the user holds an open handle (a timer, a client that connects at import). A cleanup of the module ends first,
// within the shutdown wait limit of the worker. Real processes, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { OPEN_WORK_LIMIT_MS } from "../../perennial/src/engine/process_end.ts";
import { Definitions, Perennial } from "../../perennial/src/index.ts";
import { BIN_PATH, DEFAULT_TASKS_SOURCE, endedWithin, spawnWorker, untilLive, workerModuleSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;

/** Above the longest end of an idle child: its stop wait of 10 seconds. */
const END_BOUND_MS = 25_000;
const CHECK_BOUND_MS = 20_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;

const HANDLES = {
  "no open handle": "",
  "an open timer": "setInterval(() => undefined, 60_000);\n",
} as const;

/** Longer than the time that open work with no cleanup has. */
const CLEANUP_MS = OPEN_WORK_LIMIT_MS + 2_000;
const CLEANED_UP = "the module cleaned up";

/** Runs the worker command on a module of `source` until it is live, and stops it with SIGTERM. Gives how its process ended. */
async function stoppedWorker(runtimePath: string, label: string, source: string): Promise<{ readonly end: { readonly code: number | null; readonly signal: string | null }; readonly stderr: string; readonly tookMs: number }> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-open-handle-"));

  try {
    return await withTempDatabase(label, async (databaseUrl) => {
      const modulePath = path.join(directory, "worker_module.ts");

      writeFileSync(modulePath, source, "utf8");

      const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl, {}, runtimePath);
      const created = Perennial.create(Definitions({}), { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        await untilLive(created.value, worker.stderr);

        const signalledAt = Date.now();

        worker.child.kill("SIGTERM");

        const end = await endedWithin(worker.ended, END_BOUND_MS, `the worker process after SIGTERM; stderr=${worker.stderr()}`);

        return { end, stderr: worker.stderr(), tookMs: Date.now() - signalledAt };
      } finally {
        worker.child.kill("SIGKILL");
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("the end of the check command", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`writes its whole report and exits when its module holds an open timer [${runtime}]`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-open-handle-"));

      try {
        const modulePath = path.join(directory, "worker_module.ts");

        writeFileSync(modulePath, workerModuleSource(DEFAULT_TASKS_SOURCE) + HANDLES["an open timer"], "utf8");

        const checked = spawnSync(runtimePath, [BIN_PATH, "check", modulePath], {
          encoding: "utf8",
          env: { ...process.env, PERENNIAL_CLI_DB_URL: "postgresql://postgres@127.0.0.1:1/none" },
          timeout: CHECK_BOUND_MS,
        });

        assert.deepEqual({ status: checked.status, signal: checked.signal }, { status: 0, signal: null }, checked.stderr);
        assert.match(checked.stdout, /check passed: 1 definitions, 0 builders\n/u);
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }
});

describe("the end of the worker command", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    for (const [handle, source] of Object.entries(HANDLES)) {
      test(`the process exits with 0 after SIGTERM when its module holds ${handle} [${runtime}]`, async () => {
        const { end, stderr, tookMs } = await stoppedWorker(runtimePath, `open_handle_${runtime}`, workerModuleSource(DEFAULT_TASKS_SOURCE) + source);

        console.log(`ended after ${String(tookMs)} ms: ${JSON.stringify(end)}`);
        assert.deepEqual(end, { code: 0, signal: null }, stderr);
      }, TIMEOUT_MS);
    }

    test(`the process ends after the cleanup of its module, which SIGTERM started [${runtime}]`, async () => {
      const cleanup = `process.once("SIGTERM", () => { setTimeout(() => { console.error(${JSON.stringify(CLEANED_UP)}); }, ${String(CLEANUP_MS)}); });\n`;
      const { end, stderr, tookMs } = await stoppedWorker(runtimePath, `cleanup_${runtime}`, workerModuleSource(DEFAULT_TASKS_SOURCE) + cleanup);

      assert.deepEqual(end, { code: 0, signal: null }, stderr);
      assert.ok(stderr.includes(CLEANED_UP), stderr);
      assert.ok(tookMs >= CLEANUP_MS, `it took ${String(tookMs)} ms`);
    }, TIMEOUT_MS);

    test(`the process ends at the shutdown wait limit when the cleanup of its module does not end [${runtime}]`, async () => {
      const cleanup = `process.once("SIGTERM", () => { setInterval(() => undefined, 60_000); });\n`;
      const source = workerModuleSource(DEFAULT_TASKS_SOURCE, "shutdownWaitLimit: Duration.seconds(1)") + cleanup;
      const { end, stderr } = await stoppedWorker(runtimePath, `cleanup_limit_${runtime}`, source);

      assert.deepEqual(end, { code: 0, signal: null }, stderr);
    }, TIMEOUT_MS);
  }
});
