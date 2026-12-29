// The end of the process of a command: it stays for what its module left open, and no longer than its limits. A cleanup of
// the module ends, also when it takes longer than the time for open work. Real processes, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import path from "node:path";
import { describe, test } from "node:test";

import { limitsOfWorker, OPEN_WORK_LIMIT_MS } from "../../perennial/src/engine/process_end.ts";
import { CASE_CLEANUP_MS, CASE_EXIT_STATUS, type LEFT_OPEN } from "../support/process_end_case.ts";

const CASE = path.resolve(import.meta.dirname, "../support/process_end_case.ts");

/** A limit that no case may wait for: `PROCESS_BOUND_MS` ends the process before it, and the test fails. */
const NEVER_REACHED_MS = 60_000;
const PROCESS_BOUND_MS = 20_000;

/** Shorter than the cleanup of a case. */
const SHORT_MS = 300;

/** The runtimes of this host by name. */
const RUNTIMES = ["bun", "node"].map((name) => [name, execFileSync("which", [name], { encoding: "utf8" }).trim()] as const);

/** Runs the case `leftOpen` with its limits. Gives how the process ended and how long it ran, with its start. */
function ended(
  runtimePath: string,
  leftOpen: keyof typeof LEFT_OPEN,
  openWorkMs: number,
  cleanupMs: number,
): { readonly end: { readonly status: number | null; readonly signal: string | null; readonly stdout: string }; readonly tookMs: number } {
  const startedAt = performance.now();
  const { status, signal, stdout } = spawnSync(runtimePath, [CASE, leftOpen, String(openWorkMs), String(cleanupMs)], { encoding: "utf8", timeout: PROCESS_BOUND_MS });

  return { end: { status, signal, stdout }, tookMs: performance.now() - startedAt };
}

describe("the end of the process of a command", () => {
  for (const [runtime, runtimePath] of RUNTIMES) {
    test(`comes at once when nothing is open [${runtime}]`, () => {
      const { end } = ended(runtimePath, "nothing", NEVER_REACHED_MS, NEVER_REACHED_MS);

      assert.deepEqual(end, { status: CASE_EXIT_STATUS, signal: null, stdout: "exit hooks ran\n" });
    });

    test(`comes at the limit of open work when the module holds a timer [${runtime}]`, () => {
      const { end, tookMs } = ended(runtimePath, "a timer that nobody ends", SHORT_MS, NEVER_REACHED_MS);

      assert.deepEqual(end, { status: CASE_EXIT_STATUS, signal: null, stdout: "exit hooks ran\n" });
      assert.ok(tookMs >= SHORT_MS, `it took ${String(tookMs)} ms`);
    });

    test(`comes when the cleanup of the module ended, before the limit [${runtime}]`, () => {
      const { end, tookMs } = ended(runtimePath, "a cleanup that began before the end", NEVER_REACHED_MS, NEVER_REACHED_MS);

      assert.deepEqual(end, { status: CASE_EXIT_STATUS, signal: null, stdout: "cleaned up\nexit hooks ran\n" });
      assert.ok(tookMs >= CASE_CLEANUP_MS, `it took ${String(tookMs)} ms`);
    });

    test(`does not cut a cleanup at beforeExit at the limit of open work [${runtime}]`, () => {
      const { end } = ended(runtimePath, "a cleanup at beforeExit", SHORT_MS, NEVER_REACHED_MS);

      assert.deepEqual(end, { status: CASE_EXIT_STATUS, signal: null, stdout: "cleaned up\nexit hooks ran\n" });
    });

    test(`comes at the limit of a cleanup that never ends [${runtime}]`, () => {
      const { end } = ended(runtimePath, "a cleanup at beforeExit that never ends", NEVER_REACHED_MS, SHORT_MS);

      assert.deepEqual(end, { status: CASE_EXIT_STATUS, signal: null, stdout: "exit hooks ran\n" });
    });
  }
});

describe("the limits of a worker process", () => {
  const shutdownWaitLimitMs = 300_000;

  test("give a cleanup the shutdown wait limit of the worker", () => {
    assert.deepEqual(limitsOfWorker(shutdownWaitLimitMs, true), { openWorkMs: shutdownWaitLimitMs, cleanupMs: shutdownWaitLimitMs });
  });

  test("give open work without a cleanup its own, shorter limit", () => {
    assert.deepEqual(limitsOfWorker(shutdownWaitLimitMs, false), { openWorkMs: OPEN_WORK_LIMIT_MS, cleanupMs: shutdownWaitLimitMs });
  });

  test("are never longer than the shutdown wait limit", () => {
    assert.deepEqual(limitsOfWorker(1_000, false), { openWorkMs: 1_000, cleanupMs: 1_000 });
  });
});
