// Live workers and bounded waits for the end-to-end scenarios.
//
// A worker is a real `perennial worker` process in a process group of its own. Its output goes to a log file, never to a
// pipe: nothing reads a worker's pipe while a scenario runs, so a worker that logs enough would block on a full pipe
// and wedge the scenario. Faults are signals to the worker's process tree.

import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { closeSync, mkdtempSync, openSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { constants as osConstants, tmpdir } from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";

import {
  Duration,
  Perennial,
  type Definitions,
  type Found,
  type HealthReport,
  type PageCursor,
  type WorkerFacts,
  type WorkerId,
} from "../../../perennial/src/index.ts";

import { BIN_PATH, TS_ROOT } from "../../support/cli_worker.ts";
import { DEFAULT_GIVE_UP_SETTINGS } from "../../support/give_up_bounds.ts";
import type { GiveUpSettings } from "../../support/give_up_bounds.ts";
import { withTempDatabase } from "../../support/pg.ts";
import { captureHistory } from "./history_capture.ts";
import * as ledger from "./ledger.ts";
import { DEATH_SPAN_MS } from "./programs/common.ts";
import { checkThePoolWasUsed, scenarioDatabase } from "./topology.ts";

export const WORKER_BOOT_BOUND = Duration.seconds(60);
/** How long a fresh worker may take to appear in `ops.health()`: the boot of its child processes on a loaded machine
 * (other agents build here). A worker that is not visible by then failed to start. */

export const WORKER_BOOT_BOUND_MS = WORKER_BOOT_BOUND.microseconds / 1000;

export const WORKER_STOP_BOUND = Duration.seconds(30);
export const WORKER_STOP_BOUND_MS = WORKER_STOP_BOUND.microseconds / 1000;
/** How long a SIGTERM drain may take before the harness kills the worker. */

export const CHILD_EXIT_BOUND = Duration.seconds(10);
export const CHILD_EXIT_BOUND_MS = CHILD_EXIT_BOUND.microseconds / 1000;
/** How long the child processes of a killed or stopped worker may take to exit. */

export const WORKER_MARK_VARIABLE = "PERENNIAL_E2E_WORKER_MARK";
/** The environment variable that marks a worker process; its value is different for each worker. Every child process of
 * the worker inherits it. The process group does not name the children: each task child leads a session of its own (the
 * core calls setsid before the exec). */

export const ID_RANGE_OPEN_BOUND = Duration.seconds(60);
export const ID_RANGE_OPEN_BOUND_MS = ID_RANGE_OPEN_BOUND.microseconds / 1000;
/** How long a send may meet the transient ID_RANGE_NOT_OPEN on a fresh database. */

export const POLL = Duration.milliseconds(200);
export const POLL_MS = POLL.microseconds / 1000;
/** Time between two reads of a waited state. Short against the step times of the scenarios (seconds). */

export const STEP_BOUND = Duration.seconds(60);
/** How long a gated step, a node or a state change may take to show on a loaded machine. */

export const REAPER_PASS_INTERVAL = Duration.seconds(30);
export const REAPER_PASS_INTERVAL_MS = REAPER_PASS_INTERVAL.microseconds / 1000;
/** The default recovery pass interval (30 s): three passes cover the reaper cadence of the Python `helpers_a.py`
 * `RECOVERY_BOUND` (the new worker's first pass can fall before the death span ends, and recovery runs at a later pass). */

export const RECOVERY_REAPER_PASSES = 3;
export const RECOVERY_BOOT_ALLOWANCE_MS = 30_000;
/** The boot allowance of the Python `helpers_a.py` `RECOVERY_BOUND` (+30 s for the new worker to start). */

export const RECOVERY_BOUND_MS =
  DEATH_SPAN_MS + RECOVERY_REAPER_PASSES * REAPER_PASS_INTERVAL_MS + RECOVERY_BOOT_ALLOWANCE_MS;

export const RECOVERY_BOUND = Duration.milliseconds(RECOVERY_BOUND_MS);
/** From a worker kill to the next state of a recovered run. The death span is derived from the named scenario profile
 * constants in `programs/common.ts`: self_stop_after (3 s) + beat_interval (1 s) + child_kill_wait (5 s, the core's
 * `core/worker/src/worker/liveness.rs` `CHILD_KILL_WAIT`) + liveness_margin (1 s) = 10 s; FLT-09 measured 9.7 to 11.0 s from
 * kill to attempt end. The bound adds three reaper passes (3 x 30 s) and 30 s of boot allowance. */

export const LOG_TAIL_BYTES = 16_384;
/** Bytes of a worker log printed when a scenario fails or a worker exits early. */

const PS_OUTPUT_BYTES = 64 * 1024 * 1024;
/** The most output of `ps` with the environment of every process. A larger output fails the read. */

/** The module of the scenario apps: the locator of `PERENNIAL_SCENARIO_APP` names the app. */
export const SERVE_ENTRY = path.resolve(import.meta.dirname, "serve_entry.ts");
const SCENARIO_SERVE = path.resolve(import.meta.dirname, "scenario_serve.ts");

/** How a worker starts (catalog dimension `entry`). The TypeScript client is async-only: it has the command entry and
 * a user program that awaits `app.serve()`; it has no blocking entry. */
export type WorkerEntry = "CLI" | "SERVE_ASYNC";

/** The worker entry when a worker names none: the command entry, or `await app.serve()` when the run sets
 * `PERENNIAL_SCENARIO_WORKER_ENTRY=SERVE_ASYNC`. */
function defaultWorkerEntry(): WorkerEntry {
  return process.env["PERENNIAL_SCENARIO_WORKER_ENTRY"] === "SERVE_ASYNC" ? "SERVE_ASYNC" : "CLI";
}

function workerCommand(entry: WorkerEntry, interpreterOptions: readonly string[]): readonly string[] {
  switch (entry) {
    case "CLI":
      return [...interpreterOptions, BIN_PATH, "worker", SERVE_ENTRY];
    case "SERVE_ASYNC":
      return [...interpreterOptions, SCENARIO_SERVE];
  }
}

/** The program of a worker process, with its arguments and its whole environment (the harness adds the worker mark). */
export interface WorkerCommand {
  readonly program: string;
  readonly arguments: readonly string[];
  readonly environment: Readonly<NodeJS.ProcessEnv>;
}

export function durationMs(value: Duration): number {
  return value.microseconds / 1000;
}

export function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

export interface ProcessRow {
  readonly ppid: number;
  readonly stat: string;
}

export interface ProcessTableListing {
  readonly status: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly error?: Error | undefined;
  readonly stdout: string;
  readonly stderr: string;
}

/** Parse the process table of a finished `ps` run. A failed `ps` is an error: an empty table would hide child
 * processes and leaks. */
export function parseProcessTable(listing: ProcessTableListing): Map<number, ProcessRow> {
  if (listing.error !== undefined) {
    throw new Error(`ps failed: ${listing.error.message}`, { cause: listing.error });
  }

  if (listing.status !== 0 || listing.signal !== null) {
    throw new Error(
      `ps failed: status ${String(listing.status)}, signal ${String(listing.signal)}, stderr ${JSON.stringify(listing.stderr)}`,
    );
  }

  const rows = new Map<number, ProcessRow>();

  for (const line of listing.stdout.split("\n")) {
    const trimmed = line.trim();

    if (trimmed.length === 0) {
      continue;
    }

    const parts = trimmed.split(/\s+/u);

    if (parts.length < 3) {
      throw new Error(`ps gave a malformed row: ${JSON.stringify(line)}`);
    }

    const pid = Number.parseInt(parts[0] ?? "", 10);
    const ppid = Number.parseInt(parts[1] ?? "", 10);
    const stat = parts[2] ?? "";

    if (!Number.isSafeInteger(pid) || pid <= 0 || !Number.isSafeInteger(ppid)) {
      throw new Error(`ps gave an invalid pid row: ${JSON.stringify(line)}`);
    }

    rows.set(pid, { ppid, stat });
  }

  return rows;
}

/** The processes of `pids` that run now. A process that ended and still waits for its parent (a zombie) does not run. */
export function runningOf(pids: Iterable<number>): number[] {
  const table = processTable();

  return [...new Set(pids)]
    .filter((pid) => {
      const row = table.get(pid);

      return row !== undefined && !row.stat.startsWith("Z");
    })
    .sort((left, right) => left - right);
}

/** The ids of the processes that started with `variable=value` in their environment. A process that ends during the read
 * and a process of another user are not among them. */
function processesStartedWith(variable: string, value: string): number[] {
  const entry = `${variable}=${value}`;

  if (process.platform === "linux") {
    return readdirSync("/proc")
      .filter((name) => /^\d+$/u.test(name))
      .map((name) => Number.parseInt(name, 10))
      .filter((pid) => linuxEnvironment(pid).includes(entry));
  }

  if (process.platform === "darwin") {
    const listing = spawnSync("ps", ["-axEww", "-o", "pid=,command="], { encoding: "utf8", maxBuffer: PS_OUTPUT_BYTES });

    assert.equal(listing.status, 0, `ps failed: ${listing.stderr}`);

    return listing.stdout
      .split("\n")
      .filter((line) => line.includes(entry))
      .map((line) => Number.parseInt(line.trim(), 10));
  }

  throw new Error(`the harness cannot read the environment of a process on ${process.platform}`);
}

function linuxEnvironment(pid: number): readonly string[] {
  try {
    return readFileSync(`/proc/${String(pid)}/environ`, "utf8").split("\0");
  } catch (error) {
    if (error instanceof Error && "code" in error && ["ENOENT", "ESRCH", "EACCES"].includes(String(error.code))) {
      return [];
    }

    throw error;
  }
}

export function monotonicMs(): number {
  return performance.now();
}

function processTable(): Map<number, ProcessRow> {
  const listing = spawnSync("ps", ["-ax", "-o", "pid=,ppid=,stat="], { encoding: "utf8" });

  return parseProcessTable(listing);
}

/** The Python `Popen.returncode` form of a child exit: the code, or the negative signal number when a signal ended it. */
export function exitStatus(code: number | null, signal: NodeJS.Signals | null): number {
  if (code !== null) {
    return code;
  }

  assert.notEqual(signal, null, "child exit has neither a code nor a signal");
  const number = osConstants.signals[signal as NodeJS.Signals];

  assert.notEqual(number, undefined, `child exit has an unknown signal ${String(signal)}`);

  return -(number as number);
}

/** The runtime of a worker process (and of the child processes that it starts): the runtime of this test process, or
 * Node. Node has the Promise hooks that name the culprit of a loop blocked after an `await`; Bun has none. */
export type WorkerRuntime = "THIS_RUNTIME" | "NODE";

/** The worker runtime when a worker names none: the runtime of this test process (Bun under `bun test`), or Node when
 * the run sets `PERENNIAL_SCENARIO_WORKER_RUNTIME=NODE` (so one scenario file can run on both workers). */
function defaultWorkerRuntime(): WorkerRuntime {
  return process.env["PERENNIAL_SCENARIO_WORKER_RUNTIME"] === "NODE" ? "NODE" : "THIS_RUNTIME";
}

/** The path of the binary of `runtime`. Node is the `node` of the PATH; its child processes load the dev addon through
 * `NODE_OPTIONS`, which the preload of the tests sets. */
function runtimePath(runtime: WorkerRuntime): string {
  switch (runtime) {
    case "THIS_RUNTIME":
      return process.execPath;
    case "NODE": {
      const found = spawnSync("which", ["node"], { encoding: "utf8" });

      if (found.status !== 0 || found.stdout.trim().length === 0) {
        throw new Error(`no node binary on the PATH: ${found.stderr}`);
      }

      return found.stdout.trim();
    }
  }
}

/** One live worker process, started by `Workers.startCommand`. */
export class WorkerProcess {
  readonly name: string;
  readonly logPath: string;
  /** The value of `WORKER_MARK_VARIABLE` in the environment of this worker and of its child processes. */
  readonly mark = randomUUID();
  readonly childrenSeen = new Set<number>();
  readonly child: ChildProcess;
  private exited = false;
  private exitCode: number | null = null;
  private readonly ended: Promise<number>;

  constructor(name: string, logPath: string, command: WorkerCommand) {
    this.name = name;
    this.logPath = logPath;
    const fd = openSync(logPath, "a");

    try {
      this.child = spawn(command.program, command.arguments, {
        cwd: TS_ROOT,
        env: { ...command.environment, [WORKER_MARK_VARIABLE]: this.mark },
        stdio: ["ignore", fd, fd],
        detached: true,
      });
    } finally {
      closeSync(fd);
    }

    this.ended = new Promise<number>((resolve) => {
      this.child.once("exit", (code, signal) => {
        const status = exitStatus(code, signal);

        this.exited = true;
        this.exitCode = status;
        resolve(status);
      });
    });
  }

  get pid(): number {
    return this.child.pid ?? -1;
  }

  alive(): boolean {
    return !this.exited;
  }

  waitForExit(timeoutMs = WORKER_STOP_BOUND_MS): Promise<number> {
    if (this.exited) {
      assert.notEqual(this.exitCode, null, `worker ${this.name} has no exit status`);

      return Promise.resolve(this.exitCode as number);
    }

    return new Promise<number>((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`worker ${this.name} did not exit within ${timeoutMs} ms; log=${this.logTail()}`));
      }, timeoutMs);

      void this.ended.then((code) => {
        clearTimeout(timer);
        resolve(code);
      });
    });
  }

  descendants(): number[] {
    const table = processTable();
    const childrenOf = new Map<number, number[]>();

    for (const [pid, row] of table) {
      const list = childrenOf.get(row.ppid) ?? [];

      list.push(pid);
      childrenOf.set(row.ppid, list);
    }

    const found: number[] = [];
    const queue = [this.pid];

    while (queue.length > 0) {
      const current = queue.shift();

      if (current === undefined) {
        continue;
      }

      for (const childPid of childrenOf.get(current) ?? []) {
        if (!found.includes(childPid)) {
          found.push(childPid);
          this.childrenSeen.add(childPid);
          queue.push(childPid);
        }
      }
    }

    return found;
  }

  logTail(): string {
    try {
      const data = readFileSync(this.logPath);
      const tail = data.subarray(Math.max(0, data.length - LOG_TAIL_BYTES));

      return tail.toString("utf8");
    } catch {
      return "";
    }
  }

  /** SIGKILL the worker and every process of its tree at once: no drain, no release of any claim. */
  async killTree(): Promise<void> {
    const members = this.descendants();

    for (const pid of [this.pid, ...members]) {
      try {
        process.kill(pid, "SIGKILL");
      } catch {
        // The process has ended already.
      }
    }

    try {
      process.kill(-this.pid, "SIGKILL");
    } catch {
      // The process group has ended already.
    }

    await this.waitForExit(WORKER_STOP_BOUND_MS);
  }

  /** SIGKILL the worker process alone. Its children must stop by the parent-death watch of the product. */
  async killParent(): Promise<void> {
    this.descendants();

    try {
      process.kill(this.pid, "SIGKILL");
    } catch {
      // The process has ended already.
    }

    await this.waitForExit(WORKER_STOP_BOUND_MS);
  }

  /** Send `signal` to every process of the tree (SIGSTOP, SIGCONT). */
  stopSignal(signal: NodeJS.Signals): void {
    const members = this.descendants();

    try {
      process.kill(-this.pid, signal);
    } catch {
      // The process group has ended already.
    }

    for (const pid of members) {
      try {
        process.kill(pid, signal);
      } catch {
        // The process has ended already.
      }
    }
  }

  /** SIGTERM the worker (a drain) and wait for its exit; SIGKILL after WORKER_STOP_BOUND. Gives the exit code. */
  async terminate(): Promise<number> {
    if (this.alive()) {
      try {
        this.child.kill("SIGTERM");
      } catch {
        // The process has ended already.
      }

      try {
        return await this.waitForExit(WORKER_STOP_BOUND_MS);
      } catch {
        await this.killTree();
      }
    }

    assert.notEqual(this.exitCode, null, `worker ${this.name} has no exit status`);

    return this.exitCode as number;
  }

  /** Pids of child processes of this worker that still run after the worker ended, once `boundMs` passed for their exit:
   * the pids seen in its tree, and each process that carries its mark. A child that no read of the tree saw carries it. */
  async leakedChildren(boundMs = CHILD_EXIT_BOUND_MS): Promise<number[]> {
    const deadline = monotonicMs() + boundMs;

    for (;;) {
      const members = [...this.childrenSeen, ...processesStartedWith(WORKER_MARK_VARIABLE, this.mark)];
      const alive = runningOf(members.filter((pid) => pid !== this.pid));

      if (alive.length === 0 || monotonicMs() >= deadline) {
        return alive;
      }

      await sleepMs(POLL_MS);
    }
  }
}

export class Workers {
  readonly databaseUrl: string;
  readonly logFolder: string;
  readonly started: WorkerProcess[] = [];

  constructor(databaseUrl: string, logFolder: string) {
    this.databaseUrl = databaseUrl;
    this.logFolder = logFolder;
  }

  start(
    locator: string,
    options: {
      readonly name: string;
      readonly env?: Readonly<Record<string, string>>;
      /** The database URL of this worker, when it is not the URL of the scenario. */
      readonly databaseUrl?: string;
      readonly runtime?: WorkerRuntime;
      readonly entry?: WorkerEntry;
      readonly interpreterOptions?: readonly string[];
    },
  ): WorkerProcess {
    const databaseUrl = options.databaseUrl ?? this.databaseUrl;

    return this.startCommand(options.name, {
      program: runtimePath(options.runtime ?? defaultWorkerRuntime()),
      arguments: workerCommand(options.entry ?? defaultWorkerEntry(), options.interpreterOptions ?? []),
      environment: {
        ...process.env,
        ...options.env,
        DATABASE_URL: databaseUrl,
        PERENNIAL_CLI_DB_URL: databaseUrl,
        PERENNIAL_SCENARIO_APP: locator,
      },
    });
  }

  /** Start `command` as a worker process in a process group of its own, with its output in a log file. `start` is this
   * call for the worker entries. */
  startCommand(name: string, command: WorkerCommand): WorkerProcess {
    const logPath = path.join(this.logFolder, `${name}-${Math.trunc(monotonicMs())}-${this.started.length}.log`);
    const worker = new WorkerProcess(name, logPath, command);

    this.started.push(worker);

    return worker;
  }

  /** Stop every live worker; give the problems found (leaked child processes, by worker). */
  async close(): Promise<string[]> {
    const problems: string[] = [];

    for (const worker of this.started) {
      worker.descendants();

      if (worker.alive()) {
        await worker.terminate();
      }

      const leaked = await worker.leakedChildren();

      if (leaked.length > 0) {
        for (const pid of leaked) {
          try {
            process.kill(pid, "SIGKILL");
          } catch {
            // The process has ended already.
          }
        }

        problems.push(`worker ${worker.name} left child processes ${JSON.stringify(leaked)}`);
      }
    }

    return problems;
  }

  tails(): string {
    return this.started.map((worker) => `--- ${worker.name} (pid ${String(worker.pid)}) ---\n${worker.logTail()}`).join("\n");
  }
}

export interface Scenario {
  readonly url: string;
  readonly workers: Workers;
}

/** A fresh database for one scenario, with the ledger tables and a fresh log folder for its workers. */
export async function withScenario<T>(label: string, body: (scenario: Scenario) => Promise<T>): Promise<T> {
  return await withTempDatabase(label, async (url) => {
    await ledger.install(url);

    const logFolder = mkdtempSync(path.join(tmpdir(), `perennial-e2e-${label}-`));
    const workers = new Workers(url, logFolder);
    let ended: { readonly kind: "returned"; readonly value: T } | { readonly kind: "threw"; readonly error: unknown };

    try {
      ended = { kind: "returned", value: await body({ url, workers }) };
    } catch (error) {
      console.error(workers.tails());
      ended = { kind: "threw", error };
    }

    let problems: string[] = [];

    try {
      problems = await workers.close();
    } finally {
      rmSync(logFolder, { recursive: true, force: true });
    }

    if (problems.length > 0) {
      console.error(problems.join("\n"));
    }

    switch (ended.kind) {
      case "threw":
        throw ended.error;
      case "returned":
        if (problems.length > 0) {
          throw new Error(problems.join("; "));
        }

        await checkThePoolWasUsed(url);
        await captureHistory(url, label);

        return ended.value;
    }
  });
}

export async function waitUntil<T>(
  read: () => Promise<T | null | undefined>,
  options: { readonly bound: Duration; readonly what: string },
): Promise<T> {
  const boundMs = durationMs(options.bound);
  const deadline = monotonicMs() + boundMs;

  for (;;) {
    const value = await read();

    if (value !== null && value !== undefined) {
      return value;
    }

    if (monotonicMs() >= deadline) {
      assert.fail(`${options.what}: not reached within ${String(boundMs / 1000)} s`);
    }

    await sleepMs(POLL_MS);
  }
}

export function liveWorkerFacts(report: HealthReport): WorkerFacts[] {
  return report.workers.filter((worker): worker is WorkerFacts => worker.kind === "WORKER_FACTS");
}

export async function waitForWorkers(app: Perennial, count: number): Promise<void> {
  await waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      const live = liveWorkerFacts(health.value).filter((worker) => worker.state === "LIVE");

      return live.length >= count ? true : undefined;
    },
    { bound: WORKER_BOOT_BOUND, what: `${String(count)} live workers in ops.health()` },
  );
}

export function producer(
  definitions: Definitions,
  databaseUrl: string,
  settings: GiveUpSettings = DEFAULT_GIVE_UP_SETTINGS,
): Perennial {
  const created = Perennial.create(definitions, { database: scenarioDatabase(databaseUrl), ...settings });

  assert.equal(created.kind, "OK", `Perennial.create refused: ${JSON.stringify(created)}`);

  if (created.kind !== "OK") {
    throw new Error(`Perennial.create refused: ${JSON.stringify(created)}`);
  }

  return created.value;
}

function idRangeNotOpen(outcome: { readonly kind: string }): boolean {
  if (outcome.kind !== "NOT_SENT" && outcome.kind !== "NOT_STARTED") {
    return false;
  }

  const reason = (outcome as { readonly reason?: { readonly kind?: string; readonly code?: string } }).reason;

  return reason?.kind === "TRANSIENT_ERROR" && reason.code === "ID_RANGE_NOT_OPEN";
}

export async function whenRangeOpen<T extends { readonly kind: string }>(call: () => Promise<T>): Promise<T> {
  const deadline = monotonicMs() + ID_RANGE_OPEN_BOUND_MS;

  for (;;) {
    const outcome = await call();

    if (!idRangeNotOpen(outcome) || monotonicMs() >= deadline) {
      return outcome;
    }

    await sleepMs(POLL_MS);
  }
}

export async function openApp<T>(
  definitions: Definitions,
  databaseUrl: string,
  body: (app: Perennial) => Promise<T>,
): Promise<T> {
  const app = producer(definitions, databaseUrl);

  try {
    return await body(app);
  } finally {
    await app.close();
  }
}

export async function liveWorkerId(app: Perennial, pid: number): Promise<WorkerId> {
  return await waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      for (const facts of liveWorkerFacts(health.value)) {
        if (facts.pid === pid && facts.state === "LIVE") {
          return facts.id;
        }
      }

      return undefined;
    },
    { bound: WORKER_BOOT_BOUND, what: `the worker of pid ${String(pid)} live in ops.health()` },
  );
}

/** The id of the live worker process `pid`, once its snapshot reports child processes. The first snapshot of a worker
 * follows its first coverage pass and declares no child process. A snapshot with child processes means that the worker has
 * started its children and is claiming, so a start-by time that follows is not spent on the boot. */
export async function servingWorkerId(app: Perennial, pid: number): Promise<WorkerId> {
  return await waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      const serving = liveWorkerFacts(health.value).find((facts) =>
        facts.pid === pid && facts.state === "LIVE" && facts.childProcessCount > 0
      );

      return serving?.id;
    },
    { bound: WORKER_BOOT_BOUND, what: `the worker of pid ${String(pid)} live with child processes in ops.health()` },
  );
}

export type { Found, PageCursor };
