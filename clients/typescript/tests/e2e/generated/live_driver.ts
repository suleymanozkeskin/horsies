// The driver of a case on live workers: real processes, a real database, real time.

import { spawn, spawnSync } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { closeSync, mkdtempSync, openSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

import { Client } from "pg";

import { BIN_PATH, TS_ROOT } from "../../support/cli_worker.ts";
import { withTempDatabase } from "../../support/pg.ts";
import { parseCase } from "./case.ts";
import type { Case } from "./case.ts";
import { callRootStart, repeatStart, sendEvent } from "./driver.ts";
import type { Driven, EventReport, FaultReport, WindowReport } from "./driver.ts";
import type { JsonObject } from "./json.ts";
import * as ledger from "./ledger.ts";
import { HOLD_VARIABLE, holdText } from "./live_hold.ts";
import type { HeldGate } from "./live_hold.ts";
import { inFlightTaskRuns, readQuiet } from "./live_quiet.ts";
import { observe } from "./observe.ts";
import { clearLogs, palette } from "./palette.ts";
import type { Palette } from "./palette.ts";
import { indexRuns, openRunCount } from "./runs.ts";
import type { EngineFailure, RunHandle } from "./runs.ts";
import {
  POLL_MS,
  RECOVERY_BOUND_MS,
  STEP_BOUND,
  durationMs,
  exitStatus,
  liveWorkerId,
  monotonicMs,
  parseProcessTable,
  producer,
  sleepMs,
  waitForWorkers,
  whenRangeOpen,
} from "../scenarios/harness.ts";
import type { ProcessRow } from "../scenarios/harness.ts";

const LIVE_WORKER_ENTRY = path.resolve(import.meta.dirname, "live_worker.ts");
const QUIET_BOUND_MS = durationMs(STEP_BOUND);
const PANIC_MARKER = "panicked at";
const BODY_KIND = "queued";
const WORKER_STOP_BOUND_MS = 30_000;

export type KillForm = "kill_worker_tree_before_effect" | "kill_worker_tree_after_effect" | "kill_child_before_effect";

export interface LiveFaultPlan {
  readonly case_index: number;
  readonly point: string;
  readonly path: string;
  readonly form: KillForm;
  readonly stage: "before_effect" | "after_effect";
}

export interface LivePlanText {
  readonly seed: number;
  readonly live: true;
  readonly mode: string;
  readonly case_text: string;
  readonly faults: readonly LiveFaultPlan[];
  readonly held_gates: readonly (readonly [string, string])[];
}

export interface LivePlanRefused {
  readonly seed: number;
  readonly live: false;
  readonly reason: string;
  readonly detail: string;
}

export type LivePlanJson = LivePlanText | LivePlanRefused;

export interface LiveStuck {
  readonly kind: "live_stuck";
  readonly window: number;
  readonly waiting_for: "quiet_state" | "second_worker";
  readonly detail: string;
}

export interface LiveEngineFailure {
  readonly kind: "live_engine_failure";
  readonly call: string;
  readonly detail: string;
}

export type LiveFailure = LiveStuck | LiveEngineFailure;

export interface LiveObserved {
  readonly kind: "live_observed";
  readonly observation: JsonObject;
  readonly driven: Driven;
  readonly problems: readonly string[];
}

export interface LiveNotObserved {
  readonly kind: "live_not_observed";
  readonly failure: LiveFailure;
  readonly seed: string;
  readonly log_tails: string;
}

export type LiveResult = LiveObserved | LiveNotObserved;

function asRecord(value: unknown): any {
  return value as any;
}

function isEngineFailure(value: unknown): value is EngineFailure {
  return value !== null && typeof value === "object" && (value as { readonly call?: unknown }).call !== undefined
    && (value as { readonly detail?: unknown }).detail !== undefined;
}

function engineFailure(call: string, detail: string): LiveEngineFailure {
  return { kind: "live_engine_failure", call, detail };
}

class GeneratedWorker {
  readonly name: string;
  readonly child: ChildProcess;
  readonly logPath: string;
  readonly childrenSeen = new Set<number>();
  private exited = false;
  private exitCode: number | null = null;
  private readonly ended: Promise<number>;

  constructor(name: string, databaseUrl: string, logPath: string, mode: string, extraEnv: Readonly<Record<string, string>>) {
    this.name = name;
    this.logPath = logPath;
    const fd = openSync(logPath, "a");

    try {
      this.child = spawn(process.execPath, [BIN_PATH, "worker", LIVE_WORKER_ENTRY], {
        cwd: TS_ROOT,
        env: {
          ...process.env,
          ...extraEnv,
          DATABASE_URL: databaseUrl,
          PERENNIAL_CLI_DB_URL: databaseUrl,
          PERENNIAL_GEN_MODE: mode,
        },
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
      return Promise.resolve(this.exitCode ?? 0);
    }

    return new Promise<number>((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`worker ${this.name} did not exit within ${String(timeoutMs)} ms; log=${this.logTail()}`));
      }, timeoutMs);

      void this.ended.then((code) => {
        clearTimeout(timer);
        resolve(code);
      });
    });
  }

  descendants(): number[] {
    const listing = spawnSync("ps", ["-ax", "-o", "pid=,ppid=,stat="], { encoding: "utf8" });

    if (listing.status !== 0) {
      return [];
    }

    const table = new Map<number, ProcessRow>();

    const rows = parseProcessTable({
      status: listing.status,
      signal: listing.signal,
      error: listing.error,
      stdout: listing.stdout,
      stderr: listing.stderr,
    });

    for (const [pid, row] of rows) {
      table.set(pid, row);
    }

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

  logText(): string {
    try {
      return readFileSync(this.logPath, "utf8");
    } catch {
      return "";
    }
  }

  logTail(): string {
    const text = this.logText();

    return text.length > 4000 ? text.slice(text.length - 4000) : text;
  }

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

    if (this.alive()) {
      try {
        await this.waitForExit();
      } catch {
        // The exit event can lag a process that is gone.
      }
    }
  }

  async terminate(): Promise<number> {
    if (this.alive()) {
      try {
        this.child.kill("SIGTERM");
      } catch {
        // The process has ended already.
      }

      try {
        return await this.waitForExit();
      } catch {
        await this.killTree();
      }
    }

    return this.exitCode ?? 0;
  }

  aliveChildren(): number[] {
    const active: number[] = [];

    for (const pid of [...this.childrenSeen].sort((left, right) => left - right)) {
      try {
        process.kill(pid, 0);
        active.push(pid);
      } catch {
        // The process has ended.
      }
    }

    return active;
  }
}

class GeneratedWorkers {
  readonly databaseUrl: string;
  readonly logFolder: string;
  readonly started: GeneratedWorker[] = [];

  constructor(databaseUrl: string, logFolder: string) {
    this.databaseUrl = databaseUrl;
    this.logFolder = logFolder;
  }

  start(mode: string, name: string, env: Readonly<Record<string, string>>): GeneratedWorker {
    const logPath = path.join(this.logFolder, `${name}-${String(Math.trunc(monotonicMs()))}-${String(this.started.length)}.log`);
    const worker = new GeneratedWorker(name, this.databaseUrl, logPath, mode, env);

    this.started.push(worker);

    return worker;
  }

  async close(): Promise<string[]> {
    const problems: string[] = [];

    for (const worker of this.started) {
      worker.descendants();

      if (worker.alive()) {
        await worker.terminate();
      }

      const leaked = worker.aliveChildren();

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

class LiveFaults {
  readonly url: string;
  readonly workers: GeneratedWorkers;
  readonly app: any;
  readonly mode: string;
  readonly workerEnv: Readonly<Record<string, string>>;
  readonly caseFaults: readonly { readonly step_index: number; readonly point: string }[];
  pending: LiveFaultPlan[];
  readonly reports: FaultReport[];
  kills = 0;
  replacements = 0;
  lastKillAt: number | null = null;

  constructor(
    plan: LivePlanText,
    case_: Case,
    url: string,
    workers: GeneratedWorkers,
    app: any,
    workerEnv: Readonly<Record<string, string>>,
  ) {
    this.url = url;
    this.workers = workers;
    this.app = app;
    this.mode = case_.mode;
    this.workerEnv = workerEnv;
    this.pending = [...plan.faults];
    this.caseFaults = case_.faults;
    this.reports = case_.faults.map((fault) => ({
      step_index: fault.step_index,
      point: fault.point,
      armed_at_step: null,
      fired_at_step: null,
      superseded: false,
    }));
  }

  private async startsOf(path: string): Promise<ledger.DetailedBodyStart[]> {
    const starts = await ledger.detailedBodyStarts(this.url);

    return starts.filter((start) => start.body === BODY_KIND && start.key === path);
  }

  private async appliesOf(path: string): Promise<number> {
    const first = (await ledger.effects(this.url)).filter((effect) => effect.effect === BODY_KIND && effect.key === path).length;
    const again = (await ledger.repeats(this.url)).filter((repeat) => repeat.effect === BODY_KIND && repeat.key === path).length;

    return first + again;
  }

  private async atGate(fault: LiveFaultPlan): Promise<number | null> {
    const starts = await this.startsOf(fault.path);

    if (starts.length === 0) {
      return null;
    }

    const last = starts[starts.length - 1];

    if (last === undefined) {
      return null;
    }

    if (fault.form === "kill_worker_tree_before_effect" || fault.form === "kill_child_before_effect") {
      return last.pid;
    }

    return (await this.appliesOf(fault.path)) >= starts.length ? last.pid : null;
  }

  private ownerOf(pid: number): GeneratedWorker | null {
    for (const worker of this.workers.started) {
      if (worker.alive() && worker.descendants().includes(pid)) {
        return worker;
      }
    }

    return null;
  }

  private async openGate(fault: LiveFaultPlan): Promise<void> {
    await ledger.openGate(this.url, `hold:${fault.stage}:${fault.path}`);
  }

  async fireDue(): Promise<LiveFailure | null> {
    const ready: Array<{ readonly fault: LiveFaultPlan; readonly owner: GeneratedWorker; readonly pid: number }> = [];

    for (const fault of this.pending) {
      const pid = await this.atGate(fault);
      const owner = pid === null ? null : this.ownerOf(pid);

      if (pid !== null && owner !== null) {
        ready.push({ fault, owner, pid });
      }
    }

    if (ready.length === 0) {
      return null;
    }

    const inFlight = await inFlightTaskRuns(this.app);

    if (typeof inFlight !== "number") {
      return engineFailure("ops.list_runs", inFlight.detail);
    }

    if (inFlight !== ready.length) {
      return null;
    }

    for (const item of ready) {
      this.pending = this.pending.filter((fault) => fault !== item.fault);
      const stuck = await this.kill(item.fault, item.owner, item.pid);

      if (stuck !== null) {
        return stuck;
      }
    }

    return null;
  }

  private async kill(fault: LiveFaultPlan, owner: GeneratedWorker, pid: number): Promise<LiveStuck | null> {
    const report = this.reports[fault.case_index];
    const stepIndex = report?.step_index ?? this.caseFaults[fault.case_index]?.step_index ?? 0;

    this.reports[fault.case_index] = {
      step_index: stepIndex,
      point: fault.point,
      armed_at_step: this.kills,
      fired_at_step: this.kills,
      superseded: false,
    };
    this.kills += 1;

    if (fault.form === "kill_worker_tree_before_effect" || fault.form === "kill_worker_tree_after_effect") {
      if (owner.alive()) {
        await owner.killTree();
        this.replacements += 1;
        const replacement = this.workers.start(this.mode, `replacement${String(this.replacements)}`, this.workerEnv);

        try {
          await liveWorkerId(this.app, replacement.pid);
        } catch (error) {
          return {
            kind: "live_stuck",
            window: 0,
            waiting_for: "second_worker",
            detail: error instanceof Error ? error.message : String(error),
          };
        }
      }
    } else {
      const members = owner.descendants();

      if (!members.includes(pid) || pid === owner.pid) {
        throw new Error(`pid ${String(pid)} is not a child of worker ${owner.name}`);
      }

      process.kill(pid, "SIGKILL");
    }

    await this.openGate(fault);
    this.lastKillAt = monotonicMs();

    return null;
  }

  async finish(): Promise<void> {
    for (const fault of this.pending) {
      await this.openGate(fault);
    }

    this.pending = [];
  }
}

interface StartedLive {
  readonly kind: "started_live";
  readonly value: unknown;
}

async function startRootLive(pal: Palette, app: any, case_: Case): Promise<StartedLive | LiveFailure> {
  const started = await whenRangeOpen(() => callRootStart(app, pal, case_) as Promise<{ readonly kind: string }>);

  if (asRecord(started).kind !== "STARTED") {
    return engineFailure("app.start", JSON.stringify(started));
  }

  return { kind: "started_live", value: started };
}

async function sendWindow(app: any, pal: Palette, case_: Case, window: number): Promise<EventReport[] | LiveFailure> {
  const sent: EventReport[] = [];

  for (const [index, event] of case_.events.entries()) {
    if (event.window !== window) {
      continue;
    }

    const report = event.kind.t === "RepeatStart"
      ? await repeatStart(app, pal, case_, index, event)
      : await sendEvent(app, pal, index, event);

    if (asRecord(report).kind === "driver_engine_failure") {
      return engineFailure(String(asRecord(report).call), String(asRecord(report).detail));
    }

    sent.push(report as EventReport);
  }

  return sent;
}

interface Booted {
  readonly kind: "booted";
  readonly started: unknown;
  readonly windowZero: EventReport[];
}

async function bootAndStart(
  case_: Case,
  pal: Palette,
  app: any,
  workers: GeneratedWorkers,
  workerEnv: Readonly<Record<string, string>>,
): Promise<Booted | LiveFailure> {
  if (!case_.events.some((event) => event.window === 0)) {
    workers.start(case_.mode, "first", workerEnv);
    await waitForWorkers(app, 1);
    const started = await startRootLive(pal, app, case_);

    if (started.kind !== "started_live") {
      return started;
    }

    return { kind: "booted", started: started.value, windowZero: [] };
  }

  const opener = workers.start(case_.mode, "range_opener", workerEnv);
  await liveWorkerId(app, opener.pid);
  await opener.terminate();
  const started = await startRootLive(pal, app, case_);

  if (started.kind !== "started_live") {
    return started;
  }

  const sent = await sendWindow(app, pal, case_, 0);

  if (!Array.isArray(sent)) {
    return sent;
  }

  const first = workers.start(case_.mode, "first", workerEnv);
  await liveWorkerId(app, first.pid);

  return { kind: "booted", started: started.value, windowZero: sent };
}

async function waitQuiet(
  app: any,
  pal: Palette,
  faults: LiveFaults,
  window: number,
): Promise<{ readonly kind: "quiet" } | LiveFailure> {
  let deadline = monotonicMs() + QUIET_BOUND_MS;
  let last = "no read yet";

  for (;;) {
    const stuck = await faults.fireDue();

    if (stuck !== null) {
      return stuck;
    }

    if (faults.lastKillAt !== null) {
      deadline = Math.max(deadline, faults.lastKillAt + RECOVERY_BOUND_MS);
    }

    const read = await readQuiet(app, pal);

    if (asRecord(read).kind === "quiet") {
      return { kind: "quiet" };
    }

    if (asRecord(read).kind === "busy") {
      last = `${String(asRecord(read).subject)}: ${String(asRecord(read).cause)}`;
    } else if (asRecord(read).kind === "quiet_defect") {
      last = `${String(asRecord(read).call)} ${String(asRecord(read).subject)} raised a defect: ${String(asRecord(read).text)}`;
    } else if (isEngineFailure(read)) {
      return engineFailure(read.call, read.detail);
    }

    if (monotonicMs() >= deadline) {
      return { kind: "live_stuck", window, waiting_for: "quiet_state", detail: last };
    }

    await sleepMs(POLL_MS);
  }
}

async function driveWindows(
  case_: Case,
  pal: Palette,
  app: any,
  faults: LiveFaults,
  started: any,
  windowZero: EventReport[],
): Promise<Driven | LiveFailure> {
  const reports: WindowReport[] = [];
  const events: EventReport[] = [...windowZero];
  const eventWindows = [...new Set(case_.events.map((event) => event.window))].sort((left, right) => left - right);

  for (const window of eventWindows) {
    if (window === 0) {
      reports.push({ window: 0, working_steps: 0, advances: 0, real_seconds: 0 });
      continue;
    }

    const began = monotonicMs();
    const quiet = await waitQuiet(app, pal, faults, window);

    if (asRecord(quiet).kind !== "quiet") {
      return quiet as LiveFailure;
    }

    const sent = await sendWindow(app, pal, case_, window);

    if (!Array.isArray(sent)) {
      return sent;
    }

    events.push(...sent);
    reports.push({ window, working_steps: 0, advances: 0, real_seconds: Math.round((monotonicMs() - began) / 1000) });
  }

  const finalWindow = eventWindows.length > 0 ? (eventWindows[eventWindows.length - 1] ?? 0) + 1 : 0;
  const began = monotonicMs();
  const quiet = await waitQuiet(app, pal, faults, finalWindow);

  if (asRecord(quiet).kind !== "quiet") {
    return quiet as LiveFailure;
  }

  reports.push({ window: finalWindow, working_steps: 0, advances: 0, real_seconds: Math.round((monotonicMs() - began) / 1000) });
  await faults.finish();
  const openRuns = await openRunCount(app);

  if (typeof openRuns !== "number") {
    return engineFailure("ops.list_runs", openRuns.detail);
  }

  const indexed = await indexRuns(app, pal);

  if (!(indexed instanceof Map)) {
    return engineFailure(indexed.call, indexed.detail);
  }

  const startedId = String(asRecord(asRecord(asRecord(started).run).id).toText());
  let root: RunHandle | undefined;

  for (const handle of indexed.values()) {
    if (handle.workflowRef !== null && String(asRecord(asRecord(handle.workflowRef).id).toText()) === startedId) {
      root = handle;
      break;
    }
  }

  if (root === undefined) {
    return engineFailure("index_runs", `no root run at id ${startedId}`);
  }

  return {
    kind: "driven",
    root,
    started_how: "started",
    send_started_how: null,
    steps: 0,
    windows: reports,
    faults: faults.reports.map((report) => report),
    events,
    ended_all: openRuns === 0,
  };
}

function panicDefects(workers: GeneratedWorkers): JsonObject[] {
  const found: JsonObject[] = [];

  for (const worker of workers.started) {
    for (const rawLine of worker.logText().split("\n")) {
      if (rawLine.includes(PANIC_MARKER)) {
        found.push({ call: "worker.log", subject: worker.name, text: rawLine.trim() });
      }
    }
  }

  return found;
}

export async function driveLive(
  plan: LivePlanText,
  url: string,
  workers: GeneratedWorkers,
): Promise<LiveResult> {
  const case_ = parseCase(plan.case_text);

  if (case_.runtime !== "live") {
    throw new Error(`seed ${case_.seed}: a live case has runtime live, not ${case_.runtime}`);
  }

  const pal = palette(case_.mode);

  clearLogs(pal);

  const workerEnv: Record<string, string> = {};

  if (plan.held_gates.length > 0) {
    workerEnv[HOLD_VARIABLE] = holdText(plan.held_gates as readonly HeldGate[]);
  }

  const app = producer(pal.definitions as never, url);

  try {
    const booting = await bootAndStart(case_, pal, app, workers, workerEnv);

    if (booting.kind !== "booted") {
      return { kind: "live_not_observed", failure: booting, seed: case_.seed, log_tails: workers.tails() };
    }

    const faults = new LiveFaults(plan, case_, url, workers, app, workerEnv);
    const driven = await driveWindows(case_, pal, app, faults, booting.started, booting.windowZero);

    if (asRecord(driven).kind !== "driven") {
      return { kind: "live_not_observed", failure: driven as LiveFailure, seed: case_.seed, log_tails: workers.tails() };
    }

    const observation = await observe(case_, pal, app, url, driven as Driven);

    if (!("runs" in observation)) {
      return {
        kind: "live_not_observed",
        failure: engineFailure(asRecord(observation).call ?? "observe", asRecord(observation).detail ?? JSON.stringify(observation)),
        seed: case_.seed,
        log_tails: workers.tails(),
      };
    }

    const defects = asRecord(observation)["read_defects"] as JsonObject[] | undefined;

    if (defects !== undefined) {
      defects.push(...panicDefects(workers));
    }

    return { kind: "live_observed", observation, driven: driven as Driven, problems: [] };
  } finally {
    await asRecord(app).close();
  }
}

export async function runLiveCase(plan: LivePlanText): Promise<LiveResult> {
  const seed = plan.seed;

  return await withTempDatabase(`live_${String(seed)}`, async (url) => {
    await ledger.install(url);
    const client = new Client({ connectionString: url });

    await client.connect();

    try {
      await client.query(ledger.DB_ROWS_SCHEMA);
    } finally {
      await client.end();
    }

    const folder = mkdtempSync(path.join(tmpdir(), "perennial-genlive-"));

    try {
      const workers = new GeneratedWorkers(url, folder);
      let result: LiveResult;

      try {
        result = await driveLive(plan, url, workers);
      } finally {
        await workers.close();
      }

      return result;
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  });
}
