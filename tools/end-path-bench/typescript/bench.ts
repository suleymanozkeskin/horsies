// The TypeScript app of the end-path lab bench (`tools/end-path-bench`).
//
// One worker of this app runs one cell of the bench: one execution class (`BENCH_MODE`: `async`, `thread` or
// `isolated`) and one set of returned values (`BENCH_VALUES`). The child writes what it measures to
// `$BENCH_OUT/child-<pid>.jsonl` (the line kinds of the Python app: `ready`, `win`, `return`, `short`, and `keys`).
//
// - A shared async or isolated child builds the values in its start hook, so a big task body returns in O(1). A seat
//   isolate of a shared thread child has its own heap, so there the big task builds its value at its start, before it
//   waits for its return time.
// - The 10 ms ticker runs on the main thread of the child.
// - A slice is one piece of the end-path encode, measured by wrapping `CoreAttempt.prototype.enterEndPath` and
//   `CoreAttempt.prototype.endPathStep` on the loaded addon; the product keeps no record of them.
// - `keys`: the time of one `Map.prototype.entries` / `Array.from(map.keys())` pass on the `record` map value,
//   measured in the start hook on the same map.
//
// - `node bench.ts send <plan.json>` sends the tasks of a plan and writes their ids to `$BENCH_OUT/sent.json`. An
//   `in_str_*` item builds its text input of `size` bytes in the sender (the input arm of the size sweep).
// - `node bench.ts worker [--profile <mode>]` runs the worker (JSON logs).
// - `node bench.ts install` installs the schema of an empty database.
//
// A JavaScript string holds at most about 512 MiB, so a text value is an array of strings of at most
// `TEXT_PART_BYTES` each.

import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { isMainThread } from "node:worker_threads";

import {
  Definitions,
  Duration,
  Perennial,
  Instant,
  defineTask,
  h,
  implement,
  ok,
} from "../../../clients/typescript/perennial/src/index.ts";
import type {
  FeedEvent,
  Perennial as PerennialApp,
  Instant as InstantValue,
  Schema,
  TaskDefinition,
  TaskImplementation,
  Worker,
} from "../../../clients/typescript/perennial/src/index.ts";
import { loadAddon } from "../../../clients/typescript/perennial/src/native/load.ts";

const OUT = process.env["BENCH_OUT"] ?? "/out";
const MODE = process.env["BENCH_MODE"] ?? "async";
const WORKER_NAME = "end-path-bench";
const SEATS = 16;
const TICK_MS = 10;
const WINDOW_MS = 100;
const BIG_TIMEOUT = Duration.seconds(60);
const ISOLATED_TIMEOUT = Duration.seconds(2);
const ISOLATED_SLEEP_MS = 1_700;
const SHORT_TIMEOUT = Duration.seconds(1);
const SHORT_SLEEP_MS = 5_000;
const THREAD_SHORT_SLEEP_MS = 1_100;
const KEEPER_TIMEOUT = Duration.seconds(600);
const KEEPER_POLL_MS = 50;
const TEXT_PART_BYTES = 256 * 1024 * 1024;
const KEYS_REPEATS = 3;
const AT_MICROS = BigInt(Date.UTC(2026, 11, 3, 12, 0, 0)) * 1_000n;
const AT = Instant.fromEpochMicroseconds(AT_MICROS);

type BenchMode = "async" | "thread" | "isolated";

interface ValueSpec {
  readonly kind: string;
  readonly size: number;
  readonly count: number;
}

interface RowValue {
  readonly id: number;
  readonly name: string;
  readonly score: number;
}

interface RowAtValue {
  readonly id: number;
  readonly name: string;
  readonly at: InstantValue;
}

interface WrapperValue {
  readonly at: InstantValue;
  readonly rows: readonly RowValue[];
}

interface TaggedValue {
  readonly kind: "rows" | "empty";
  readonly rows: readonly RowValue[] | undefined;
}

interface BigInput {
  readonly return_at: number;
  readonly slot: number;
}

interface SeqInput {
  readonly seq: number;
}

interface TextInput {
  readonly text: readonly string[];
}

const rowSchema = h.object({ id: h.int(), name: h.string(), score: h.float() });
const rowAtSchema = h.object({ id: h.int(), name: h.string(), at: h.instant() });
const rowsSchema = h.array(rowSchema);
const wrapperSchema = h.object({ at: h.instant(), rows: rowsSchema });
const taggedSchema = h.object({ kind: h.enumOf(["rows", "empty"] as const), rows: h.optional(rowsSchema) });
const bigInputSchema = h.object({ return_at: h.float(), slot: h.int() });
const seqInputSchema = h.object({ seq: h.int() });
const textInputSchema = h.object({ text: h.array(h.string()) });

const OUTPUTS = {
  str: h.array(h.string()),
  wide: h.array(h.string()),
  incomp: h.array(h.string()),
  rows: rowsSchema,
  rows_at: h.array(rowAtSchema),
  wrapper: wrapperSchema,
  tagged: taggedSchema,
  ints: h.array(h.int()),
  record: h.map(h.int()),
} as const;

type Kind = keyof typeof OUTPUTS;

function textParts(size: number): string[] {
  // The JSON text of the array is `size` bytes: two brackets, two quotes per part, and a comma between two parts.
  const count = Math.max(1, Math.ceil(size / TEXT_PART_BYTES));
  let left = size - 2 - 2 * count - (count - 1);
  const parts: string[] = [];

  for (let index = 0; index < count; index += 1) {
    const length = Math.ceil(left / (count - index));
    parts.push("x".repeat(length));
    left -= length;
  }

  return parts;
}

function wideTextParts(size: number): string[] {
  // One emoji (U+1F680, 4 UTF-8 bytes) per part makes V8 store every part as two-byte UTF-16 while keeping total
  // UTF-8 JSON bytes equal to `size`.
  const count = Math.max(1, Math.ceil(size / TEXT_PART_BYTES));
  let left = size - 2 - 2 * count - (count - 1);
  const parts: string[] = [];

  for (let index = 0; index < count; index += 1) {
    const partBytes = Math.ceil(left / (count - index));
    parts.push(`${"x".repeat(Math.max(0, partBytes - 4))}\u{1F680}`);
    left -= partBytes;
  }

  return parts;
}

function incompTextParts(size: number): string[] {
  // Deterministic incompressible ASCII (base64 of AES-128-CTR keystream, no JSON escapes), total JSON bytes `size`.
  const count = Math.max(1, Math.ceil(size / TEXT_PART_BYTES));
  let left = size - 2 - 2 * count - (count - 1);
  const cipher = crypto.createCipheriv("aes-128-ctr", Buffer.alloc(16), Buffer.alloc(16));
  const parts: string[] = [];

  for (let index = 0; index < count; index += 1) {
    const partBytes = Math.ceil(left / (count - index));
    const rawBytes = Math.ceil(partBytes / 4) * 3;
    const encoded = cipher.update(Buffer.alloc(rawBytes)).toString("base64");
    parts.push(encoded.slice(0, partBytes));
    left -= partBytes;
  }

  return parts;
}

function rowsOf(size: number): RowValue[] {
  return Array.from({ length: size }, (_, i) => ({ id: i, name: `n${i}`, score: i * 0.5 }));
}

function buildValue(kind: string, size: number): unknown {
  switch (kind) {
    case "str":
      return textParts(size);
    case "wide":
      return wideTextParts(size);
    case "incomp":
      return incompTextParts(size);
    case "rows":
      return rowsOf(size);
    case "rows_at":
      return Array.from({ length: size }, (_, i): RowAtValue => ({
        id: i,
        name: `n${i}`,
        at: Instant.fromEpochMicroseconds(AT_MICROS + BigInt(i) * 1_000_000n),
      }));
    case "wrapper": {
      const value: WrapperValue = { at: AT, rows: rowsOf(size) };
      return value;
    }
    case "tagged": {
      const value: TaggedValue = { kind: "rows", rows: rowsOf(size) };
      return value;
    }
    case "ints":
      return Array.from({ length: size }, (_, i) => i % 1000);
    case "record": {
      const map = new Map<string, number>();

      for (let i = 0; i < size; i += 1) {
        map.set(`k${i}`, i);
      }

      return map;
    }
    default:
      throw new Error(`unknown value kind ${kind}`);
  }
}

const SPECS: readonly ValueSpec[] = JSON.parse(process.env["BENCH_VALUES"] ?? "[]") as ValueSpec[];
const VALUES = new Map<string, unknown>();
const USES_LEFT = new Map<string, number>();

/** The value of `kind`. The last big task of the kind takes it out, so the child holds it only until that end. */
function valueOf(kind: string): unknown {
  const left = (USES_LEFT.get(kind) ?? 1) - 1;
  const value = VALUES.get(kind);
  USES_LEFT.set(kind, left);

  if (left === 0) {
    VALUES.delete(kind);
  }

  return value;
}

const childFile = path.join(OUT, `child-${process.pid}.jsonl`);

function write(line: Record<string, unknown>): void {
  fs.appendFileSync(childFile, `${JSON.stringify(line)}\n`);
}

function memoryKb(): { readonly rss: number; readonly hwm: number } {
  const status = fs.readFileSync("/proc/self/status", "ascii");
  const field = (name: string): number => {
    const start = status.indexOf(`${name}:`);
    if (start < 0) {
      return 0;
    }
    return Number(/^\S+:\s+(\d+)/m.exec(status.slice(start))?.[1] ?? 0);
  };

  return { rss: field("VmRSS"), hwm: field("VmHWM") };
}

function cpuSeconds(): number {
  const stat = fs.readFileSync("/proc/self/stat", "ascii");
  const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
  // utime and stime are fields 14 and 15 of the line; the clock tick is 100 Hz on Linux.
  return (Number(fields[11]) + Number(fields[12])) / 100;
}

const probe = { gapMs: 0, sliceMs: 0, slices: 0 };

function wrapSlices(): void {
  const loaded = loadAddon();

  if (loaded.kind !== "loaded") {
    return;
  }

  const exportsObj = loaded.exports as Record<string, unknown>;
  const attemptCtor = exportsObj["CoreAttempt"] as { readonly prototype?: Record<string, unknown> } | undefined;
  const proto = attemptCtor?.prototype;

  if (proto === undefined) {
    return;
  }

  const origEnter = proto["enterEndPath"] as ((this: object) => unknown) | undefined;
  const origStep = proto["endPathStep"] as ((this: object) => unknown) | undefined;

  if (origEnter === undefined || origStep === undefined) {
    return;
  }

  const startedAt = new WeakMap<object, number>();

  proto["enterEndPath"] = function (this: object): unknown {
    startedAt.set(this, performance.now());
    return origEnter.call(this);
  };
  proto["endPathStep"] = function (this: object): unknown {
    const prev = startedAt.get(this);
    const now = performance.now();

    if (prev !== undefined) {
      probe.sliceMs = Math.max(probe.sliceMs, now - prev);
      probe.slices += 1;
    }

    const result = origStep.call(this);
    setImmediate(() => {
      startedAt.set(this, performance.now());
    });
    return result;
  };
}

function startTicker(): void {
  let last = performance.now();
  let windowStart = last;

  const timer = setInterval(() => {
    const now = performance.now();
    probe.gapMs = Math.max(probe.gapMs, now - last);
    last = now;

    if (now - windowStart >= WINDOW_MS) {
      windowStart = now;
      const memory = memoryKb();
      write({
        ev: "win",
        t: Date.now() / 1000,
        gap_ms: probe.gapMs,
        slice_ms: probe.sliceMs,
        slices: probe.slices,
        rss_kb: memory.rss,
        hwm_kb: memory.hwm,
        cpu_s: cpuSeconds(),
      });
      probe.gapMs = 0;
      probe.sliceMs = 0;
      probe.slices = 0;
    }
  }, TICK_MS);
  timer.unref();
}

/** Creates `name` in the output directory; false when it is there already. */
function createMarker(name: string): boolean {
  try {
    fs.closeSync(fs.openSync(path.join(OUT, name), "wx"));
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "EEXIST") {
      return false;
    }

    throw error;
  }
}

/** True in the first task child of this worker container only, so a replacement child does not build again. */
const firstChildOfContainer = (): boolean => createMarker("values-built");

function timeKeys(): void {
  const recordSpec = SPECS.find((spec) => spec.kind === "record");
  const record = VALUES.get("record") ?? (recordSpec !== undefined ? buildValue("record", recordSpec.size) : undefined);

  if (!(record instanceof Map)) {
    return;
  }

  let longest = 0;

  for (let repeat = 0; repeat < KEYS_REPEATS; repeat += 1) {
    const started = performance.now();
    let count = 0;

    for (const _key of record.keys()) {
      count += 1;
    }

    longest = Math.max(longest, performance.now() - started);

    if (count === 0) {
      throw new Error("the record has no keys");
    }
  }

  write({ ev: "keys", t: Date.now() / 1000, ms: longest, repeats: KEYS_REPEATS });
}

function noteReturn(taskId: string, kind: string, valueKb: number): void {
  // One marker per process: the seat isolates of a shared thread child share the process and its peak RSS.
  const first = createMarker(`returned-${process.pid}`);

  if (first) {
    fs.writeFileSync("/proc/self/clear_refs", "5");
  }

  write({
    ev: "return",
    t: Date.now() / 1000,
    task_id: taskId,
    kind,
    rss_kb: memoryKb().rss,
    cpu_s: cpuSeconds(),
    first,
    v_kb: valueKb,
  });
}

function noteShort(taskId: string): void {
  write({ ev: "short", t: Date.now() / 1000, task_id: taskId });
}

function sizeOf(kind: string): number {
  return SPECS.find((spec) => spec.kind === kind)?.size ?? 0;
}

type BenchTaskDef =
  | TaskDefinition<BigInput, unknown, never>
  | TaskDefinition<SeqInput, number, never>
  | TaskDefinition<TextInput, number, never>;

interface TaskEntry {
  readonly def: BenchTaskDef;
  readonly impl: TaskImplementation;
  readonly mode: BenchMode;
}

const TASKS = new Map<string, TaskEntry>();

function registerBig<O>(kind: Kind, output: Schema<O>, mode: BenchMode): void {
  const name = `big_${kind}_${mode}`;
  const execution = mode === "async" ? "SHARED_ASYNC" : mode === "thread" ? "SHARED_THREAD" : "ISOLATED";
  const timeout = mode === "isolated" ? ISOLATED_TIMEOUT : BIG_TIMEOUT;
  const def = defineTask({
    name,
    input: bigInputSchema,
    output,
    execution,
    timeout,
  });
  const impl = implement(def, async (attempt, input: BigInput) => {
    let valueKb = 0;
    let value: unknown;

    if (mode === "thread") {
      const before = memoryKb().rss;
      value = buildValue(kind, sizeOf(kind));
      valueKb = memoryKb().rss - before;
    }

    if (mode === "isolated") {
      await sleep(ISOLATED_SLEEP_MS);
    } else {
      await sleep(Math.max(0, input.return_at * 1000 - Date.now()));
    }

    if (mode !== "thread") {
      value = valueOf(kind);
    }

    noteReturn(attempt.runId.toText(), kind, valueKb);
    return ok(value as O);
  });
  TASKS.set(name, { def, impl, mode });
}

for (const kind of Object.keys(OUTPUTS) as Kind[]) {
  const schema = OUTPUTS[kind] as Schema<unknown>;
  registerBig(kind, schema, "async");
  registerBig(kind, schema, "thread");
  registerBig(kind, schema, "isolated");
}

function registerInStr(mode: BenchMode): void {
  const name = `in_str_${mode}`;
  const execution = mode === "async" ? "SHARED_ASYNC" : mode === "thread" ? "SHARED_THREAD" : "ISOLATED";
  const def = defineTask({
    name,
    input: textInputSchema,
    output: h.int(),
    execution,
    timeout: BIG_TIMEOUT,
  });
  const impl = implement(def, async (attempt, input: TextInput) => {
    noteReturn(attempt.runId.toText(), "in_str", 0);
    return ok(input.text.length);
  });
  TASKS.set(name, { def, impl, mode });
}

registerInStr("async");
registerInStr("thread");
registerInStr("isolated");

const shortAsyncDef = defineTask({
  name: "short_async",
  input: seqInputSchema,
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: SHORT_TIMEOUT,
});
const shortAsyncImpl = implement(shortAsyncDef, async (attempt, input: SeqInput) => {
  noteShort(attempt.runId.toText());
  const started = performance.now();

  while (performance.now() - started < SHORT_SLEEP_MS) {
    const stop = attempt.stopRequest();

    if (stop.kind === "STOP_REQUESTED") {
      return stop;
    }

    await sleep(1);
  }

  return ok(input.seq);
});
TASKS.set("short_async", { def: shortAsyncDef, impl: shortAsyncImpl, mode: "async" });

const shortThreadDef = defineTask({
  name: "short_thread",
  input: seqInputSchema,
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: SHORT_TIMEOUT,
});
const shortThreadImpl = implement(shortThreadDef, async (attempt, input: SeqInput) => {
  noteShort(attempt.runId.toText());
  await sleep(THREAD_SHORT_SLEEP_MS);
  return ok(input.seq);
});
TASKS.set("short_thread", { def: shortThreadDef, impl: shortThreadImpl, mode: "thread" });

const keeperThreadDef = defineTask({
  name: "keeper_thread",
  input: seqInputSchema,
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: KEEPER_TIMEOUT,
});
const keeperThreadImpl = implement(keeperThreadDef, async (_attempt, input: SeqInput) => {
  // Holds a run with time left in a shared thread child until the driver writes `keeper-release`: a closed thread
  // child whose runs are all past their deadline is killed, and the keeper keeps that kill out of the cell.
  while (!fs.existsSync(path.join(OUT, "keeper-release"))) {
    await sleep(KEEPER_POLL_MS);
  }

  return ok(input.seq);
});
TASKS.set("keeper_thread", { def: keeperThreadDef, impl: keeperThreadImpl, mode: "thread" });

function parseMode(raw: string): BenchMode {
  if (raw === "thread" || raw === "isolated") {
    return raw;
  }

  return "async";
}

function workerConfig(mode: BenchMode): Worker {
  const childProcessStart = {
    maxDuration: Duration.seconds(10),
    run: async (): Promise<void> => {
      wrapSlices();
      const before = memoryKb().rss;
      const started = performance.now();
      const vKbByKind: Record<string, number> = {};

      if (mode !== "thread" && firstChildOfContainer()) {
        for (const spec of SPECS) {
          const kindBefore = memoryKb().rss;
          VALUES.set(spec.kind, buildValue(spec.kind, spec.size));
          USES_LEFT.set(spec.kind, spec.count);
          vKbByKind[spec.kind] = memoryKb().rss - kindBefore;
        }
      }

      write({
        ev: "ready",
        t: Date.now() / 1000,
        pid: process.pid,
        mode,
        build_s: (performance.now() - started) / 1000,
        v_kb: memoryKb().rss - before,
        v_kb_by_kind: vKbByKind,
      });
      timeKeys();
      startTicker();
    },
  };
  const shared = { count: 1, seatsPerProcess: SEATS, maxDrainTime: Duration.seconds(30) };

  switch (mode) {
    case "thread":
      return { name: WORKER_NAME, sharedThread: shared, childProcessStart };
    case "isolated":
      return { name: WORKER_NAME, isolated: { count: 1 }, childProcessStart };
    case "async":
      return { name: WORKER_NAME, sharedAsync: shared, childProcessStart };
  }
}

function buildApp(mode: BenchMode, withWorker: boolean): PerennialApp {
  const tasksForMode = [...TASKS.values()].filter((entry) => entry.mode === mode).map((entry) => entry.impl);
  const defs = Definitions({ tasks: tasksForMode });
  const url = process.env["BENCH_DB_URL"] ?? "postgresql://postgres@end-path-bench-pg:5432/bench_ts";
  const created = Perennial.create(defs, {
    database: { url },
    ...(withWorker ? { worker: workerConfig(mode) } : {}),
    telemetry: { logs: "JSON" },
  });

  if (created.kind !== "OK") {
    process.stderr.write(`bench: Perennial.create refused: ${JSON.stringify(created.error)}\n`);
    process.exit(1);
  }

  return created.value;
}

function appendEvent(line: Record<string, unknown>): void {
  fs.appendFileSync(
    path.join(OUT, "events.jsonl"),
    `${JSON.stringify(line, (_k, v: unknown) => (typeof v === "bigint" ? v.toString() : v))}\n`,
  );
}

function installNoticeHandler(app: PerennialApp): void {
  app.ops.onNotice((event: FeedEvent) => {
    switch (event.kind) {
      case "TASK_RUN_ENDED_EVENT": {
        const endKind = event.ended.end;
        const decided = endKind === "DEADLINE_PASSED" || endKind === "CANCELLED";
        const endText = decided ? "DecidedByWorker" : JSON.stringify(event.ended).slice(0, 300);
        appendEvent({ ev: "ended", task_id: event.runId.toText(), at: Date.now() / 1000, end: endText });
        break;
      }
      case "CHILD_PROCESS_INCIDENT_EVENT":
        appendEvent({
          ev: "replaced",
          at: Date.now() / 1000,
          reason: `${event.execution} ${event.exitKind} ${String(event.exitValue ?? "")}`,
        });
        break;
      default:
        break;
    }
  });
}

interface PlanItem {
  readonly at: number;
  readonly task: string;
  readonly args: Record<string, number>;
  readonly role: string;
}

async function sendPlan(planPath: string): Promise<number> {
  const mode = parseMode(MODE);
  const plan = JSON.parse(fs.readFileSync(planPath, "utf8")) as PlanItem[];
  const app = buildApp(mode, false);

  try {
    const sent: Record<string, unknown>[] = [];

    for (const item of plan) {
      const delayMs = Math.max(0, item.at * 1000 - Date.now());

      if (delayMs > 0) {
        await sleep(delayMs);
      }

      const entry = TASKS.get(item.task);

      if (entry === undefined) {
        process.stderr.write(`bench: unknown task ${item.task}\n`);
        return 1;
      }

      const args: unknown = item.task.startsWith("in_str_")
        ? { text: textParts(item.args["size"] ?? 0) }
        : item.args;
      const result = await app.send(entry.def as typeof shortAsyncDef, args as never);

      if (result.kind !== "SENT") {
        process.stderr.write(`bench: send of ${item.task} failed: ${JSON.stringify(result)}\n`);
        return 1;
      }

      sent.push({ task_id: result.run.id.toText(), role: item.role, task: item.task, sent_at: Date.now() / 1000 });
    }

    fs.writeFileSync(path.join(OUT, "sent.json"), JSON.stringify(sent));
    return 0;
  } finally {
    await app.close();
  }
}

async function runWorker(mode: BenchMode): Promise<number> {
  const app = buildApp(mode, true);
  if (isMainThread) {
    installNoticeHandler(app);
  }
  try {
    const served = await app.serve();

    if (served.kind === "OK") {
      process.stdout.write(`worker stopped: ${served.value.cause}\n`);
      return 0;
    }

    process.stderr.write(`bench: worker not served: ${JSON.stringify(served.error)}\n`);
    return 1;
  } finally {
    await app.close();
  }
}

async function installSchema(): Promise<number> {
  const mode = parseMode(MODE);
  const scriptPath = process.argv[1];

  if (scriptPath === undefined) {
    process.stderr.write("bench: missing script path\n");
    return 1;
  }

  const installOut = fs.mkdtempSync(path.join(os.tmpdir(), "perennial-bench-install-"));
  const child = spawn(process.execPath, [scriptPath, "worker", "--profile", mode], {
    stdio: "inherit",
    env: { ...process.env, BENCH_OUT: installOut, BENCH_VALUES: "[]" },
  });
  const exitPromise = new Promise<number>((resolve) => {
    child.once("exit", (code) => {
      resolve(code ?? 1);
    });
  });
  let exited = false;
  void exitPromise.then(() => {
    exited = true;
  });

  const driver = buildApp(mode, false);

  try {
    const deadline = performance.now() + 60_000;
    let workerId = undefined;

    while (performance.now() < deadline) {
      if (exited) {
        process.stderr.write("bench: install worker exited early\n");
        return 1;
      }

      const health = await driver.ops.health();

      if (health.kind === "FOUND" && health.value.workers.length > 0) {
        const first = health.value.workers[0];

        if (first !== undefined) {
          workerId = first.id;
          break;
        }
      }

      await sleep(50);
    }

    if (workerId === undefined) {
      child.kill("SIGTERM");
      process.stderr.write("bench: the worker did not register within 60 s\n");
      return 1;
    }

    await driver.ops.drainWorker(workerId, { reason: "schema installed" });
    return await exitPromise;
  } finally {
    await driver.close();
    if (!exited) {
      child.kill("SIGTERM");
    }
    fs.rmSync(installOut, { recursive: true, force: true });
  }
}

const argv = process.argv.slice(2);

if (isMainThread && argv[0] === "send" && argv[1] !== undefined) {
  process.exitCode = await sendPlan(argv[1]);
  process.exit();
} else if (isMainThread && argv[0] === "install") {
  process.exitCode = await installSchema();
  process.exit();
} else {
  const profileFlag = argv.indexOf("--profile");
  const mode = parseMode(profileFlag >= 0 && argv[profileFlag + 1] !== undefined ? (argv[profileFlag + 1] ?? MODE) : MODE);
  process.exitCode = await runWorker(mode);
  if (isMainThread) {
    process.exit();
  }
}
