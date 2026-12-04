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
// - A slice is the time between `endPathEnter` and `endPathLeave` of the addon, the bracket of the block measure
//   around one slice or one unit (one piece copy on the main thread of a shared thread child). The bench wraps the two
//   calls; the product keeps no record of them.
// - `keys`: the time of one `Object.keys` call on the record value, measured in the start hook on the same object.
//
// `node bench.ts send <plan.json>` sends the tasks of a plan and writes their ids to `$BENCH_OUT/sent.json`. An
// `in_str_*` item builds its text input of `size` bytes in the sender (the input arm of the size sweep).
// `node bench.ts worker --profile <mode>` runs the worker. A JavaScript string holds at most about 512 MiB, so a text
// value is an array of strings of at most `TEXT_PART_BYTES` each.

import fs from "node:fs";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { isMainThread } from "node:worker_threads";

import { z } from "zod";

import {
  cli,
  defineTask,
  h,
  Horsies,
  type HorsiesConfig,
  OutageTolerance,
} from "../../../clients/typescript/horsies/src/index.ts";
import { requireDevAddon } from "../../../clients/typescript/horsies/src/native/dev-addon.ts";

if (isMainThread) {
  void requireDevAddon();
}

const OUT = process.env["BENCH_OUT"] ?? "/out";
const MODE = process.env["BENCH_MODE"] ?? "async";
const SEATS = 16;
const TICK_MS = 10;
const WINDOW_MS = 100;
const BIG_TIMEOUT_MS = 60_000;
const ISOLATED_TIMEOUT_MS = 2_000;
const ISOLATED_RETURN_BEFORE_DEADLINE_MS = 300;
const SHORT_TIMEOUT_MS = 1_000;
const SHORT_SLEEP_MS = 5_000;
const THREAD_SHORT_SLEEP_MS = 1_100;
const KEEPER_TIMEOUT_MS = 600_000;
const KEEPER_POLL_MS = 50;
const TEXT_PART_BYTES = 256 * 1024 * 1024;
const KEYS_REPEATS = 3;
const AT = Temporal.Instant.from("2026-12-03T12:00:00Z");

type ValueSpec = { readonly kind: string; readonly size: number; readonly count: number };

const row = h.object({ id: h.int(), name: h.string(), score: h.int() });
const rowAt = h.object({ id: h.int(), name: h.string(), at: h.instant() });
const rows = h.array(row);
const checkedRows = z
  .array(z.object({ id: z.int(), name: z.string(), score: z.int() }))
  .refine((value) => value.length >= 0);

const OUTPUTS = {
  str: h.array(h.string()),
  rows,
  rows_at: h.array(rowAt),
  wrapper: h.object({ at: h.instant(), rows }),
  tagged: h.union("kind", [h.object({ kind: h.literal("rows"), rows }), h.object({ kind: h.literal("empty") })]),
  ints: h.array(h.int()),
  record: h.record(h.int()),
  checked: checkedRows,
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

function rowsOf(size: number): { id: number; name: string; score: number }[] {
  return Array.from({ length: size }, (_, i) => ({ id: i, name: `n${i}`, score: i }));
}

function buildValue(kind: string, size: number): unknown {
  switch (kind) {
    case "str":
      return textParts(size);
    case "rows":
    case "checked":
      return rowsOf(size);
    case "rows_at":
      return Array.from({ length: size }, (_, i) => ({ id: i, name: `n${i}`, at: AT.add({ seconds: i }) }));
    case "wrapper":
      return { at: AT, rows: rowsOf(size) };
    case "tagged":
      return { kind: "rows", rows: rowsOf(size) };
    case "ints":
      return Array.from({ length: size }, (_, i) => i % 1000);
    case "record": {
      const record: Record<string, number> = {};

      for (let i = 0; i < size; i += 1) {
        record[`k${i}`] = i;
      }

      return record;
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

function memoryKb(): { rss: number; hwm: number } {
  const status = fs.readFileSync("/proc/self/status", "ascii");
  const field = (name: string): number => Number(/^\S+:\s+(\d+)/m.exec(status.slice(status.indexOf(`${name}:`)))?.[1] ?? 0);

  return { rss: field("VmRSS"), hwm: field("VmHWM") };
}

function cpuSeconds(): number {
  const stat = fs.readFileSync("/proc/self/stat", "ascii");
  const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
  // utime and stime are fields 14 and 15 of the line; the clock tick is 100 Hz on Linux.
  return (Number(fields[11]) + Number(fields[12])) / 100;
}

const probe = { gapMs: 0, sliceMs: 0, slices: 0, depth: 0, enteredAt: 0 };

function wrapSlices(): void {
  const addon = requireDevAddon() as Record<string, (...args: unknown[]) => unknown>;
  const enter = addon["endPathEnter"];
  const leave = addon["endPathLeave"];

  if (enter === undefined || leave === undefined) {
    throw new Error("the addon has no endPathEnter or endPathLeave");
  }

  addon["endPathEnter"] = (...args: unknown[]): unknown => {
    if (probe.depth === 0) {
      probe.enteredAt = performance.now();
    }

    probe.depth += 1;
    return enter(...args);
  };
  addon["endPathLeave"] = (...args: unknown[]): unknown => {
    const left = leave(...args);
    probe.depth -= 1;

    if (probe.depth === 0) {
      probe.sliceMs = Math.max(probe.sliceMs, performance.now() - probe.enteredAt);
      probe.slices += 1;
    }

    return left;
  };
}

function startTicker(): void {
  let last = performance.now();
  let windowStart = last;

  setInterval(() => {
    const now = performance.now();
    probe.gapMs = Math.max(probe.gapMs, now - last);
    last = now;

    if (now - windowStart >= WINDOW_MS) {
      windowStart = now;
      const memory = memoryKb();
      write({
        ev: "win", t: Date.now() / 1000, gap_ms: probe.gapMs, slice_ms: probe.sliceMs, slices: probe.slices,
        rss_kb: memory.rss, hwm_kb: memory.hwm, cpu_s: cpuSeconds(),
      });
      probe.gapMs = 0;
      probe.sliceMs = 0;
      probe.slices = 0;
    }
  }, TICK_MS);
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
  const record = VALUES.get("record") ?? (SPECS.some((spec) => spec.kind === "record") ? buildValue("record", SPECS.find((s) => s.kind === "record")!.size) : undefined);

  if (record === undefined) {
    return;
  }

  let longest = 0;

  for (let repeat = 0; repeat < KEYS_REPEATS; repeat += 1) {
    const started = performance.now();
    const keys = Object.keys(record as object);
    longest = Math.max(longest, performance.now() - started);

    if (keys.length === 0) {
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

  write({ ev: "return", t: Date.now() / 1000, task_id: taskId, kind, rss_kb: memoryKb().rss, cpu_s: cpuSeconds(), first, v_kb: valueKb });
}

function noteShort(taskId: string): void {
  write({ ev: "short", t: Date.now() / 1000, task_id: taskId });
}

const input = { return_at: h.float(), slot: h.int() };
const BIG = new Map<string, ReturnType<typeof bigTask>>();

function bigTask(kind: Kind, mode: string) {
  const execution = mode === "async" ? "SHARED_ASYNC" : mode === "thread" ? "SHARED_THREAD" : "ISOLATED";

  return defineTask({
    name: `big_${kind}_${mode}`,
    input,
    output: OUTPUTS[kind] as typeof OUTPUTS.rows,
    execution: execution as "SHARED_ASYNC",
    timeoutMs: mode === "isolated" ? ISOLATED_TIMEOUT_MS : BIG_TIMEOUT_MS,
  });
}

for (const kind of Object.keys(OUTPUTS) as Kind[]) {
  for (const mode of ["async", "thread", "isolated"]) {
    BIG.set(`big_${kind}_${mode}`, bigTask(kind, mode));
  }
}

const shortAsync = defineTask({ name: "short_async", input: { seq: h.int() }, output: h.int(), execution: "SHARED_ASYNC", timeoutMs: SHORT_TIMEOUT_MS });
const shortThread = defineTask({ name: "short_thread", input: { seq: h.int() }, output: h.int(), execution: "SHARED_THREAD", timeoutMs: SHORT_TIMEOUT_MS });
const keeperThread = defineTask({ name: "keeper_thread", input: { seq: h.int() }, output: h.int(), execution: "SHARED_THREAD", timeoutMs: KEEPER_TIMEOUT_MS });

const IN_TASKS = new Map(
  ["async", "thread", "isolated"].map((mode) => [
    `in_str_${mode}`,
    defineTask({
      name: `in_str_${mode}`,
      input: { text: h.array(h.string()) },
      output: h.int(),
      execution: (mode === "async" ? "SHARED_ASYNC" : mode === "thread" ? "SHARED_THREAD" : "ISOLATED") as "SHARED_ASYNC",
      timeoutMs: BIG_TIMEOUT_MS,
    }),
  ]),
);

const TASKS = new Map<string, unknown>([
  ...BIG.entries(),
  ...IN_TASKS.entries(),
  ["short_async", shortAsync],
  ["short_thread", shortThread],
  ["keeper_thread", keeperThread],
]);

const config: HorsiesConfig = {
  databaseOutageTolerance: OutageTolerance.none(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  database: { databaseUrl: { kind: "value", value: process.env["BENCH_DB_URL"] ?? "postgresql://postgres@end-path-bench-pg:5432/bench_ts" } },
  logFormat: { kind: "jsonLogs" },
  workerProfiles: {
    async: { sharedAsync: { kind: "sharedAsyncChildren", count: 1, seats: SEATS } },
    thread: { sharedThread: { kind: "sharedThreadChildren", count: 1, seats: SEATS } },
    isolated: { isolated: { kind: "isolatedChildren", count: 1 } },
  },
  tasks: [...TASKS.values()] as HorsiesConfig["tasks"],
};

const created = Horsies.create(config);

if (!created.ok) {
  process.stderr.write(`bench: Horsies.create refused: ${JSON.stringify(created.error)}\n`);
  process.exit(1);
}

const app = created.value;

app.onChildStart(() => {
  wrapSlices();
  const before = memoryKb().rss;
  const started = performance.now();

  const vKbByKind: Record<string, number> = {};

  if (MODE !== "thread" && firstChildOfContainer()) {
    for (const spec of SPECS) {
      const kindBefore = memoryKb().rss;
      VALUES.set(spec.kind, buildValue(spec.kind, spec.size));
      USES_LEFT.set(spec.kind, spec.count);
      vKbByKind[spec.kind] = memoryKb().rss - kindBefore;
    }
  }

  write({
    ev: "ready", t: Date.now() / 1000, pid: process.pid, mode: MODE, build_s: (performance.now() - started) / 1000,
    v_kb: memoryKb().rss - before, v_kb_by_kind: vKbByKind,
  });
  timeKeys();
  startTicker();
});

const sizeOf = (kind: string): number => SPECS.find((spec) => spec.kind === kind)?.size ?? 0;

for (const [name, task] of BIG.entries()) {
  const kind = name.split("_").slice(1, -1).join("_");
  const mode = name.split("_").at(-1);

  app.implement(task, async ({ return_at }, runtime) => {
    let valueKb = 0;
    let value: unknown;

    if (mode === "thread") {
      const before = memoryKb().rss;
      value = buildValue(kind, sizeOf(kind));
      valueKb = memoryKb().rss - before;
    }

    if (mode === "isolated") {
      await sleep(ISOLATED_TIMEOUT_MS - ISOLATED_RETURN_BEFORE_DEADLINE_MS);
    } else {
      await sleep(Math.max(0, return_at * 1000 - Date.now()));
    }

    if (mode !== "thread") {
      value = valueOf(kind);
    }

    noteReturn(runtime.taskId, kind, valueKb);
    return runtime.ok(value as never);
  });
}

// The input arm: a large text input (parts of at most `TEXT_PART_BYTES`); returns the number of parts.
for (const task of IN_TASKS.values()) {
  app.implement(task, async ({ text }, runtime) => {
    noteReturn(runtime.taskId, "in_str", 0);
    return runtime.ok(text.length);
  });
}

app.implement(shortAsync, async ({ seq }, runtime) => {
  noteShort(runtime.taskId);
  await sleep(SHORT_SLEEP_MS, undefined, { signal: runtime.signal });
  return runtime.ok(seq);
});

app.implement(shortThread, async ({ seq }, runtime) => {
  noteShort(runtime.taskId);
  await sleep(THREAD_SHORT_SLEEP_MS);
  return runtime.ok(seq);
});

app.implement(keeperThread, async ({ seq }, runtime) => {
  // Holds a run with time left in a shared thread child until the driver writes `keeper-release`: a closed thread
  // child whose runs are all past their deadline is killed, and the keeper keeps that kill out of the cell.
  while (!fs.existsSync(path.join(OUT, "keeper-release"))) {
    await sleep(KEEPER_POLL_MS);
  }

  return runtime.ok(seq);
});

function appendEvent(line: Record<string, unknown>): void {
  fs.appendFileSync(path.join(OUT, "events.jsonl"), `${JSON.stringify(line, (_k, v: unknown) => (typeof v === "bigint" ? v.toString() : v))}\n`);
}

const epochSeconds = (at: Temporal.Instant): number => Number(at.epochMilliseconds) / 1000;

app.onEvent("AttemptEnded", { name: "bench_ended" }, (event) => {
  appendEvent({ ev: "ended", task_id: event.taskId, task_name: event.taskName, at: epochSeconds(event.at), end: JSON.stringify(event.end, (_k, v: unknown) => (typeof v === "bigint" ? v.toString() : v)).slice(0, 300) });
});

app.onEvent("ChildReplaced", { name: "bench_replaced" }, (event) => {
  appendEvent({ ev: "replaced", at: epochSeconds(event.at), reason: event.reason, pid: event.childPid });
});

type PlanItem = { readonly at: number; readonly task: string; readonly args: Record<string, number>; readonly role: string };

async function sendPlan(planPath: string): Promise<number> {
  const plan = JSON.parse(fs.readFileSync(planPath, "utf8")) as PlanItem[];
  const installed = await app.installSchema();

  if (!installed.ok) {
    process.stderr.write(`bench: schema install failed: ${JSON.stringify(installed.error)}\n`);
    return 1;
  }

  const sent: Record<string, unknown>[] = [];

  for (const item of plan) {
    await sleep(Math.max(0, item.at * 1000 - Date.now()));
    const args = item.task.startsWith("in_str_") ? { text: textParts(item.args["size"] ?? 0) } : item.args;
    const result = await app.send(TASKS.get(item.task) as typeof shortAsync, args as never);

    if (!result.ok) {
      process.stderr.write(`bench: send of ${item.task} failed: ${JSON.stringify(result.error)}\n`);
      return 1;
    }

    sent.push({ task_id: result.value.taskId, role: item.role, task: item.task, sent_at: Date.now() / 1000 });
  }

  fs.writeFileSync(path.join(OUT, "sent.json"), JSON.stringify(sent));
  return 0;
}

const argv = process.argv.slice(2);

if (isMainThread && argv[0] === "send" && argv[1] !== undefined) {
  process.exitCode = await sendPlan(argv[1]);
  process.exit();
} else if (isMainThread && argv[0] === "install") {
  const installed = await app.installSchema();
  process.stderr.write(installed.ok ? "bench: schema installed\n" : `bench: schema install failed: ${JSON.stringify(installed.error)}\n`);
  process.exit(installed.ok ? 0 : 1);
} else {
  process.exitCode = await cli.run(app);
}
