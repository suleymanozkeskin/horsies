// The child processes of an idle TypeScript worker use almost no CPU time while they wait for frames.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Horsies,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type SendOutcome,
  type TaskRunRef,
} from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { assertKind } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const TEST_TIMEOUT_MS = 120_000;
const IDLE_SECONDS = 6;
const CPU_BOUND_SECONDS = 0.3;

const QUICK_OPTIONS = {
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
} as const;

const ASYNC_QUICK = defineTask({
  name: "ts_idle_async_quick",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  ...QUICK_OPTIONS,
});

const THREAD_QUICK = defineTask({
  name: "ts_idle_thread_quick",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_THREAD",
  ...QUICK_OPTIONS,
});

const SENDER_DEFS = Definitions({
  tasks: [
    implement(ASYNC_QUICK, async (_attempt, input) => ok(input + 1)),
    implement(THREAD_QUICK, async (_attempt, input) => ok(input + 1)),
  ],
});

function workerSource(): string {
  return [
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const options = { timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) };`,
    `const asyncQuick = defineTask({ name: "ts_idle_async_quick", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", ...options });`,
    `const threadQuick = defineTask({ name: "ts_idle_thread_quick", input: h.int(), output: h.int(), execution: "SHARED_THREAD", ...options });`,
    `const definitions = Definitions({ tasks: [implement(asyncQuick, async (_attempt, input) => ok(input + 1)), implement(threadQuick, async (_attempt, input) => ok(input + 1))] });`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });`,
    `  process.exit(code);`,
    `}`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-idle-cpu-worker",`,
    `    isolated: { count: 1 },`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `    shutdownWaitLimit: Duration.seconds(10),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

async function untilSent<R>(call: () => Promise<SendOutcome<R>>): Promise<R> {
  const deadline = Date.now() + 60_000;

  for (;;) {
    const outcome = await call();

    if (outcome.kind === "SENT") {
      return outcome.run;
    }

    if (outcome.kind === "NOT_SENT" && outcome.reason.retry === "LATER" && Date.now() < deadline) {
      await new Promise<void>((resolve) => setTimeout(resolve, 200));
      continue;
    }

    assert.fail(`send did not commit: ${JSON.stringify(outcome)}`);
  }
}

interface ProcessStat {
  readonly pid: number;
  readonly ppid: number;
  readonly utime: number;
  readonly stime: number;
}

function readStat(pid: number): ProcessStat {
  const text = readFileSync(`/proc/${String(pid)}/stat`, "utf8");
  const afterName = text.lastIndexOf(") ");

  if (afterName < 0) {
    throw new Error(`the stat line of ${String(pid)} has no name end: ${text}`);
  }

  const fields = text.slice(afterName + 2).trim().split(/\s+/);
  const ppid = Number(fields[1]);
  const utime = Number(fields[11]);
  const stime = Number(fields[12]);

  if (!Number.isFinite(ppid) || !Number.isFinite(utime) || !Number.isFinite(stime)) {
    throw new Error(`the stat line of ${String(pid)} has no numeric fields: ${text}`);
  }

  return { pid, ppid, utime, stime };
}

function descendants(root: number): number[] {
  const children = new Map<number, number[]>();
  const pids = readdirSync("/proc").filter((name) => /^\d+$/u.test(name));

  for (const name of pids) {
    try {
      const stat = readStat(Number(name));
      const list = children.get(stat.ppid) ?? [];

      list.push(stat.pid);
      children.set(stat.ppid, list);
    } catch {
      // A process can exit between the directory read and the stat read.
    }
  }

  const found: number[] = [];
  const frontier = [root];

  while (frontier.length > 0) {
    const parent = frontier.pop();

    if (parent === undefined) {
      break;
    }

    for (const child of children.get(parent) ?? []) {
      found.push(child);
      frontier.push(child);
    }
  }

  return found;
}

function clockTicksPerSecond(): number {
  return Number(execFileSync("getconf", ["CLK_TCK"], { encoding: "utf8" }).trim());
}

describe("idle children of a live worker", () => {
  test("the child processes of an idle worker use almost no CPU time while they wait for frames", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-idle-cpu-"));
    const nodePath = execFileSync("which", ["node"], { encoding: "utf8" }).trim();
    const runtimePath = process.env["HORSIES_THREAD_WORKER_RUNTIME"] ?? nodePath;

    try {
      await withTempDatabase("idle_child_cpu", async (databaseUrl) => {
        const scriptPath = path.join(directory, "idle_worker.ts");

        writeFileSync(scriptPath, workerSource(), "utf8");

        const worker = spawnWorker([scriptPath], databaseUrl, {}, runtimePath);
        const created = Horsies.create(SENDER_DEFS, { database: { url: databaseUrl } });

        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          return;
        }

        try {
          await untilLive(created.value, worker.stderr);

          const asyncRun: TaskRunRef<number, number, never> = await untilSent(() => created.value.send(ASYNC_QUICK, 1));
          const asyncEnd = assertKind(await created.value.wait(asyncRun, { maxWait: Duration.seconds(30) }), "COMPLETED");

          assert.equal(asyncEnd.value, 2);

          const threadRun: TaskRunRef<number, number, never> = await untilSent(() => created.value.send(THREAD_QUICK, 1));
          const threadEnd = assertKind(await created.value.wait(threadRun, { maxWait: Duration.seconds(30) }), "COMPLETED");

          assert.equal(threadEnd.value, 2);

          await new Promise<void>((resolve) => setTimeout(resolve, 1_000));

          const pid = worker.child.pid;

          assert.notEqual(pid, undefined, "the worker has no process id");

          if (pid === undefined) {
            return;
          }

          const children = descendants(pid);

          assert.ok(children.length > 0, "the worker has no child process");

          const ticks = clockTicksPerSecond();
          const before = new Map<number, number>();

          for (const child of children) {
            const stat = readStat(child);

            before.set(child, stat.utime + stat.stime);
          }

          await new Promise<void>((resolve) => setTimeout(resolve, IDLE_SECONDS * 1_000));

          const used: [number, number][] = [];

          for (const child of children) {
            const stat = readStat(child);
            const seconds = (stat.utime + stat.stime - (before.get(child) ?? 0)) / ticks;

            used.push([child, seconds]);
          }

          assert.ok(
            used.every(([, seconds]) => seconds < CPU_BOUND_SECONDS),
            `CPU seconds of each idle child in ${String(IDLE_SECONDS)}s: ${JSON.stringify(used)}`,
          );
        } catch (cause) {
          console.log("IDLE WORKER STDERR", worker.stderr().slice(-3000));
          throw cause;
        } finally {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended).catch(() => undefined);
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TEST_TIMEOUT_MS);
});
