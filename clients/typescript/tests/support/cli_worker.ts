// Helpers of the tests that run `perennial worker <module>` in a real process.

import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import type { Perennial } from "../../perennial/src/index.ts";

export const TS_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
export const BIN_PATH = path.join(TS_ROOT, "perennial/src/tools/bin.ts");

/** The longest wait for a worker to become live, and for a process to end. */
export const WAIT_BOUND_MS = 30_000;

const POLL_MS = 150;

export const PERENNIAL_INDEX_URL = pathToFileURL(path.join(TS_ROOT, "perennial/src/index.ts")).href;

/** The task of the default module of a worker: it does nothing. */
export const DEFAULT_TASKS_SOURCE = [
  `const task = defineTask({ name: "cli_worker_task", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1) });`,
  `const implementations = [implement(task, async () => ok(null))];`,
].join("\n");

/**
 * The source of a module for `perennial worker`: `tasksSource` defines `implementations`; the module exports `definitions`
 * and `app` (a worker of one shared async process, its database from PERENNIAL_CLI_DB_URL). `workerOptions`: more options
 * of the worker, as source text.
 */
export function workerModuleSource(tasksSource: string, workerOptions: string = ""): string {
  return [
    `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    tasksSource,
    `export const definitions = Definitions({ tasks: implementations });`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: { name: "cli-signal-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10), ${workerOptions} },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    "",
  ].join("\n");
}

export function spawnWorker(commandArguments: readonly string[], databaseUrl: string, extraEnvironment: Record<string, string> = {}, runtimePath: string = process.execPath): { readonly child: ChildProcess; readonly stdout: () => string; readonly stderr: () => string; readonly ended: Promise<{ code: number | null; signal: string | null }> } {
  const child = spawn(runtimePath, [...commandArguments], {
    cwd: TS_ROOT,
    env: { ...process.env, PERENNIAL_CLI_DB_URL: databaseUrl, ...extraEnvironment },
    stdio: ["ignore", "pipe", "pipe"],
  });

  let stdout = "";
  let stderr = "";

  child.stdout?.on("data", (chunk: Buffer) => {
    stdout += chunk.toString("utf8");
  });
  child.stderr?.on("data", (chunk: Buffer) => {
    stderr += chunk.toString("utf8");
  });

  const ended = new Promise<{ code: number | null; signal: string | null }>((resolve) => {
    child.on("exit", (code, signal) => {
      resolve({ code, signal });
    });
  });

  return { child, stdout: () => stdout, stderr: () => stderr, ended };
}

export async function untilLive(client: Perennial, stderr: () => string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    const health = await client.ops.health();

    if (health.kind === "FOUND" && health.value.workers.some((worker) => worker.state === "LIVE")) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`no live worker; stderr=${stderr()}`);
}

export async function endedWithin(
  ended: Promise<{ code: number | null; signal: string | null }>,
  boundMs: number = WAIT_BOUND_MS,
  what: string = "the worker process",
): Promise<{ code: number | null; signal: string | null }> {
  const bound = new Promise<never>((_resolve, reject) => {
    setTimeout(() => {
      reject(new Error(`${what} did not end within ${String(boundMs)} ms`));
    }, boundMs);
  });

  return Promise.race([ended, bound]);
}


/**
 * The source of a script that is its own worker and its own child: started with the child flag, the socket descriptor and
 * the worker pid (which the worker appends to its own arguments) it serves as a task child; otherwise it serves as the
 * worker. `tasksSource` defines `implementations`; the script exports nothing.
 */
export function workerScriptSource(tasksSource: string, otherSeats = ""): string {

  return [
    `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    tasksSource,
    `const definitions = Definitions({ tasks: implementations });`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: { name: "script-worker", ${otherSeats}sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}
