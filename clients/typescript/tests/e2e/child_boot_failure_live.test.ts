// A child process runs the program of the worker again. When that program throws or ends before the child can serve, the
// worker names the cause in its refusal and in its log. Real worker process, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { BIN_PATH, DEFAULT_TASKS_SOURCE, endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, workerModuleSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const CHILD_STATE_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_process_state.ts")).href;
const DEPLOYMENT_PROBLEM_EXIT_CODE = 3;

/** The boots of a child after which a worker that serves nothing yet stops. */
const CHILD_BOOT_ATTEMPTS = 3;

/** The words of the worker for a program of a child that cannot serve. */
const LOAD_FAILED = "the app or a task module could not be imported: ";

/** The last line of each bad program tells a child from its worker, as a module that changed under a running worker would. */
const IN_A_CHILD = `import { readChildProcessState } from ${JSON.stringify(CHILD_STATE_URL)};\nif (readChildProcessState() !== undefined)`;

/** A program script with `serve`: the statement `fault` runs in a child only, before `app.serve()`. */
function script(fault: string): string {
  return [
    `import { Definitions, defineTask, Duration, h, Horsies, implement, ok, Retention } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `${IN_A_CHILD} { ${fault} }`,
    DEFAULT_TASKS_SOURCE,
    `const created = Horsies.create(Definitions({ tasks: implementations }), {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: { name: "boot-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) } },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `const stopped = await created.value.serve();`,
    `if (stopped.kind !== "OK") { process.stderr.write("refused [" + stopped.error.code + "]: " + stopped.error.detail + "\\n"); }`,
    `process.exit(stopped.kind === "OK" ? 0 : ${String(DEPLOYMENT_PROBLEM_EXIT_CODE)});`,
    "",
  ].join("\n");
}

interface BootCase {
  readonly name: string;
  /** The files of the program, by name; the first one is the entry. */
  readonly files: Readonly<Record<string, string>>;
  readonly argumentsOf: (entry: string) => readonly string[];
  /** The cause that the worker names after `LOAD_FAILED`. */
  readonly cause: string;
}

const CASES: readonly BootCase[] = [
  {
    name: "a program script that throws",
    files: { "app.ts": script(`throw new TypeError("planned at the start of a child");`) },
    argumentsOf: (entry) => [entry],
    cause: "TypeError: planned at the start of a child",
  },
  {
    name: "a program script that ends before it serves",
    files: { "app.ts": script(`process.exit(9);`) },
    argumentsOf: (entry) => [entry],
    cause: "ProgramEnded: the program ended with the exit code 9 before app.serve()",
  },
  {
    name: "a module of the worker command that throws",
    files: { "module.ts": `${IN_A_CHILD} { throw new RangeError("planned in the module"); }\n${workerModuleSource(DEFAULT_TASKS_SOURCE)}` },
    argumentsOf: (entry) => [BIN_PATH, "worker", entry],
    cause: "RangeError: planned in the module",
  },
  {
    name: "a module of the worker command that exports no app",
    files: {
      "module.ts": [
        workerModuleSource(DEFAULT_TASKS_SOURCE).replace("export const app = created.value;", ""),
        `import { readChildProcessState } from ${JSON.stringify(CHILD_STATE_URL)};`,
        `export const app = readChildProcessState() === undefined ? created.value : undefined;`,
      ].join("\n"),
    },
    argumentsOf: (entry) => [BIN_PATH, "worker", entry],
    cause: "MissingExport: no 'app' export found in ",
  },
  {
    name: "a module of the worker command whose definitions cannot be read",
    files: {
      // The app is created with definitions that can be read; after that, a read of them throws in a child.
      "module.ts": [
        `import { readChildProcessState } from ${JSON.stringify(CHILD_STATE_URL)};`,
        `let unreadable = false;`,
        `const readableAtFirst = (good) => new Proxy(good, { get(target, key) { if (unreadable) { throw new RangeError("planned in the definitions"); } return Reflect.get(target, key); } });`,
        workerModuleSource(DEFAULT_TASKS_SOURCE).replace("Horsies.create(definitions, {", "Horsies.create(readableAtFirst(definitions), {"),
        `unreadable = readChildProcessState() !== undefined;`,
      ].join("\n"),
    },
    argumentsOf: (entry) => [BIN_PATH, "worker", entry],
    cause: "RangeError: planned in the definitions",
  },
];

describe("a child that cannot serve", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    for (const boot of CASES) {
      test(`${boot.name}: the worker names the cause [${runtime}]`, async () => {
        const directory = mkdtempSync(path.join(tmpdir(), "horsies-boot-failure-"));

        try {
          await withTempDatabase(`boot_failure_${runtime}`, async (databaseUrl) => {
            for (const [name, source] of Object.entries(boot.files)) {
              writeFileSync(path.join(directory, name), source, "utf8");
            }

            const entry = path.join(directory, Object.keys(boot.files)[0] ?? "");
            const worker = spawnWorker(boot.argumentsOf(entry), databaseUrl, {}, runtimePath);

            try {
              const { code } = await endedWithin(worker.ended, 60_000);

              // The last bytes of the pipe come after the exit.
              await new Promise((resolve) => setTimeout(resolve, 300));

              const named = `${LOAD_FAILED}${boot.cause}`;
              const lines = worker.stderr().split("\n");
              const boots = lines.filter((line) => line.includes("Child boot attempt") && line.includes(named));
              const refused = lines.filter((line) => line.includes("[CHILD_BOOT_ATTEMPTS_EXHAUSTED]"));

              assert.equal(code, DEPLOYMENT_PROBLEM_EXIT_CODE, worker.stderr().slice(-3_000));
              assert.equal(boots.length, CHILD_BOOT_ATTEMPTS, worker.stderr().slice(-3_000));
              assert.ok(refused.some((line) => line.includes(named)), worker.stderr().slice(-3_000));
            } finally {
              worker.child.kill("SIGKILL");
            }
          });
        } finally {
          rmSync(directory, { recursive: true, force: true });
        }
      }, TIMEOUT_MS);
    }
  }
});
