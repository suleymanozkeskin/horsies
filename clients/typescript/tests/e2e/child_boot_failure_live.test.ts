// A child process runs the program of the worker again. When that program throws or ends before the child can serve, the
// worker names the cause in its refusal and in its log. Real worker process, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from "../../perennial/src/index.ts";
import {
  BIN_PATH,
  DEFAULT_TASKS_SOURCE,
  endedWithin,
  PERENNIAL_INDEX_URL,
  spawnWorker,
  TS_ROOT,
  untilLive,
  WAIT_BOUND_MS,
  workerModuleSource,
} from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const CHILD_STATE_URL = pathToFileURL(path.join(TS_ROOT, "perennial/src/engine/child_process_state.ts")).href;
const DEPLOYMENT_PROBLEM_EXIT_CODE = 3;

/** The boots of a child after which a worker that serves nothing yet stops. */
const CHILD_BOOT_ATTEMPTS = 3;

/** The words of the worker for a program of a child that cannot serve. */
const LOAD_FAILED = "the app or a task module could not be imported: ";

/** The words of the worker for a child whose program serves another app. */
const ANOTHER_APP =
  "the program of the child serves another app than the worker: AnotherAppServed: this child has other definitions than its worker process: ";

/** The last line of each bad program tells a child from its worker, as a module that changed under a running worker would. */
const IN_A_CHILD = `import { readChildProcessState } from ${JSON.stringify(CHILD_STATE_URL)};\nif (readChildProcessState() !== undefined)`;

/** A program script with `serve`: the statement `fault` runs in a child only, before `app.serve()`. */
function script(fault: string): string {
  return [
    `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `${IN_A_CHILD} { ${fault} }`,
    DEFAULT_TASKS_SOURCE,
    `const created = Perennial.create(Definitions({ tasks: implementations }), {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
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
  /** What the worker names for each failed boot and in its refusal. */
  readonly named: string;
}

const CASES: readonly BootCase[] = [
  {
    name: "a program script that throws",
    files: { "app.ts": script(`throw new TypeError("planned at the start of a child");`) },
    argumentsOf: (entry) => [entry],
    named: LOAD_FAILED + "TypeError: planned at the start of a child",
  },
  {
    name: "a program script that ends before it serves",
    files: { "app.ts": script(`process.exit(9);`) },
    argumentsOf: (entry) => [entry],
    named: LOAD_FAILED + "ProgramEnded: the program ended with the exit code 9 before app.serve()",
  },
  {
    name: "a module of the worker command that throws",
    files: { "module.ts": `${IN_A_CHILD} { throw new RangeError("planned in the module"); }\n${workerModuleSource(DEFAULT_TASKS_SOURCE)}` },
    argumentsOf: (entry) => [BIN_PATH, "worker", entry],
    named: LOAD_FAILED + "RangeError: planned in the module",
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
    named: LOAD_FAILED + "MissingExport: no 'app' export found in ",
  },
  {
    // A program that serves two apps one after the other gives this: each child reaches the first one.
    name: "a program script whose child serves the worker of another app",
    files: {
      "app.ts": script("").replace(`name: "cli_worker_task"`, `name: readChildProcessState() === undefined ? "cli_worker_task" : "task_of_the_first_app"`),
    },
    argumentsOf: (entry) => [entry],
    named: `${ANOTHER_APP}the task "cli_worker_task" is not in the child; the task "task_of_the_first_app" is not in the worker process.`,
  },
  {
    // A deployment that changes the files under a running worker gives this.
    name: "a module of the worker command whose child finds other definitions",
    files: {
      "module.ts": [
        `import { readChildProcessState } from ${JSON.stringify(CHILD_STATE_URL)};`,
        workerModuleSource(DEFAULT_TASKS_SOURCE.replace(`name: "cli_worker_task"`, `name: readChildProcessState() === undefined ? "cli_worker_task" : "newer_task"`)),
      ].join("\n"),
    },
    argumentsOf: (entry) => [BIN_PATH, "worker", entry],
    named: `${ANOTHER_APP}the task "cli_worker_task" is not in the child; the task "newer_task" is not in the worker process.`,
  },
  {
    // The program makes the timeout again in each process: the refusal says which value to repair.
    name: "a program script that makes a timeout from the process id",
    files: {
      "app.ts": script("").replace("timeout: Duration.seconds(10)", "timeout: Duration.seconds(10 + process.pid)"),
    },
    argumentsOf: (entry) => [entry],
    named: `${ANOTHER_APP}the task "cli_worker_task" differs in its timeout.`,
  },
  {
    name: "a module of the worker command whose definitions cannot be read",
    files: {
      // The app is created with definitions that can be read; after that, a read of them throws in a child.
      "module.ts": [
        `import { readChildProcessState } from ${JSON.stringify(CHILD_STATE_URL)};`,
        `let unreadable = false;`,
        `const readableAtFirst = (good) => new Proxy(good, { get(target, key) { if (unreadable) { throw new RangeError("planned in the definitions"); } return Reflect.get(target, key); } });`,
        workerModuleSource(DEFAULT_TASKS_SOURCE).replace("Perennial.create(definitions, {", "Perennial.create(readableAtFirst(definitions), {"),
        `unreadable = readChildProcessState() !== undefined;`,
      ].join("\n"),
    },
    argumentsOf: (entry) => [BIN_PATH, "worker", entry],
    named: LOAD_FAILED + "RangeError: planned in the definitions",
  },
];

/** The program of the test sends to the task that the worker programs serve. */
const SENT_TASK = defineTask({
  name: "cli_worker_task",
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

/** Sends one run when the worker has opened the id ranges of its new database, and waits for its end. */
async function runOfTheWorker(client: Perennial, stderr: () => string): Promise<string> {
  const deadline = Date.now() + WAIT_BOUND_MS;
  let last = "no send";

  while (Date.now() < deadline) {
    const sent = await client.send(SENT_TASK, null);

    if (sent.kind === "SENT") {
      return (await client.wait(sent.run, { maxWait: Duration.seconds(30) })).kind;
    }

    last = JSON.stringify(sent.reason);
    await new Promise((resolve) => setTimeout(resolve, 200));
  }

  throw new Error(`no send was written: ${last}; stderr=${stderr()}`);
}

describe("a program whose settings hold the process id", () => {
  // Each child runs the program again, so it makes another worker name and other counts, and the same definitions.
  const source = script("")
    .replace(`name: "boot-worker"`, "name: `host-${process.pid}`")
    .replace("seatsPerProcess: 2", "seatsPerProcess: 2 + (process.pid % 3)")
    .replace(`?? "" },`, `?? "", poolSize: 5 + (process.pid % 3) },`);

  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`boots and serves [${runtime}]`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-process-id-"));

      try {
        await withTempDatabase(`process_id_${runtime}`, async (databaseUrl) => {
          const entry = path.join(directory, "app.ts");

          writeFileSync(entry, source, "utf8");

          const worker = spawnWorker([entry], databaseUrl, {}, runtimePath);
          const created = Perennial.create(Definitions({ tasks: [implement(SENT_TASK, async () => ok(null))] }), { database: { url: databaseUrl } });

          assert.equal(created.kind, "OK");

          try {
            await untilLive(created.value, worker.stderr);
            assert.equal(await runOfTheWorker(created.value, worker.stderr), "COMPLETED");
            assert.equal(worker.stderr().includes("Child boot attempt"), false, worker.stderr().slice(-3_000));
          } finally {
            await created.value.close();
            worker.child.kill("SIGKILL");
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }
});

describe("a child that cannot serve", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    for (const boot of CASES) {
      test(`${boot.name}: the worker names the cause [${runtime}]`, async () => {
        const directory = mkdtempSync(path.join(tmpdir(), "perennial-boot-failure-"));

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

              const lines = worker.stderr().split("\n");
              const boots = lines.filter((line) => line.includes("Child boot attempt") && line.includes(boot.named));
              const refused = lines.filter((line) => line.includes("[CHILD_BOOT_ATTEMPTS_EXHAUSTED]"));

              assert.equal(code, DEPLOYMENT_PROBLEM_EXIT_CODE, worker.stderr().slice(-3_000));
              assert.equal(boots.length, CHILD_BOOT_ATTEMPTS, worker.stderr().slice(-3_000));
              assert.ok(refused.some((line) => line.includes(boot.named)), worker.stderr().slice(-3_000));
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
