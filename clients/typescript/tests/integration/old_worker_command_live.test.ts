// The commands of the `horsies` bin and the worker processes that they start, in real processes: the exit status of
// `check` and `worker`, a module that throws, the log format and the metrics endpoint of a live worker, and the runtime
// flags of the worker that its children keep. A case with `test.failing` states a promise that 0.9.0 does not keep: bun
// fails it when it starts to pass. Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Horsies, implement, ok, Retention } from "../../horsies/src/index.ts";
import { BIN_PATH, spawnWorker, TS_ROOT, untilLive, workerScriptSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const NODE_RUNTIME = "node";

/** The longest wait for a command that ends by itself, and for an endpoint to answer. */
const COMMAND_BOUND_MS = 60_000;
const ENDPOINT_BOUND_MS = 30_000;
const POLL_MS = 200;

/** The bound of a test that starts a worker process (the default of bun is 5 s). */
const LIVE_TEST_TIMEOUT_MS = 90_000;

function isJsonObject(line: string): boolean {
  try {
    const parsed: unknown = JSON.parse(line);

    return typeof parsed === "object" && parsed !== null && !Array.isArray(parsed);
  } catch {
    return false;
  }
}

const HORSIES_INDEX = path.join(TS_ROOT, "horsies/src/index.ts");

const TASK_SOURCE = `const task = defineTask({ name: "cmd_task", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1) });`;

/** A module that exports `definitions` and an `app` whose database is HORSIES_CLI_DB_URL, with a worker or without. */
function moduleSource(withWorker: boolean): string {
  const worker = withWorker
    ? `worker: { name: "cmd-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) } },`
    : "";

  return [
    `import { Definitions, defineTask, Duration, h, Horsies, implement, ok, Retention } from ${JSON.stringify(HORSIES_INDEX)};`,
    TASK_SOURCE,
    `export const definitions = Definitions({ tasks: [implement(task, async () => ok(null))] });`,
    `const created = Horsies.create(definitions, { database: { url: process.env.HORSIES_CLI_DB_URL ?? "" }, ${worker} });`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    "",
  ].join("\n");
}

function inFolder<T>(label: string, body: (directory: string) => Promise<T> | T): Promise<T> {
  const directory = mkdtempSync(path.join(tmpdir(), `horsies-${label}-`));

  return Promise.resolve(body(directory)).finally(() => {
    rmSync(directory, { recursive: true, force: true });
  });
}

function runBin(args: readonly string[], databaseUrl: string): { readonly status: number | null; readonly stdout: string; readonly stderr: string } {
  const result = spawnSync(NODE_RUNTIME, [BIN_PATH, ...args], {
    cwd: TS_ROOT,
    encoding: "utf8",
    timeout: COMMAND_BOUND_MS,
    env: { ...process.env, HORSIES_CLI_DB_URL: databaseUrl },
  });

  return { status: result.status, stdout: result.stdout, stderr: result.stderr };
}

const UNREACHABLE_DATABASE = "postgresql://postgres@127.0.0.1:1/horsies_tsr2_nothing_listens";

describe("the check command: the end of the command", () => {
  test("a module that throws a text instead of an error is written, and the command ends with 5 (APP_IMPORT_RAISED)", async () => {
    await inFolder("check-throw", (directory) => {
      const modulePath = path.join(directory, "throws.ts");

      writeFileSync(modulePath, `throw "plain text";\n`, "utf8");

      const result = runBin(["check", modulePath], UNREACHABLE_DATABASE);

      assert.equal(result.status, 5, result.stderr);
      assert.equal(result.stderr, "APP_IMPORT_RAISED: plain text\n");
    });
  }, LIVE_TEST_TIMEOUT_MS);

  test("a module that throws an error writes its message, and the command ends with 5 (APP_IMPORT_RAISED)", async () => {
    await inFolder("check-throw-error", (directory) => {
      const modulePath = path.join(directory, "throws_error.ts");

      writeFileSync(modulePath, `throw new RangeError("out of range");\n`, "utf8");

      const result = runBin(["check", modulePath], UNREACHABLE_DATABASE);

      assert.equal(result.status, 5, result.stderr);
      assert.equal(result.stderr, "APP_IMPORT_RAISED: out of range\n");
    });
  }, LIVE_TEST_TIMEOUT_MS);

  test("the worker command on a module with no app exports nothing to serve and ends with 2", async () => {
    await inFolder("worker-no-app", (directory) => {
      const modulePath = path.join(directory, "no_app.ts");

      writeFileSync(modulePath, `export const nothing = 1;\n`, "utf8");

      const result = runBin(["worker", modulePath], UNREACHABLE_DATABASE);

      assert.equal(result.status, 2, result.stderr);
      assert.match(result.stderr, /no Horsies 'app' export found/u);
    });
  }, LIVE_TEST_TIMEOUT_MS);

  test("an option that the command does not have is refused with 64 (USAGE_INVALID), not ignored", async () => {
    await inFolder("check-unknown-flag", (directory) => {
      const modulePath = path.join(directory, "app_module.ts");

      writeFileSync(modulePath, moduleSource(false), "utf8");

      const result = runBin(["check", modulePath, "--lve"], UNREACHABLE_DATABASE);

      assert.equal(result.status, 64, result.stderr);
      assert.match(result.stderr, /unknown option --lve/u);
    });
  }, LIVE_TEST_TIMEOUT_MS);

  test("a live check of an app whose database cannot be reached does not pass", async () => {
    await inFolder("check-live", (directory) => {
      const modulePath = path.join(directory, "app_module.ts");

      writeFileSync(modulePath, moduleSource(false), "utf8");

      const result = runBin(["check", modulePath, "--live"], UNREACHABLE_DATABASE);

      assert.notEqual(result.status, 0, `${result.stdout}${result.stderr}`);
    });
  }, LIVE_TEST_TIMEOUT_MS);
});

describe("the worker command: its exit status is the one of WorkerExitCode", () => {
  test("a process started with no worker configuration ends with 2 (WORKER_CONFIG_MISSING)", async () => {
    await withTempDatabase("exit_no_worker", async (databaseUrl) => {
      await inFolder("exit-no-worker", (directory) => {
        const modulePath = path.join(directory, "no_worker.ts");

        writeFileSync(modulePath, moduleSource(false), "utf8");

        const result = runBin(["worker", modulePath], databaseUrl);

        assert.match(result.stderr, /WORKER_CONFIG_MISSING/u);
        assert.equal(result.status, 2, result.stderr);
      });
    });
  }, LIVE_TEST_TIMEOUT_MS);
});

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();

    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();

      server.close(() => {
        resolve(typeof address === "object" && address !== null ? address.port : 0);
      });
    });
  });
}

async function untilBody(url: string, ready: (body: string) => boolean): Promise<string> {
  const deadline = Date.now() + ENDPOINT_BOUND_MS;
  let last = "no answer";

  while (Date.now() < deadline) {
    try {
      const response = await fetch(url);
      const body = await response.text();

      if (response.status === 200 && ready(body)) {
        return body;
      }

      last = `status ${String(response.status)}`;
    } catch (cause) {
      last = String(cause);
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`no ready answer from ${url} within ${String(ENDPOINT_BOUND_MS)} ms: ${last}`);
}

/** The source of a worker script that adds `telemetrySource` to its configuration. */
function scriptWithTelemetry(tasksSource: string, telemetrySource: string): string {
  const base = workerScriptSource(tasksSource);
  const marker = `database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`;

  assert.ok(base.includes(marker));

  return base.replace(marker, `${marker} telemetry: ${telemetrySource},`);
}

const ECHO_TASKS = `
const task = defineTask({ name: "cmd_echo", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(20), retention: Retention.days(1) });
const implementations = [implement(task, async (_attempt, input) => ok(input + 1))];
`;

const ECHO = defineTask({ name: "cmd_echo", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(20), retention: Retention.days(1) });
const ECHO_DEFINITIONS = Definitions({ tasks: [implement(ECHO, async () => ok(0))] });

describe("a live worker: the configuration of its telemetry", () => {
  test("the metrics endpoint of the configured port answers with the metrics of the worker", async () => {
    await inFolder("metrics", async (directory) => {
      await withTempDatabase("metrics", async (databaseUrl) => {
        const port = await freePort();
        const scriptPath = path.join(directory, "metrics_worker.ts");

        writeFileSync(scriptPath, scriptWithTelemetry(ECHO_TASKS, `{ metricsPort: ${String(port)} }`), "utf8");

        const worker = spawnWorker([scriptPath], databaseUrl, {}, NODE_RUNTIME);
        const client = Horsies.create(ECHO_DEFINITIONS, { database: { url: databaseUrl } });

        assert.ok(client.kind === "OK");

        try {
          await untilLive(client.value, worker.stderr);

          const body = await untilBody(`http://localhost:${String(port)}/metrics`, (text) => text.includes("# TYPE"));

          assert.match(body, /^# TYPE horsies_/mu, body.slice(0, 400));
        } finally {
          worker.child.kill("SIGKILL");
          await client.value.close();
        }
      });
    });
  }, LIVE_TEST_TIMEOUT_MS);

  // The JSON case is still a `test.failing`: with `logs: "JSON"` the worker writes the failure of its database start as a
  // text line (`<time> WARNING horsies.worker the database start failed (...)`), not as a JSON object. No open item in
  // items-open-after-train5.md names it. Run 5 times on horsies-build: it fails every time.
  for (const [format, expectJson, run] of [["JSON", true, test.failing], ["TEXT", false, test]] as const) {
    run(`the ${format} log format: each line of a worker that cannot reach its database is ${expectJson ? "" : "not "}a JSON object`, async () => {
      await inFolder("logs", async (directory) => {
        const scriptPath = path.join(directory, "logs_worker.ts");

        writeFileSync(scriptPath, scriptWithTelemetry(ECHO_TASKS, `{ logs: ${JSON.stringify(format)} }`), "utf8");

        const child = spawn(NODE_RUNTIME, [scriptPath], {
          cwd: TS_ROOT,
          env: { ...process.env, HORSIES_CLI_DB_URL: UNREACHABLE_DATABASE },
          stdio: ["ignore", "pipe", "pipe"],
        });

        let output = "";

        child.stdout.on("data", (chunk: Buffer) => {
          output += chunk.toString("utf8");
        });
        child.stderr.on("data", (chunk: Buffer) => {
          output += chunk.toString("utf8");
        });

        try {
          const deadline = Date.now() + ENDPOINT_BOUND_MS;

          while (!output.includes("\n") && Date.now() < deadline) {
            await new Promise((resolve) => setTimeout(resolve, POLL_MS));
          }

          const lines = output.split("\n").slice(0, -1).filter((line) => line.trim() !== "");

          assert.ok(lines.length > 0, "the worker wrote no line");

          for (const line of lines) {
            assert.equal(isJsonObject(line), expectJson, line);
          }
        } finally {
          child.kill("SIGKILL");
        }
      });
    }, LIVE_TEST_TIMEOUT_MS);
  }
});

describe("the children of a worker keep the runtime flags of the worker", () => {
  const FLAG = "--max-old-space-size=321";

  const FLAG_TASKS = `
const task = defineTask({ name: "cmd_flags", input: h.none(), output: h.string(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(20), retention: Retention.days(1) });
const implementations = [implement(task, async () => ok(process.execArgv.join(" ")))];
`;

  const FLAGS = defineTask({ name: "cmd_flags", input: h.none(), output: h.string(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(20), retention: Retention.days(1) });
  const FLAG_DEFINITIONS = Definitions({ tasks: [implement(FLAGS, async () => ok(""))] });

  test("a body in a child sees the heap flag that the worker was started with", async () => {
    await inFolder("flags", async (directory) => {
      await withTempDatabase("flags", async (databaseUrl) => {
        const scriptPath = path.join(directory, "flags_worker.ts");

        writeFileSync(scriptPath, workerScriptSource(FLAG_TASKS), "utf8");

        const worker = spawnWorker([FLAG, scriptPath], databaseUrl, {}, NODE_RUNTIME);
        const client = Horsies.create(FLAG_DEFINITIONS, { database: { url: databaseUrl } });

        assert.ok(client.kind === "OK");

        try {
          await untilLive(client.value, worker.stderr);

          const sent = await client.value.send(FLAGS, null);

          assert.equal(sent.kind, "SENT");

          if (sent.kind !== "SENT") {
            return;
          }

          const done = await client.value.wait(sent.run, { maxWait: Duration.seconds(25) });

          assert.equal(done.kind, "COMPLETED", worker.stderr());

          if (done.kind === "COMPLETED") {
            assert.ok(done.value.split(" ").includes(FLAG), `execArgv of the child: ${done.value}`);
          }
        } finally {
          worker.child.kill("SIGKILL");
          await client.value.close();
        }
      });
    });
  }, LIVE_TEST_TIMEOUT_MS);
});

describe("an entry that a child cannot run again is refused when the worker starts", () => {
  /** The source of a script that serves the app of the worker module, after `before`. */
  function serveScript(modulePath: string, before: string): string {
    return [
      `${before}`,
      `const { app } = await import(${JSON.stringify(pathToFileURL(modulePath).href)});`,
      `const result = await app.serve();`,
      `process.stderr.write(result.kind === "ERR" ? "serve refused [" + result.error.code + "]: " + result.error.detail + "\\n" : "served\\n");`,
      `process.exitCode = result.kind === "ERR" ? 7 : 0;`,
      "",
    ].join("\n");
  }

  test("a script from -e is refused with the code and the entry, and no child starts", async () => {
    await withTempDatabase("entry_inline", async (databaseUrl) => {
      await inFolder("entry-inline", (directory) => {
        const modulePath = path.join(directory, "worker_module.ts");

        writeFileSync(modulePath, moduleSource(true), "utf8");

        const result = spawnSync(NODE_RUNTIME, ["--input-type=module", "-e", serveScript(modulePath, "")], {
          cwd: TS_ROOT,
          encoding: "utf8",
          timeout: COMMAND_BOUND_MS,
          env: { ...process.env, HORSIES_CLI_DB_URL: databaseUrl },
        });

        assert.equal(result.status, 7, result.stderr);
        assert.match(result.stderr, /serve refused \[WORKER_ENTRY_NOT_RERUNNABLE\]: INLINE_CODE/u);
      });
    });
  }, LIVE_TEST_TIMEOUT_MS);

  test("an entry file that is gone when the worker starts is refused with the entry named", async () => {
    await withTempDatabase("entry_missing", async (databaseUrl) => {
      await inFolder("entry-missing", (directory) => {
        const modulePath = path.join(directory, "worker_module.ts");
        const scriptPath = path.join(directory, "entry.ts");
        writeFileSync(modulePath, moduleSource(true), "utf8");
        writeFileSync(scriptPath, serveScript(modulePath, `import { unlinkSync } from "node:fs"; unlinkSync(process.argv[1]);`), "utf8");

        const result = spawnSync(NODE_RUNTIME, ["entry.ts"], {
          cwd: directory,
          encoding: "utf8",
          timeout: COMMAND_BOUND_MS,
          env: { ...process.env, HORSIES_CLI_DB_URL: databaseUrl },
        });

        assert.equal(result.status, 7, result.stderr);
        assert.match(result.stderr, /serve refused \[WORKER_ENTRY_NOT_RERUNNABLE\]: ENTRY_FILE_MISSING: the entry \S+entry\.ts does not exist/u);
      });
    });
  }, LIVE_TEST_TIMEOUT_MS);
});
