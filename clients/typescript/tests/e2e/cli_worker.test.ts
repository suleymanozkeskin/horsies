// The `perennial worker <module>` command of the CLI in a real process: the first SIGINT or SIGTERM stops the worker and the
// process exits with 0; a later signal does not end the stop again; a worker that cannot serve exits with 1 and its text;
// an unknown command is a usage error with exit 64 (USAGE_INVALID). Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import type { Socket } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";

import { Definitions, defineTask, Duration, h, implement, ok, Perennial, Retention } from "../../perennial/src/index.ts";
import { BIN_PATH, DEFAULT_TASKS_SOURCE, endedWithin, PERENNIAL_INDEX_URL, spawnWorker, TS_ROOT, untilLive, workerModuleSource } from "../support/cli_worker.ts";
import { adminDatabaseUrl, withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

/** `AuthenticationCleartextPassword` of the PostgreSQL protocol. */
const ASKS_FOR_CLEARTEXT_PASSWORD = Buffer.from([0x52, 0, 0, 0, 8, 0, 0, 0, 3]);

/** A server on a local port that answers every startup message with a request for a cleartext password. */
async function passwordAskingServer(): Promise<{ readonly port: number; readonly close: () => Promise<void> }> {
  const sockets = new Set<Socket>();

  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => socket.destroy());
    socket.on("close", () => sockets.delete(socket));
    socket.once("data", () => socket.write(ASKS_FOR_CLEARTEXT_PASSWORD));
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

  const address = server.address();

  assert.ok(address !== null && typeof address !== "string");

  const close = async (): Promise<void> => {
    for (const socket of sockets) {
      socket.destroy();
    }

    await new Promise<void>((resolve) => server.close(() => resolve()));
  };

  return { port: address.port, close };
}


describe("the worker command: stop signals", () => {
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    test(`the first ${signal} stops the worker, which writes its stop line and exits with 0; a later signal does not end the stop again`, { timeout: TEST_TIMEOUT_MS }, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-signal-"));

      try {
        await withTempDatabase("cli_signal", async (databaseUrl) => {
          const modulePath = path.join(directory, "worker_module.ts");

          writeFileSync(modulePath, workerModuleSource(DEFAULT_TASKS_SOURCE), "utf8");

          const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
          const client = Perennial.create(Definitions({}), { database: { url: databaseUrl } });

          assert.ok(client.kind === "OK");

          try {
            await untilLive(client.value, worker.stderr);
            worker.child.kill(signal);
            worker.child.kill(signal);

            const end = await endedWithin(worker.ended);

            assert.deepEqual(end, { code: 0, signal: null }, worker.stderr());

            // The last bytes of the pipe can come after the exit.
            await new Promise((resolve) => setTimeout(resolve, 300));
            assert.match(worker.stdout(), /^worker stopped \(STOP_SIGNAL\) at \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{6})?\+00:00$/mu);
          } finally {
            worker.child.kill("SIGKILL");
            await client.value.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    });
  }
});

describe("the worker command: a worker that cannot serve, and a usage error", () => {
  test("a worker whose database does not exist exits with 3 (DEPLOYMENT_PROBLEM) and writes its refusal", { timeout: TEST_TIMEOUT_MS }, async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-refused-"));

    try {
      const modulePath = path.join(directory, "worker_module.ts");

      writeFileSync(modulePath, workerModuleSource(DEFAULT_TASKS_SOURCE), "utf8");

      const missing = new URL(adminDatabaseUrl());

      missing.pathname = "/perennial_tsr_database_that_does_not_exist";

      const worker = spawnWorker([BIN_PATH, "worker", modulePath], missing.href);
      const end = await endedWithin(worker.ended);

      assert.equal(end.code, 3, worker.stderr());
      assert.match(worker.stderr(), /perennial worker refused \[DATABASE_DROPPED\]: /u);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // The test database trusts every login, so a server on a local socket asks for the password.
  test("a worker whose URL has no password, on a server that asks for one, exits with 3 (DEPLOYMENT_PROBLEM) and names the missing password", { timeout: TEST_TIMEOUT_MS }, async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-password-"));
    const server = await passwordAskingServer();

    try {
      const modulePath = path.join(directory, "worker_module.ts");

      writeFileSync(modulePath, workerModuleSource(DEFAULT_TASKS_SOURCE), "utf8");

      // No password from the URL, from PGPASSWORD or from a ~/.pgpass.
      const worker = spawnWorker([BIN_PATH, "worker", modulePath], `postgresql://alice@127.0.0.1:${String(server.port)}/jobs?sslmode=disable`, { PGPASSWORD: "", HOME: directory });
      const end = await endedWithin(worker.ended);

      assert.equal(end.code, 3, worker.stderr());
      assert.match(worker.stderr(), /perennial worker refused \[DATABASE_PASSWORD_MISSING\]: /u);
      assert.match(worker.stderr(), /@127\.0\.0\.1:\d+\/jobs/u);
    } finally {
      await server.close();
      rmSync(directory, { recursive: true, force: true });
    }
  });

  test("an unknown command with a module is a usage error with exit 64 (USAGE_INVALID)", { timeout: TEST_TIMEOUT_MS }, () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-usage-"));

    try {
      const modulePath = path.join(directory, "empty_module.ts");

      writeFileSync(modulePath, "export const nothing = 1;\n", "utf8");

      const result = spawnSync(process.execPath, [BIN_PATH, "bogus", modulePath], { cwd: TS_ROOT, encoding: "utf8", timeout: 20_000 });

      assert.equal(result.status, 64, result.stderr);
      assert.match(result.stderr, /Usage:/u);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  test("an unknown option and a missing module path are usage errors with exit 64, never 2 or 4", { timeout: TEST_TIMEOUT_MS }, () => {
    const unknownOption = spawnSync(process.execPath, [BIN_PATH, "check", "--no-such-option", "module.ts"], { cwd: TS_ROOT, encoding: "utf8", timeout: 20_000 });
    const missingModule = spawnSync(process.execPath, [BIN_PATH, "worker"], { cwd: TS_ROOT, encoding: "utf8", timeout: 20_000 });

    assert.equal(unknownOption.status, 64, unknownOption.stderr);
    assert.equal(missingModule.status, 64, missingModule.stderr);
  });

  test("no command prints the usage text", { timeout: TEST_TIMEOUT_MS }, () => {
    const result = spawnSync(process.execPath, [BIN_PATH], { cwd: TS_ROOT, encoding: "utf8", timeout: 20_000 });

    assert.match(result.stderr, /Usage:/u);
  });
});

describe("the check command: problem subjects", () => {
  test("a problem prints its subject as text, never as an object", { timeout: TEST_TIMEOUT_MS }, () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-check-"));

    try {
      const modulePath = path.join(directory, "check_module.ts");

      const source = [
        `import { Definitions, defineTask, Duration, h, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
        `const task = defineTask({ name: "cli_thread_task", input: h.none(), output: h.none(), execution: "SHARED_THREAD", timeout: Duration.milliseconds(500), retention: Retention.days(1) });`,
        `export const definitions = Definitions({ tasks: [implement(task, async () => ok(null))] });`,
        "",
      ].join("\n");

      writeFileSync(modulePath, source, "utf8");

      const result = spawnSync(process.execPath, [BIN_PATH, "check", modulePath], {
        cwd: TS_ROOT,
        encoding: "utf8",
        timeout: 30_000,
      });

      // The table and the line form of the Python command: a problem exits 8; `[SEVERITY] CODE (subject): detail`.
      assert.equal(result.status, 8, result.stderr);
      assert.doesNotMatch(result.stderr, /\[object Object\]/u);
      assert.match(result.stderr, /^\[PROBLEM\] [A-Z_]+ \(task cli_thread_task\): /mu);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});

describe("the worker command: a module that raises when it is imported", () => {
  test("exits with 6 (MODULE_IMPORT_FAILED), a code that no other cause of the worker uses", { timeout: TEST_TIMEOUT_MS }, async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-import-"));

    try {
      const modulePath = path.join(directory, "worker_module.ts");

      writeFileSync(modulePath, `throw new Error("the module raised");\nexport {};\n`, "utf8");

      await withTempDatabase("cli_import", async (databaseUrl) => {
        const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
        const end = await endedWithin(worker.ended);

        assert.deepEqual(end, { code: 6, signal: null }, worker.stderr());
        assert.match(worker.stderr(), /^Error: the module raised\n {4}at .*worker_module\.ts:1:\d+\)?\nAPP_IMPORT_RAISED: the module raised\n$/u);
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});

/** A module whose function `buildApp` creates an app with one SHARED_THREAD task on the queue `queue`. */
function functionModuleSource(queue: string): string {
  return [
    `import { Definitions, defineTask, Duration, h, implement, ok, Perennial, Queue, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const task = defineTask({ name: "cli_function_task", input: h.int(), output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(10), retention: Retention.days(1), queue: Queue(${JSON.stringify(queue)}, { priority: 50 }) });`,
    `const definitions = Definitions({ tasks: [implement(task, async (_attempt, value) => ok(value + 1))] });`,
    `export function buildApp() {`,
    `  return Perennial.create(definitions, {`,
    `    database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "postgresql://nobody@127.0.0.1:1/none" },`,
    `    worker: { name: "cli-function-worker", sharedThread: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) },`,
    `  });`,
    `}`,
    "",
  ].join("\n");
}

describe("the check and the worker command: a locator to a function that returns the result of create", () => {
  test("a refused app prints its problems: check exits with 8, and worker with 1", { timeout: TEST_TIMEOUT_MS }, () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-function-"));

    try {
      const modulePath = path.join(directory, "refused_module.ts");

      writeFileSync(modulePath, functionModuleSource(""), "utf8");

      for (const [command, exitStatus] of [["check", 8], ["worker", 1]] as const) {
        const result = spawnSync(process.execPath, [BIN_PATH, command, `${modulePath}:buildApp`], { cwd: TS_ROOT, encoding: "utf8", timeout: 30_000 });

        assert.equal(result.status, exitStatus, result.stderr);
        assert.match(result.stderr, /^\[PROBLEM\] NAME_INVALID \(/mu);
        assert.match(result.stderr, /^ {2}= fix: /mu);
        assert.doesNotMatch(result.stderr, /APP_IMPORT_RAISED/u);
      }
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  test("the worker, its child process and the thread seat of the child each create the app, and a task runs", { timeout: TEST_TIMEOUT_MS }, async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-function-"));

    try {
      await withTempDatabase("cli_function", async (databaseUrl) => {
        const modulePath = path.join(directory, "created_module.ts");

        writeFileSync(modulePath, functionModuleSource("default"), "utf8");

        const task = defineTask({ name: "cli_function_task", input: h.int(), output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(10), retention: Retention.days(1) });
        const client = Perennial.create(Definitions({ tasks: [implement(task, async (_attempt, value) => ok(value))] }), { database: { url: databaseUrl } });

        assert.ok(client.kind === "OK");

        const worker = spawnWorker([BIN_PATH, "worker", `${modulePath}:buildApp`], databaseUrl);

        try {
          await untilLive(client.value, worker.stderr);

          const sent = await client.value.send(task, 41);

          assert.ok(sent.kind === "SENT", JSON.stringify(sent));

          const waited = await client.value.wait(sent.run, { maxWait: Duration.seconds(20) });

          assert.ok(waited.kind === "COMPLETED", `${JSON.stringify(waited)}\n${worker.stderr()}`);
          assert.equal(waited.value, 42);
          worker.child.kill("SIGTERM");
          assert.deepEqual(await endedWithin(worker.ended), { code: 0, signal: null }, worker.stderr());
        } finally {
          worker.child.kill("SIGKILL");
          await client.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
