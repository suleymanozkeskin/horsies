// Database topologies on live TypeScript workers: a worker that the database refuses at start exits with an error that
// names the family of the database, and a worker whose database does not answer keeps running, logs that it tries
// again, and stops with exit code 0 at SIGTERM.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Client } from "pg";

import { Definitions, Duration, Perennial, Retention, Retry, defineTask, h, implement, ok } from "../../perennial/src/index.ts";
import { BIN_PATH, endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const POLL_MS = 150;
const UNREACHABLE_DATABASE_URL = "postgresql://postgres@127.0.0.1:1/perennial_closed?connect_timeout=1";

const TASK = defineTask({
  name: "ts_topology_task",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(20),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const SENDER_DEFINITIONS = Definitions({ tasks: [implement(TASK, async (_attempt, input) => ok(input + 1))] });

function workerModuleSource(): string {
  return [
    `import { Definitions, Duration, Perennial, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const task = defineTask({ name: "ts_topology_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retry: Retry.none(), retention: Retention.days(1) });`,
    `export const definitions = Definitions({ tasks: [implement(task, async (_attempt, input) => ok(input + 1))] });`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-topology-worker",`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `export const app = created.value;`,
    "",
  ].join("\n");
}

async function sleep(ms: number): Promise<void> {
  await new Promise<void>((resolve) => setTimeout(resolve, ms));
}

async function untilPhase(holds: () => boolean, label: string, timeoutMs = WAIT_BOUND_MS): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await sleep(POLL_MS);
  }

  throw new Error(`timed out waiting for ${label}`);
}

describe("database topologies on live workers", () => {
  test("a worker that the database refuses at start exits with an error naming the family of the database", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-topology-family-"));

    try {
      const modulePath = path.join(directory, "worker_module.ts");

      writeFileSync(modulePath, workerModuleSource(), "utf8");

      await withTempDatabase("topology_family", async (databaseUrl) => {
        const setup = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
        const client = Perennial.create(SENDER_DEFINITIONS, { database: { url: databaseUrl } });

        assert.equal(client.kind, "OK", JSON.stringify(client));

        if (client.kind !== "OK") {
          return;
        }

        await untilLive(client.value, setup.stderr);
        setup.child.kill("SIGKILL");
        await endedWithin(setup.ended, 10_000, "setup worker kill").catch(() => undefined);
        await client.value.close();

        const pg = new Client({ connectionString: databaseUrl });

        await pg.connect();

        try {
          await pg.query("UPDATE perennial.perennial_client_family SET family = 'PYTHON'");
        } finally {
          await pg.end();
        }

        const refused = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
        const ended = await endedWithin(refused.ended, 60_000, "refused worker exit");

        assert.notEqual(ended.code, 0, refused.stderr());
        assert.ok(
          refused.stderr().includes("DATABASE_OF_OTHER_CLIENT_FAMILY")
            || (refused.stderr().includes("PYTHON") && refused.stderr().includes("TYPESCRIPT")),
          refused.stderr(),
        );
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TEST_TIMEOUT_MS);

  test("a worker whose database does not answer keeps running, logs that it tries again, and stops at SIGTERM", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-topology-unreachable-"));

    try {
      const modulePath = path.join(directory, "worker_module.ts");

      writeFileSync(modulePath, workerModuleSource(), "utf8");

      const worker = spawnWorker([BIN_PATH, "worker", modulePath], UNREACHABLE_DATABASE_URL);

      try {
        await untilPhase(() => worker.stderr().includes("tries again"), "the worker logs that it tries again", 60_000);
        assert.equal(worker.child.exitCode, null, `the worker exited early: ${worker.stderr()}`);

        worker.child.kill("SIGTERM");
        const ended = await endedWithin(worker.ended, 60_000, "unreachable worker SIGTERM exit");

        assert.equal(ended.code, 0, `the worker did not exit with code 0 after SIGTERM: ${JSON.stringify(ended)}; ${worker.stderr()}`);
        assert.ok(
          /Connection refused|could not|refused/i.test(worker.stderr()),
          `no refused connection in the log: ${worker.stderr()}`,
        );
      } finally {
        if (worker.child.exitCode === null) {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended, 10_000, "unreachable worker kill").catch(() => undefined);
        }
      }
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TEST_TIMEOUT_MS);
});
