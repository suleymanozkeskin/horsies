// Live-worker PgBouncer transaction-mode tests for TypeScript (`pooler-support/smoke`).
// Requires HORSIES_TEST_DATABASE_URL_TRANSACTION; runs a task and a graph through PgBouncer with
// direct `poolerSessionUrl` matching Python's `test_pgbouncer_smoke`, and starts workers whose LISTEN goes through
// PgBouncer, which must refuse their start.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import {
  AllOf,
  Definitions,
  Duration,
  Horsies,
  Retention,
  Retry,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";
import { WORKER_BOOT_BOUND, WORKER_BOOT_BOUND_MS, whenRangeOpen } from "./scenarios/harness.ts";
import { ofKind } from "./scenarios/helpers_o.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const POOLER_VAR = "HORSIES_TEST_DATABASE_URL_TRANSACTION";
const TEST_TIMEOUT_MS = 120_000;

const NUM_INPUT = h.object({ n: h.int() });

const DOUBLE_TASK = defineTask({
  name: "ts_pooler_double",
  input: NUM_INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const DOUBLE_GRAPH = defineGraph({
  name: "ts_pooler_double_graph",
  version: 1,
  input: NUM_INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(2),
  retention: Retention.days(1),
});

const DEFS = Definitions({
  tasks: [implement(DOUBLE_TASK, async (_a, input) => ok(input.n * 2))],
  workflows: [
    implement(DOUBLE_GRAPH, {
      checkInputs: [{ n: 1 }],
      build: (g, input) => {
        const node = g.task("d", DOUBLE_TASK, { n: input.n });

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
  ],
});

function poolerUrlFor(basePoolerUrl: string, dbUrl: string): string {
  const pooler = new URL(basePoolerUrl);
  const direct = new URL(dbUrl);

  pooler.pathname = direct.pathname;

  return pooler.toString();
}

function poolerWorkerScript(): string {
  return [
    `import { AllOf, Definitions, Duration, Horsies, Retention, Retry, defineGraph, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const numInput = h.object({ n: h.int() });`,
    `const doubleTask = defineTask({ name: "ts_pooler_double", input: numInput, output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) });`,
    `const doubleGraph = defineGraph({ name: "ts_pooler_double_graph", version: 1, input: numInput, output: h.int(), execution: "SHARED_ASYNC", deadline: Duration.minutes(2), retention: Retention.days(1) });`,
    `const definitions = Definitions({`,
    `  tasks: [implement(doubleTask, async (_a, input) => ok(input.n * 2))],`,
    `  workflows: [implement(doubleGraph, { checkInputs: [{ n: 1 }], build: (g, input) => { const node = g.task("d", doubleTask, { n: input.n }); return g.end({ output: node, completesWhen: AllOf([node]) }); } })],`,
    `});`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });`,
    `  process.exit(code);`,
    `}`,
    `const appUrl = process.env.HORSIES_POOLER_APP_DATABASE_URL;`,
    `const appSessionUrl = process.env.HORSIES_POOLER_APP_SESSION_URL;`,
    `const relayWake = appSessionUrl === undefined ? { kind: "LISTEN_ON_DATABASE_URL" } : { kind: "LISTEN_ON_SESSION_URL", url: appSessionUrl };`,
    `const sessionUrl = process.env.HORSIES_POOLER_SESSION_URL;`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "", ...(sessionUrl === undefined ? {} : { poolerSessionUrl: sessionUrl }) },`,
    `  ...(appUrl === undefined ? {} : { appDatabases: [{ name: "pooler_app", url: appUrl, relayWake }] }),`,
    `  worker: {`,
    `    name: "ts-pooler-smoke-worker",`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    workflows: { wakeUpCrashLimit: 3 },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `if (stopped.kind !== "OK") { process.stderr.write("worker refused [" + stopped.error.code + "]\\n"); }`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

interface WorkerStart {
  /** The exit code (or the signal) of a worker that ended, or `SERVES` for one that still ran when the wait ended. */
  readonly decided: number | string;
  readonly stderr: string;
}

/** Starts the worker script and gives how its start was decided; a worker that serves on is stopped. */
async function startOfAWorker(scriptPath: string, databaseUrl: string, env: Record<string, string>): Promise<WorkerStart> {
  const worker = spawnWorker([scriptPath], databaseUrl, env);

  const closed = new Promise<number | string>((resolve) => {
    worker.child.once("close", (code, signal) => {
      resolve(code ?? String(signal));
    });
  });

  let timer: ReturnType<typeof setTimeout> | undefined;

  const servesOn = new Promise<"SERVES">((resolve) => {
    timer = setTimeout(() => {
      resolve("SERVES");
    }, WORKER_BOOT_BOUND_MS);
  });

  const decided = await Promise.race([closed, servesOn]);

  clearTimeout(timer);

  if (decided === "SERVES") {
    worker.child.kill("SIGTERM");
    await closed;
  }

  return { decided, stderr: worker.stderr() };
}

describe("TypeScript PgBouncer transaction-mode smoke", () => {
  // The pooler accepts a LISTEN and drops it at the end of its transaction, so no notice arrives. The worker finds that at
  // its start and exits: for its own LISTEN on the horsies database, and for the LISTEN of the relay of an app database.
  // The same relay with a direct session URL of the app database serves.
  test("a worker whose LISTEN goes through a transaction pooler refuses its start", async () => {
    const basePoolerUrl = process.env[POOLER_VAR];

    if (basePoolerUrl === undefined || basePoolerUrl === "") {
      assert.fail(`${POOLER_VAR} is not set`);
    }

    const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-pooler-"));

    try {
      const scriptPath = path.join(directory, "pooler_worker.ts");

      writeFileSync(scriptPath, poolerWorkerScript(), "utf8");
      await withTempDatabase("pooler_listen", async (dbUrl) => {
        const throughPooler = poolerUrlFor(basePoolerUrl, dbUrl);
        const ownListen = await startOfAWorker(scriptPath, throughPooler, { HORSIES_POOLER_SESSION_URL: throughPooler });

        // guarantee: O20p
        assert.equal(ownListen.decided, 3, `a worker that listens through the pooler: ${JSON.stringify(ownListen)}`);
        // guarantee: O20p
        assert.ok(ownListen.stderr.includes("worker refused [SESSION_URL_KEEPS_NO_SESSION_STATE]"), ownListen.stderr);

        await withTempDatabase("pooler_listen_app", async (appUrl) => {
          const appThroughPooler = poolerUrlFor(basePoolerUrl, appUrl);
          const relayListen = await startOfAWorker(scriptPath, dbUrl, { HORSIES_POOLER_APP_DATABASE_URL: appThroughPooler });

          // guarantee: O20p
          assert.equal(relayListen.decided, 3, `a relay that listens through the pooler: ${JSON.stringify(relayListen)}`);
          // guarantee: O20p
          assert.ok(relayListen.stderr.includes("worker refused [APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED]"), relayListen.stderr);

          const direct = spawnWorker([scriptPath], dbUrl, {
            HORSIES_POOLER_APP_DATABASE_URL: appThroughPooler,
            HORSIES_POOLER_APP_SESSION_URL: appUrl,
          });

          const created = Horsies.create(DEFS, { database: { url: dbUrl } });

          assert.equal(created.kind, "OK", JSON.stringify(created));

          if (created.kind !== "OK") {
            return;
          }

          try {
            // A worker can be listed live before it refuses: a run that completes shows that this one serves.
            const sent = ofKind(await whenRangeOpen(() => created.value.send(DOUBLE_TASK, { n: 21 })), "SENT", "the send");
            const served = await created.value.wait(sent.run, { maxWait: WORKER_BOOT_BOUND });

            // guarantee: O20p
            assert.deepEqual(
              served,
              { kind: "COMPLETED", value: 42 },
              `a relay that listens on the direct session URL: ${JSON.stringify(served)}; ${direct.stderr()}`,
            );
          } finally {
            direct.child.kill("SIGTERM");
            await endedWithin(direct.ended, WORKER_BOOT_BOUND_MS, "the worker with a direct session URL");
            await created.value.close();
          }
        });
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, 4 * WORKER_BOOT_BOUND_MS);

  test("a worker behind a transaction pooler with a direct session URL runs a task and a graph to their results", async () => {
    const basePoolerUrl = process.env[POOLER_VAR];

    if (basePoolerUrl === undefined || basePoolerUrl === "") {
      assert.fail(`${POOLER_VAR} is not set`);
    }

    const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-pooler-"));

    try {
      await withTempDatabase("pooler_smoke", async (dbUrl) => {
        const throughPooler = poolerUrlFor(basePoolerUrl, dbUrl);
        const scriptPath = path.join(directory, "pooler_worker.ts");

        writeFileSync(scriptPath, poolerWorkerScript(), "utf8");

        const worker = spawnWorker([scriptPath], throughPooler, {
          HORSIES_POOLER_SESSION_URL: dbUrl,
        });

        const created = Horsies.create(DEFS, {
          database: { url: throughPooler, poolerSessionUrl: dbUrl },
        });

        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          return;
        }

        try {
          await untilLive(created.value, worker.stderr);

          const sent = await created.value.send(DOUBLE_TASK, { n: 21 });
          const started = await created.value.start(DOUBLE_GRAPH, { n: 21 });

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (sent.kind !== "SENT" || started.kind !== "STARTED") {
            return;
          }

          const taskEnd = await created.value.wait(sent.run, { maxWait: Duration.seconds(30) });
          const graphEnd = await created.value.wait(started.run, { maxWait: Duration.seconds(30) });

          assert.equal(taskEnd.kind, "COMPLETED", JSON.stringify(taskEnd));
          assert.equal(graphEnd.kind, "COMPLETED", JSON.stringify(graphEnd));

          if (taskEnd.kind === "COMPLETED") {
            assert.equal(taskEnd.value, 42);
          }

          if (graphEnd.kind === "COMPLETED") {
            assert.equal(graphEnd.value, 42);
          }
        } catch (cause) {
          console.log("POOLER WORKER STDERR", worker.stderr().slice(-2000));
          throw cause;
        } finally {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended, 10_000, "pooler worker kill");
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TEST_TIMEOUT_MS);
});
