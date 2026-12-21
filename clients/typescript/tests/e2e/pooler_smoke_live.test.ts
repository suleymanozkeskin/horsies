// Live-worker PgBouncer transaction-mode smoke test for TypeScript (`pooler-support/smoke`).
// Requires HORSIES_TEST_DATABASE_URL_TRANSACTION; runs a task and a graph through PgBouncer with
// direct `poolerSessionUrl` matching Python's `test_pgbouncer_smoke`.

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
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "", poolerSessionUrl: process.env.HORSIES_POOLER_SESSION_URL ?? "" },`,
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
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

describe("TypeScript PgBouncer transaction-mode smoke", () => {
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
