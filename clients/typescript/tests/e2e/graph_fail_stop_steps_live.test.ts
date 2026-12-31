// `app.fail(graphRun, { runningSteps: "STOP_RUNNING_STEPS", reason: "test" })` on a live worker: a running step whose body ignores the
// stop request is stopped after its cancel grace, so no step stays running or cancelling until its body would end.
// Real worker process (`perennial worker`), real Postgres. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";

import { Client } from "pg";

import { AllOf, Definitions, defineGraph, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, RunDeadline } from "../../perennial/src/index.ts";
import { BIN_PATH, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const POLL_MS = 150;

/** The body of the step runs this long when nothing stops it: well past the cancel grace and the wait bound of the test. */
const BODY_SLEEP_MS = 3 * WAIT_BOUND_MS;

/** The task run states (`TaskRunStateCode`) that mean a body still runs or is being stopped. */
const OPEN_BODY_STATES = [3, 5] as const;

const GRAPH_SOURCE = [
  `const slow = defineTask({ name: "stop_steps_slow", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(2), timeout: Duration.seconds(120), retry: Retry.none(), retention: Retention.days(1) });`,
  `const graph = defineGraph({ name: "stop_steps_graph", version: 1, input: h.none(), output: h.none(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1) });`,
].join("\n");

function moduleSource(): string {
  return [
    `import { Definitions, defineGraph, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, AllOf, RunDeadline } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    GRAPH_SOURCE,
    `export const definitions = Definitions({`,
    `  tasks: [implement(slow, async () => { await new Promise((resolve) => setTimeout(resolve, ${String(BODY_SLEEP_MS)})); return ok(null); })],`,
    `  workflows: [implement(graph, { checkInputs: [null], build(g) { const step = g.task("slow_step", slow, null); return g.end({ output: step, completesWhen: AllOf([step]) }); } })],`,
    `});`,
    `const created = Perennial.create(definitions, { database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" }, worker: { name: "stop-steps-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, workflows: { wakeUpCrashLimit: 3 }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(100) } });`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    "",
  ].join("\n");
}

const SLOW = defineTask({ name: "stop_steps_slow", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(2), timeout: Duration.seconds(120), retry: Retry.none(), retention: Retention.days(1) });
const GRAPH = defineGraph({ name: "stop_steps_graph", version: 1, input: h.none(), output: h.none(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1) });

async function openBodies(pg: Client): Promise<number> {
  const rows = await pg.query("SELECT count(*)::int AS n FROM perennial.perennial_attempt_queue WHERE state = ANY($1::int[])", [[...OPEN_BODY_STATES]]);

  return Number(rows.rows[0]?.n);
}

describe("a graph run failed with STOP_RUNNING_STEPS", () => {
  test("its running step is stopped after the cancel grace, not when its body ends", { timeout: TIMEOUT_MS }, async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-stop-steps-"));

    try {
      await withTempDatabase("stop_steps", async (databaseUrl) => {
        const modulePath = path.join(directory, "worker_module.ts");

        writeFileSync(modulePath, moduleSource(), "utf8");

        const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);

        const sender = Definitions({ tasks: [implement(SLOW, async () => ok(null))], workflows: [implement(GRAPH, { checkInputs: [null], build(g) {
      const step = g.task("slow_step", SLOW, null);

      return g.end({ output: step, completesWhen: AllOf([step]) });
    },
  })],
        });

        const created = Perennial.create(sender, { database: { url: databaseUrl } });

        const pg = new Client({ connectionString: databaseUrl });

        assert.ok(created.kind === "OK");
        await pg.connect();

        try {
          await untilLive(created.value, worker.stderr);

          const started = await created.value.start(GRAPH, null as never);

          assert.equal(started.kind, "STARTED", worker.stderr());

          const runningDeadline = Date.now() + WAIT_BOUND_MS;

          while ((await pg.query("SELECT count(*)::int AS n FROM perennial.perennial_attempt_queue WHERE state = 3")).rows[0]?.n === 0) {
            assert.ok(Date.now() < runningDeadline, `the step did not start; stderr=${worker.stderr()}`);
            await new Promise((resolve) => setTimeout(resolve, POLL_MS));
          }

          const failed = await created.value.fail(started.run, { runningSteps: "STOP_RUNNING_STEPS", reason: "test" });

          assert.equal(failed.kind, "APPLIED", worker.stderr());

          const stoppedDeadline = Date.now() + WAIT_BOUND_MS;

          while ((await openBodies(pg)) > 0) {
            assert.ok(Date.now() < stoppedDeadline, `a step is still running or cancelling ${String(WAIT_BOUND_MS)} ms after the stop; stderr=${worker.stderr()}`);
            await new Promise((resolve) => setTimeout(resolve, POLL_MS));
          }
        } finally {
          worker.child.kill("SIGKILL");
          await pg.end();
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
