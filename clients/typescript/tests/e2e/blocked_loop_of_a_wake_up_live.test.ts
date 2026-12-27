// Code of a wake-up blocks the event loop of its shared child process for longer than the limit: a durable body, an inline
// step, a database step or a graph builder. The worker ends the process. It names the wake-up as the culprit, and the task
// run beside it as a neighbour, not as a loss with no known cause. Real worker process, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Duration, Perennial } from "../../perennial/src/index.ts";
import type { AnyWorkflowRunRef } from "../../perennial/src/api/types.ts";
import { DEFINITIONS, DURABLE_FUNCTIONS, GRAPH, NEIGHBOUR } from "../support/blocked_loops.ts";
import { endedWithin, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const WORKER_SCRIPT = path.resolve(import.meta.dirname, "blocked_loops_worker.ts");
const MAX_WAIT = { maxWait: Duration.seconds(60) } as const;
const WORKFLOW_NAMES = [...DURABLE_FUNCTIONS, GRAPH].map(({ name }) => name);

/** How the run beside the wake-up ended, how the wake-up that blocked the loop ended, and how its run ended. */
interface Ends {
  readonly neighbour: string;
  readonly blockingWakeUp: string;
  readonly run: string;
}

/** Starts the workflow `name`, and gives its run and the kind of its end. */
async function startedWorkflow(app: Perennial, name: string, marker: string): Promise<{ readonly run: AnyWorkflowRunRef; readonly end: () => Promise<string> }> {
  const durable = DURABLE_FUNCTIONS.find((definition) => definition.name === name);

  if (durable === undefined) {
    const started = await app.start(GRAPH, { marker });

    assert.ok(started.kind === "STARTED", JSON.stringify(started));

    return { run: started.run, end: async () => (await app.wait(started.run, MAX_WAIT)).kind };
  }

  const started = await app.start(durable, { marker });

  assert.ok(started.kind === "STARTED", JSON.stringify(started));

  return { run: started.run, end: async () => (await app.wait(started.run, MAX_WAIT)).kind };
}

/** The end of the first wake-up of `run`. */
async function firstWakeUpEnd(app: Perennial, run: AnyWorkflowRunRef): Promise<string> {
  const found = await app.history(run, { pageSize: 100 });

  assert.ok(found.kind === "FOUND", JSON.stringify(found));

  const ends = found.value.items.map(({ event }) => event).filter((event) => event.kind === "WAKE_UP_ENDED_EVENT");

  return ends.toSorted((one, other) => one.generation - other.generation)[0]?.endedHow ?? "NO_WAKE_UP_ENDED";
}

async function endsBeside(app: Perennial, name: string, directory: string): Promise<Ends> {
  const neighbourFile = path.join(directory, "neighbour");
  const beside = await app.send(NEIGHBOUR, neighbourFile);

  assert.ok(beside.kind === "SENT", JSON.stringify(beside));

  for (const deadline = Date.now() + WAIT_BOUND_MS; !existsSync(neighbourFile); ) {
    assert.ok(Date.now() < deadline, "the neighbour did not start");
    await new Promise((resolve) => {
      setTimeout(resolve, 50);
    });
  }

  const { run, end } = await startedWorkflow(app, name, path.join(directory, "marker"));
  const neighbourEnd = await app.wait(beside.run, MAX_WAIT);
  const neighbour = neighbourEnd.kind === "NOT_COMPLETED" && neighbourEnd.reason.kind === "BUILT_IN_FAILURE" ? neighbourEnd.reason.code : JSON.stringify(neighbourEnd);

  return { neighbour, run: await end(), blockingWakeUp: await firstWakeUpEnd(app, run) };
}

/** The ends in a worker of its own, so the workflows can run at once. */
async function endsInAWorker(name: string, runtimePath: string): Promise<Ends> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-blocked-loop-"));

  try {
    return await withTempDatabase(name, async (databaseUrl) => {
      const worker = spawnWorker([WORKER_SCRIPT], databaseUrl, {}, runtimePath);
      const created = Perennial.create(DEFINITIONS, { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        await untilLive(created.value, worker.stderr);

        return await endsBeside(created.value, name, directory);
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("a wake-up that blocks the event loop of a shared child process", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`is named as the culprit, and the run beside it is not blamed [${runtime}]`, async () => {
      const ends = await Promise.all(WORKFLOW_NAMES.map(async (name) => [name, await endsInAWorker(name, runtimePath)] as const));

      assert.deepEqual(
        ends,
        WORKFLOW_NAMES.map((name) => [name, { neighbour: "NEIGHBOUR_BLOCKED_LOOP", run: "COMPLETED", blockingWakeUp: "BLOCKED_SHARED_EVENT_LOOP" }]),
      );
    }, TIMEOUT_MS);
  }
});
