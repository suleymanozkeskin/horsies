// End to end on a live TypeScript worker (real processes, real Postgres): the state read of the task run of an inline
// step answers INLINE_STEP_RUN and of a database step DATABASE_STEP_RUN. The core once answered both with one wire
// form, and the client read every step task run as an inline step run.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { Duration, Horsies, TaskRunRef } from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";
import { STEP_QUEUE_DEFINITIONS, STEPS_WORKFLOW } from "../support/step_queue_definitions.ts";

const TIMEOUT_MS = 120_000;

function workerScript(): string {
  const childHostUrl = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
  const definitionsUrl = pathToFileURL(path.join(TS_ROOT, "tests/support/step_queue_definitions.ts")).href;

  return [
    `import { Duration, Horsies } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(childHostUrl)};`,
    `import { STEP_QUEUE_DEFINITIONS as definitions } from ${JSON.stringify(definitionsUrl)};`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  process.exit(await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions }));`,
    `}`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: { name: "step-queue-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, workflows: { wakeUpCrashLimit: 3 }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

async function withStepWorker(label: string, body: (client: Horsies) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-stepq-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, workerScript(), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl);
      const created = Horsies.create(STEP_QUEUE_DEFINITIONS, { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK");

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value);
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended).catch(() => undefined);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("the state of a step task run, on a live worker", () => {
  test("an inline step's task run reads INLINE_STEP_RUN and a database step's task run reads DATABASE_STEP_RUN", async () => {
    await withStepWorker("step_queue_state", async (client) => {
      const started = await client.start(STEPS_WORKFLOW, { key: "k1" });

      assert.ok(started.kind === "STARTED", JSON.stringify(started));

      const end = (await client.wait(started.run, { maxWait: Duration.seconds(25) })) as unknown as {
        readonly kind: string;
        readonly value?: unknown;
      };

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      assert.deepEqual(end.value, { inline: "COMPLETED", database: "COMPLETED" });

      const steps = await client.steps(started.run, { pageSize: 10 });

      assert.ok(steps.kind === "FOUND", JSON.stringify(steps));

      const expectedQueue = { INLINE_TASK: "INLINE_STEP_RUN", DATABASE_STEP: "DATABASE_STEP_RUN" } as const;
      const seen: string[] = [];

      for (const step of steps.value.items) {
        if (step.kind !== "INLINE_TASK" && step.kind !== "DATABASE_STEP") {
          continue;
        }

        assert.ok(step.state === "ENDED", `step ${step.number} (${step.kind}) has not ended: ${JSON.stringify(step)}`);
        assert.ok(step.run.kind === "RUN", `step ${step.number} (${step.kind}) made no run: ${JSON.stringify(step)}`);

        const made = step.run.run;

        assert.ok(made.kind === "TASK_RUN_ID", `step ${step.number} (${step.kind}) made a workflow run: ${made.toText()}`);

        const state = await client.state(TaskRunRef.ofId(made));

        assert.ok(state.kind === "FOUND", `step ${step.number} (${step.kind}): ${JSON.stringify(state)}`);
        assert.equal(state.value.queue.kind, expectedQueue[step.kind], `step ${step.number}: ${JSON.stringify(state.value)}`);
        seen.push(step.kind);
      }

      assert.deepEqual(seen, ["INLINE_TASK", "DATABASE_STEP"]);
    });
  }, TIMEOUT_MS);
});
