// Smallest reproduction of the TypeScript defect `BUG_TS_CLI_THREAD_SEAT_ENTRY`: a SHARED_THREAD task under the CLI
// worker entry (`horsies worker <module>`) never runs.
//
// The worker starts a seat worker thread from `process.argv[1]`. With the CLI entry, `process.argv[1]` is
// `horsies/src/tools/bin.ts`, not the user module: the thread runs the CLI with no command, prints its usage and ends,
// so the task stays waiting and its body never starts. With the `SERVE_ASYNC` entry (a user program that awaits
// `app.serve()`), `process.argv[1]` is that program, the seat worker serves the seat protocol, and the task completes
// (TSK-01 and MIX-01/02 pass on Bun and Node workers with that entry).

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Horsies,
  Retention,
  defineTask,
  h,
  implement,
  ok,
  type TaskDefinition,
} from "../../../horsies/src/index.ts";
import { BIN_PATH, HORSIES_INDEX_URL, spawnWorker, untilLive } from "../../support/cli_worker.ts";
import { withTempDatabase } from "../../support/pg.ts";

const TASK_NAME = "ts_bug_cli_thread_probe";
const TASK_TIMEOUT = Duration.seconds(10);
const TASK_VALUE = 41;
const TASK_RESULT = TASK_VALUE + 1;
const WAIT_BOUND = Duration.seconds(10);

const PROBE = defineTask({
  name: TASK_NAME,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: TASK_TIMEOUT,
  retention: Retention.days(1),
});

const CLIENT_DEFINITIONS = Definitions({
  tasks: [implement(PROBE, async (_attempt, value) => ok(value))],
});

/** A user module with one SHARED_THREAD task and a worker profile with one shared thread seat. */
function probeModuleSource(): string {
  return [
    `import { Definitions, Duration, Horsies, Retention, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `const probe = defineTask({`,
    `  name: ${JSON.stringify(TASK_NAME)},`,
    `  input: h.int(),`,
    `  output: h.int(),`,
    `  execution: "SHARED_THREAD",`,
    `  timeout: Duration.seconds(10),`,
    `  retention: Retention.days(1),`,
    `});`,
    `const implementations = [implement(probe, async (_attempt, value) => ok(value + 1))];`,
    `export const definitions = Definitions({ tasks: implementations });`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-bug-cli-thread-probe",`,
    `    sharedThread: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    "",
  ].join("\n");
}

function nodeRuntime(): string {
  return execFileSync("which", ["node"], { encoding: "utf8" }).trim();
}

async function runProbe(runtimePath: string, label: string): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-cli-thread-seat-"));

  try {
    await withTempDatabase("ts_bug_cli_thread_seat", async (url) => {
      const modulePath = path.join(directory, "worker_module.ts");

      writeFileSync(modulePath, probeModuleSource(), "utf8");

      const worker = spawnWorker([BIN_PATH, "worker", modulePath], url, {}, runtimePath);
      const created = Horsies.create(CLIENT_DEFINITIONS, { database: { url } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const client = created.value;

      try {
        await untilLive(client, worker.stderr);
        const sent = await client.send(PROBE as TaskDefinition<number, number, never>, TASK_VALUE);

        assert.equal(sent.kind, "SENT", JSON.stringify(sent));
        const end = await client.wait(sent.run, { maxWait: WAIT_BOUND });

        assert.equal(
          end.kind,
          "COMPLETED",
          `${label}: a SHARED_THREAD task under the CLI worker entry did not complete: ${JSON.stringify(end)}; worker stderr: ${worker.stderr()}`,
        );

        if (end.kind === "COMPLETED") {
          assert.equal(end.value, TASK_RESULT, JSON.stringify(end));
        }
      } finally {
        worker.child.kill("SIGKILL");
        await worker.ended;
        await client.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("TypeScript finding: a SHARED_THREAD task under the CLI worker entry", () => {
  test.failing("BUG_TS_CLI_THREAD_SEAT_ENTRY: the thread seat serves the task on a Bun worker", async () => {
    await runProbe(process.execPath, "Bun");
  }, 120_000);

  test.failing("BUG_TS_CLI_THREAD_SEAT_ENTRY: the thread seat serves the task on a Node worker", async () => {
    await runProbe(nodeRuntime(), "Node");
  }, 120_000);
});
