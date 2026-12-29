// Live-worker test for TypeScript notice handler isolation (`telemetry-never-affects-tasks/handler-crash`):
// a handler registered via `app.ops.onNotice` that throws on its first event still receives its next event,
// and neither its neighbour handler nor the task runs are affected.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Perennial,
  Retention,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { BIN_PATH, endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const POLL_MS = 100;

const ECHO_TASK = defineTask({
  name: "ts_notice_echo",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(20),
  retention: Retention.days(1),
});

const SENDER_DEFS = Definitions({
  tasks: [implement(ECHO_TASK, async (_a, n) => ok(n))],
});

function noticeWorkerScript(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Perennial, Retention, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const logPath = process.env.PERENNIAL_NOTICE_TEST_LOG ?? "";`,
    `const echo = defineTask({ name: "ts_notice_echo", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });`,
    `export const definitions = Definitions({ tasks: [implement(echo, async (_a, n) => ok(n + 1))] });`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-notice-worker",`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    `let throwerCalls = 0;`,
    `app.ops.onNotice((event) => {`,
    `  throwerCalls += 1;`,
    `  appendFileSync(logPath, "thrower:" + throwerCalls + ":" + event.kind + "\\n");`,
    `  throw new Error("boom from notice handler");`,
    `});`,
    `let neighbourCalls = 0;`,
    `app.ops.onNotice((event) => {`,
    `  neighbourCalls += 1;`,
    `  appendFileSync(logPath, "neighbour:" + neighbourCalls + ":" + event.kind + "\\n");`,
    `});`,
    "",
  ].join("\n");
}

function readLines(file: string): string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

async function until(holds: () => boolean, label: string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`timed out waiting for ${label}`);
}

describe("TypeScript notice handler isolation", () => {
  test("a throwing handler takes the next event", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-notice-"));

    try {
      await withTempDatabase("notice_throw_next", async (databaseUrl) => {
        const scriptPath = path.join(directory, "notice_worker.ts");
        const logPath = path.join(directory, "notices.log");

        writeFileSync(scriptPath, noticeWorkerScript(), "utf8");

        const worker = spawnWorker([BIN_PATH, "worker", scriptPath], databaseUrl, {
          PERENNIAL_NOTICE_TEST_LOG: logPath,
        });

        const created = Perennial.create(SENDER_DEFS, { database: { url: databaseUrl } });

        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          return;
        }

        try {
          await untilLive(created.value, worker.stderr);

          const first = await created.value.send(ECHO_TASK, 10);

          assert.equal(first.kind, "SENT", JSON.stringify(first));

          if (first.kind !== "SENT") {
            return;
          }

          const firstEnd = await created.value.wait(first.run, { maxWait: Duration.seconds(25) });

          assert.equal(firstEnd.kind, "COMPLETED", JSON.stringify(firstEnd));

          const second = await created.value.send(ECHO_TASK, 20);

          assert.equal(second.kind, "SENT", JSON.stringify(second));

          if (second.kind !== "SENT") {
            return;
          }

          const secondEnd = await created.value.wait(second.run, { maxWait: Duration.seconds(25) });

          assert.equal(secondEnd.kind, "COMPLETED", JSON.stringify(secondEnd));

          await until(
            () => readLines(logPath).filter((l) => l.startsWith("thrower:")).length >= 2,
            `the throwing notice handler to receive at least 2 events (saw=${JSON.stringify(readLines(logPath))}, stderr=${worker.stderr().slice(-1000)})`,
          );

          const lines = readLines(logPath);

          const throwerLines = lines.filter((l) => l.startsWith("thrower:"));
          const neighbourLines = lines.filter((l) => l.startsWith("neighbour:"));

          assert.ok(throwerLines.length >= 2, JSON.stringify(lines));
          assert.ok(neighbourLines.length >= 2, JSON.stringify(lines));
        } finally {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended, 10_000, "notice worker kill");
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TEST_TIMEOUT_MS);
});
