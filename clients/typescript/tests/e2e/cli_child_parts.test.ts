// The child processes of `horsies worker <module>` take their parts from the app that the module exports: the start hook
// of the worker config runs in each child, and the notice handlers that the module registered receive the events.
// Real worker process, real children, real Postgres. Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Horsies, implement, ok, Retention } from "../../horsies/src/index.ts";
import { BIN_PATH, HORSIES_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const POLL_MS = 100;

const TASK = defineTask({ name: "child_parts_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });

function moduleSource(directory: string): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, defineTask, Duration, h, Horsies, implement, ok, Retention } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `const task = defineTask({ name: "child_parts_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });`,
    `export const definitions = Definitions({ tasks: [implement(task, async (_attempt, input) => ok(input + 1))] });`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "child-parts-worker",`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(40),`,
    `    childProcessStart: { run: async () => { appendFileSync(${JSON.stringify(path.join(directory, "hook.txt"))}, "started\\n"); }, maxDuration: Duration.seconds(10) },`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    `app.ops.onNotice((event) => { appendFileSync(${JSON.stringify(path.join(directory, "notices.txt"))}, event.kind + "\\n"); });`,
    "",
  ].join("\n");
}

async function untilTrue(condition: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    if (condition()) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`not reached within ${String(WAIT_BOUND_MS)} ms: ${what}`);
}

describe("the child processes of the worker command", () => {
  test("a child runs the start hook of the worker config, and the notice handlers of the module receive events", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "horsies-cli-child-parts-"));

    try {
      await withTempDatabase("child_parts", async (databaseUrl) => {
        const modulePath = path.join(directory, "worker_module.ts");
        const hookMarker = path.join(directory, "hook.txt");
        const noticeMarker = path.join(directory, "notices.txt");

        writeFileSync(modulePath, moduleSource(directory), "utf8");

        const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
        const created = Horsies.create(Definitions({ tasks: [implement(TASK, async () => ok(0))] }), { database: { url: databaseUrl } });

        assert.ok(created.kind === "OK");

        try {
          await untilLive(created.value, worker.stderr);

          const sent = await created.value.send(TASK, 1);

          assert.equal(sent.kind, "SENT", worker.stderr());

          const end = await created.value.wait(sent.run, { maxWait: Duration.seconds(25) });

          assert.equal(end.kind, "COMPLETED", worker.stderr());
          assert.ok(existsSync(hookMarker), `the start hook did not run in a child; stderr=${worker.stderr()}`);
          assert.ok(readFileSync(hookMarker, "utf8").split("\n").filter((line) => line.length > 0).every((line) => line === "started"));
          await untilTrue(() => existsSync(noticeMarker) && readFileSync(noticeMarker, "utf8").length > 0, `a notice reached the handler; stderr=${worker.stderr()}`);
        } finally {
          worker.child.kill("SIGKILL");
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TIMEOUT_MS);
});
