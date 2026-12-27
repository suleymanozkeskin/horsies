// A worker that a program script serves with `app.serve()` runs the start hook of its worker config in each child, as the
// worker command does. Real worker process, real children, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;

const TASK = defineTask({ name: "script_hook_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });

function scriptSource(hookMarker: string): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const task = defineTask({ name: "script_hook_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });`,
    `const definitions = Definitions({ tasks: [implement(task, async (_attempt, input) => ok(input + 1))] });`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "script-hook-worker",`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(40),`,
    `    childProcessStart: { run: async () => { appendFileSync(${JSON.stringify(hookMarker)}, "started\\n"); }, maxDuration: Duration.seconds(10) },`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `const stopped = await created.value.serve();`,
    `process.stderr.write("serve ended: " + JSON.stringify(stopped) + "\\n");`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

describe("a worker that a program script serves", () => {
  for (const [name, runtimePath] of Object.entries(RUNTIMES)) {
    test(`runs the start hook of its worker config in its child, and the child runs a task [${name}]`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-script-hook-"));

      try {
        await withTempDatabase(`script_hook_${name}`, async (databaseUrl) => {
          const scriptPath = path.join(directory, "worker_script.ts");
          const hookMarker = path.join(directory, "hook.txt");

          writeFileSync(scriptPath, scriptSource(hookMarker), "utf8");

          const worker = spawnWorker([scriptPath], databaseUrl, {}, runtimePath);
          const created = Perennial.create(Definitions({ tasks: [implement(TASK, async () => ok(0))] }), { database: { url: databaseUrl } });

          assert.ok(created.kind === "OK");

          try {
            await Promise.race([
              untilLive(created.value, worker.stderr),
              worker.ended.then((end) => {
                throw new Error(`the worker ended before it was live: ${JSON.stringify(end)}; stderr=${worker.stderr()}`);
              }),
            ]);

            const sent = await created.value.send(TASK, 1);

            assert.ok(sent.kind === "SENT", worker.stderr());

            const end = await created.value.wait(sent.run, { maxWait: Duration.seconds(25) });

            assert.equal(end.kind, "COMPLETED", worker.stderr());
            assert.ok(existsSync(hookMarker), `the start hook did not run in a child; stderr=${worker.stderr()}`);
            assert.ok(readFileSync(hookMarker, "utf8").split("\n").filter((line) => line.length > 0).every((line) => line === "started"));
          } finally {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended);
            await created.value.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }
});
