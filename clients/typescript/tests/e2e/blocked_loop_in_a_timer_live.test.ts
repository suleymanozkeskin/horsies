// The callback of a timer of a body blocks the event loop of its shared child process for longer than the limit. The worker
// ends the process. It names the run of that body as the culprit, and the run beside it as a neighbour, not as a loss with no
// known cause. Real worker process, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, implement, ok, Perennial, Retention } from "../../perennial/src/index.ts";
import { BIN_PATH, endedWithin, spawnWorker, untilLive, WAIT_BOUND_MS, workerModuleSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const MAX_WAIT = { maxWait: Duration.seconds(60) } as const;

/** The worker ends the process long before the block and the wait end. */
const BLOCK_SECONDS = 30;
const NEIGHBOUR_SECONDS = 40;

const ON_A_SHARED_SEAT = { input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retention: Retention.days(1) } as const;
const BLOCKER = defineTask({ ...ON_A_SHARED_SEAT, name: "blocks_in_the_callback_of_a_timer" });
const NEIGHBOUR = defineTask({ ...ON_A_SHARED_SEAT, name: "waits_beside_it" });

const WORKER_SOURCE = `
const ON_A_SHARED_SEAT = { input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retention: Retention.days(1) } as const;
const implementations = [
  implement(defineTask({ ...ON_A_SHARED_SEAT, name: "blocks_in_the_callback_of_a_timer" }), async (_attempt, seconds) => {
    await new Promise<void>((resolve) => {
      setTimeout(() => {
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, seconds * 1000);
        resolve();
      }, 300);
    });
    return ok(seconds);
  }),
  implement(defineTask({ ...ON_A_SHARED_SEAT, name: "waits_beside_it" }), async (_attempt, seconds) => {
    await new Promise<void>((resolve) => { setTimeout(resolve, seconds * 1000); });
    return ok(seconds);
  }),
];
`;

describe("a body that blocks the event loop in the callback of a timer", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`is named as the culprit, and the run beside it is not blamed [${runtime}]`, async () => {
      const folder = mkdtempSync(path.join(tmpdir(), "perennial-blocked-timer-"));
      const modulePath = path.join(folder, "worker_module.ts");

      writeFileSync(modulePath, workerModuleSource(WORKER_SOURCE), "utf8");

      try {
        await withTempDatabase("blocked_timer", async (url) => {
          const worker = spawnWorker([BIN_PATH, "worker", modulePath], url, {}, runtimePath);
          const definitions = Definitions({ tasks: [BLOCKER, NEIGHBOUR].map((task) => implement(task, async () => ok(0))) });
          const created = Perennial.create(definitions, { database: { url } });

          assert.ok(created.kind === "OK", JSON.stringify(created));
          const app = created.value;

          try {
            await untilLive(app, worker.stderr);
            const neighbour = await app.send(NEIGHBOUR, NEIGHBOUR_SECONDS);
            const blocker = await app.send(BLOCKER, BLOCK_SECONDS);

            assert.ok(neighbour.kind === "SENT" && blocker.kind === "SENT", JSON.stringify([neighbour, blocker]));
            const ends = await Promise.all([app.wait(blocker.run, MAX_WAIT), app.wait(neighbour.run, MAX_WAIT)]);
            const codes = ends.map((end) => (end.kind === "NOT_COMPLETED" && end.reason.kind === "BUILT_IN_FAILURE" ? end.reason.code : JSON.stringify(end)));

            assert.deepEqual(codes, ["TASK_BLOCKED_EVENT_LOOP", "NEIGHBOUR_BLOCKED_LOOP"], worker.stderr());
          } finally {
            worker.child.kill("SIGTERM");
            await endedWithin(worker.ended, WAIT_BOUND_MS);
            await app.close();
          }
        });
      } finally {
        rmSync(folder, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }
});
